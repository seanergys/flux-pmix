/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* pset.c - process sets
 *
 * A process set is a name for an ordered list of processes.  The user
 * defines sets on the command line, for example:
 *
 *   flux run -n8 -o pmix.pset.ocean=0-5 -o pmix.pset.ice=6-7 ...
 *
 * A task can also define a set while the job runs, with
 * PMIx_Job_control() (see jobctl.c).
 *
 * All shells have the same sets.  Shell 0 decides: a shell that wants
 * to define a set sends a request to shell 0.  Shell 0 refuses a name
 * that is in use.  If not, it adds the set, sends it to all other
 * shells, and answers when all of them have it.  Thus, when a task has
 * the answer, a query on any node finds the set.
 *
 * Each shell also gives the set to its openpmix server.  The server
 * then sends the PMIX_PROCESS_SET_DEFINE event to the tasks that
 * registered for it.  The server does not answer queries for sets.
 * query.c does that, from the list here.
 *
 * A set is never deleted.  PMIx has no client interface for that.
 *
 * The record of a set is made for jobs that change while they run.  A
 * resource change can add processes to a job and define new sets, for
 * example the new processes, and the union of the old and new processes.
 * Thus:
 *  - The order of the members is kept, because the order can define the
 *    ranks of an MPI group that is made from the set.
 *  - A member has a namespace and a rank.  It can be from another job.
 *  - A set can be empty.
 *  - The attrs object is sent to all shells with the set.  It tells which
 *    operation made the set.
 *
 * With the openpmix of the DynRes project, the first set is the launch set.
 * It has all tasks of the job, and its name is NSPACE/launch_set as in PRRTE.
 * In the Open MPI of DynRes, mpi://WORLD is an alias for the set that the
 * process was launched in, and MPI_Init() waits until it has the name.
 * The attrs object has these keys:
 *
 *   op      (integer) the operation that made the set, PMIX_PSETOP_*
 *   launch  (boolean) the members were launched with this set
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <jansson.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <flux/idset.h>
#include <pmix.h>
#include <pmix_server.h>

#include "src/common/libutil/strlcpy.h"

#include "pset.h"

/* These are shell service methods.
 */
#define PSET_DEFINE_METHOD "pmix-pset-define" // any shell to shell 0
#define PSET_ADD_METHOD "pmix-pset-add"       // shell 0 to the others

struct pset {
    char *name;
    pmix_proc_t *members;
    size_t nmembers;
    json_t *attrs;              // or NULL
    struct pset *next;
};

struct psets {
    flux_shell_t *shell;
    int shell_rank;
    int shell_size;
    int total_nprocs;
    char nspace[PMIX_MAX_NSLEN + 1];
    struct pset *list;          // in the order of definition
    int count;
};

/* A request to shell 0 that waits for an answer.
 */
struct define {
    psets_define_f cb;
    void *arg;
};

static void pset_destroy (struct pset *pset)
{
    if (pset) {
        int saved_errno = errno;
        free (pset->name);
        free (pset->members);
        json_decref (pset->attrs);
        free (pset);
        errno = saved_errno;
    }
}

static struct pset *pset_find (struct psets *psets, const char *name)
{
    struct pset *pset;

    for (pset = psets->list; pset != NULL; pset = pset->next) {
        if (!strcmp (pset->name, name))
            return pset;
    }
    return NULL;
}

/* A query returns the names as a comma separated list.  Open MPI uses
 * the mpi:// prefix for its own sets.
 */
static bool name_is_valid (const char *name)
{
    return strlen (name) > 0
        && strlen (name) < PMIX_MAX_KEYLEN
        && !strchr (name, ',')
        && strncmp (name, "mpi://", 6) != 0;
}

/* Encode members as an array of runs, in order.  A run is
 * [first rank, count] for this job, or [first rank, count, namespace].
 */
static json_t *members_encode (struct psets *psets,
                               const pmix_proc_t *members,
                               size_t nmembers)
{
    json_t *runs;
    size_t i = 0;

    if (!(runs = json_array ()))
        return NULL;
    while (i < nmembers) {
        const pmix_proc_t *first = &members[i];
        size_t n = 1;
        json_t *run;

        while (i + n < nmembers
               && members[i + n].rank == first->rank + n
               && !strcmp (members[i + n].nspace, first->nspace))
            n++;
        run = json_pack ("[I I]", (json_int_t)first->rank, (json_int_t)n);
        if (run
            && strcmp (first->nspace, psets->nspace) != 0
            && json_array_append_new (run, json_string (first->nspace)) < 0) {
            json_decref (run);
            run = NULL;
        }
        if (json_array_append_new (runs, run) < 0) {
            json_decref (runs);
            return NULL;
        }
        i += n;
    }
    return runs;
}

/* Return 0 on success, or -1 with errno set.  The caller must free
 * *membersp.
 */
static int members_decode (struct psets *psets,
                           json_t *runs,
                           pmix_proc_t **membersp,
                           size_t *nmembersp)
{
    pmix_proc_t *members;
    size_t nmembers = 0;
    size_t i = 0;
    size_t index;
    json_t *run;
    json_int_t first;
    json_int_t count;

    if (!json_is_array (runs))
        goto inval;
    json_array_foreach (runs, index, run) {
        if (json_unpack (run, "[I I]", &first, &count) < 0
            || first < 0
            || count < 1)
            goto inval;
        nmembers += count;
    }
    if (!(members = calloc (nmembers > 0 ? nmembers : 1, sizeof (*members))))
        return -1;
    json_array_foreach (runs, index, run) {
        const char *nspace = json_string_value (json_array_get (run, 2));

        (void)json_unpack (run, "[I I]", &first, &count);
        while (count-- > 0) {
            strlcpy (members[i].nspace,
                     nspace ? nspace : psets->nspace,
                     sizeof (members[i].nspace));
            members[i].rank = first++;
            i++;
        }
    }
    *membersp = members;
    *nmembersp = nmembers;
    return 0;
inval:
    errno = EINVAL;
    return -1;
}

/* Add a set to the list on this shell.
 * On error, set errno and return NULL: EINVAL if the name is not valid or
 * a rank is not in this job, or EEXIST if the name is in use.
 */
static struct pset *pset_add (struct psets *psets,
                              const char *name,
                              json_t *runs,
                              json_t *attrs)
{
    struct pset **pp;
    struct pset *pset;

    if (!name_is_valid (name)) {
        errno = EINVAL;
        return NULL;
    }
    if (pset_find (psets, name)) {
        errno = EEXIST;
        return NULL;
    }
    if (!(pset = calloc (1, sizeof (*pset)))
        || !(pset->name = strdup (name))
        || members_decode (psets,
                           runs,
                           &pset->members,
                           &pset->nmembers) < 0)
        goto error;
    for (size_t i = 0; i < pset->nmembers; i++) {
        if (!strcmp (pset->members[i].nspace, psets->nspace)
            && pset->members[i].rank >= psets->total_nprocs) {
            errno = EINVAL;
            goto error;
        }
    }
    if (attrs && !json_is_null (attrs))
        pset->attrs = json_incref (attrs);
    for (pp = &psets->list; *pp != NULL; pp = &(*pp)->next)
        ;
    *pp = pset;
    psets->count++;
    return pset;
error:
    pset_destroy (pset);
    return NULL;
}

/* Tell the openpmix server on this shell about a set.
 * Process sets are new in openpmix 4.0.
 */
static int server_define (struct psets *psets, struct pset *pset)
{
#if PMIX_VERSION_MAJOR >= 4
    pmix_status_t rc;

    rc = PMIx_server_define_process_set (pset->members,
                                         pset->nmembers,
                                         pset->name);
    if (rc != PMIX_SUCCESS) {
        shell_warn ("PMIx_server_define_process_set %s: %s",
                    pset->name,
                    PMIx_Error_string (rc));
        return -1;
    }
#endif
    return 0;
}

int psets_register (struct psets *psets)
{
    for (struct pset *pset = psets->list; pset != NULL; pset = pset->next) {
        if (server_define (psets, pset) < 0)
            return -1;
    }
    return 0;
}

static int define_on_this_shell (struct psets *psets,
                                 const char *name,
                                 json_t *members,
                                 json_t *attrs)
{
    struct pset *pset;
    struct pset **pp;

    if (!(pset = pset_add (psets, name, members, attrs)))
        return -1;
    shell_debug ("process set %s has %zu members", name, pset->nmembers);
    if (server_define (psets, pset) < 0) {
        for (pp = &psets->list; *pp != pset; pp = &(*pp)->next)
            ;
        *pp = pset->next;
        psets->count--;
        pset_destroy (pset);
        errno = EIO;
        return -1;
    }
    return 0;
}

/* Shell 0 sends a new set.
 */
static void add_request_cb (flux_t *h,
                            flux_msg_handler_t *mh,
                            const flux_msg_t *msg,
                            void *arg)
{
    struct psets *psets = arg;
    const char *name;
    json_t *members;
    json_t *attrs;

    if (flux_request_unpack (msg,
                             NULL,
                             "{s:s s:o s:o}",
                             "name", &name,
                             "members", &members,
                             "attrs", &attrs) < 0
        || define_on_this_shell (psets, name, members, attrs) < 0) {
        if (flux_respond_error (h, msg, errno, NULL) < 0)
            shell_warn ("error responding to %s", PSET_ADD_METHOD);
        return;
    }
    if (flux_respond (h, msg, NULL) < 0)
        shell_warn ("error responding to %s", PSET_ADD_METHOD);
}

/* All other shells have answered shell 0.  Answer the shell that asked
 * for the set.
 */
static void add_continuation (flux_future_t *cf, void *arg)
{
    const flux_msg_t *msg = flux_future_aux_get (cf, "request");
    flux_t *h = flux_future_get_flux (cf);
    int rc;

    if (flux_future_get (cf, NULL) < 0)
        rc = flux_respond_error (h, msg, errno, "a shell did not add the set");
    else
        rc = flux_respond (h, msg, NULL);
    if (rc < 0)
        shell_warn ("error responding to %s", PSET_DEFINE_METHOD);
    flux_future_destroy (cf);
}

/* A shell asks shell 0 to define a set.
 */
static void define_request_cb (flux_t *h,
                               flux_msg_handler_t *mh,
                               const flux_msg_t *msg,
                               void *arg)
{
    struct psets *psets = arg;
    const char *name;
    json_t *members;
    json_t *attrs;
    const char *errmsg = NULL;
    flux_future_t *cf = NULL;

    if (flux_request_unpack (msg,
                             NULL,
                             "{s:s s:o s:o}",
                             "name", &name,
                             "members", &members,
                             "attrs", &attrs) < 0)
        goto error;
    if (define_on_this_shell (psets, name, members, attrs) < 0) {
        if (errno == EEXIST)
            errmsg = "a process set with this name exists";
        goto error;
    }
    if (psets->shell_size == 1) {
        if (flux_respond (h, msg, NULL) < 0)
            shell_warn ("error responding to %s", PSET_DEFINE_METHOD);
        return;
    }
    if (!(cf = flux_future_wait_all_create ()))
        goto error;
    flux_future_set_flux (cf, h);
    for (int i = 1; i < psets->shell_size; i++) {
        flux_future_t *f;
        char key[16];

        snprintf (key, sizeof (key), "%d", i);
        if (!(f = flux_shell_rpc_pack (psets->shell,
                                       PSET_ADD_METHOD,
                                       i,
                                       0,
                                       "{s:s s:O s:O}",
                                       "name", name,
                                       "members", members,
                                       "attrs", attrs))
            || flux_future_push (cf, key, f) < 0) {
            flux_future_destroy (f);
            goto error;
        }
    }
    if (flux_future_aux_set (cf,
                             "request",
                             (void *)flux_msg_incref (msg),
                             (flux_free_f)flux_msg_decref) < 0) {
        flux_msg_decref (msg);
        goto error;
    }
    if (flux_future_then (cf, -1., add_continuation, psets) < 0)
        goto error;
    return;
error:
    if (flux_respond_error (h, msg, errno, errmsg) < 0)
        shell_warn ("error responding to %s", PSET_DEFINE_METHOD);
    flux_future_destroy (cf);
}

/* Shell 0 has answered.
 */
static void define_continuation (flux_future_t *f, void *arg)
{
    struct define *def = arg;
    pmix_status_t status = PMIX_SUCCESS;

    if (flux_rpc_get (f, NULL) < 0) {
        if (errno == EEXIST)
            status = PMIX_EXISTS;
        else if (errno == EINVAL)
            status = PMIX_ERR_BAD_PARAM;
        else
            status = PMIX_ERROR;
        shell_warn ("error defining process set: %s", future_strerror (f, errno));
    }
    def->cb (status, def->arg);
    flux_future_destroy (f);
}

int psets_define (struct psets *psets,
                  const char *name,
                  const pmix_proc_t *members,
                  size_t nmembers,
                  json_t *attrs,
                  psets_define_f cb,
                  void *arg)
{
    struct define *def;
    flux_future_t *f = NULL;
    json_t *runs = NULL;

    if (!(def = calloc (1, sizeof (*def)))
        || !(runs = members_encode (psets, members, nmembers)))
        goto error;
    def->cb = cb;
    def->arg = arg;
    if (!(f = flux_shell_rpc_pack (psets->shell,
                                   PSET_DEFINE_METHOD,
                                   0,
                                   0,
                                   "{s:s s:O s:O?}",
                                   "name", name,
                                   "members", runs,
                                   "attrs", attrs))
        || flux_future_then (f, -1., define_continuation, def) < 0
        || flux_future_aux_set (f, NULL, def, free) < 0)
        goto error;
    json_decref (runs);
    return 0;
error:
    flux_future_destroy (f);
    json_decref (runs);
    free (def);
    return -1;
}

int psets_count (struct psets *psets)
{
    return psets->count;
}

char *psets_names (struct psets *psets)
{
    size_t size = 1;
    char *s;

    for (struct pset *pset = psets->list; pset != NULL; pset = pset->next)
        size += strlen (pset->name) + 1;
    if (!(s = calloc (1, size)))
        return NULL;
    for (struct pset *pset = psets->list; pset != NULL; pset = pset->next) {
        if (s[0] != '\0')
            strcat (s, ",");
        strcat (s, pset->name);
    }
    return s;
}

int psets_lookup (struct psets *psets,
                  const char *name,
                  const pmix_proc_t **members,
                  size_t *nmembers)
{
    struct pset *pset = pset_find (psets, name);

    if (!pset)
        return -1;
    *members = pset->members;
    *nmembers = pset->nmembers;
    return 0;
}

#if HAVE_LAUNCH_PSET
/* Add the set with all tasks of the job.  They were not added by a set
 * operation while the job runs, which PMIX_PSETOP_NULL means.
 */
static int add_launch_set (struct psets *psets)
{
    char name[PMIX_MAX_NSLEN + 16];
    json_t *runs = json_pack ("[[i i]]", 0, psets->total_nprocs);
    json_t *attrs = json_pack ("{s:i s:b}",
                               "op", PMIX_PSETOP_NULL,
                               "launch", 1);
    int rc = -1;

    snprintf (name, sizeof (name), "%s/launch_set", psets->nspace);
    if (runs && attrs && pset_add (psets, name, runs, attrs))
        rc = 0;
    json_decref (runs);
    json_decref (attrs);
    return rc;
}

const char *psets_launch (struct psets *psets, const pmix_proc_t *proc)
{
    for (struct pset *pset = psets->list; pset != NULL; pset = pset->next) {
        if (!json_is_true (json_object_get (pset->attrs, "launch")))
            continue;
        for (size_t i = 0; i < pset->nmembers; i++) {
            if (pset->members[i].rank == proc->rank
                && !strcmp (pset->members[i].nspace, proc->nspace))
                return pset->name;
        }
    }
    return NULL;
}

int psets_source_op (struct psets *psets, const char *name, uint8_t *op)
{
    struct pset *pset;
    json_t *o;

    if (!(pset = pset_find (psets, name)))
        return -1;
    o = json_object_get (pset->attrs, "op");
    *op = o ? json_integer_value (o) : PMIX_PSETOP_DEFINE;
    return 0;
}
#endif // HAVE_LAUNCH_PSET

/* Convert an idset string to an array of runs for pset_add().
 */
static json_t *runs_from_idset (const char *s)
{
    struct idset *ids;
    json_t *runs = NULL;
    unsigned int id;

    if (!(ids = idset_decode (s)))
        return NULL;
    if (idset_count (ids) == 0 || !(runs = json_array ()))
        goto done;
    id = idset_first (ids);
    while (id != IDSET_INVALID_ID) {
        unsigned int first = id;
        unsigned int count = 1;

        while ((id = idset_next (ids, id)) == first + count)
            count++;
        if (json_array_append_new (runs, json_pack ("[i i]", first, count)) < 0) {
            json_decref (runs);
            runs = NULL;
            break;
        }
    }
done:
    idset_destroy (ids);
    return runs;
}

/* Add the sets from the command line.  The option parser makes an integer
 * from a set with one rank.
 */
static int parse_options (struct psets *psets)
{
    json_t *o = NULL;
    const char *name;
    json_t *value;

    if (flux_shell_getopt_unpack (psets->shell,
                                  "pmix",
                                  "{s?o}",
                                  "pset", &o) < 0
        || (o && !json_is_object (o))) {
        shell_log_error ("use -o pmix.pset.NAME=RANKS to define a process set");
        return -1;
    }
    json_object_foreach (o, name, value) {
        char buf[32];
        const char *ranks = json_string_value (value);
        json_t *runs = NULL;

        if (json_is_integer (value)) {
            snprintf (buf,
                      sizeof (buf),
                      "%lld",
                      (long long)json_integer_value (value));
            ranks = buf;
        }
        if (!ranks
            || !(runs = runs_from_idset (ranks))
            || !pset_add (psets, name, runs, NULL)) {
            shell_log_error ("pmix.pset.%s: the name or the ranks are not valid",
                             name);
            json_decref (runs);
            return -1;
        }
        json_decref (runs);
        shell_debug ("process set %s = %s", name, ranks);
    }
    return 0;
}

void psets_destroy (struct psets *psets)
{
    if (psets) {
        int saved_errno = errno;
        while (psets->list) {
            struct pset *pset = psets->list;
            psets->list = pset->next;
            pset_destroy (pset);
        }
        free (psets);
        errno = saved_errno;
    }
}

struct psets *psets_create (flux_shell_t *shell)
{
    struct psets *psets;
    flux_jobid_t id;

    if (!(psets = calloc (1, sizeof (*psets))))
        return NULL;
    psets->shell = shell;
    if (flux_shell_info_unpack (shell,
                                "{s:I s:i s:i s:i}",
                                "jobid", &id,
                                "rank", &psets->shell_rank,
                                "size", &psets->shell_size,
                                "ntasks", &psets->total_nprocs) < 0)
        goto error;
    /* The namespace is the jobid in F58, as in main.c.
     */
    if (flux_job_id_encode (id,
                            "f58",
                            psets->nspace,
                            sizeof (psets->nspace)) < 0)
        goto error;
#if HAVE_LAUNCH_PSET
    if (add_launch_set (psets) < 0)
        goto error;
#endif
    if (parse_options (psets) < 0)
        goto error;
    if (psets->shell_rank == 0) {
        if (flux_shell_service_register (shell,
                                         PSET_DEFINE_METHOD,
                                         define_request_cb,
                                         psets) < 0)
            goto error;
    }
    else {
        if (flux_shell_service_register (shell,
                                         PSET_ADD_METHOD,
                                         add_request_cb,
                                         psets) < 0)
            goto error;
    }
    return psets;
error:
    psets_destroy (psets);
    return NULL;
}

// vi:ts=4 sw=4 expandtab
