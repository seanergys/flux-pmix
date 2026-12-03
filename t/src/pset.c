/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
 \************************************************************/

/* pset.c - define a process set while the job runs
 *
 * Rank 0 defines a set with PMIx_Job_control().  Each rank registers for
 * the PMIX_PROCESS_SET_DEFINE event before that, and prints what it gets.
 * After a fence, each rank asks for the members of the new set and of the
 * sets named on the command line, with one call that has several queries.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <pmix.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <unistd.h>
#include <flux/optparse.h>

#include "src/common/libutil/strlcpy.h"

#include "log.h"

#if PMIX_NUMERIC_VERSION < 0x00040200

int main (int argc, char **argv)
{
    fprintf (stderr, "this client does not support this test\n");
    return 77; // skip
}

#else

const char *opt_usage = "[OPTIONS] NAME [NAME...]";

static struct optparse_option opts[] = {
    { .name = "probe", .has_arg = 0,
      .usage = "Exit with 0 if this client supports the test, or 77 if not",
    },
    { .name = "targets", .has_arg = 1, .arginfo = "RANK,RANK,...",
      .usage = "Set the members of the new set, in order (default=all)",
    },
    { .name = "expect-error", .has_arg = 0,
      .usage = "Check that the set is not defined, and stop",
    },
    OPTPARSE_TABLE_END,
};

struct event {
    pthread_mutex_t lock;
    pthread_cond_t cond;
    bool done;
};

static struct event event = {
    .lock = PTHREAD_MUTEX_INITIALIZER,
    .cond = PTHREAD_COND_INITIALIZER,
};

static void print_members (const char *prefix,
                           const char *name,
                           const pmix_data_array_t *a)
{
    const pmix_proc_t *procs = a->array;
    char buf[1024] = "";
    size_t len = 0;

    for (size_t i = 0; i < a->size && len < sizeof (buf) - 16; i++)
        len += sprintf (buf + len, "%s%u", i > 0 ? "," : "", procs[i].rank);
    log_msg ("%s %s: %s", prefix, name, buf);
}

static void define_event_cb (size_t id,
                             pmix_status_t status,
                             const pmix_proc_t *source,
                             pmix_info_t info[],
                             size_t ninfo,
                             pmix_info_t results[],
                             size_t nresults,
                             pmix_event_notification_cbfunc_fn_t cbfunc,
                             void *cbdata)
{
    const char *name = "?";
    const pmix_data_array_t *members = NULL;

    for (size_t i = 0; i < ninfo; i++) {
        if (!strcmp (info[i].key, PMIX_PSET_NAME))
            name = info[i].value.data.string;
        else if (!strcmp (info[i].key, PMIX_PSET_MEMBERS))
            members = info[i].value.data.darray;
    }
    if (members)
        print_members ("event", name, members);
    if (cbfunc)
        cbfunc (PMIX_EVENT_ACTION_COMPLETE, NULL, 0, NULL, NULL, cbdata);
    pthread_mutex_lock (&event.lock);
    event.done = true;
    pthread_cond_signal (&event.cond);
    pthread_mutex_unlock (&event.lock);
}

static void fence (const pmix_proc_t *self)
{
    pmix_proc_t all;
    int rc;

    PMIX_LOAD_PROCID (&all, self->nspace, PMIX_RANK_WILDCARD);
    if ((rc = PMIx_Fence (&all, 1, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Fence: %s", PMIx_Error_string (rc));
}

static int define (const pmix_proc_t *self, const char *name, const char *list)
{
    pmix_info_t info;
    pmix_proc_t targets[64];
    size_t ntargets = 0;
    pmix_info_t *results = NULL;
    size_t nresults = 0;
    int rc;

    if (list) {
        char *cpy = strdup (list);
        char *save = NULL;
        char *tok = cpy;

        while (ntargets < 64 && (tok = strtok_r (ntargets ? NULL : cpy, ",", &save))) {
            PMIX_LOAD_PROCID (&targets[ntargets],
                              self->nspace,
                              strtoul (tok, NULL, 10));
            ntargets++;
        }
        free (cpy);
    }
    PMIX_INFO_LOAD (&info, PMIX_JOB_CTRL_DEFINE_PSET, name, PMIX_STRING);
    rc = PMIx_Job_control (targets, ntargets, &info, 1, &results, &nresults);
    PMIX_INFO_DESTRUCT (&info);
    return rc;
}

/* Ask for the members of all sets with one call.
 */
static void query_members (char **names, int count)
{
    pmix_query_t *queries;
    pmix_info_t *results = NULL;
    size_t nresults = 0;
    int rc;

    PMIX_QUERY_CREATE (queries, count);
    for (int i = 0; i < count; i++) {
        PMIX_ARGV_APPEND (rc, queries[i].keys, PMIX_QUERY_PSET_MEMBERSHIP);
        PMIX_QUERY_QUALIFIERS_CREATE (&queries[i], 1);
        PMIX_INFO_LOAD (&queries[i].qualifiers[0],
                        PMIX_PSET_NAME,
                        names[i],
                        PMIX_STRING);
    }
    rc = PMIx_Query_info (queries, count, &results, &nresults);
    if (rc != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Query_info: %s", PMIx_Error_string (rc));
    /* A server with the extensions of DynRes returns an array for each
     * query, even if there is only one.
     */
    if (count == 1 && strcmp (results[0].key, PMIX_QUERY_RESULTS) != 0) {
        if (nresults != 1 || strcmp (results[0].key, PMIX_QUERY_PSET_MEMBERSHIP))
            log_msg_exit ("wrong results for one query");
        print_members ("query", names[0], results[0].value.data.darray);
        return;
    }
    if (nresults != count)
        log_msg_exit ("expected %d results, got %zu", count, nresults);
    for (size_t i = 0; i < nresults; i++) {
        const pmix_data_array_t *a = results[i].value.data.darray;
        const pmix_info_t *info = a->array;
        const pmix_info_t *qual;

        if (strcmp (results[i].key, PMIX_QUERY_RESULTS) != 0
            || a->size != 2
            || strcmp (info[0].key, PMIX_QUERY_QUALIFIERS) != 0
            || strcmp (info[1].key, PMIX_QUERY_PSET_MEMBERSHIP) != 0)
            log_msg_exit ("wrong results for several queries");
        qual = info[0].value.data.darray->array;
        print_members ("query",
                       qual->value.data.string,
                       info[1].value.data.darray);
    }
}

int main (int argc, char **argv)
{
    optparse_t *p;
    int optindex;
    pmix_proc_t self;
    pmix_status_t code = PMIX_PROCESS_SET_DEFINE;
    char name[512];
    int rc;

    if (!(p = optparse_create ("pset"))
        || optparse_add_option_table (p, opts) != OPTPARSE_SUCCESS
        || optparse_set (p, OPTPARSE_USAGE, opt_usage) != OPTPARSE_SUCCESS)
        log_msg_exit ("error setting up option parsing");
    if ((optindex = optparse_parse_args (p, argc, argv)) < 0)
        return 1;
    if (optparse_hasopt (p, "probe"))
        return 0;
    if (optindex >= argc) {
        optparse_print_usage (p);
        return 1;
    }
    if ((rc = PMIx_Init (&self, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Init: %s", PMIx_Error_string (rc));
    snprintf (name, sizeof (name), "%s.%d", self.nspace, self.rank);
    log_init (name);

    rc = PMIx_Register_event_handler (&code, 1, NULL, 0,
                                      define_event_cb, NULL, NULL);
    if (rc < 0)
        log_msg_exit ("PMIx_Register_event_handler: %s", PMIx_Error_string (rc));
    fence (&self);
    if (self.rank == 0) {
        rc = define (&self,
                     argv[optindex],
                     optparse_get_str (p, "targets", NULL));
        if (optparse_hasopt (p, "expect-error")) {
            if (rc == PMIX_SUCCESS)
                log_msg_exit ("the set was defined");
            log_msg ("PMIx_Job_control: %s", PMIx_Error_string (rc));
        }
        else if (rc != PMIX_SUCCESS)
            log_msg_exit ("PMIx_Job_control: %s", PMIx_Error_string (rc));
    }
    fence (&self);
    if (!optparse_hasopt (p, "expect-error")) {
        query_members (argv + optindex, argc - optindex);
        pthread_mutex_lock (&event.lock);
        while (!event.done)
            pthread_cond_wait (&event.cond, &event.lock);
        pthread_mutex_unlock (&event.lock);
    }
    if ((rc = PMIx_Finalize (NULL, 0)))
        log_msg_exit ("PMIx_Finalize: %s", PMIx_Error_string (rc));
    optparse_destroy (p);
    return 0;
}

#endif // PMIX_NUMERIC_VERSION

// vi:ts=4 sw=4 expandtab
