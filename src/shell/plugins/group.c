/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* group.c - handle group callback from openpmix server
 *
 * openpmix calls the host for PMIx_Group_construct() and
 * PMIx_Group_destruct() when all local members have entered the call.
 * Both are an exchange on a jobdict among the shells that host the
 * members, like a fence (see fence.c).
 *
 * In a construct, each shell contributes the data that openpmix
 * collected from its local members, and each shell gets the data of
 * all members.  openpmix stores the data, so that a member can get the
 * group info of another member with the context ID as a qualifier.
 * Open MPI gets the local CID of its peers in this way.
 *
 * The form of the data depends on the openpmix version:
 *
 *   4.2 - 5.x  One PMIX_GROUP_ENDPT_DATA byte object.  The answer is
 *              the byte objects of all shells, concatenated in any
 *              order, like the fence data.
 *   6.0 -      One PMIX_GROUP_INFO array and one PMIX_PROC_INFO_ARRAY
 *              for each local member that has them.  The answer has all
 *              PMIX_GROUP_INFO arrays.  The PMIX_PROC_INFO_ARRAY arrays
 *              have the keys that the member put.  They are not part of
 *              the answer.  Register them with the server instead, as
 *              PMIX_GROUP_ENDPT_DATA.
 *
 * The infos are packed with PMIx_Data_pack(), because they can have
 * values of any type.
 *
 * A context ID must be unique in the job, also among groups that are
 * constructed at the same time on different shells.  There is no
 * counter for the whole job.  Instead, each shell has its own sequence
 * of IDs, and the sequences are disjoint.  Each shell contributes its
 * next ID to the exchange, and all shells use the ID from the lowest
 * shell rank.  IDs are not used again.  The ID 0 is not used, because
 * Open MPI uses it for MPI_COMM_WORLD.
 *
 * The exchange tag is the operation, the group ID, the set of member
 * ranks, and a sequence number.  The set of ranks is in the tag because
 * MPI permits that disjoint groups use the same string tag at the same
 * time.  openpmix finds the operations in progress on a node by the ID
 * only, so this works only if the groups are on different nodes.
 *
 * The sequence number is for an ID that is constructed again by the
 * same members.  A destruct is a barrier.  Thus, when it is complete, no
 * earlier exchange for this ID and set is in progress, and the sequence
 * number can start again from 0.
 *
 * If all members of a destruct are local, openpmix 4.2 and 5.x set
 * PMIX_GROUP_LOCAL_ONLY, and an exchange is not necessary.  The callback
 * must then return PMIX_OPERATION_SUCCEEDED.  If it returns PMIX_SUCCESS
 * to answer later, these versions call it a second time for the same
 * destruct, and free the tracker for the destruct two times
 * (pmix_server_grpdestruct() in openpmix 5.0.11).
 *
 * openpmix 6.0 changed the reply to a construct, but the server sends
 * the new form to all clients.  A client before 6.0 reads the context ID
 * as 1 for each group.  With Open MPI, two communicators then have the
 * same ID, and messages can go to the wrong communicator.  The server
 * does not tell the host the version of a client.  Thus:
 *
 *   6.x  The group info of a client before 6.0 does not start with the
 *        name of the client.  Refuse it.  The server cannot handle this
 *        group info, and does not answer the client.
 *   7.x  The server adds the name.  Assign a context ID only if
 *        pmix.legacy=off, because then the server accepts no client
 *        before 7.0.
 *
 * Not supported: groups with members in another namespace, and
 * constructs that not all members enter with the complete list of
 * members (PMIX_GROUP_ADD_MEMBERS, PMIX_GROUP_BOOTSTRAP).
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <jansson.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <flux/idset.h>
#include <flux/taskmap.h>
#include <pmix.h>
#include <pmix_server.h>

#include "src/common/libutil/strlcpy.h"

#include "codec.h"
#include "interthread.h"
#include "jobdict.h"

#include "group.h"

#if HAVE_PMIX_SERVER_GROUP

#define GROUP_JOBDICT "pmix-group"
#define GROUP_EXIT_TOPIC "pmix.group-exit"

struct group_call {
    pmix_group_operation_t op;
    char *grpid;
    struct idset *ranks;        // members
    char *tag;
    pmix_info_t *info;          // results, then endpoint data
    size_t ninfo;
    size_t nresults;            // number of results in info
    pmix_info_cbfunc_t cbfunc;
    void *cbdata;
    struct group_call *next;    // next call in progress
};

/* The sequence number of the next exchange for a group.
 */
struct group_seq {
    char *name;                 // group ID and encoded idset of ranks
    int seq;
    struct group_seq *next;
};

struct group {
    flux_shell_t *shell;
    struct interthread *it;
    const struct taskmap *taskmap;
    int shell_rank;
    int shell_size;
    int total_nprocs;
    char nspace[PMIX_MAX_NSLEN + 1]; // this job's namespace
    char key[32];               // this shell's jobdict key
    bool assign_ok;             // false if a client could misread the ID
    uint64_t ctxid;             // the next context ID of this shell
    struct group_seq *seqs;     // one per group
    struct group_call *calls;   // calls in progress, found by tag
};

/* Server callbacks have no argument for an opaque pointer.
 * They find the context here.
 */
static struct group *global_group_ctx;

static const char *op_name (pmix_group_operation_t op)
{
    return op == PMIX_GROUP_CONSTRUCT ? "construct" : "destruct";
}

/* This is also the release function for the results.
 */
static void group_call_destroy (void *arg)
{
    struct group_call *call = arg;
    if (call) {
        int saved_errno = errno;
        free (call->grpid);
        idset_destroy (call->ranks);
        free (call->tag);
        if (call->info)
            PMIX_INFO_FREE (call->info, call->ninfo);
        free (call);
        errno = saved_errno;
    }
}

/* Add a call to the list of calls in progress.
 */
static void calls_push (struct group *gr, struct group_call *call)
{
    call->next = gr->calls;
    gr->calls = call;
}

/* Remove the call with this tag from the list of calls in progress.
 * Return the call, or NULL if there is no call with this tag.
 */
static struct group_call *calls_pop (struct group *gr, const char *tag)
{
    struct group_call **pp;

    for (pp = &gr->calls; *pp != NULL; pp = &(*pp)->next) {
        if (!strcmp ((*pp)->tag, tag)) {
            struct group_call *call = *pp;
            *pp = call->next;
            call->next = NULL;
            return call;
        }
    }
    return NULL;
}

/* Return true if a directive is data that this shell must send to the
 * shells of the other members.
 */
static bool is_group_data (const pmix_info_t *info)
{
#if PMIX_VERSION_MAJOR < 6
    return !strcmp (info->key, PMIX_GROUP_ENDPT_DATA)
        && info->value.type == PMIX_BYTE_OBJECT;
#else
    return (!strcmp (info->key, PMIX_GROUP_INFO)
            || !strcmp (info->key, PMIX_PROC_INFO_ARRAY))
        && info->value.type == PMIX_DATA_ARRAY;
#endif
}

#if PMIX_VERSION_MAJOR == 6
/* Return true if group info is from a client before 6.0.
 */
static bool is_old_group_info (const pmix_info_t *info)
{
    const pmix_data_array_t *a = info->value.data.darray;

    if (strcmp (info->key, PMIX_GROUP_INFO) != 0)
        return false;
    return info->value.type != PMIX_DATA_ARRAY
        || !a
        || a->type != PMIX_INFO
        || a->size == 0
        || strcmp (((pmix_info_t *)a->array)->key, PMIX_PROCID) != 0;
}
#endif

/* Pack the data in the directives.  Return an object with the number of
 * infos and the encoded infos, or NULL on failure.
 * N.B. With a NULL target, PMIx_Data_pack() and PMIx_Data_unpack() do
 * not wait for the server thread.  They can be called from any thread.
 */
static json_t *group_data_encode (const pmix_info_t *directives, size_t ndirs)
{
    pmix_data_buffer_t buf;
    json_int_t count = 0;
    json_t *infos = NULL;
    json_t *o = NULL;

    PMIX_DATA_BUFFER_CONSTRUCT (&buf);
    for (size_t i = 0; i < ndirs; i++) {
        if (!is_group_data (&directives[i]))
            continue;
        if (PMIx_Data_pack (NULL,
                            &buf,
                            (void *)&directives[i],
                            1,
                            PMIX_INFO) != PMIX_SUCCESS)
            goto done;
        count++;
    }
    if ((infos = codec_data_encode (buf.base_ptr, buf.bytes_used)))
        o = json_pack ("{s:I s:O}", "count", count, "infos", infos);
done:
    json_decref (infos);
    PMIX_DATA_BUFFER_DESTRUCT (&buf);
    return o;
}

/* Unpack the data of one shell into info, which has space for count
 * infos.  Each call to PMIx_Data_pack() wrote a header with its number of
 * values, so unpack the infos one at a time, like they were packed.
 * Return 0 on success, -1 on failure.
 */
static int group_data_decode (json_t *infos, pmix_info_t *info, size_t count)
{
    pmix_data_buffer_t buf;
    void *data;
    size_t size;
    pmix_status_t rc = PMIX_SUCCESS;

    if (count == 0)
        return 0;
    if (codec_data_decode (infos, &data, &size) < 0)
        return -1;
    PMIX_DATA_BUFFER_CONSTRUCT (&buf);
    PMIX_DATA_BUFFER_LOAD (&buf, data, size); // steals data
    for (size_t i = 0; i < count && rc == PMIX_SUCCESS; i++) {
        int32_t n = 1;
        rc = PMIx_Data_unpack (NULL, &buf, &info[i], &n, PMIX_INFO);
    }
    PMIX_DATA_BUFFER_DESTRUCT (&buf);
    return rc == PMIX_SUCCESS ? 0 : -1;
}

/* Get the results of the exchange: the data of all shells, whether a
 * shell requested a context ID, and the ID from the lowest shell rank.
 * The caller must free *datap with PMIX_INFO_FREE(), also on failure.
 * Return 0 on success, -1 on failure.
 */
static int parse_result (json_t *result,
                         bool *assignp,
                         size_t *ctxidp,
                         pmix_info_t **datap,
                         size_t *ndatap)
{
    const char *key;
    json_t *value;
    int leader = -1;
    size_t offset = 0;

    json_object_foreach (result, key, value) {
        int rank = strtol (key, NULL, 10);
        int assign;
        json_int_t ctxid;
        json_int_t count;

        if (json_unpack (value,
                         "{s:b s:I s:{s:I}}",
                         "assign", &assign,
                         "ctxid", &ctxid,
                         "data",
                           "count", &count) < 0
            || count < 0)
            goto error;
        if (assign)
            *assignp = true;
        if (leader < 0 || rank < leader) {
            leader = rank;
            *ctxidp = ctxid;
        }
        *ndatap += count;
    }
    if (*ndatap == 0)
        return 0;
    PMIX_INFO_CREATE (*datap, *ndatap);
    if (!*datap)
        return -1;
    json_object_foreach (result, key, value) {
        json_int_t count;
        json_t *infos;

        if (json_unpack (value,
                         "{s:{s:I s:o}}",
                         "data",
                           "count", &count,
                           "infos", &infos) < 0
            || group_data_decode (infos, *datap + offset, count) < 0)
            goto error;
        offset += count;
    }
    return 0;
error:
    shell_warn ("error decoding pmix group data from shell %s", key);
    return -1;
}

/* Set the results of a construct: the members, the context ID if one
 * was requested, and the data of all members.
 * Return 0 on success, -1 on failure.
 */
static int set_results (struct group *gr,
                        struct group_call *call,
                        bool assign,
                        size_t ctxid,
                        pmix_info_t *data,
                        size_t ndata)
{
    pmix_data_array_t members;
    pmix_proc_t *procs;
    unsigned int rank;
    size_t n = 0;

    PMIX_INFO_CREATE (call->info, ndata + 2);
    if (!call->info)
        return -1;
    call->ninfo = ndata + 2;

    /* The client needs the members to destruct the group.
     */
    PMIX_DATA_ARRAY_CONSTRUCT (&members, idset_count (call->ranks), PMIX_PROC);
    if (!(procs = members.array))
        return -1;
    rank = idset_first (call->ranks);
    for (size_t i = 0; i < members.size; i++) {
        PMIX_LOAD_PROCID (&procs[i], gr->nspace, rank);
        rank = idset_next (call->ranks, rank);
    }
    PMIX_INFO_LOAD (&call->info[n],
                    PMIX_GROUP_MEMBERSHIP,
                    &members,
                    PMIX_DATA_ARRAY);
    PMIX_DATA_ARRAY_DESTRUCT (&members);
    n++;

    if (assign) {
        PMIX_INFO_LOAD (&call->info[n],
                        PMIX_GROUP_CONTEXT_ID,
                        &ctxid,
                        PMIX_SIZE);
        n++;
    }
#if PMIX_VERSION_MAJOR < 6
    pmix_byte_object_t bo = { 0 };

    for (size_t i = 0; i < ndata; i++)
        bo.size += data[i].value.data.bo.size;
    if (bo.size > 0) {
        size_t offset = 0;

        if (!(bo.bytes = malloc (bo.size)))
            return -1;
        for (size_t i = 0; i < ndata; i++) {
            pmix_byte_object_t *src = &data[i].value.data.bo;
            if (src->size > 0)
                memcpy (bo.bytes + offset, src->bytes, src->size);
            offset += src->size;
        }
        strlcpy (call->info[n].key,
                 PMIX_GROUP_ENDPT_DATA,
                 sizeof (call->info[n].key));
        call->info[n].value.type = PMIX_BYTE_OBJECT;
        call->info[n].value.data.bo = bo; // steals bo.bytes
        n++;
    }
    call->nresults = n;
#else
    for (size_t i = 0; i < ndata; i++) {
        if (!strcmp (data[i].key, PMIX_GROUP_INFO)) {
            PMIX_INFO_XFER (&call->info[n], &data[i]);
            n++;
        }
    }
    call->nresults = n;
    for (size_t i = 0; i < ndata; i++) {
        if (!strcmp (data[i].key, PMIX_PROC_INFO_ARRAY)) {
            PMIX_INFO_XFER (&call->info[n], &data[i]);
            strlcpy (call->info[n].key,
                     PMIX_GROUP_ENDPT_DATA,
                     sizeof (call->info[n].key));
            n++;
        }
    }
    call->ninfo = n; // the rest of the array has no values to free
#endif
    return 0;
}

/* Answer a construct or destruct.
 * openpmix releases the results when it is done with them.
 */
static void group_answer (struct group_call *call, pmix_status_t status)
{
    if (status == PMIX_SUCCESS && call->nresults > 0)
        call->cbfunc (status,
                      call->info,
                      call->nresults,
                      call->cbdata,
                      group_call_destroy,
                      call);
    else {
        call->cbfunc (status, NULL, 0, call->cbdata, NULL, NULL);
        group_call_destroy (call);
    }
}

#if PMIX_VERSION_MAJOR >= 6
/* The endpoint data is registered.  This runs in the pmix thread.
 */
static void register_cb (pmix_status_t status, void *cbdata)
{
    group_answer (cbdata, status);
}
#endif

/* The jobdict exchange is complete on this shell.  It may have failed.
 */
static int exchange_exit_cb (flux_plugin_t *p,
                             const char *topic,
                             flux_plugin_arg_t *args,
                             void *arg)
{
    struct group *gr = arg;
    const char *tag;
    const char *errmsg = NULL;
    json_t *result = NULL;
    struct group_call *call;
    pmix_info_t *data = NULL;
    size_t ndata = 0;
    bool assign = false;
    size_t ctxid = 0;
    pmix_status_t status = PMIX_ERROR;

    if (flux_plugin_arg_unpack (args,
                                FLUX_PLUGIN_ARG_IN,
                                "{s:s s?s s?o}",
                                "tag", &tag,
                                "errmsg", &errmsg,
                                "result", &result) < 0) {
        shell_warn ("error unpacking %s args", topic);
        return -1;
    }
    if (!(call = calls_pop (gr, tag))) {
        shell_warn ("%s: no group operation in progress for %s", topic, tag);
        return -1;
    }
    if (errmsg) {
        shell_warn ("pmix group %s failed: %s", call->tag, errmsg);
        goto done;
    }
    if (call->op == PMIX_GROUP_DESTRUCT) {
        status = PMIX_SUCCESS;
        goto done;
    }
    if (parse_result (result, &assign, &ctxid, &data, &ndata) < 0)
        goto done;
    if (set_results (gr, call, assign, ctxid, data, ndata) < 0) {
        shell_warn ("error creating pmix group results");
        goto done;
    }
    status = PMIX_SUCCESS;
done:
    if (data)
        PMIX_INFO_FREE (data, ndata);
    shell_trace ("completed pmix group %s: ctxid %zu %s",
                 call->tag,
                 assign ? ctxid : 0,
                 PMIx_Error_string (status));
#if PMIX_VERSION_MAJOR >= 6
    if (status == PMIX_SUCCESS && call->ninfo > call->nresults) {
        status = PMIx_server_register_resources (call->info + call->nresults,
                                                 call->ninfo - call->nresults,
                                                 register_cb,
                                                 call);
        if (status == PMIX_SUCCESS)
            return 0; // register_cb answers
        if (status == PMIX_OPERATION_SUCCEEDED)
            status = PMIX_SUCCESS;
        else
            shell_warn ("PMIx_server_register_resources: %s",
                        PMIx_Error_string (status));
    }
#endif
    group_answer (call, status);
    return 0;
}

/* Find the ranks of the members, and the shells that host them.
 * Return PMIX_SUCCESS or an error status.  The caller must destroy the
 * idsets, also on error.
 */
static pmix_status_t find_members (struct group *gr,
                                   const pmix_proc_t *procs,
                                   size_t nprocs,
                                   struct idset **ranksp,
                                   struct idset **shellsp)
{
    struct idset *ranks;
    struct idset *shells;
    unsigned int rank;

    if (!(*ranksp = ranks = idset_create (0, IDSET_FLAG_AUTOGROW))
        || !(*shellsp = shells = idset_create (0, IDSET_FLAG_AUTOGROW)))
        return PMIX_ERR_NOMEM;
    if (nprocs == 0) {
        shell_warn ("group construct without a list of members"
                    " is not supported");
        return PMIX_ERR_NOT_SUPPORTED;
    }
    for (size_t i = 0; i < nprocs; i++) {
        int rc;

        if (strcmp (procs[i].nspace, gr->nspace) != 0) {
            shell_warn ("group over another namespace is not supported");
            return PMIX_ERR_NOT_SUPPORTED;
        }
        if (procs[i].rank == PMIX_RANK_WILDCARD)
            rc = idset_range_set (ranks, 0, gr->total_nprocs - 1);
        else if (procs[i].rank < gr->total_nprocs)
            rc = idset_set (ranks, procs[i].rank);
        else {
            shell_warn ("group names rank %u, which is not in the job",
                        (unsigned int)procs[i].rank);
            return PMIX_ERR_BAD_PARAM;
        }
        if (rc < 0)
            return PMIX_ERR_NOMEM;
    }
    rank = idset_first (ranks);
    while (rank != IDSET_INVALID_ID) {
        int nodeid;

        if ((nodeid = taskmap_nodeid (gr->taskmap, rank)) < 0
            || idset_set (shells, nodeid) < 0)
            return PMIX_ERROR;
        rank = idset_next (ranks, rank);
    }
    if (!idset_test (shells, gr->shell_rank)) {
        shell_warn ("group without local members reached the host");
        return PMIX_ERR_BAD_PARAM;
    }
    return PMIX_SUCCESS;
}

/* Return the next sequence number for exchanges on the named group.
 * After a destruct, start again from 0.
 * Return -1 on failure.
 */
static int seq_next (struct group *gr,
                     const char *name,
                     pmix_group_operation_t op)
{
    struct group_seq **pp;
    struct group_seq *gs;
    int seq;

    for (pp = &gr->seqs; *pp != NULL; pp = &(*pp)->next) {
        if (!strcmp ((*pp)->name, name))
            break;
    }
    if (!(gs = *pp)) {
        if (op == PMIX_GROUP_DESTRUCT)
            return 0;
        if (!(gs = calloc (1, sizeof (*gs))) || !(gs->name = strdup (name))) {
            free (gs);
            return -1;
        }
        *pp = gs;
    }
    seq = gs->seq++;
    if (op == PMIX_GROUP_DESTRUCT) {
        *pp = gs->next;
        free (gs->name);
        free (gs);
    }
    return seq;
}

/* Name the sequence of exchanges for a group.  Return NULL on failure.
 */
static char *seq_name (const char *grpid, const struct idset *ranks)
{
    char *set;
    char *name;

    if (!(set = idset_encode (ranks, IDSET_FLAG_RANGE)))
        return NULL;
    if (asprintf (&name, "%s:%s", grpid, set) < 0)
        name = NULL;
    free (set);
    return name;
}

/* Create the exchange tag for a call.  Return NULL on failure.
 */
static char *tag_create (struct group *gr, struct group_call *call)
{
    char *set;
    char *tag_set = NULL;
    char *name = NULL;
    char *tag = NULL;
    int seq;

    if (!(set = idset_encode (call->ranks, IDSET_FLAG_RANGE))
        || !(tag_set = jobdict_tag_set (set))
        || !(name = seq_name (call->grpid, call->ranks)))
        goto done;
    if ((seq = seq_next (gr, name, call->op)) < 0)
        goto done;
    if (asprintf (&tag,
                  "%s:%s:%s:%d",
                  op_name (call->op),
                  call->grpid,
                  tag_set,
                  seq) < 0)
        tag = NULL;
done:
    free (name);
    free (tag_set);
    free (set);
    return tag;
}

/* A destruct with only local members was already answered.  Reset the
 * sequence number of the group.
 */
static void local_destruct_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct group *gr = arg;
    const char *grpid;
    json_t *xprocs;
    pmix_proc_t *procs = NULL;
    size_t nprocs = 0;
    struct idset *ranks = NULL;
    struct idset *shells = NULL;
    char *name = NULL;

    if (flux_msg_unpack (msg,
                         "{s:s s:o}",
                         "grpid", &grpid,
                         "procs", &xprocs) < 0
        || codec_proc_array_decode (xprocs, &procs, &nprocs) < 0
        || find_members (gr, procs, nprocs, &ranks, &shells) != PMIX_SUCCESS
        || !(name = seq_name (grpid, ranks))
        || seq_next (gr, name, PMIX_GROUP_DESTRUCT) < 0)
        shell_warn ("error handling group_local_destruct message");
    else
        shell_trace ("completed pmix group local destruct:%s", name);
    free (name);
    idset_destroy (ranks);
    idset_destroy (shells);
    free (procs);
}

static void group_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct group *gr = arg;
    int op;
    const char *grpid;
    int assign;
    int local;
    const char *unsupported;
    json_t *xprocs;
    json_t *xdata;
    json_t *xcbfunc;
    json_t *xcbdata;
    struct group_call *call;
    pmix_proc_t *procs = NULL;
    size_t nprocs = 0;
    struct idset *shells = NULL;
    char *participants = NULL;
    pmix_status_t status = PMIX_ERROR;

    /* The members wait for this answer, and only cbfunc gives it to
     * them.  Decode the callback before anything else that can fail.
     */
    if (!(call = calloc (1, sizeof (*call)))
        || flux_msg_unpack (msg,
                            "{s:i s:s s:b s:b s:s s:o s:o s:o s:o}",
                            "op", &op,
                            "grpid", &grpid,
                            "assign", &assign,
                            "local", &local,
                            "unsupported", &unsupported,
                            "procs", &xprocs,
                            "data", &xdata, // not further decoded here
                            "cbfunc", &xcbfunc,
                            "cbdata", &xcbdata) < 0
        || codec_pointer_decode (xcbfunc, (void **)&call->cbfunc) < 0
        || codec_pointer_decode (xcbdata, &call->cbdata) < 0
        || call->cbfunc == NULL) {
        shell_warn ("error unpacking interthread group_upcall message");
        group_call_destroy (call);
        return;
    }
    call->op = op;
    if (!(call->grpid = strdup (grpid))
        || codec_proc_array_decode (xprocs, &procs, &nprocs) < 0) {
        shell_warn ("error decoding interthread group_upcall message");
        goto error;
    }
    if (strlen (unsupported) > 0) {
        shell_warn ("group %s %s: %s is not supported",
                    op_name (op),
                    grpid,
                    unsupported);
        status = PMIX_ERR_NOT_SUPPORTED;
        goto error;
    }
    if (op == PMIX_GROUP_CONSTRUCT && assign && !gr->assign_ok) {
        shell_warn ("group construct %s: a context ID needs pmix.legacy=off"
                    " with this openpmix server, and a client >= 7.0",
                    grpid);
        status = PMIX_ERR_NOT_SUPPORTED;
        goto error;
    }
    status = find_members (gr, procs, nprocs, &call->ranks, &shells);
    if (status != PMIX_SUCCESS)
        goto error;
    status = PMIX_ERROR;
    /* PMIX_GROUP_LOCAL_ONLY: all members are on this shell.
     */
    if (local
        && (idset_range_clear (shells, 0, gr->shell_size - 1) < 0
            || idset_set (shells, gr->shell_rank) < 0))
        goto error;
    if (!(participants = idset_encode (shells, IDSET_FLAG_RANGE))
        || !(call->tag = tag_create (gr, call))) {
        shell_warn ("error creating group exchange tag");
        goto error;
    }
    shell_trace ("starting pmix group %s: size %zi",
                 call->tag,
                 codec_data_length (json_object_get (xdata, "infos")));
    if (jobdict_call (gr->shell,
                      "jobdict.put",
                      NULL,
                      "{s:s s:s s:{s:b s:I s:O}}",
                      "name", GROUP_JOBDICT,
                      "key", gr->key,
                      "value",
                        "assign", assign,
                        "ctxid", (json_int_t)gr->ctxid,
                        "data", xdata) < 0)
        goto error;
    if (op == PMIX_GROUP_CONSTRUCT)
        gr->ctxid += gr->shell_size;
    /* The exchange can complete before jobdict.exchange returns.
     * The call must be in the list before the exit callback runs.
     */
    calls_push (gr, call);
    if (jobdict_call (gr->shell,
                      "jobdict.exchange",
                      NULL,
                      "{s:s s:s s:s s:s}",
                      "name", GROUP_JOBDICT,
                      "tag", call->tag,
                      "participants", participants,
                      "exit_topic", GROUP_EXIT_TOPIC) < 0) {
        (void)calls_pop (gr, call->tag);
        goto error;
    }
    goto done;
error:
    group_answer (call, status);
done:
    free (participants);
    idset_destroy (shells);
    free (procs);
}

pmix_status_t group_server_cb (pmix_group_operation_t op,
                               char *grpid,
                               const pmix_proc_t procs[],
                               size_t nprocs,
                               const pmix_info_t directives[],
                               size_t ndirs,
                               pmix_info_cbfunc_t cbfunc,
                               void *cbdata)
{
    struct group *gr = global_group_ctx;
    json_t *xprocs = NULL;
    json_t *xdata = NULL;
    json_t *xcbfunc = NULL;
    json_t *xcbdata = NULL;
    bool assign = false;
    bool local = false;
    const char *unsupported = ""; // what is not supported, if anything
    pmix_status_t rc = PMIX_SUCCESS;

    if (op != PMIX_GROUP_CONSTRUCT && op != PMIX_GROUP_DESTRUCT)
        return PMIX_ERR_NOT_SUPPORTED;
    if (!grpid)
        return PMIX_ERR_BAD_PARAM;

    for (size_t i = 0; i < ndirs; i++) {
        const pmix_info_t *info = &directives[i];

        if (!strcmp (info->key, PMIX_GROUP_ASSIGN_CONTEXT_ID))
            assign = PMIX_INFO_TRUE (info);
        else if (!strcmp (info->key, PMIX_GROUP_LOCAL_ONLY))
            local = PMIX_INFO_TRUE (info);
        else if (!strcmp (info->key, PMIX_GROUP_ADD_MEMBERS)
#ifdef PMIX_GROUP_BOOTSTRAP
                 || !strcmp (info->key, PMIX_GROUP_BOOTSTRAP)
#endif
                 )
            unsupported = info->key;
#if PMIX_VERSION_MAJOR == 6
        else if (is_old_group_info (info))
            unsupported = "a client openpmix before 6.0";
#endif
        else if (PMIX_INFO_IS_REQUIRED (info)
                 && !is_group_data (info)
                 && strcmp (info->key, PMIX_GROUP_INFO) != 0
                 && strcmp (info->key, PMIX_EMBED_BARRIER) != 0)
            unsupported = info->key;
    }
    if (op == PMIX_GROUP_DESTRUCT && local) {
        if (!(xprocs = codec_proc_array_encode (procs, nprocs))
            || interthread_send_pack (gr->it,
                                      "group_local_destruct",
                                      "{s:s s:O}",
                                      "grpid", grpid,
                                      "procs", xprocs) < 0)
            fprintf (stderr, "error sending group_local_destruct message\n");
        json_decref (xprocs);
        return PMIX_OPERATION_SUCCEEDED;
    }
    /* N.B. If there is an unsupported attribute, the shell thread answers
     * through cbfunc.  An openpmix 4.x server does not answer the client
     * if this function returns an error.
     */
    if (!(xprocs = codec_proc_array_encode (procs, nprocs))
        || !(xdata = group_data_encode (directives, ndirs))
        || !(xcbfunc = codec_pointer_encode (cbfunc))
        || !(xcbdata = codec_pointer_encode (cbdata))
        || interthread_send_pack (gr->it,
                                  "group_upcall",
                                  "{s:i s:s s:b s:b s:s s:O s:O s:O s:O}",
                                  "op", op,
                                  "grpid", grpid,
                                  "assign", assign,
                                  "local", local,
                                  "unsupported", unsupported,
                                  "procs", xprocs,
                                  "data", xdata,
                                  "cbfunc", xcbfunc,
                                  "cbdata", xcbdata) < 0) {
        fprintf (stderr, "error sending group_upcall interthread message\n");
        rc = PMIX_ERROR;
    }
    json_decref (xprocs);
    json_decref (xdata);
    json_decref (xcbfunc);
    json_decref (xcbdata);
    return rc;
}

void group_destroy (struct group *gr)
{
    if (gr) {
        int saved_errno = errno;
        while (gr->calls) {
            struct group_call *call = gr->calls;
            gr->calls = call->next;
            group_call_destroy (call);
        }
        while (gr->seqs) {
            struct group_seq *gs = gr->seqs;
            gr->seqs = gs->next;
            free (gs->name);
            free (gs);
        }
        free (gr);
        errno = saved_errno;
        global_group_ctx = NULL;
    }
}

struct group *group_create (flux_plugin_t *p,
                            struct interthread *it,
                            int k,
                            bool assign_ok)
{
    flux_shell_t *shell = flux_plugin_get_shell (p);
    struct group *gr;
    flux_jobid_t id;

    if (!(gr = calloc (1, sizeof (*gr))))
        return NULL;
    gr->shell = shell;
    gr->it = it;
    if (flux_shell_info_unpack (shell,
                                "{s:I s:i s:i s:i}",
                                "jobid", &id,
                                "rank", &gr->shell_rank,
                                "size", &gr->shell_size,
                                "ntasks", &gr->total_nprocs) < 0)
        goto error;
    gr->assign_ok = assign_ok;
    gr->ctxid = gr->shell_rank + 1;
    /* The namespace is the jobid in F58, as in main.c.
     */
    if (flux_job_id_encode (id, "f58", gr->nspace, sizeof (gr->nspace)) < 0)
        goto error;
    if (!(gr->taskmap = flux_shell_get_taskmap (shell)))
        goto error;
    snprintf (gr->key, sizeof (gr->key), "%d", gr->shell_rank);
    if (interthread_register (it, "group_upcall", group_shell_cb, gr) < 0
        || interthread_register (it,
                                 "group_local_destruct",
                                 local_destruct_shell_cb,
                                 gr) < 0)
        goto error;
    if (flux_plugin_add_handler (p,
                                 GROUP_EXIT_TOPIC,
                                 exchange_exit_cb,
                                 gr) < 0)
        goto error;
    if (jobdict_create (shell, GROUP_JOBDICT, k) < 0)
        goto error;
    global_group_ctx = gr;
    return gr;
error:
    group_destroy (gr);
    return NULL;
}

#endif // HAVE_PMIX_SERVER_GROUP

// vi:ts=4 sw=4 expandtab
