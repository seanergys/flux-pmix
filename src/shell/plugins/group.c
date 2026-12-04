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
 * PMIx_Group_construct() and PMIx_Group_destruct() are collective over
 * the members of a group.  openpmix gives the operation to the host
 * when all local members have entered it.  Open MPI 5.0 and later
 * build communicators from groups this way, for example in
 * MPI_Comm_create_from_group().
 *
 * The data that the host exchanges depends on the openpmix server:
 *
 *   4.2.4+, 5.x  The server packs the endpoint data of the local members
 *                into one blob, PMIX_GROUP_ENDPT_DATA.  The host must
 *                return the blobs of all participating servers,
 *                concatenated in any order, like a fence.
 *   6.x, 7.x     The server gives one PMIX_GROUP_INFO array and one
 *                PMIX_PROC_INFO_ARRAY for each local member that has them.
 *                The host must return the PMIX_GROUP_INFO arrays of all
 *                members.  The PMIX_PROC_INFO_ARRAY arrays have the keys
 *                that the members put.  They are not part of the answer.
 *                The host registers them with the server instead, as
 *                PMIX_GROUP_ENDPT_DATA.  The arrays can have values of any
 *                type, so the shells exchange them as a blob made with
 *                PMIx_Data_pack().
 *
 * A group operation is an exchange on a jobdict, as in fence.c.  The
 * shell puts its blob under a key named for its rank.  Then it enters
 * an exchange among the shells that host the members.  The tag is the
 * operation, the group ID, the ranks of the members, and a sequence number
 * for these.  The ranks are necessary because an ID can be used again with
 * other members.  A shell that hosts only some of them would count
 * differently than the others.  Thus, the tags agree on all shells.
 *
 * Context ID
 * ----------
 * A construct may ask for a context ID, a number that is unique to the
 * group.  The lowest participating shell is the leader.  It takes the
 * next value of its own counter and adds it to its blob.  All shells
 * read the value of the leader from the exchange.  The ID is:
 *
 *   (leader + 1) << 32 | counter
 *
 * Two groups with different leaders differ in the high bits.  Two
 * groups with the same leader got different counter values.  Thus,
 * the ID is unique within the job.  The ID is never 0.  Open MPI uses 0
 * for MPI_COMM_WORLD.
 *
 * openpmix 6.0 changed the reply to a construct, but the server sends the
 * new form to all clients.  A client before 6.0 reads the context ID as 1
 * for each group.  With Open MPI, two communicators then have the same ID,
 * and messages can go to the wrong communicator.  The server does not tell
 * the host the version of a client.  Thus:
 *
 *   6.x  The group info of a client before 6.0 does not start with the name
 *        of the client.  Refuse it.  The server cannot handle this group
 *        info, and does not answer the client.
 *   7.x  The server adds the name.  Assign a context ID only if
 *        pmix.legacy=off, because then the server accepts no client before
 *        7.0.
 *
 * Limitations
 * -----------
 * - All members must be in this job.  Groups that span jobs are not
 *   supported.
 * - Invite, join, and leave are not supported.  openpmix implements
 *   them without the group callback in these versions.
 * - PMIX_TIMEOUT is not supported.
 * - openpmix finds the operations in progress on a node by the group ID
 *   only.  Thus, two groups with the same ID and different members must not
 *   have members on the same node at the same time.
 * - All members must enter the construct with the complete list of
 *   members.  PMIX_GROUP_ADD_MEMBERS and PMIX_GROUP_BOOTSTRAP are refused.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <string.h>
#include <stdint.h>
#include <jansson.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <flux/idset.h>
#include <flux/taskmap.h>
#include <pmix.h>
#include <pmix_server.h>

#include "codec.h"
#include "infovec.h"
#include "interthread.h"
#include "jobdict.h"

#include "group.h"

#ifdef HAVE_PMIX_GROUP

#define GROUP_JOBDICT "pmix-group"
#define GROUP_EXIT_TOPIC "pmix.group-exit"

struct group_call {
    pmix_group_operation_t op;
    char *id;
    pmix_proc_t *procs;
    size_t nprocs;
    char *ranks;                // encoded idset of the members
    bool assign_ctxid;
    bool local_only;
    pmix_info_cbfunc_t cbfunc;
    void *cbdata;
    char *tag;
    int leader;
    struct infovec *results;
#if PMIX_VERSION_MAJOR >= 6
    pmix_info_t *info;          // results, then data to register
    size_t ninfo;
    size_t nresults;            // number of results in info
#endif
    struct group_call *next;    // next operation in progress
};

struct group {
    flux_shell_t *shell;
    struct interthread *it;
    const struct taskmap *taskmap;
    int shell_rank;
    char nspace[PMIX_MAX_NSLEN + 1]; // this job's namespace
    char key[32];               // this shell's jobdict key
    bool assign_ok;             // false if a client could misread the ID
    uint32_t ctxid_counter;     // next counter value if this shell leads
    struct jobdict_tags *tags;
    struct group_call *calls;   // operations in progress, found by tag
};

/* Server callbacks have no argument for an opaque pointer.
 * They find the context here.
 */
static struct group *global_group_ctx;

static const char *op_name (pmix_group_operation_t op)
{
    switch (op) {
        case PMIX_GROUP_CONSTRUCT:
            return "construct";
        case PMIX_GROUP_DESTRUCT:
            return "destruct";
        default:
            return "unknown";
    }
}

/* openpmix calls this when it has packed the reply.
 */
static void group_call_destroy (void *arg)
{
    struct group_call *gcall = arg;
    if (gcall) {
        int saved_errno = errno;
        free (gcall->id);
        free (gcall->procs);
        free (gcall->ranks);
        free (gcall->tag);
        infovec_destroy (gcall->results);
#if PMIX_VERSION_MAJOR >= 6
        if (gcall->info)
            PMIX_INFO_FREE (gcall->info, gcall->ninfo);
#endif
        free (gcall);
        errno = saved_errno;
    }
}

static struct group_call *group_call_create (void)
{
    struct group_call *gcall;

    if (!(gcall = calloc (1, sizeof (*gcall)))
        || !(gcall->results = infovec_create ())) {
        group_call_destroy (gcall);
        return NULL;
    }
    gcall->leader = -1;
    return gcall;
}

static void calls_push (struct group *grp, struct group_call *gcall)
{
    gcall->next = grp->calls;
    grp->calls = gcall;
}

static struct group_call *calls_pop (struct group *grp, const char *tag)
{
    struct group_call **pp;

    for (pp = &grp->calls; *pp != NULL; pp = &(*pp)->next) {
        if (!strcmp ((*pp)->tag, tag)) {
            struct group_call *gcall = *pp;
            *pp = gcall->next;
            gcall->next = NULL;
            return gcall;
        }
    }
    return NULL;
}

/* Give the result to openpmix.  openpmix owns gcall after this.
 */
static void group_call_finish (struct group_call *gcall, int status)
{
    if (status != PMIX_SUCCESS) {
        gcall->cbfunc (status, NULL, 0, gcall->cbdata, NULL, NULL);
        group_call_destroy (gcall);
        return;
    }
#if PMIX_VERSION_MAJOR >= 6
    if (gcall->info) {
        gcall->cbfunc (status,
                       gcall->info,
                       gcall->nresults,
                       gcall->cbdata,
                       group_call_destroy,
                       gcall);
        return;
    }
#endif
    gcall->cbfunc (status,
                   infovec_info (gcall->results),
                   infovec_count (gcall->results),
                   gcall->cbdata,
                   group_call_destroy,
                   gcall);
}

#if PMIX_VERSION_MAJOR >= 6
static bool is_member_data (const pmix_info_t *info)
{
    return (PMIX_CHECK_KEY (info, PMIX_GROUP_INFO)
            || PMIX_CHECK_KEY (info, PMIX_PROC_INFO_ARRAY))
        && info->value.type == PMIX_DATA_ARRAY;
}

/* Pack the data of the local members.  Return the number of infos, or -1 on
 * failure.  The caller must destruct buf.
 * N.B. With a NULL target, PMIx_Data_pack() and PMIx_Data_unpack() do not
 * wait for the server thread.  They can be called from any thread.
 */
static int member_data_pack (pmix_data_buffer_t *buf,
                             const pmix_info_t *directives,
                             size_t ndirs)
{
    int count = 0;

    for (size_t i = 0; i < ndirs; i++) {
        if (!is_member_data (&directives[i]))
            continue;
        if (PMIx_Data_pack (NULL,
                            buf,
                            (void *)&directives[i],
                            1,
                            PMIX_INFO) != PMIX_SUCCESS)
            return -1;
        count++;
    }
    return count;
}

/* Unpack the data of the members on one shell.  Each call to
 * PMIx_Data_pack() wrote a header, so unpack the infos one at a time.
 */
static int member_data_unpack (json_t *xdata, pmix_info_t *info, size_t count)
{
    pmix_data_buffer_t buf;
    void *data;
    size_t size;
    pmix_status_t rc = PMIX_SUCCESS;

    if (count == 0)
        return 0;
    if (codec_data_decode (xdata, &data, &size) < 0)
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

/* Add the data of all members to the results.
 */
static int member_data_results (struct group_call *gcall, json_t *result)
{
    const pmix_info_t *results = infovec_info (gcall->results);
    size_t nresults = infovec_count (gcall->results);
    pmix_info_t *data = NULL;
    size_t ndata = 0;
    size_t offset = 0;
    size_t n = 0;
    const char *key;
    json_t *value;
    int count;
    int rc = -1;

    json_object_foreach (result, key, value) {
        if (json_unpack (value, "{s:i}", "count", &count) < 0 || count < 0)
            return -1;
        ndata += count;
    }
    if (ndata > 0) {
        PMIX_INFO_CREATE (data, ndata);
        if (!data)
            return -1;
    }
    json_object_foreach (result, key, value) {
        json_t *xdata;

        if (json_unpack (value, "{s:i s:o}", "count", &count, "data", &xdata) < 0
            || member_data_unpack (xdata, data + offset, count) < 0)
            goto done;
        offset += count;
    }
    PMIX_INFO_CREATE (gcall->info, nresults + ndata);
    if (!gcall->info)
        goto done;
    gcall->ninfo = nresults + ndata;
    for (size_t i = 0; i < nresults; i++)
        PMIX_INFO_XFER (&gcall->info[n++], &results[i]);
    for (size_t i = 0; i < ndata; i++) {
        if (PMIX_CHECK_KEY (&data[i], PMIX_GROUP_INFO))
            PMIX_INFO_XFER (&gcall->info[n++], &data[i]);
    }
    gcall->nresults = n;
    for (size_t i = 0; i < ndata; i++) {
        if (PMIX_CHECK_KEY (&data[i], PMIX_PROC_INFO_ARRAY)) {
            PMIX_INFO_XFER (&gcall->info[n], &data[i]);
            PMIX_LOAD_KEY (gcall->info[n].key, PMIX_GROUP_ENDPT_DATA);
            n++;
        }
    }
    rc = 0;
done:
    if (data)
        PMIX_INFO_FREE (data, ndata);
    return rc;
}

/* The data is registered.  This runs in the server thread.
 */
static void register_cb (pmix_status_t status, void *cbdata)
{
    group_call_finish (cbdata, status);
}

/* Register the keys that the members put, and then give the result to
 * openpmix.
 */
static void member_data_register (struct group_call *gcall)
{
    pmix_status_t rc = PMIX_OPERATION_SUCCEEDED;

    if (gcall->ninfo > gcall->nresults)
        rc = PMIx_server_register_resources (gcall->info + gcall->nresults,
                                             gcall->ninfo - gcall->nresults,
                                             register_cb,
                                             gcall);
    if (rc == PMIX_SUCCESS)
        return; // register_cb gives the result
    if (rc != PMIX_OPERATION_SUCCEEDED)
        shell_warn ("group %s: PMIx_server_register_resources: %s",
                    gcall->id,
                    PMIx_Error_string (rc));
    group_call_finish (gcall,
                       rc == PMIX_OPERATION_SUCCEEDED ? PMIX_SUCCESS : rc);
}
#endif // PMIX_VERSION_MAJOR >= 6

#if PMIX_VERSION_MAJOR == 6
/* Return true if group info is from a client before 6.0.
 */
static bool is_old_group_info (const pmix_info_t *info)
{
    const pmix_data_array_t *a = info->value.data.darray;

    if (!PMIX_CHECK_KEY (info, PMIX_GROUP_INFO))
        return false;
    return info->value.type != PMIX_DATA_ARRAY
        || !a
        || a->type != PMIX_INFO
        || a->size == 0
        || !PMIX_CHECK_KEY ((pmix_info_t *)a->array, PMIX_PROCID);
}
#endif

/* Set the results of a construct.  The server gives the membership to
 * each member.  Each member sends it back on destruct, and a 4.x or 5.x
 * server refuses a destruct without members.  Thus, the membership is
 * set even if the members did not ask for it.
 */
static int construct_results (struct group *grp,
                              struct group_call *gcall,
                              uint32_t counter,
                              void *data,
                              size_t ndata)
{
    if (infovec_set_proc_array (gcall->results,
                                PMIX_GROUP_MEMBERSHIP,
                                gcall->procs,
                                gcall->nprocs) < 0)
        goto error;
    if (gcall->assign_ctxid) {
        size_t ctxid = ((size_t)(gcall->leader + 1) << 32) | counter;
        if (infovec_set_size (gcall->results,
                              PMIX_GROUP_CONTEXT_ID,
                              ctxid) < 0)
            goto error;
        shell_trace ("group %s context ID %#zx", gcall->id, ctxid);
    }
    /* A 4.x or 5.x server logs an error if the data is empty.
     */
    if (ndata > 0) {
        if (infovec_set_byte_object_new (gcall->results,
                                         PMIX_GROUP_ENDPT_DATA,
                                         data,
                                         ndata) < 0)
            goto error;
    }
    else
        free (data);
    return 0;
error:
    free (data);
    return -1;
}

/* Concatenate the blobs in result into one buffer, and get the counter
 * of the leader.  The caller must free the buffer.
 */
static int result_parse (struct group_call *gcall,
                         json_t *result,
                         void **datap,
                         size_t *ndatap,
                         uint32_t *counterp)
{
    char leader_key[32];
    const char *key;
    json_t *value;
    json_t *xdata;
    json_int_t counter = -1;
    size_t bufsize = 0;
    size_t size = 0;
    uint8_t *data;

    snprintf (leader_key, sizeof (leader_key), "%d", gcall->leader);
    json_object_foreach (result, key, value) {
        ssize_t chunksize;
        if (json_unpack (value, "{s:o}", "data", &xdata) < 0
            || (chunksize = codec_data_decode_bufsize (xdata)) < 0)
            return -1;
        bufsize += chunksize;
        if (!strcmp (key, leader_key)
            && json_unpack (value, "{s:I}", "counter", &counter) < 0)
            return -1;
    }
    if (counter < 0 || counter > UINT32_MAX)
        return -1;
    if (!(data = malloc (bufsize > 0 ? bufsize : 1)))
        return -1;
    json_object_foreach (result, key, value) {
        ssize_t chunksize;
        xdata = json_object_get (value, "data");
        if ((chunksize = codec_data_decode_tobuf (xdata,
                                                  data + size,
                                                  bufsize - size)) < 0) {
            free (data);
            return -1;
        }
        size += chunksize;
    }
    *datap = data;
    *ndatap = size;
    *counterp = counter;
    return 0;
}

/* The jobdict exchange is complete on this shell.  It may have failed.
 */
static int exchange_exit_cb (flux_plugin_t *p,
                             const char *topic,
                             flux_plugin_arg_t *args,
                             void *arg)
{
    struct group *grp = arg;
    const char *tag;
    const char *errmsg = NULL;
    json_t *result = NULL;
    struct group_call *gcall;
    void *data = NULL;
    size_t ndata = 0;
    uint32_t counter = 0;
    int status = PMIX_ERROR;

    if (flux_plugin_arg_unpack (args,
                                FLUX_PLUGIN_ARG_IN,
                                "{s:s s?s s?o}",
                                "tag", &tag,
                                "errmsg", &errmsg,
                                "result", &result) < 0) {
        shell_warn ("error unpacking %s args", topic);
        return -1;
    }
    if (!(gcall = calls_pop (grp, tag))) {
        shell_warn ("%s: no group operation in progress for %s", topic, tag);
        return -1;
    }
    if (errmsg) {
        shell_warn ("pmix group exchange %s failed: %s", gcall->tag, errmsg);
        goto done;
    }
    if (gcall->op == PMIX_GROUP_CONSTRUCT) {
        if (!result
            || result_parse (gcall, result, &data, &ndata, &counter) < 0) {
            shell_warn ("error accessing pmix group exchanged data");
            goto done;
        }
#if PMIX_VERSION_MAJOR >= 6
        /* The data is not an endpoint blob.  See below.
         */
        free (data);
        data = NULL;
        ndata = 0;
#endif
        if (construct_results (grp, gcall, counter, data, ndata) < 0) {
            shell_warn ("error setting pmix group results");
            status = PMIX_ERR_NOMEM;
            goto done;
        }
#if PMIX_VERSION_MAJOR >= 6
        if (member_data_results (gcall, result) < 0) {
            shell_warn ("error setting pmix group member data");
            goto done;
        }
#endif
    }
    status = PMIX_SUCCESS;
done:
    shell_trace ("completed pmix group exchange %s: size %zu %s",
                 gcall->tag,
                 ndata,
                 PMIx_Error_string (status));
#if PMIX_VERSION_MAJOR >= 6
    if (status == PMIX_SUCCESS && gcall->op == PMIX_GROUP_CONSTRUCT) {
        member_data_register (gcall);
        return 0;
    }
#endif
    group_call_finish (gcall, status);
    return 0;
}

/* Find the shells that host the members.  Return them as a new idset.
 * Set *statusp to PMIX_SUCCESS or an error.
 */
static struct idset *participants_create (struct group *grp,
                                          struct group_call *gcall,
                                          int *statusp)
{
    struct idset *ids;

    *statusp = PMIX_ERR_NOMEM;
    if (!(ids = idset_create (0, IDSET_FLAG_AUTOGROW)))
        return NULL;
    for (size_t i = 0; i < gcall->nprocs; i++) {
        int nodeid;

        if ((nodeid = taskmap_nodeid (grp->taskmap, gcall->procs[i].rank)) < 0
            || idset_set (ids, nodeid) < 0)
            goto error;
    }
    if (!idset_test (ids, grp->shell_rank)) {
        shell_warn ("group %s has no members on this shell", gcall->id);
        *statusp = PMIX_ERR_BAD_PARAM;
        goto error;
    }
    *statusp = PMIX_SUCCESS;
    return ids;
error:
    idset_destroy (ids);
    return NULL;
}

/* Create the exchange tag.  Operations on one group ID with the same
 * members occur in the same order on all shells.
 */
static char *tag_create (struct group *grp, struct group_call *gcall)
{
    char *name;
    char *tag;

    if (asprintf (&name, "%s:%s", op_name (gcall->op), gcall->id) < 0)
        return NULL;
    tag = jobdict_tags_next_named (grp->tags, name, gcall->ranks);
    free (name);
    return tag;
}

/* Replace the wildcard rank in the list of members with all ranks of the
 * job, and encode the set of ranks for the tag.  The order of the members
 * does not change.  Return PMIX_SUCCESS or an error.
 */
static int members_expand (struct group *grp, struct group_call *gcall)
{
    int ntasks = taskmap_total_ntasks (grp->taskmap);
    struct idset *ids;
    pmix_proc_t *procs = NULL;
    size_t nprocs = 0;
    int status = PMIX_ERR_NOMEM;

    if (gcall->nprocs == 0)
        return PMIX_ERR_BAD_PARAM;
    if (!(ids = idset_create (0, IDSET_FLAG_AUTOGROW))
        || !(procs = calloc (ntasks, sizeof (*procs))))
        goto done;
    for (size_t i = 0; i < gcall->nprocs; i++) {
        const pmix_proc_t *proc = &gcall->procs[i];
        bool wildcard = proc->rank == PMIX_RANK_WILDCARD;
        pmix_rank_t first = wildcard ? 0 : proc->rank;
        pmix_rank_t last = wildcard ? ntasks - 1 : proc->rank;

        if (strcmp (proc->nspace, grp->nspace) != 0) {
            shell_warn ("group %s: a member in another namespace"
                        " is not supported",
                        gcall->id);
            status = PMIX_ERR_NOT_SUPPORTED;
            goto done;
        }
        if (last >= ntasks) {
            shell_warn ("group %s names rank %u, which is not in the job",
                        gcall->id,
                        (unsigned int)proc->rank);
            status = PMIX_ERR_BAD_PARAM;
            goto done;
        }
        for (pmix_rank_t rank = first; rank <= last; rank++) {
            if (idset_test (ids, rank))
                continue;
            if (idset_set (ids, rank) < 0)
                goto done;
            procs[nprocs] = *proc;
            procs[nprocs++].rank = rank;
        }
    }
    if (!(gcall->ranks = idset_encode (ids, IDSET_FLAG_RANGE)))
        goto done;
    free (gcall->procs);
    gcall->procs = procs;
    gcall->nprocs = nprocs;
    procs = NULL;
    status = PMIX_SUCCESS;
done:
    free (procs);
    idset_destroy (ids);
    return status;
}

static void group_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct group *grp = arg;
    int op;
    int assign_ctxid;
    int local_only;
    int count;
    const char *id;
    const char *unsupported;
    json_t *xprocs;
    json_t *xdata;
    json_t *xcbfunc;
    json_t *xcbdata;
    json_t *value = NULL;
    struct group_call *gcall;
    struct idset *participants = NULL;
    char *participants_str = NULL;
    int rc;

    /* The members are waiting on this answer.  Decode the callback
     * before anything that can fail, so that a bad message does not
     * leave the operation outstanding.
     */
    if (!(gcall = group_call_create ())
        || flux_msg_unpack (msg,
                            "{s:i s:s s:s s:o s:b s:b s:i s:o s:o s:o}",
                            "op", &op,
                            "id", &id,
                            "unsupported", &unsupported,
                            "procs", &xprocs,
                            "assign_ctxid", &assign_ctxid,
                            "local_only", &local_only,
                            "count", &count,
                            "data", &xdata,
                            "cbfunc", &xcbfunc,
                            "cbdata", &xcbdata) < 0
        || codec_pointer_decode (xcbfunc, (void **)&gcall->cbfunc) < 0
        || codec_pointer_decode (xcbdata, &gcall->cbdata) < 0
        || gcall->cbfunc == NULL) {
        shell_warn ("error unpacking interthread group_upcall message");
        group_call_destroy (gcall);
        return;
    }
    gcall->op = op;
    gcall->assign_ctxid = assign_ctxid ? true : false;
    gcall->local_only = local_only ? true : false;
    if (!(gcall->id = strdup (id))
        || codec_proc_array_decode (xprocs,
                                    &gcall->procs,
                                    &gcall->nprocs) < 0) {
        shell_warn ("error decoding interthread group_upcall message");
        rc = PMIX_ERR_NOMEM;
        goto error;
    }
    if (op != PMIX_GROUP_CONSTRUCT && op != PMIX_GROUP_DESTRUCT) {
        shell_warn ("group %s: unknown operation %d", gcall->id, op);
        rc = PMIX_ERR_NOT_SUPPORTED;
        goto error;
    }
    if (strlen (unsupported) > 0) {
        shell_warn ("group %s: %s is not supported", gcall->id, unsupported);
        rc = PMIX_ERR_NOT_SUPPORTED;
        goto error;
    }
    if (gcall->assign_ctxid && !grp->assign_ok) {
        shell_warn ("group %s: a context ID needs pmix.legacy=off"
                    " with this openpmix server, and a client >= 7.0",
                    gcall->id);
        rc = PMIX_ERR_NOT_SUPPORTED;
        goto error;
    }
    if ((rc = members_expand (grp, gcall)) != PMIX_SUCCESS)
        goto error;
    /* openpmix has completed an operation over local members by itself.
     * It tells the host so that the host can track the group.
     */
    if (gcall->local_only) {
        shell_trace ("pmix group %s %s is local",
                     op_name (gcall->op),
                     gcall->id);
        if (gcall->op == PMIX_GROUP_CONSTRUCT
            && infovec_set_proc_array (gcall->results,
                                       PMIX_GROUP_MEMBERSHIP,
                                       gcall->procs,
                                       gcall->nprocs) < 0) {
            rc = PMIX_ERR_NOMEM;
            goto error;
        }
        group_call_finish (gcall, PMIX_SUCCESS);
        return;
    }
    if (!(participants = participants_create (grp, gcall, &rc)))
        goto error;
    if (!(participants_str = idset_encode (participants, IDSET_FLAG_RANGE))) {
        shell_warn ("error encoding group participants");
        rc = PMIX_ERR_NOMEM;
        goto error;
    }
    if (!(gcall->tag = tag_create (grp, gcall))) {
        shell_warn ("error creating group exchange tag");
        rc = PMIX_ERR_NOMEM;
        goto error;
    }
    gcall->leader = idset_first (participants);
    if (gcall->op == PMIX_GROUP_DESTRUCT)
        value = json_pack ("{s:s s:i}", "data", "", "count", 0);
    else if (gcall->leader == grp->shell_rank)
        value = json_pack ("{s:O s:i s:I}",
                           "data", xdata,
                           "count", count,
                           "counter", (json_int_t)grp->ctxid_counter++);
    else
        value = json_pack ("{s:O s:i}", "data", xdata, "count", count);
    if (!value) {
        rc = PMIX_ERR_NOMEM;
        goto error;
    }
    shell_trace ("starting pmix group exchange %s: size %zi",
                 gcall->tag,
                 codec_data_length (xdata));
    if (jobdict_call (grp->shell,
                      "jobdict.put",
                      NULL,
                      "{s:s s:s s:O}",
                      "name", GROUP_JOBDICT,
                      "key", grp->key,
                      "value", value) < 0) {
        rc = PMIX_ERROR;
        goto error;
    }
    /* The exchange can complete before jobdict.exchange returns.
     * The operation must be in the list before the exit callback runs.
     */
    calls_push (grp, gcall);
    if (jobdict_call (grp->shell,
                      "jobdict.exchange",
                      NULL,
                      "{s:s s:s s:s s:s}",
                      "name", GROUP_JOBDICT,
                      "tag", gcall->tag,
                      "participants", participants_str,
                      "exit_topic", GROUP_EXIT_TOPIC) < 0) {
        (void)calls_pop (grp, gcall->tag);
        rc = PMIX_ERROR;
        goto error;
    }
    json_decref (value);
    free (participants_str);
    idset_destroy (participants);
    return;
error:
    json_decref (value);
    free (participants_str);
    idset_destroy (participants);
    group_call_finish (gcall, rc);
}

/* This runs in the server thread.  Take what the shell thread needs
 * from the directives here.  Some are types that codec cannot encode.
 */
pmix_status_t group_server_cb (pmix_group_operation_t op,
                               char id[],
                               const pmix_proc_t procs[],
                               size_t nprocs,
                               const pmix_info_t directives[],
                               size_t ndirs,
                               pmix_info_cbfunc_t cbfunc,
                               void *cbdata)
{
    struct group *grp = global_group_ctx;
    bool assign_ctxid = false;
    bool local_only = false;
    const char *unsupported = "";
    const void *data = NULL;
    size_t ndata = 0;
    int count = 0;              // number of infos in data, if packed here
    json_t *xprocs = NULL;
    json_t *xdata = NULL;
    json_t *xcbfunc = NULL;
    json_t *xcbdata = NULL;
    int rc = PMIX_SUCCESS;

    for (size_t i = 0; i < ndirs; i++) {
        const pmix_info_t *info = &directives[i];
        if (PMIX_CHECK_KEY (info, PMIX_GROUP_ASSIGN_CONTEXT_ID))
            assign_ctxid = PMIX_INFO_TRUE (info);
        else if (PMIX_CHECK_KEY (info, PMIX_GROUP_LOCAL_ONLY))
            local_only = PMIX_INFO_TRUE (info);
        else if (PMIX_CHECK_KEY (info, PMIX_GROUP_ENDPT_DATA)
                 && info->value.type == PMIX_BYTE_OBJECT) {
            data = info->value.data.bo.bytes;
            ndata = info->value.data.bo.size;
        }
        else if (PMIX_CHECK_KEY (info, PMIX_GROUP_ADD_MEMBERS)
#ifdef PMIX_GROUP_BOOTSTRAP
                 || PMIX_CHECK_KEY (info, PMIX_GROUP_BOOTSTRAP)
#endif
                 )
            unsupported = info->key;
#if PMIX_VERSION_MAJOR == 6
        else if (is_old_group_info (info))
            unsupported = "a client openpmix before 6.0";
#endif
    }
    /* openpmix has destructed a group of local members by itself.  It
     * tells the host so that the host can track the group.  The host
     * has nothing to do.  openpmix 4.2 and 5.0 call the host a second
     * time for this operation if the host returns PMIX_SUCCESS.  Thus,
     * answer here.
     */
    if (op == PMIX_GROUP_DESTRUCT && local_only)
        return PMIX_OPERATION_SUCCEEDED;
    /* N.B. The shell thread refuses what is not supported.  An openpmix 4.x
     * server does not answer the client if this function returns an error.
     */
#if PMIX_VERSION_MAJOR >= 6
    pmix_data_buffer_t buf;

    PMIX_DATA_BUFFER_CONSTRUCT (&buf);
    count = member_data_pack (&buf, directives, ndirs);
    data = buf.base_ptr;
    ndata = buf.bytes_used;
#endif
    if (count < 0
        || !(xprocs = codec_proc_array_encode (procs, nprocs))
        || !(xdata = codec_data_encode (data, ndata))
        || !(xcbfunc = codec_pointer_encode (cbfunc))
        || !(xcbdata = codec_pointer_encode (cbdata))
        || interthread_send_pack (grp->it,
                                  "group_upcall",
                                  "{s:i s:s s:s s:O s:b s:b s:i s:O s:O s:O}",
                                  "op", (int)op,
                                  "id", id,
                                  "unsupported", unsupported,
                                  "procs", xprocs,
                                  "assign_ctxid", assign_ctxid,
                                  "local_only", local_only,
                                  "count", count,
                                  "data", xdata,
                                  "cbfunc", xcbfunc,
                                  "cbdata", xcbdata) < 0) {
        fprintf (stderr, "error sending group_upcall interthread message\n");
        rc = PMIX_ERROR;
    }
#if PMIX_VERSION_MAJOR >= 6
    PMIX_DATA_BUFFER_DESTRUCT (&buf);
#endif
    json_decref (xprocs);
    json_decref (xdata);
    json_decref (xcbfunc);
    json_decref (xcbdata);
    return rc;
}

void group_destroy (struct group *grp)
{
    if (grp) {
        int saved_errno = errno;
        while (grp->calls) {
            struct group_call *gcall = grp->calls;
            grp->calls = gcall->next;
            group_call_destroy (gcall);
        }
        jobdict_tags_destroy (grp->tags);
        free (grp);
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
    struct group *grp;
    flux_jobid_t id;

    if (!(grp = calloc (1, sizeof (*grp))))
        return NULL;
    grp->shell = shell;
    grp->it = it;
    grp->assign_ok = assign_ok;
    if (!(grp->tags = jobdict_tags_create ()))
        goto error;
    if (flux_shell_info_unpack (shell,
                                "{s:I s:i}",
                                "jobid", &id,
                                "rank", &grp->shell_rank) < 0)
        goto error;
    /* The namespace is the jobid in F58, as in main.c.
     */
    if (flux_job_id_encode (id, "f58", grp->nspace, sizeof (grp->nspace)) < 0)
        goto error;
    if (!(grp->taskmap = flux_shell_get_taskmap (shell)))
        goto error;
    snprintf (grp->key, sizeof (grp->key), "%d", grp->shell_rank);
    if (interthread_register (it, "group_upcall", group_shell_cb, grp) < 0)
        goto error;
    if (flux_plugin_add_handler (p,
                                 GROUP_EXIT_TOPIC,
                                 exchange_exit_cb,
                                 grp) < 0)
        goto error;
    if (jobdict_create (shell, GROUP_JOBDICT, k) < 0)
        goto error;
    global_group_ctx = grp;
    return grp;
error:
    group_destroy (grp);
    return NULL;
}

#endif // HAVE_PMIX_GROUP

// vi:ts=4 sw=4 expandtab
