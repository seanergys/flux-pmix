/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* pubsub.c - handle publish, lookup and unpublish callbacks from openpmix
 *
 * Published data is in the Flux KVS.  Each key has a log, to which the
 * shells only append, one JSON object per line:
 *
 *   {"op":"pub", "id":S, "nspace":S, "rank":i, "shell":i, "range":i,
 *    "persist":i, "value":o}      publish
 *   {"op":"del", "id":S}          remove the data with this id
 *   {"op":"read", "id":S, "by":S} read data that only one lookup may have
 *
 * Commits are ordered, so all shells see the same log, and replaying it
 * has the same result everywhere.  This decides who is first if two
 * processes publish the same key, or if two lookups want the same
 * PMIX_PERSIST_FIRST_READ data.  A shell appends its line and then reads
 * the log to find out.
 *
 * There are two stores:
 *
 * - The job store is in the KVS namespace of the job.  It has data that only
 *   processes of the job may see.
 * - The session store is in the primary KVS namespace.  It has data with
 *   PMIX_RANGE_SESSION (the default) or PMIX_RANGE_GLOBAL, which other jobs
 *   of the same Flux instance may look up.  Only the instance owner can use
 *   the primary namespace.  For other users, this data is in the job store
 *   too, so it works within the job, but not between jobs.
 *
 * Data can belong to a process set if the caller gives PMIX_PSET_NAME.
 * This data is separate from other data with the same key.  Publishing
 * a key again for the same set replaces the value, where it is an error
 * otherwise.  The data is always in the job store, since the names of
 * process sets are only unique within the job.
 *
 * The keys in the KVS are:
 *
 *   pmix.publish.key.KEY
 *   pmix.publish.pset.SET.KEY
 *
 * where KEY and SET are in hex with an 'x' in front, since these names may
 * have any characters or be empty.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <jansson.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <pmix.h>
#include <pmix_server.h>

#include "src/common/libutil/strlcpy.h"

#include "codec.h"
#include "interthread.h"
#include "pubsub.h"

/* openpmix 4.0 added this status.
 */
#ifndef PMIX_ERR_DUPLICATE_KEY
#define PMIX_ERR_DUPLICATE_KEY PMIX_EXISTS
#endif
#ifndef PMIX_PSET_NAME
#define PMIX_PSET_NAME "pmix.pset.nm"
#endif

#define SESSION_NAMESPACE "primary"
#define PUBSUB_TRACK_METHOD "pmix-publish-track"

/* Indicates that the caller did not give a range for an unpublish.
 */
#define RANGE_ANY PMIX_RANGE_UNDEF

enum {
    STORE_JOB = 0,
    STORE_SESSION = 1,
    STORE_COUNT = 2,
};

/* Data that a local task has published.
 */
struct pub {
    char *path;
    char *id;
    char *key;
    char *pset;             // NULL if the data does not belong to a set
    int store;
    pmix_rank_t rank;
    pmix_data_range_t range;
    pmix_persistence_t persist;
    struct pub *next;
};

struct pubsub {
    flux_shell_t *shell;
    flux_t *h;
    struct interthread *it;
    char nspace[PMIX_MAX_NSLEN + 1];
    int shell_rank;
    bool owner;             // user owns the instance
    unsigned int seq;       // to make ids
    struct pub *pubs;
    struct lookup *lookups;
    json_t *tracked;        // shell 0: [[path,id],...] to remove at job end
    flux_future_t *removals;
};

/* A publish call.
 */
struct publish {
    struct pubsub *ps;
    struct pub *pubs;       // not in ps->pubs yet
    json_t *refs;           // [[path,id],...]
    int store;
    bool replace;           // data of a process set
    flux_kvs_txn_t *txn;
    pmix_op_cbfunc_t cbfunc;
    void *cbdata;
};

/* A lookup call.  It has one slot for each key, and one probe for each key
 * and store.
 */
struct slot {
    char *path;
    const char *key;
    json_t *entry;          // the result, or NULL
    bool claiming;          // we try to be first to read the data
};

struct probe {
    struct lookup *lookup;
    struct slot *slot;
    int store;
    flux_future_t *f;       // only while the KVS is watched
    char *id;               // data that is being claimed
    char *claim;            // id of the claim
};

struct lookup {
    struct pubsub *ps;
    pmix_proc_t proc;
    bool pset;
    pmix_data_range_t range;
    bool wait;
    size_t want;            // answer when this many keys were found
    json_t *keys;
    struct slot *slots;
    struct probe *probes;
    size_t nslots;
    size_t nprobes;
    int refs;               // number of futures without a final response
    bool timedout;
    bool finished;          // the caller has the answer
    flux_watcher_t *timer;
    pmix_lookup_cbfunc_t cbfunc;
    void *cbdata;
    struct lookup *next;
};

/* Server callbacks have no argument for an opaque pointer.
 * They find the context here.
 */
static struct pubsub *global_pubsub_ctx;

static const char *store_namespace (int store)
{
    return store == STORE_SESSION ? SESSION_NAMESPACE : NULL;
}

/* Return the store for data that is published with 'range'.
 */
static int range_store (struct pubsub *ps, pmix_data_range_t range, bool pset)
{
    if (ps->owner
        && !pset
        && (range == PMIX_RANGE_SESSION || range == PMIX_RANGE_GLOBAL))
        return STORE_SESSION;
    return STORE_JOB;
}

static bool range_supported (int range)
{
    switch (range) {
        case PMIX_RANGE_PROC_LOCAL:
        case PMIX_RANGE_LOCAL:
        case PMIX_RANGE_NAMESPACE:
        case PMIX_RANGE_SESSION:
        case PMIX_RANGE_GLOBAL:
            return true;
        default:
            return false;
    }
}

/* Session and global are the same here.
 */
static bool range_equal (pmix_data_range_t a, pmix_data_range_t b)
{
    if (a == PMIX_RANGE_GLOBAL)
        a = PMIX_RANGE_SESSION;
    if (b == PMIX_RANGE_GLOBAL)
        b = PMIX_RANGE_SESSION;
    return a == b;
}

/* Return true if the process that published 'entry' and the given process
 * are within 'range' of each other.
 */
static bool within_range (json_t *entry,
                          const char *nspace,
                          int rank,
                          int shell_rank,
                          pmix_data_range_t range)
{
    const char *e_nspace = json_string_value (json_object_get (entry, "nspace"));
    int e_rank = json_integer_value (json_object_get (entry, "rank"));
    int e_shell = json_integer_value (json_object_get (entry, "shell"));

    if (range == PMIX_RANGE_SESSION || range == PMIX_RANGE_GLOBAL)
        return true;
    if (!e_nspace || strcmp (e_nspace, nspace) != 0)
        return false;
    if (range == PMIX_RANGE_LOCAL)
        return e_shell == shell_rank;
    if (range == PMIX_RANGE_PROC_LOCAL)
        return e_rank == rank;
    return true;
}

static pmix_data_range_t entry_range (json_t *entry)
{
    return json_integer_value (json_object_get (entry, "range"));
}

static bool entry_has (json_t *entry, const char *name, const char *value)
{
    const char *s = json_string_value (json_object_get (entry, name));
    return s && value && !strcmp (s, value);
}

/* Return true if two entries for the same key have the same range, and the
 * same processes can see them.
 */
static bool same_audience (json_t *a, json_t *b)
{
    return range_equal (entry_range (a), entry_range (b))
        && within_range (a,
                         json_string_value (json_object_get (b, "nspace")),
                         json_integer_value (json_object_get (b, "rank")),
                         json_integer_value (json_object_get (b, "shell")),
                         entry_range (b));
}

static int find_id (json_t *entries, const char *id)
{
    size_t index;
    json_t *entry;

    json_array_foreach (entries, index, entry) {
        if (entry_has (entry, "id", id))
            return index;
    }
    return -1;
}

static int find_audience (json_t *entries, json_t *other)
{
    size_t index;
    json_t *entry;

    json_array_foreach (entries, index, entry) {
        if (same_audience (entry, other))
            return index;
    }
    return -1;
}

/* Replay a log.  Return an array of the published entries that remain.
 * If 'own' is not NULL, it is the id of a publish or of a claim, and *ownp is
 * set to its entry if it succeeded, whether or not the entry remains.
 * The caller must release both.
 */
static json_t *replay (const char *log,
                       size_t length,
                       bool replace,
                       const char *own,
                       json_t **ownp)
{
    json_t *entries;
    const char *end = log + length;

    if (!(entries = json_array ()))
        return NULL;
    while (log < end) {
        const char *eol = memchr (log, '\n', end - log);
        size_t n = (eol ? eol : end) - log;
        json_t *o = json_loadb (log, n, 0, NULL);
        const char *id = json_string_value (json_object_get (o, "id"));
        int index;

        log += n + 1;
        if (!id) {
            json_decref (o);
            continue;
        }
        if (entry_has (o, "op", "pub")) {
            index = find_audience (entries, o);
            if (index >= 0 && replace) {
                json_array_remove (entries, index);
                index = -1;
            }
            if (index < 0) {
                json_array_append (entries, o);
                if (ownp && own && !strcmp (id, own))
                    *ownp = json_incref (o);
            }
        }
        else if ((index = find_id (entries, id)) >= 0) {
            if (ownp && entry_has (o, "op", "read") && entry_has (o, "by", own))
                *ownp = json_incref (json_array_get (entries, index));
            json_array_remove (entries, index);
        }
        json_decref (o);
    }
    return entries;
}

/* Append a JSON object to the log at 'path'.  This consumes 'o'.
 */
static int txn_append_new (flux_kvs_txn_t *txn, const char *path, json_t *o)
{
    char *s = NULL;
    char *line = NULL;
    size_t length;
    int rc = -1;

    if (!o || !(s = json_dumps (o, JSON_COMPACT)))
        goto done;
    length = strlen (s);
    if (!(line = malloc (length + 2)))
        goto done;
    memcpy (line, s, length);
    memcpy (line + length, "\n", 2);
    rc = flux_kvs_txn_put_raw (txn, FLUX_KVS_APPEND, path, line, length + 1);
done:
    free (line);
    free (s);
    json_decref (o);
    return rc;
}

static int txn_append_del (flux_kvs_txn_t *txn, const char *path, const char *id)
{
    return txn_append_new (txn,
                           path,
                           json_pack ("{s:s s:s}", "op", "del", "id", id));
}

static char *make_id (struct pubsub *ps)
{
    char *id;

    if (asprintf (&id, "%s.%d.%u", ps->nspace, ps->shell_rank, ps->seq++) < 0)
        return NULL;
    return id;
}

static char *hex_append (char *cp, const char *s)
{
    *cp++ = 'x';
    for (; *s; s++)
        cp += sprintf (cp, "%02x", (unsigned char)*s);
    return cp;
}

static char *make_path (const char *pset, const char *key)
{
    const char *prefix = pset ? "pmix.publish.pset." : "pmix.publish.key.";
    char *path;
    char *cp;

    if (!(path = malloc (strlen (prefix)
                         + (pset ? 2 * strlen (pset) + 2 : 0)
                         + 2 * strlen (key) + 2)))
        return NULL;
    cp = path + sprintf (path, "%s", prefix);
    if (pset) {
        cp = hex_append (cp, pset);
        *cp++ = '.';
    }
    cp = hex_append (cp, key);
    *cp = '\0';
    return path;
}

static void pub_destroy (struct pub *pub)
{
    if (pub) {
        int saved_errno = errno;
        free (pub->path);
        free (pub->id);
        free (pub->key);
        free (pub->pset);
        free (pub);
        errno = saved_errno;
    }
}

static void pub_list_destroy (struct pub *list)
{
    while (list) {
        struct pub *next = list->next;
        pub_destroy (list);
        list = next;
    }
}

/* Remove data in the KVS, and from the list of local data if 'match'
 * returns true for it.  Return the future of the commits, or NULL if nothing
 * matched (then *errp is 0) or on error.
 */
typedef bool (*pub_match_f)(struct pub *pub, void *arg);

static flux_future_t *remove_pubs (struct pubsub *ps,
                                   pub_match_f match,
                                   void *arg,
                                   int *errp)
{
    flux_kvs_txn_t *txn[STORE_COUNT] = { NULL, NULL };
    flux_future_t *cf = NULL;
    flux_future_t *f;
    struct pub **pp;
    struct pub *pub;

    *errp = 0;
    for (pub = ps->pubs; pub != NULL; pub = pub->next) {
        if (!match (pub, arg))
            continue;
        if ((!txn[pub->store] && !(txn[pub->store] = flux_kvs_txn_create ()))
            || txn_append_del (txn[pub->store], pub->path, pub->id) < 0)
            goto error;
    }
    if (!txn[STORE_JOB] && !txn[STORE_SESSION])
        return NULL;
    if (!(cf = flux_future_wait_all_create ()))
        goto error;
    flux_future_set_flux (cf, ps->h);
    for (int i = 0; i < STORE_COUNT; i++) {
        if (!txn[i])
            continue;
        if (!(f = flux_kvs_commit (ps->h, store_namespace (i), 0, txn[i]))
            || flux_future_push (cf, NULL, f) < 0) {
            flux_future_destroy (f);
            goto error;
        }
        flux_kvs_txn_destroy (txn[i]);
        txn[i] = NULL;
    }
    pp = &ps->pubs;
    while ((pub = *pp)) {
        if (match (pub, arg)) {
            *pp = pub->next;
            pub_destroy (pub);
        }
        else
            pp = &pub->next;
    }
    return cf;
error:
    *errp = errno ? errno : ENOMEM;
    flux_future_destroy (cf);
    flux_kvs_txn_destroy (txn[STORE_JOB]);
    flux_kvs_txn_destroy (txn[STORE_SESSION]);
    return NULL;
}

/* Publish
 */

static void publish_destroy (struct publish *pb)
{
    if (pb) {
        int saved_errno = errno;
        pub_list_destroy (pb->pubs);
        json_decref (pb->refs);
        flux_kvs_txn_destroy (pb->txn);
        free (pb);
        errno = saved_errno;
    }
}

static void publish_finish (struct publish *pb, pmix_status_t status)
{
    pb->cbfunc (status, pb->cbdata);
    publish_destroy (pb);
}

static bool match_publish (struct pub *pub, void *arg)
{
    struct publish *pb = arg;
    size_t index;
    json_t *ref;

    json_array_foreach (pb->refs, index, ref) {
        if (!strcmp (pub->id, json_string_value (json_array_get (ref, 1))))
            return true;
    }
    return false;
}

static void publish_undo_continuation (flux_future_t *f, void *arg)
{
    struct publish *pb = arg;

    if (flux_future_get (f, NULL) < 0)
        shell_warn ("error removing published data: %s",
                    future_strerror (f, errno));
    flux_future_destroy (f);
    publish_finish (pb, PMIX_ERR_DUPLICATE_KEY);
}

/* The logs of all keys of this call are here.  If one of the keys was in use,
 * remove the others again, so that the call has no effect.
 */
static void publish_check_continuation (flux_future_t *cf, void *arg)
{
    struct publish *pb = arg;
    pmix_status_t status = PMIX_SUCCESS;
    flux_future_t *f;
    size_t index;
    json_t *ref;
    int err;

    json_array_foreach (pb->refs, index, ref) {
        const char *id = json_string_value (json_array_get (ref, 1));
        const void *log;
        size_t length;
        json_t *own = NULL;

        if (!(f = flux_future_get_child (cf, id))
            || flux_kvs_lookup_get_raw (f, &log, &length) < 0) {
            shell_warn ("error reading published data: %s", strerror (errno));
            status = PMIX_ERROR;
            break;
        }
        json_decref (replay (log, length, pb->replace, id, &own));
        json_decref (own);
        if (!own)
            status = PMIX_ERR_DUPLICATE_KEY;
    }
    flux_future_destroy (cf);
    if (status == PMIX_ERR_DUPLICATE_KEY) {
        if ((f = remove_pubs (pb->ps, match_publish, pb, &err))) {
            if (flux_future_then (f, -1., publish_undo_continuation, pb) == 0)
                return;
            flux_future_destroy (f);
        }
    }
    publish_finish (pb, status);
}

static void publish_commit_continuation (flux_future_t *f, void *arg)
{
    struct publish *pb = arg;
    flux_future_t *cf = NULL;
    size_t index;
    json_t *ref;

    if (flux_future_get (f, NULL) < 0) {
        shell_warn ("error publishing data: %s", future_strerror (f, errno));
        flux_future_destroy (f);
        publish_finish (pb, PMIX_ERROR);
        return;
    }
    flux_future_destroy (f);
    if (!(cf = flux_future_wait_all_create ()))
        goto error;
    flux_future_set_flux (cf, pb->ps->h);
    json_array_foreach (pb->refs, index, ref) {
        const char *path = json_string_value (json_array_get (ref, 0));
        const char *id = json_string_value (json_array_get (ref, 1));

        if (!(f = flux_kvs_lookup (pb->ps->h,
                                   store_namespace (pb->store),
                                   0,
                                   path))
            || flux_future_push (cf, id, f) < 0) {
            flux_future_destroy (f);
            goto error;
        }
    }
    if (flux_future_then (cf, -1., publish_check_continuation, pb) < 0)
        goto error;
    return;
error:
    flux_future_destroy (cf);
    publish_finish (pb, PMIX_ERROR);
}

/* From here on, the data is in the list of this shell, so that it is removed
 * if the task exits.
 */
static void publish_commit (struct publish *pb)
{
    struct pubsub *ps = pb->ps;
    flux_future_t *f;

    if (!(f = flux_kvs_commit (ps->h,
                               store_namespace (pb->store),
                               0,
                               pb->txn))
        || flux_future_then (f, -1., publish_commit_continuation, pb) < 0) {
        flux_future_destroy (f);
        publish_finish (pb, PMIX_ERROR);
        return;
    }
    while (pb->pubs) {
        struct pub *pub = pb->pubs;
        pb->pubs = pub->next;
        pub->next = ps->pubs;
        ps->pubs = pub;
    }
}

static void publish_track_continuation (flux_future_t *f, void *arg)
{
    struct publish *pb = arg;

    if (flux_rpc_get (f, NULL) < 0) {
        shell_warn ("error publishing data: %s", future_strerror (f, errno));
        flux_future_destroy (f);
        publish_finish (pb, PMIX_ERROR);
        return;
    }
    flux_future_destroy (f);
    publish_commit (pb);
}

static struct pub *pub_create (struct pubsub *ps,
                               const char *key,
                               const char *pset)
{
    struct pub *pub;

    if (!(pub = calloc (1, sizeof (*pub)))
        || !(pub->key = strdup (key))
        || (pset && !(pub->pset = strdup (pset)))
        || !(pub->path = make_path (pset, key))
        || !(pub->id = make_id (ps))) {
        pub_destroy (pub);
        return NULL;
    }
    return pub;
}

static void publish_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct pubsub *ps = arg;
    struct publish *pb;
    json_t *xcbfunc;
    json_t *xcbdata;
    json_t *data;
    json_t *value;
    const char *key;
    const char *pset = NULL;
    int rank;
    int range;
    int persist;
    flux_future_t *f;

    if (!(pb = calloc (1, sizeof (*pb)))
        || flux_msg_unpack (msg,
                            "{s:i s:i s:i s?s s:o s:o s:o}",
                            "rank", &rank,
                            "range", &range,
                            "persist", &persist,
                            "pset", &pset,
                            "data", &data,
                            "cbfunc", &xcbfunc,
                            "cbdata", &xcbdata) < 0
        || codec_pointer_decode (xcbfunc, (void **)&pb->cbfunc) < 0
        || codec_pointer_decode (xcbdata, &pb->cbdata) < 0
        || pb->cbfunc == NULL) {
        shell_warn ("error unpacking interthread publish_upcall message");
        free (pb);
        return;
    }
    pb->ps = ps;
    pb->replace = pset != NULL;
    pb->store = range_store (ps, range, pset != NULL);
    if (!(pb->txn = flux_kvs_txn_create ()) || !(pb->refs = json_array ()))
        goto error;
    json_object_foreach (data, key, value) {
        struct pub *pub;

        if (!(pub = pub_create (ps, key, pset)))
            goto error;
        pub->store = pb->store;
        pub->rank = rank;
        pub->range = range;
        pub->persist = persist;
        pub->next = pb->pubs;
        pb->pubs = pub;
        if (json_array_append_new (pb->refs,
                                   json_pack ("[s s]",
                                              pub->path,
                                              pub->id)) < 0
            || txn_append_new (pb->txn,
                               pub->path,
                               json_pack ("{s:s s:s s:s s:i s:i s:i s:i s:O}",
                                          "op", "pub",
                                          "id", pub->id,
                                          "nspace", ps->nspace,
                                          "rank", rank,
                                          "shell", ps->shell_rank,
                                          "range", range,
                                          "persist", persist,
                                          "value", value)) < 0)
            goto error;
    }
    /* The KVS namespace of the job goes away with the job.  If the data is in
     * the session store, tell shell 0 to remove it.
     */
    if (pb->store == STORE_SESSION && persist == PMIX_PERSIST_APP) {
        if (!(f = flux_shell_rpc_pack (ps->shell,
                                       PUBSUB_TRACK_METHOD,
                                       0,
                                       0,
                                       "{s:O}",
                                       "refs", pb->refs))
            || flux_future_then (f, -1., publish_track_continuation, pb) < 0) {
            flux_future_destroy (f);
            goto error;
        }
        return;
    }
    publish_commit (pb);
    return;
error:
    publish_finish (pb, PMIX_ERROR);
}

static void track_request_cb (flux_t *h,
                              flux_msg_handler_t *mh,
                              const flux_msg_t *msg,
                              void *arg)
{
    struct pubsub *ps = arg;
    json_t *refs;

    if (flux_request_unpack (msg, NULL, "{s:o}", "refs", &refs) < 0)
        goto error;
    if (json_array_extend (ps->tracked, refs) < 0) {
        errno = ENOMEM;
        goto error;
    }
    if (flux_respond (h, msg, NULL) < 0)
        shell_warn ("error responding to %s", PUBSUB_TRACK_METHOD);
    return;
error:
    if (flux_respond_error (h, msg, errno, NULL) < 0)
        shell_warn ("error responding to %s", PUBSUB_TRACK_METHOD);
}

/* Unpublish
 */

struct unpublish {
    json_t *keys;           // NULL for all keys
    const char *pset;       // NULL for data without a set
    int rank;
    int range;              // or RANGE_ANY
    pmix_op_cbfunc_t cbfunc;
    void *cbdata;
};

static bool match_unpublish (struct pub *pub, void *arg)
{
    struct unpublish *up = arg;
    size_t index;
    json_t *key;

    if (pub->rank != up->rank)
        return false;
    if (up->range != RANGE_ANY && !range_equal (pub->range, up->range))
        return false;
    if (!up->keys)
        return true;
    if (up->pset
        ? (!pub->pset || strcmp (pub->pset, up->pset) != 0)
        : pub->pset != NULL)
        return false;
    json_array_foreach (up->keys, index, key) {
        if (!strcmp (pub->key, json_string_value (key)))
            return true;
    }
    return false;
}

static void unpublish_continuation (flux_future_t *f, void *arg)
{
    struct unpublish *up = arg;
    pmix_status_t status = PMIX_SUCCESS;

    if (flux_future_get (f, NULL) < 0) {
        shell_warn ("error removing published data: %s",
                    future_strerror (f, errno));
        status = PMIX_ERROR;
    }
    flux_future_destroy (f);
    up->cbfunc (status, up->cbdata);
    free (up);
}

/* Only the process that has published data can remove it, so the data is in
 * the list of this shell.
 */
static void unpublish_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct pubsub *ps = arg;
    struct unpublish *up;
    json_t *xcbfunc;
    json_t *xcbdata;
    pmix_status_t status = PMIX_ERROR;
    flux_future_t *f;
    int err;

    if (!(up = calloc (1, sizeof (*up)))
        || flux_msg_unpack (msg,
                            "{s:i s:i s?s s?o s:o s:o}",
                            "rank", &up->rank,
                            "range", &up->range,
                            "pset", &up->pset,
                            "keys", &up->keys,
                            "cbfunc", &xcbfunc,
                            "cbdata", &xcbdata) < 0
        || codec_pointer_decode (xcbfunc, (void **)&up->cbfunc) < 0
        || codec_pointer_decode (xcbdata, &up->cbdata) < 0
        || up->cbfunc == NULL) {
        shell_warn ("error unpacking interthread unpublish_upcall message");
        free (up);
        return;
    }
    f = remove_pubs (ps, match_unpublish, up, &err);
    up->keys = NULL;    // these belong to msg
    up->pset = NULL;
    if (f) {
        if (flux_future_then (f, -1., unpublish_continuation, up) == 0)
            return;
        flux_future_destroy (f);
    }
    else if (err == 0)
        status = PMIX_ERR_NOT_FOUND;
    up->cbfunc (status, up->cbdata);
    free (up);
}

/* Lookup
 */

static void probe_claim (struct probe *probe);

static void lookup_free (struct lookup *l)
{
    if (l) {
        int saved_errno = errno;
        if (l->probes) {
            for (size_t i = 0; i < l->nprobes; i++) {
                free (l->probes[i].id);
                free (l->probes[i].claim);
            }
            free (l->probes);
        }
        if (l->slots) {
            for (size_t i = 0; i < l->nslots; i++) {
                free (l->slots[i].path);
                json_decref (l->slots[i].entry);
            }
            free (l->slots);
        }
        flux_watcher_destroy (l->timer);
        json_decref (l->keys);
        free (l);
        errno = saved_errno;
    }
}

/* Drop the reference of a future that had its final response.
 */
static void lookup_decref (struct lookup *l)
{
    if (--l->refs == 0 && l->finished) {
        struct lookup **pp;

        for (pp = &l->ps->lookups; *pp != NULL; pp = &(*pp)->next) {
            if (*pp == l) {
                *pp = l->next;
                break;
            }
        }
        lookup_free (l);
    }
}

/* Stop watching the log.  The probe gets one more response with an error.
 */
static void probe_cancel (struct probe *probe)
{
    if (probe->f) {
        if (flux_kvs_lookup_cancel (probe->f) < 0)
            shell_warn ("error canceling a KVS watch: %s", strerror (errno));
        probe->f = NULL;
    }
}

/* Answer the caller.  The lookup is still in memory until all futures have
 * had their final response.
 */
static void lookup_finish (struct lookup *l, pmix_status_t status)
{
    pmix_pdata_t *pdata = NULL;
    size_t count = 0;

    if (l->finished)
        return;
    l->finished = true;
    flux_watcher_stop (l->timer);
    for (size_t i = 0; i < l->nprobes; i++)
        probe_cancel (&l->probes[i]);

    if (!(pdata = calloc (l->nslots, sizeof (*pdata))))
        status = PMIX_ERR_NOMEM;
    for (size_t i = 0; pdata && i < l->nslots; i++) {
        json_t *entry = l->slots[i].entry;
        const char *nspace;

        if (!entry || !(nspace = json_string_value (json_object_get (entry, "nspace"))))
            continue;
        if (codec_value_decode (json_object_get (entry, "value"),
                                &pdata[count].value) < 0) {
            shell_warn ("error decoding published data");
            status = PMIX_ERROR;
            continue;
        }
        strlcpy (pdata[count].key,
                 l->slots[i].key,
                 sizeof (pdata[count].key));
        strlcpy (pdata[count].proc.nspace,
                 nspace,
                 sizeof (pdata[count].proc.nspace));
        pdata[count].proc.rank = json_integer_value (json_object_get (entry,
                                                                      "rank"));
        count++;
    }
    /* openpmix packs the data before it returns.
     */
    l->cbfunc (status, count > 0 ? pdata : NULL, count, l->cbdata);
    for (size_t i = 0; i < count; i++)
        codec_value_release (&pdata[i].value);
    free (pdata);
}

/* Answer the caller if the lookup is complete.  If a claim is in progress,
 * wait for it: the data may be gone for others, so it must not be lost.
 */
static void lookup_check (struct lookup *l)
{
    size_t found = 0;

    if (l->finished)
        return;
    for (size_t i = 0; i < l->nslots; i++) {
        if (l->slots[i].claiming)
            return;
        if (l->slots[i].entry)
            found++;
    }
    if (found == l->nslots || (l->wait && found >= l->want))
        lookup_finish (l, PMIX_SUCCESS);
    else if (l->timedout)
        lookup_finish (l, PMIX_ERR_TIMEOUT);
    else if (l->refs > 0)
        return;
    else if (l->wait)
        lookup_finish (l, PMIX_ERROR); // the watchers have failed
    else if (found == 0)
        lookup_finish (l, PMIX_ERR_NOT_FOUND);
    else
#ifdef PMIX_ERR_PARTIAL_SUCCESS
        lookup_finish (l, PMIX_ERR_PARTIAL_SUCCESS);
#else
        lookup_finish (l, PMIX_SUCCESS);
#endif
}

static void slot_set (struct slot *slot, struct lookup *l, json_t *entry)
{
    slot->entry = json_incref (entry);
    for (size_t i = 0; i < l->nprobes; i++) {
        if (l->probes[i].slot == slot)
            probe_cancel (&l->probes[i]);
    }
}

/* Look for an entry in the log that the caller may have.
 */
static void probe_evaluate (struct probe *probe, const char *log, size_t length)
{
    struct lookup *l = probe->lookup;
    struct slot *slot = probe->slot;
    json_t *entries;
    json_t *entry;
    size_t index;

    if (l->finished || slot->entry || slot->claiming)
        return;
    if (!(entries = replay (log, length, l->pset, NULL, NULL)))
        return;
    json_array_foreach (entries, index, entry) {
        const char *id = json_string_value (json_object_get (entry, "id"));
        int persist = json_integer_value (json_object_get (entry, "persist"));

        if (!within_range (entry,
                           l->proc.nspace,
                           l->proc.rank,
                           l->ps->shell_rank,
                           entry_range (entry))
            || !within_range (entry,
                              l->proc.nspace,
                              l->proc.rank,
                              l->ps->shell_rank,
                              l->range))
            continue;
        if (persist == PMIX_PERSIST_FIRST_READ) {
            free (probe->id);
            if ((probe->id = strdup (id)))
                probe_claim (probe);
        }
        else
            slot_set (slot, l, entry);
        break;
    }
    json_decref (entries);
}

/* The log has our claim.  If it was the first one, the data is ours.
 */
static void claim_lookup_continuation (flux_future_t *f, void *arg)
{
    struct probe *probe = arg;
    struct lookup *l = probe->lookup;
    const void *log;
    size_t length;

    probe->slot->claiming = false;
    if (flux_kvs_lookup_get_raw (f, &log, &length) < 0)
        shell_warn ("error reading published data: %s",
                    future_strerror (f, errno));
    else {
        json_t *entry = NULL;

        json_decref (replay (log, length, l->pset, probe->claim, &entry));
        if (entry) {
            slot_set (probe->slot, l, entry);
            json_decref (entry);
        }
        else
            probe_evaluate (probe, log, length);
    }
    flux_future_destroy (f);
    l->refs--;
    lookup_check (l);
    l->refs++;
    lookup_decref (l);
}

static void claim_commit_continuation (flux_future_t *f, void *arg)
{
    struct probe *probe = arg;
    struct lookup *l = probe->lookup;
    flux_future_t *f2 = NULL;

    if (flux_future_get (f, NULL) < 0
        || !(f2 = flux_kvs_lookup (l->ps->h,
                                   store_namespace (probe->store),
                                   0,
                                   probe->slot->path))
        || flux_future_then (f2, -1., claim_lookup_continuation, probe) < 0) {
        shell_warn ("error reading published data: %s",
                    future_strerror (f, errno));
        flux_future_destroy (f2);
        flux_future_destroy (f);
        probe->slot->claiming = false;
        l->refs--;
        lookup_check (l);
        l->refs++;
        lookup_decref (l);
        return;
    }
    flux_future_destroy (f); // f2 has its reference now
}

/* Append a claim for data that only one lookup may have.
 */
static void probe_claim (struct probe *probe)
{
    struct lookup *l = probe->lookup;
    flux_kvs_txn_t *txn;
    flux_future_t *f = NULL;

    free (probe->claim);
    if (!(probe->claim = make_id (l->ps))
        || !(txn = flux_kvs_txn_create ())) {
        shell_warn ("error reading published data: out of memory");
        return;
    }
    if (txn_append_new (txn,
                        probe->slot->path,
                        json_pack ("{s:s s:s s:s}",
                                   "op", "read",
                                   "id", probe->id,
                                   "by", probe->claim)) < 0
        || !(f = flux_kvs_commit (l->ps->h,
                                  store_namespace (probe->store),
                                  0,
                                  txn))
        || flux_future_then (f, -1., claim_commit_continuation, probe) < 0) {
        shell_warn ("error reading published data: %s", strerror (errno));
        flux_future_destroy (f);
    }
    else {
        probe->slot->claiming = true;
        l->refs++;
    }
    flux_kvs_txn_destroy (txn);
}

static void probe_continuation (flux_future_t *f, void *arg)
{
    struct probe *probe = arg;
    struct lookup *l = probe->lookup;
    const void *log;
    size_t length;
    bool final = !l->wait;

    if (flux_kvs_lookup_get_raw (f, &log, &length) == 0)
        probe_evaluate (probe, log, length);
    else {
        if (errno != ENOENT && errno != ENODATA)
            shell_warn ("error reading published data: %s",
                        future_strerror (f, errno));
        final = true;
    }
    if (!final) {
        flux_future_reset (f);
        lookup_check (l);
        return;
    }
    probe->f = NULL;
    flux_future_destroy (f);
    l->refs--;
    lookup_check (l);
    l->refs++;
    lookup_decref (l);
}

/* Read the logs in one store.
 */
static int lookup_start_store (struct lookup *l, int store)
{
    int flags = 0;

    /* N.B. FLUX_KVS_WATCH_FULL does not work here.  It would end the watch
     * with ENOENT if another key is changed before this one exists.
     */
    if (l->wait)
        flags = FLUX_KVS_WATCH | FLUX_KVS_WAITCREATE;
    for (size_t i = 0; i < l->nprobes; i++) {
        struct probe *probe = &l->probes[i];
        flux_future_t *f;

        if (probe->store != store)
            continue;
        if (!(f = flux_kvs_lookup (l->ps->h,
                                   store_namespace (store),
                                   flags,
                                   probe->slot->path))
            || flux_future_then (f, -1., probe_continuation, probe) < 0) {
            flux_future_destroy (f);
            return -1;
        }
        if (l->wait)
            probe->f = f;
        l->refs++;
    }
    return 0;
}

static void sync_continuation (flux_future_t *f, void *arg)
{
    struct lookup *l = arg;
    int store = flux_future_aux_get (f, "session") ? STORE_SESSION : STORE_JOB;

    if (l->finished) {
        flux_future_destroy (f);
        lookup_decref (l);
        return;
    }
    if (flux_future_get (f, NULL) < 0 || lookup_start_store (l, store) < 0) {
        shell_warn ("error reading published data: %s",
                    future_strerror (f, errno));
        flux_future_destroy (f);
        lookup_finish (l, PMIX_ERROR);
        lookup_decref (l);
        return;
    }
    flux_future_destroy (f);
    lookup_decref (l);
}

/* The KVS on this broker may not have the latest commits of other brokers
 * yet.  The response to a commit comes after it has them.  Use an empty
 * commit, so that the caller finds all data for which PMIx_Publish() has
 * returned.
 */
static int lookup_sync_store (struct lookup *l, int store)
{
    flux_kvs_txn_t *txn;
    flux_future_t *f;

    if (!(txn = flux_kvs_txn_create ()))
        return -1;
    if (!(f = flux_kvs_commit (l->ps->h, store_namespace (store), 0, txn))
        || flux_future_aux_set (f,
                                "session",
                                store == STORE_SESSION ? l : NULL,
                                NULL) < 0
        || flux_future_then (f, -1., sync_continuation, l) < 0) {
        flux_future_destroy (f);
        flux_kvs_txn_destroy (txn);
        return -1;
    }
    flux_kvs_txn_destroy (txn);
    l->refs++;
    return 0;
}

static void lookup_timeout (flux_reactor_t *r,
                            flux_watcher_t *w,
                            int revents,
                            void *arg)
{
    struct lookup *l = arg;

    l->timedout = true;
    lookup_check (l);
}

static void lookup_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct pubsub *ps = arg;
    struct lookup *l;
    json_t *xcbfunc;
    json_t *xcbdata;
    const char *pset = NULL;
    int rank;
    int range;
    int want;
    int timeout;
    json_t *keys;
    int nstores;
    size_t index;
    json_t *key;

    if (!(l = calloc (1, sizeof (*l)))
        || flux_msg_unpack (msg,
                            "{s:i s:i s:i s:i s?s s:o s:o s:o}",
                            "rank", &rank,
                            "range", &range,
                            "want", &want,
                            "timeout", &timeout,
                            "pset", &pset,
                            "keys", &keys,
                            "cbfunc", &xcbfunc,
                            "cbdata", &xcbdata) < 0
        || codec_pointer_decode (xcbfunc, (void **)&l->cbfunc) < 0
        || codec_pointer_decode (xcbdata, &l->cbdata) < 0
        || l->cbfunc == NULL) {
        shell_warn ("error unpacking interthread lookup_upcall message");
        free (l);
        return;
    }
    l->ps = ps;
    strlcpy (l->proc.nspace, ps->nspace, sizeof (l->proc.nspace));
    l->proc.rank = rank;
    l->range = range;
    l->pset = pset != NULL;
    l->keys = json_incref (keys);
    l->nslots = json_array_size (keys);
    l->wait = want >= 0;
    l->want = want > 0 && want < l->nslots ? want : l->nslots;
    nstores = ps->owner && !pset ? 2 : 1;
    if (!(l->slots = calloc (l->nslots, sizeof (*l->slots)))
        || !(l->probes = calloc (l->nslots * nstores, sizeof (*l->probes))))
        goto error;
    l->nprobes = l->nslots * nstores;
    json_array_foreach (keys, index, key) {
        struct slot *slot = &l->slots[index];

        slot->key = json_string_value (key);
        if (!(slot->path = make_path (pset, slot->key)))
            goto error;
        for (int store = 0; store < nstores; store++) {
            struct probe *probe = &l->probes[index * nstores + store];
            probe->lookup = l;
            probe->slot = slot;
            probe->store = store;
        }
    }
    if (l->wait && timeout > 0) {
        flux_reactor_t *r = flux_get_reactor (ps->h);
        if (!(l->timer = flux_timer_watcher_create (r,
                                                    timeout,
                                                    0.,
                                                    lookup_timeout,
                                                    l)))
            goto error;
        flux_watcher_start (l->timer);
    }
    l->next = ps->lookups;
    ps->lookups = l;
    for (int store = 0; store < nstores; store++) {
        if ((l->wait
             ? lookup_start_store (l, store)
             : lookup_sync_store (l, store)) < 0) {
            /* Keep it in memory for the futures that were created.
             */
            l->refs++;
            lookup_finish (l, PMIX_ERROR);
            lookup_decref (l);
            return;
        }
    }
    return;
error:
    l->cbfunc (PMIX_ERR_NOMEM, NULL, 0, l->cbdata);
    lookup_free (l);
}

/* Server callbacks.  These run in the openpmix server thread.
 */

static bool is_directive (const pmix_info_t *info)
{
    static const char *names[] = {
        PMIX_RANGE,
        PMIX_PERSISTENCE,
        PMIX_USERID,
        PMIX_GRPID,
        PMIX_TIMEOUT,
        PMIX_WAIT,
        PMIX_PSET_NAME,
#ifdef PMIX_ACCESS_PERMISSIONS
        PMIX_ACCESS_PERMISSIONS,
        PMIX_ACCESS_USERIDS,
        PMIX_ACCESS_GRPIDS,
#endif
    };
    for (size_t i = 0; i < sizeof (names) / sizeof (names[0]); i++) {
        if (!strncmp (info->key, names[i], PMIX_MAX_KEYLEN))
            return true;
    }
    return false;
}

static bool info_is (const pmix_info_t *info, const char *key)
{
    return !strncmp (info->key, key, PMIX_MAX_KEYLEN);
}

struct directives {
    int range;
    int persist;
    int want;               // -1 to not wait, 0 to wait for all keys
    int timeout;
    const char *pset;
};

static pmix_status_t parse_directives (const pmix_info_t info[],
                                       size_t ninfo,
                                       struct directives *d)
{
    for (size_t i = 0; i < ninfo; i++) {
        const pmix_value_t *value = &info[i].value;

        if (info_is (&info[i], PMIX_RANGE)) {
            if (value->type != PMIX_DATA_RANGE)
                return PMIX_ERR_BAD_PARAM;
            if (value->data.range == PMIX_RANGE_UNDEF)
                continue;
            if (!range_supported (value->data.range))
                return PMIX_ERR_NOT_SUPPORTED;
            d->range = value->data.range;
        }
        else if (info_is (&info[i], PMIX_PERSISTENCE)) {
            if (value->type != PMIX_PERSIST)
                return PMIX_ERR_BAD_PARAM;
            d->persist = value->data.persist;
            if (d->persist < PMIX_PERSIST_INDEF
                || d->persist > PMIX_PERSIST_SESSION)
                return PMIX_ERR_BAD_PARAM;
        }
        else if (info_is (&info[i], PMIX_PSET_NAME)) {
            if (value->type != PMIX_STRING || !value->data.string)
                return PMIX_ERR_BAD_PARAM;
            d->pset = value->data.string;
        }
        else if (info_is (&info[i], PMIX_WAIT)) {
            if (value->type == PMIX_BOOL)
                d->want = value->data.flag ? 0 : -1;
            else if (value->type == PMIX_INT && value->data.integer >= 0)
                d->want = value->data.integer;
            else
                return PMIX_ERR_BAD_PARAM;
        }
        else if (info_is (&info[i], PMIX_TIMEOUT)) {
            if (value->type == PMIX_INT)
                d->timeout = value->data.integer;
            else if (value->type == PMIX_UINT32)
                d->timeout = value->data.uint32;
            else
                return PMIX_ERR_BAD_PARAM;
        }
        else if (is_directive (&info[i])
                 && (info[i].flags & PMIX_INFO_REQD)
                 && !info_is (&info[i], PMIX_USERID)
                 && !info_is (&info[i], PMIX_GRPID))
            return PMIX_ERR_NOT_SUPPORTED; // access permissions
    }
    return PMIX_SUCCESS;
}

static json_t *encode_keys (char **keys)
{
    json_t *o;

    if (!(o = json_array ()))
        return NULL;
    for (size_t i = 0; keys && keys[i]; i++) {
        if (json_array_append_new (o, json_string (keys[i])) < 0) {
            json_decref (o);
            return NULL;
        }
    }
    return o;
}

static pmix_status_t send_upcall (const char *topic,
                                  const pmix_proc_t *proc,
                                  struct directives *d,
                                  json_t *data,
                                  json_t *keys,
                                  void *cbfunc,
                                  void *cbdata)
{
    struct pubsub *ps = global_pubsub_ctx;
    json_t *o;
    pmix_status_t rc = PMIX_SUCCESS;

    if (strcmp (proc->nspace, ps->nspace) != 0)
        return PMIX_ERR_NOT_SUPPORTED;
    if (!(o = json_pack ("{s:i s:i s:i s:i s:i s:o s:o}",
                         "rank", proc->rank,
                         "range", d->range,
                         "persist", d->persist,
                         "want", d->want,
                         "timeout", d->timeout,
                         "cbfunc", codec_pointer_encode (cbfunc),
                         "cbdata", codec_pointer_encode (cbdata)))
        || (d->pset && json_object_set_new (o,
                                            "pset",
                                            json_string (d->pset)) < 0)
        || (data && json_object_set (o, "data", data) < 0)
        || (keys && json_object_set (o, "keys", keys) < 0)
        || interthread_send_pack (ps->it, topic, "O", o) < 0) {
        fprintf (stderr, "error sending %s interthread message\n", topic);
        rc = PMIX_ERROR;
    }
    json_decref (o);
    return rc;
}

pmix_status_t pubsub_publish_server_cb (const pmix_proc_t *proc,
                                        const pmix_info_t info[],
                                        size_t ninfo,
                                        pmix_op_cbfunc_t cbfunc,
                                        void *cbdata)
{
    struct directives d = {
        .range = PMIX_RANGE_SESSION,
        .persist = PMIX_PERSIST_SESSION,
        .want = -1,
    };
    pmix_status_t rc;
    json_t *data;

    if ((rc = parse_directives (info, ninfo, &d)) != PMIX_SUCCESS)
        return rc;
    if (!(data = json_object ()))
        return PMIX_ERR_NOMEM;
    for (size_t i = 0; i < ninfo; i++) {
        json_t *value;

        if (is_directive (&info[i]))
            continue;
        if (json_object_get (data, info[i].key))
            rc = PMIX_ERR_DUPLICATE_KEY;
        else if (!(value = codec_value_encode (&info[i].value)))
            rc = PMIX_ERR_NOT_SUPPORTED;
        else if (json_object_set_new (data, info[i].key, value) < 0)
            rc = PMIX_ERROR;
        if (rc != PMIX_SUCCESS)
            goto done;
    }
    if (json_object_size (data) == 0)
        rc = PMIX_ERR_BAD_PARAM;
    else
        rc = send_upcall ("publish_upcall",
                          proc,
                          &d,
                          data,
                          NULL,
                          cbfunc,
                          cbdata);
done:
    json_decref (data);
    return rc;
}

pmix_status_t pubsub_lookup_server_cb (const pmix_proc_t *proc,
                                       char **keys,
                                       const pmix_info_t info[],
                                       size_t ninfo,
                                       pmix_lookup_cbfunc_t cbfunc,
                                       void *cbdata)
{
    struct directives d = {
        .range = PMIX_RANGE_SESSION,
        .persist = PMIX_PERSIST_SESSION,
        .want = -1,
    };
    pmix_status_t rc;
    json_t *xkeys;

    if ((rc = parse_directives (info, ninfo, &d)) != PMIX_SUCCESS)
        return rc;
    if (!keys || !keys[0])
        return PMIX_ERR_BAD_PARAM;
    if (!(xkeys = encode_keys (keys)))
        return PMIX_ERR_NOMEM;
    rc = send_upcall ("lookup_upcall", proc, &d, NULL, xkeys, cbfunc, cbdata);
    json_decref (xkeys);
    return rc;
}

pmix_status_t pubsub_unpublish_server_cb (const pmix_proc_t *proc,
                                          char **keys,
                                          const pmix_info_t info[],
                                          size_t ninfo,
                                          pmix_op_cbfunc_t cbfunc,
                                          void *cbdata)
{
    struct directives d = {
        .range = RANGE_ANY,
        .persist = PMIX_PERSIST_SESSION,
        .want = -1,
    };
    pmix_status_t rc;
    json_t *xkeys = NULL;

    if ((rc = parse_directives (info, ninfo, &d)) != PMIX_SUCCESS)
        return rc;
    if (keys && keys[0] && !(xkeys = encode_keys (keys)))
        return PMIX_ERR_NOMEM;
    rc = send_upcall ("unpublish_upcall",
                      proc,
                      &d,
                      NULL,
                      xkeys,
                      cbfunc,
                      cbdata);
    json_decref (xkeys);
    return rc;
}

static bool match_task (struct pub *pub, void *arg)
{
    int *rank = arg;
    return pub->rank == *rank && pub->persist == PMIX_PERSIST_PROC;
}

void pubsub_task_exit (struct pubsub *ps, int rank)
{
    struct lookup *l;
    flux_future_t *f;
    int err;

    /* N.B. lookup_decref() can remove l from the list.
     */
    l = ps->lookups;
    while (l) {
        struct lookup *next = l->next;
        if (l->proc.rank == rank && !l->finished) {
            l->refs++;
            lookup_finish (l, PMIX_ERR_UNREACH);
            lookup_decref (l);
        }
        l = next;
    }
    if (!(f = remove_pubs (ps, match_task, &rank, &err))) {
        if (err)
            shell_warn ("error removing data of task %d: %s",
                        rank,
                        strerror (err));
        return;
    }
    if ((!ps->removals && !(ps->removals = flux_future_wait_all_create ()))
        || flux_future_push (ps->removals, NULL, f) < 0)
        flux_future_destroy (f);
}

void pubsub_shell_exit (struct pubsub *ps)
{
    flux_kvs_txn_t *txn;
    flux_future_t *f = NULL;
    size_t index;
    json_t *ref;

    if (ps->removals) {
        flux_future_set_flux (ps->removals, ps->h);
        if (flux_future_wait_for (ps->removals, 5.) < 0
            || flux_future_get (ps->removals, NULL) < 0)
            shell_warn ("error removing published data: %s", strerror (errno));
        flux_future_destroy (ps->removals);
        ps->removals = NULL;
    }
    if (json_array_size (ps->tracked) == 0)
        return;
    if (!(txn = flux_kvs_txn_create ()))
        goto done;
    json_array_foreach (ps->tracked, index, ref) {
        if (txn_append_del (txn,
                            json_string_value (json_array_get (ref, 0)),
                            json_string_value (json_array_get (ref, 1))) < 0)
            goto done;
    }
    if (!(f = flux_kvs_commit (ps->h, SESSION_NAMESPACE, 0, txn))
        || flux_future_wait_for (f, 5.) < 0
        || flux_future_get (f, NULL) < 0)
        shell_warn ("error removing published data: %s", strerror (errno));
done:
    flux_future_destroy (f);
    flux_kvs_txn_destroy (txn);
}

void pubsub_destroy (struct pubsub *ps)
{
    if (ps) {
        int saved_errno = errno;
        while (ps->lookups) {
            struct lookup *l = ps->lookups;
            ps->lookups = l->next;
            lookup_free (l);
        }
        pub_list_destroy (ps->pubs);
        flux_future_destroy (ps->removals);
        json_decref (ps->tracked);
        free (ps);
        errno = saved_errno;
        global_pubsub_ctx = NULL;
    }
}

static bool is_instance_owner (flux_t *h)
{
    const char *s = flux_attr_get (h, "security.owner");
    return s && strtoul (s, NULL, 10) == getuid ();
}

struct pubsub *pubsub_create (flux_shell_t *shell, struct interthread *it)
{
    struct pubsub *ps;
    flux_jobid_t id;

    if (!(ps = calloc (1, sizeof (*ps))))
        return NULL;
    ps->shell = shell;
    ps->h = flux_shell_get_flux (shell);
    ps->it = it;
    if (flux_shell_info_unpack (shell,
                                "{s:I s:i}",
                                "jobid", &id,
                                "rank", &ps->shell_rank) < 0
        || flux_job_id_encode (id, "f58", ps->nspace, sizeof (ps->nspace)) < 0)
        goto error;
    ps->owner = is_instance_owner (ps->h);
    if (ps->shell_rank == 0) {
        if (!(ps->tracked = json_array ())
            || flux_shell_service_register (shell,
                                            PUBSUB_TRACK_METHOD,
                                            track_request_cb,
                                            ps) < 0)
            goto error;
    }
    if (interthread_register (it, "publish_upcall", publish_shell_cb, ps) < 0
        || interthread_register (it, "lookup_upcall", lookup_shell_cb, ps) < 0
        || interthread_register (it,
                                 "unpublish_upcall",
                                 unpublish_shell_cb,
                                 ps) < 0)
        goto error;
    global_pubsub_ctx = ps;
    return ps;
error:
    pubsub_destroy (ps);
    return NULL;
}

// vi:ts=4 sw=4 expandtab
