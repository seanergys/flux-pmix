/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* jobctl.c - handle job_control callback from openpmix server
 *
 * The only directive that is supported is PMIX_JOB_CTRL_DEFINE_PSET,
 * which gives a name to the targets (see pset.c).  openpmix 4.1 added it.
 *
 * openpmix handles the directives that register files and directories
 * for cleanup, but only if the host has this callback.  It removes them
 * when the client that registered them is gone.  Open MPI registers its
 * session directory in this way.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <string.h>
#include <jansson.h>
#include <flux/core.h>
#include <flux/shell.h>
#include <flux/idset.h>
#include <pmix.h>
#include <pmix_server.h>

#include "src/common/libutil/strlcpy.h"

#include "codec.h"
#include "interthread.h"
#include "pset.h"
#include "jobctl.h"

struct jobctl {
    flux_shell_t *shell;
    struct interthread *it;
    struct psets *psets;
    int total_nprocs;
    char nspace[PMIX_MAX_NSLEN + 1];
};

struct jobctl_call {
    pmix_info_cbfunc_t cbfunc;
    void *cbdata;
};

/* Server callbacks have no argument for an opaque pointer.
 * They find the context here.
 */
static struct jobctl *global_jobctl_ctx;

static void define_cb (pmix_status_t status, void *arg)
{
    struct jobctl_call *call = arg;

    call->cbfunc (status, NULL, 0, call->cbdata, NULL, NULL);
    free (call);
}

/* Return the targets with the wildcard rank expanded, in the same order.
 * No targets means all ranks of the namespace of the requestor, which is
 * this job.  If a target is there more than one time, use the first.
 * On error, return NULL and set *statusp.  The caller must free the result.
 */
static pmix_proc_t *expand_targets (struct jobctl *jc,
                                    const pmix_proc_t *targets,
                                    size_t ntargets,
                                    size_t *countp,
                                    pmix_status_t *statusp)
{
    pmix_proc_t *procs;
    struct idset *seen;
    size_t count = 0;

    *statusp = PMIX_ERR_NOMEM;
    if (!(procs = calloc (jc->total_nprocs, sizeof (*procs)))
        || !(seen = idset_create (jc->total_nprocs, 0))) {
        free (procs);
        return NULL;
    }
    for (size_t i = 0; i < (ntargets > 0 ? ntargets : 1); i++) {
        pmix_rank_t first = 0;
        pmix_rank_t last = jc->total_nprocs - 1;

        if (ntargets > 0) {
            if (strcmp (targets[i].nspace, jc->nspace) != 0) {
                shell_warn ("process set with another namespace"
                            " is not supported");
                *statusp = PMIX_ERR_NOT_SUPPORTED;
                goto error;
            }
            if (targets[i].rank != PMIX_RANK_WILDCARD)
                first = last = targets[i].rank;
            if (last >= jc->total_nprocs) {
                *statusp = PMIX_ERR_BAD_PARAM;
                goto error;
            }
        }
        for (pmix_rank_t rank = first; rank <= last; rank++) {
            if (idset_test (seen, rank))
                continue;
            if (idset_set (seen, rank) < 0)
                goto error;
            strlcpy (procs[count].nspace,
                     jc->nspace,
                     sizeof (procs[count].nspace));
            procs[count++].rank = rank;
        }
    }
    idset_destroy (seen);
    *countp = count;
    return procs;
error:
    idset_destroy (seen);
    free (procs);
    return NULL;
}

static void jobctl_shell_cb (const flux_msg_t *msg, void *arg)
{
    struct jobctl *jc = arg;
    json_t *xtargets;
    json_t *xcbfunc;
    json_t *xcbdata;
    const char *name;
    struct jobctl_call *call;
    pmix_proc_t *targets = NULL;
    size_t ntargets = 0;
    pmix_proc_t *members = NULL;
    size_t nmembers = 0;
    pmix_status_t status = PMIX_ERROR;

    /* The requestor waits for this answer, and only cbfunc gives it.
     * Decode the callback before anything else that can fail.
     */
    if (!(call = calloc (1, sizeof (*call)))
        || flux_msg_unpack (msg,
                            "{s:s s:o s:o s:o}",
                            "pset", &name,
                            "targets", &xtargets,
                            "cbfunc", &xcbfunc,
                            "cbdata", &xcbdata) < 0
        || codec_pointer_decode (xcbfunc, (void **)&call->cbfunc) < 0
        || codec_pointer_decode (xcbdata, &call->cbdata) < 0
        || call->cbfunc == NULL) {
        shell_warn ("error unpacking interthread jobctl_upcall message");
        free (call);
        return;
    }
    if (codec_proc_array_decode (xtargets, &targets, &ntargets) < 0
        || !(members = expand_targets (jc,
                                       targets,
                                       ntargets,
                                       &nmembers,
                                       &status))
        || psets_define (jc->psets,
                         name,
                         members,
                         nmembers,
                         NULL,
                         define_cb,
                         call) < 0)
        define_cb (status, call);
    free (members);
    free (targets);
}

pmix_status_t jobctl_server_cb (const pmix_proc_t *requestor,
                                const pmix_proc_t targets[],
                                size_t ntargets,
                                const pmix_info_t directives[],
                                size_t ndirs,
                                pmix_info_cbfunc_t cbfunc,
                                void *cbdata)
{
#ifdef PMIX_JOB_CTRL_DEFINE_PSET
    struct jobctl *jc = global_jobctl_ctx;
    const char *name = NULL;
    json_t *xtargets = NULL;
    json_t *xcbfunc = NULL;
    json_t *xcbdata = NULL;
    pmix_status_t rc = PMIX_SUCCESS;

    for (size_t i = 0; i < ndirs; i++) {
        if (!strcmp (directives[i].key, PMIX_JOB_CTRL_DEFINE_PSET)) {
            if (directives[i].value.type != PMIX_STRING
                || !directives[i].value.data.string)
                return PMIX_ERR_BAD_PARAM;
            name = directives[i].value.data.string;
        }
    }
    if (!name)
        return PMIX_ERR_NOT_SUPPORTED;
    if (!(xtargets = codec_proc_array_encode (targets, ntargets))
        || !(xcbfunc = codec_pointer_encode (cbfunc))
        || !(xcbdata = codec_pointer_encode (cbdata))
        || interthread_send_pack (jc->it,
                                  "jobctl_upcall",
                                  "{s:s s:O s:O s:O}",
                                  "pset", name,
                                  "targets", xtargets,
                                  "cbfunc", xcbfunc,
                                  "cbdata", xcbdata) < 0) {
        fprintf (stderr, "error sending jobctl_upcall interthread message\n");
        rc = PMIX_ERROR;
    }
    json_decref (xtargets);
    json_decref (xcbfunc);
    json_decref (xcbdata);
    return rc;
#else
    return PMIX_ERR_NOT_SUPPORTED;
#endif
}

void jobctl_destroy (struct jobctl *jc)
{
    if (jc) {
        int saved_errno = errno;
        free (jc);
        errno = saved_errno;
        global_jobctl_ctx = NULL;
    }
}

struct jobctl *jobctl_create (flux_shell_t *shell,
                              struct interthread *it,
                              struct psets *psets)
{
    struct jobctl *jc;
    flux_jobid_t id;

    if (!(jc = calloc (1, sizeof (*jc))))
        return NULL;
    jc->shell = shell;
    jc->it = it;
    jc->psets = psets;
    if (flux_shell_info_unpack (shell,
                                "{s:I s:i}",
                                "jobid", &id,
                                "ntasks", &jc->total_nprocs) < 0
        || flux_job_id_encode (id, "f58", jc->nspace, sizeof (jc->nspace)) < 0)
        goto error;
    if (interthread_register (it, "jobctl_upcall", jobctl_shell_cb, jc) < 0)
        goto error;
    global_jobctl_ctx = jc;
    return jc;
error:
    jobctl_destroy (jc);
    return NULL;
}

// vi:ts=4 sw=4 expandtab
