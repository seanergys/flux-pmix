/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

#ifndef _PX_PUBSUB_H
#define _PX_PUBSUB_H

#include <flux/shell.h>
#include <pmix_server.h>

#include "interthread.h"

struct pubsub *pubsub_create (flux_shell_t *shell, struct interthread *it);
void pubsub_destroy (struct pubsub *ps);

/* Remove the data that does not outlive the task, and give up on the
 * lookups that the task still waits for.
 */
void pubsub_task_exit (struct pubsub *ps, int rank);

/* Wait for data to be removed.  Shell 0 also removes the data that does not
 * outlive the job.
 */
void pubsub_shell_exit (struct pubsub *ps);

pmix_status_t pubsub_publish_server_cb (const pmix_proc_t *proc,
                                        const pmix_info_t info[],
                                        size_t ninfo,
                                        pmix_op_cbfunc_t cbfunc,
                                        void *cbdata);

pmix_status_t pubsub_lookup_server_cb (const pmix_proc_t *proc,
                                       char **keys,
                                       const pmix_info_t info[],
                                       size_t ninfo,
                                       pmix_lookup_cbfunc_t cbfunc,
                                       void *cbdata);

pmix_status_t pubsub_unpublish_server_cb (const pmix_proc_t *proc,
                                          char **keys,
                                          const pmix_info_t info[],
                                          size_t ninfo,
                                          pmix_op_cbfunc_t cbfunc,
                                          void *cbdata);

#endif // _PX_PUBSUB_H

// vi:ts=4 sw=4 expandtab
