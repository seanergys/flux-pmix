/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

#ifndef _PX_GROUP_H
#define _PX_GROUP_H

#include <stdbool.h>
#include <pmix.h>
#include <pmix_server.h>
#include <flux/shell.h>
#include "interthread.h"

/* The group callback needs an openpmix 4.2 server.
 */
#if PMIX_NUMERIC_VERSION >= 0x00040200
#define HAVE_PMIX_SERVER_GROUP 1

/* Create the context for group_server_cb().
 * This creates a jobdict named "pmix-group" with exchange tree fanout k.
 * A k of 0 selects the jobdict default.  Call this at shell.init.
 * If assign_ok is false, refuse to assign context IDs.  See group.c.
 * N.B. The pmix thread must not be running during create or destroy.
 */
struct group *group_create (flux_plugin_t *p,
                            struct interthread *it,
                            int k,
                            bool assign_ok);
void group_destroy (struct group *gr);

/* Server group callback registered with PMIx_server_init().
 */
pmix_status_t group_server_cb (pmix_group_operation_t op,
                               char *grpid,
                               const pmix_proc_t procs[],
                               size_t nprocs,
                               const pmix_info_t directives[],
                               size_t ndirs,
                               pmix_info_cbfunc_t cbfunc,
                               void *cbdata);

#endif // PMIX_NUMERIC_VERSION >= 0x00040200

#endif // _PX_GROUP_H

// vi:ts=4 sw=4 expandtab
