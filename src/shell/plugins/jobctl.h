/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

#ifndef _PX_JOBCTL_H
#define _PX_JOBCTL_H

#include <pmix.h>
#include <pmix_server.h>
#include <flux/shell.h>
#include "interthread.h"
#include "pset.h"

struct jobctl *jobctl_create (flux_shell_t *shell,
                              struct interthread *it,
                              struct psets *psets);
void jobctl_destroy (struct jobctl *jc);

/* Server job_control callback registered with PMIx_server_init().
 */
pmix_status_t jobctl_server_cb (const pmix_proc_t *requestor,
                                const pmix_proc_t targets[],
                                size_t ntargets,
                                const pmix_info_t directives[],
                                size_t ndirs,
                                pmix_info_cbfunc_t cbfunc,
                                void *cbdata);

#endif // _PX_JOBCTL_H

// vi:ts=4 sw=4 expandtab
