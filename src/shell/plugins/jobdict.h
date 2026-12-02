/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

#ifndef _PX_JOBDICT_H
#define _PX_JOBDICT_H

#include <flux/shell.h>

/* Call a jobdict topic through the plugin stack.
 * On success, return 0.  If argsp is set, the caller gets the args and
 * must destroy them.  On failure, log the errmsg from jobdict and
 * return -1.
 */
int jobdict_call (flux_shell_t *shell,
                  const char *topic,
                  flux_plugin_arg_t **argsp,
                  const char *fmt,
                  ...);

/* Create a jobdict with exchange tree fanout k.  A k of 0 selects the
 * jobdict default.  Return 0 on success.  On failure, log an error and
 * return -1.  Call this at shell.init.
 */
int jobdict_create (flux_shell_t *shell, const char *name, int k);

/* Shorten an encoded set of ranks for use in an exchange tag.  Return
 * a copy of the set, or a hash of it if it is long, for example the
 * node roots of a large communicator.  The caller must free the result.
 * Return NULL on failure.
 */
char *jobdict_tag_set (const char *set);

#endif // _PX_JOBDICT_H

// vi:ts=4 sw=4 expandtab
