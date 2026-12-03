/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

#ifndef _PX_PSET_H
#define _PX_PSET_H

#include <jansson.h>
#include <pmix.h>
#include <flux/shell.h>

/* openpmix 3.2 does not have these keys, but a newer client can use them
 * in a query with a 3.2 server.
 */
/* The openpmix of the DynRes project extends process sets for jobs that
 * change while they run.  Its Open MPI needs these extensions to start.
 */
#if defined(PMIX_QUERY_LAUNCH_PSET) && defined(PMIX_QUERY_PSET_SOURCE_OP)
#define HAVE_LAUNCH_PSET 1
#endif

#ifndef PMIX_PSET_NAME
#define PMIX_PSET_NAME "pmix.pset.nm"
#endif
#ifndef PMIX_QUERY_NUM_PSETS
#define PMIX_QUERY_NUM_PSETS "pmix.qry.psetnum"
#endif
#ifndef PMIX_QUERY_PSET_NAMES
#define PMIX_QUERY_PSET_NAMES "pmix.qry.psets"
#endif
#ifndef PMIX_QUERY_PSET_MEMBERSHIP
#define PMIX_QUERY_PSET_MEMBERSHIP "pmix.qry.pmems"
#endif

/* Create the list of process sets, from -o pmix.pset.NAME=RANKS.
 * On error, log a message and return NULL.  Call this at shell.init.
 */
struct psets *psets_create (flux_shell_t *shell);
void psets_destroy (struct psets *psets);

/* Tell the openpmix server about the sets on the command line.  Call
 * this after the server is initialized and before any task starts.
 * Return 0 on success, -1 on failure with error logged.
 */
int psets_register (struct psets *psets);

/* The result of psets_define().  This is a PMIx status.
 */
typedef void (*psets_define_f)(pmix_status_t status, void *arg);

/* Define a process set on all shells of the job, and then call cb.
 * The order of the members is kept.  A set can be empty.  The optional
 * attrs is a JSON object that is kept with the set on all shells.
 * If this function returns -1, it does not call cb.
 */
int psets_define (struct psets *psets,
                  const char *name,
                  const pmix_proc_t *members,
                  size_t nmembers,
                  json_t *attrs,
                  psets_define_f cb,
                  void *arg);

int psets_count (struct psets *psets);

/* Return a comma separated list of the names.  The caller must free it.
 */
char *psets_names (struct psets *psets);

#if HAVE_LAUNCH_PSET
/* Return the name of the set that 'proc' was launched in, or NULL if there
 * is none.
 */
const char *psets_launch (struct psets *psets, const pmix_proc_t *proc);

/* Get the operation that made a set, PMIX_PSETOP_*.
 * Return 0 on success, or -1 if there is no set with this name.
 */
int psets_source_op (struct psets *psets, const char *name, uint8_t *op);
#endif

/* Find a set by name.  Return 0 on success, or -1 if there is no set with
 * this name.  The members are valid until the next call to this module.
 */
int psets_lookup (struct psets *psets,
                  const char *name,
                  const pmix_proc_t **members,
                  size_t *nmembers);

#endif // _PX_PSET_H

// vi:ts=4 sw=4 expandtab
