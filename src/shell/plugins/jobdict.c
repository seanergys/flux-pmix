/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* jobdict.c - call the jobdict shell plugin in flux-core
 *
 * The jobdict plugin has no C interface.  Other plugins use it through
 * the plugin stack.  See flux-shell-plugins(7).
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <inttypes.h>
#include <flux/core.h>
#include <flux/shell.h>

#include "jobdict.h"

int jobdict_call (flux_shell_t *shell,
                  const char *topic,
                  flux_plugin_arg_t **argsp,
                  const char *fmt,
                  ...)
{
    flux_plugin_arg_t *args;
    const char *errmsg = NULL;
    va_list ap;
    int rc;

    if (!(args = flux_plugin_arg_create ())) {
        shell_warn ("%s: error creating args", topic);
        return -1;
    }
    va_start (ap, fmt);
    rc = flux_plugin_arg_vpack (args, FLUX_PLUGIN_ARG_IN, fmt, ap);
    va_end (ap);
    if (rc < 0) {
        shell_warn ("%s: error packing args", topic);
        goto error;
    }
    if (flux_shell_plugstack_call (shell, topic, args) < 0) {
        (void)flux_plugin_arg_unpack (args,
                                      FLUX_PLUGIN_ARG_OUT,
                                      "{s:s}",
                                      "errmsg", &errmsg);
        shell_warn ("%s: %s", topic, errmsg ? errmsg : "failed");
        goto error;
    }
    if (argsp)
        *argsp = args;
    else
        flux_plugin_arg_destroy (args);
    return 0;
error:
    flux_plugin_arg_destroy (args);
    return -1;
}

int jobdict_create (flux_shell_t *shell, const char *name, int k)
{
    flux_plugin_arg_t *args;
    const char *s = NULL;

    if (jobdict_call (shell,
                      "jobdict.create",
                      &args,
                      "{s:s s:i}",
                      "name", name,
                      "k", k) < 0)
        return -1;
    /* flux_shell_plugstack_call() succeeds when no plugin handles the
     * topic.  The jobdict plugin sets name in the OUT args to show that
     * it handled jobdict.create.  If name is not set, the flux-shell has
     * no jobdict plugin.  flux-core 0.91.0 added it.
     */
    (void)flux_plugin_arg_unpack (args,
                                  FLUX_PLUGIN_ARG_OUT,
                                  "{s:s}",
                                  "name", &s);
    if (!s) {
        shell_log_error ("jobdict plugin not found (need flux-core >= 0.91.0)");
        flux_plugin_arg_destroy (args);
        errno = ENOSYS;
        return -1;
    }
    flux_plugin_arg_destroy (args);
    return 0;
}

/* The maximum length of a rank set in a tag.
 */
#define TAG_SET_MAX 64

/* 64-bit FNV-1a.
 */
static uint64_t hash_str (const char *s)
{
    uint64_t h = 0xcbf29ce484222325ULL;

    while (*s) {
        h ^= (unsigned char)*s++;
        h *= 0x100000001b3ULL;
    }
    return h;
}

char *jobdict_tag_set (const char *set)
{
    char *s;

    if (strlen (set) <= TAG_SET_MAX)
        return strdup (set);
    if (asprintf (&s, "#%016" PRIx64, hash_str (set)) < 0)
        return NULL;
    return s;
}

// vi:ts=4 sw=4 expandtab
