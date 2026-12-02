/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
 \************************************************************/

/* pubsub.c - publish, look up, and unpublish data
 *
 * Each argument is a step:
 *
 *   [+]RANK:OP:KEY[=VALUE][/KEY[=VALUE]...][,OPTION=VALUE...]
 *
 * RANK is a rank, or * for all ranks.  All ranks fence before each step, but
 * not if the step starts with '+'.  The rank prints the result.
 *
 *   pub      publish strings
 *   pubbin   publish VALUE as a byte object
 *   get      look up without waiting
 *   wait     look up with PMIX_WAIT
 *   unpub    unpublish, all data if KEY is empty
 *
 * Options are range, persist, pset, timeout, want (number of keys to
 * wait for), and delay (seconds to sleep before the operation).
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <pmix.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <unistd.h>

#include "log.h"

#ifndef PMIX_PSET_NAME
#define PMIX_PSET_NAME "pmix.pset.nm"
#endif

#define MAX_KEYS 8
#define MAX_INFO 16

struct step {
    char *op;
    char *keys[MAX_KEYS + 1];
    char *values[MAX_KEYS];
    int nkeys;
    pmix_info_t info[MAX_INFO];
    size_t ninfo;
    double delay;
};

static pmix_data_range_t parse_range (const char *s)
{
    if (!strcmp (s, "proc"))
        return PMIX_RANGE_PROC_LOCAL;
    if (!strcmp (s, "local"))
        return PMIX_RANGE_LOCAL;
    if (!strcmp (s, "nspace"))
        return PMIX_RANGE_NAMESPACE;
    if (!strcmp (s, "session"))
        return PMIX_RANGE_SESSION;
    if (!strcmp (s, "global"))
        return PMIX_RANGE_GLOBAL;
    if (!strcmp (s, "rm"))
        return PMIX_RANGE_RM;
    log_msg_exit ("unknown range %s", s);
}

static pmix_persistence_t parse_persist (const char *s)
{
    if (!strcmp (s, "indef"))
        return PMIX_PERSIST_INDEF;
    if (!strcmp (s, "first"))
        return PMIX_PERSIST_FIRST_READ;
    if (!strcmp (s, "proc"))
        return PMIX_PERSIST_PROC;
    if (!strcmp (s, "app"))
        return PMIX_PERSIST_APP;
    if (!strcmp (s, "session"))
        return PMIX_PERSIST_SESSION;
    log_msg_exit ("unknown persistence %s", s);
}

static void add_info (struct step *step,
                      const char *key,
                      const void *data,
                      pmix_data_type_t type)
{
    if (step->ninfo == MAX_INFO)
        log_msg_exit ("too many options");
    PMIX_INFO_LOAD (&step->info[step->ninfo], key, data, type);
    step->ninfo++;
}

static void parse_option (struct step *step, char *s)
{
    char *value = strchr (s, '=');

    if (!value)
        log_msg_exit ("option %s has no value", s);
    *value++ = '\0';
    if (!strcmp (s, "range")) {
        pmix_data_range_t range = parse_range (value);
        add_info (step, PMIX_RANGE, &range, PMIX_DATA_RANGE);
    }
    else if (!strcmp (s, "persist")) {
        pmix_persistence_t persist = parse_persist (value);
        add_info (step, PMIX_PERSISTENCE, &persist, PMIX_PERSIST);
    }
    else if (!strcmp (s, "pset"))
        add_info (step, PMIX_PSET_NAME, value, PMIX_STRING);
    else if (!strcmp (s, "timeout")) {
        int timeout = atoi (value);
        add_info (step, PMIX_TIMEOUT, &timeout, PMIX_INT);
    }
    else if (!strcmp (s, "want")) {
        int want = atoi (value);
        add_info (step, PMIX_WAIT, &want, PMIX_INT);
    }
    else if (!strcmp (s, "delay"))
        step->delay = strtod (value, NULL);
    else
        log_msg_exit ("unknown option %s", s);
}

/* Parse what comes after RANK:.  The strings belong to 's'.
 */
static void parse_step (struct step *step, char *s)
{
    char *options;
    char *save;
    char *tok;

    memset (step, 0, sizeof (*step));
    step->op = s;
    if (!(s = strchr (s, ':')))
        log_msg_exit ("step %s has no operation", step->op);
    *s++ = '\0';
    if ((options = strchr (s, ',')))
        *options++ = '\0';
    while ((tok = strtok_r (s, "/", &save))) {
        if (step->nkeys == MAX_KEYS)
            log_msg_exit ("too many keys");
        if ((step->values[step->nkeys] = strchr (tok, '=')))
            *step->values[step->nkeys]++ = '\0';
        step->keys[step->nkeys++] = tok;
        s = NULL;
    }
    if (options) {
        while ((tok = strtok_r (options, ",", &save))) {
            parse_option (step, tok);
            options = NULL;
        }
    }
}

static void publish (struct step *step, int n, bool binary)
{
    int rc;

    for (int i = 0; i < step->nkeys; i++) {
        if (binary) {
            pmix_byte_object_t bo = {
                .bytes = step->values[i],
                .size = strlen (step->values[i]),
            };
            add_info (step, step->keys[i], &bo, PMIX_BYTE_OBJECT);
        }
        else
            add_info (step, step->keys[i], step->values[i], PMIX_STRING);
    }
    rc = PMIx_Publish (step->info, step->ninfo);
    log_msg ("step %d: %s", n, PMIx_Error_string (rc));
}

static void lookup (struct step *step, int n, bool wait)
{
    pmix_pdata_t pdata[MAX_KEYS];
    bool flag = true;
    int rc;

    if (wait)
        add_info (step, PMIX_WAIT, &flag, PMIX_BOOL);
    for (int i = 0; i < step->nkeys; i++) {
        PMIX_PDATA_CONSTRUCT (&pdata[i]);
        strncpy (pdata[i].key, step->keys[i], PMIX_MAX_KEYLEN);
    }
    rc = PMIx_Lookup (pdata, step->nkeys, step->info, step->ninfo);
    log_msg ("step %d: %s", n, PMIx_Error_string (rc));
    for (int i = 0; i < step->nkeys; i++) {
        pmix_value_t *value = &pdata[i].value;

        if (value->type == PMIX_STRING)
            log_msg ("step %d: %s=%s from %d",
                     n,
                     pdata[i].key,
                     value->data.string,
                     pdata[i].proc.rank);
        else if (value->type == PMIX_BYTE_OBJECT)
            log_msg ("step %d: %s=%.*s (%zu bytes) from %d",
                     n,
                     pdata[i].key,
                     (int)value->data.bo.size,
                     value->data.bo.bytes,
                     value->data.bo.size,
                     pdata[i].proc.rank);
        PMIX_PDATA_DESTRUCT (&pdata[i]);
    }
}

static void unpublish (struct step *step, int n)
{
    int rc;

    rc = PMIx_Unpublish (step->nkeys > 0 ? step->keys : NULL,
                         step->info,
                         step->ninfo);
    log_msg ("step %d: %s", n, PMIx_Error_string (rc));
}

static void run_step (char *s, int n)
{
    struct step step;

    parse_step (&step, s);
    if (step.delay > 0)
        usleep (step.delay * 1E6);
    if (!strcmp (step.op, "pub"))
        publish (&step, n, false);
    else if (!strcmp (step.op, "pubbin"))
        publish (&step, n, true);
    else if (!strcmp (step.op, "get"))
        lookup (&step, n, false);
    else if (!strcmp (step.op, "wait"))
        lookup (&step, n, true);
    else if (!strcmp (step.op, "unpub"))
        unpublish (&step, n);
    else
        log_msg_exit ("unknown operation %s", step.op);
    for (size_t i = 0; i < step.ninfo; i++)
        PMIX_INFO_DESTRUCT (&step.info[i]);
}

int main (int argc, char **argv)
{
    pmix_proc_t self;
    pmix_proc_t all;
    char name[512];
    int rc;

    if ((rc = PMIx_Init (&self, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Init: %s", PMIx_Error_string (rc));
    snprintf (name, sizeof (name), "%d", self.rank);
    log_init (name);
    PMIX_PROC_LOAD (&all, self.nspace, PMIX_RANK_WILDCARD);

    for (int i = 1; i < argc; i++) {
        char *s = argv[i];
        char *op;

        if (*s == '+')
            s++;
        else if ((rc = PMIx_Fence (&all, 1, NULL, 0)) != PMIX_SUCCESS)
            log_msg_exit ("PMIx_Fence: %s", PMIx_Error_string (rc));
        if (!(op = strchr (s, ':')))
            log_msg_exit ("step %s has no rank", s);
        if (*s == '*' || strtoul (s, NULL, 10) == self.rank)
            run_step (op + 1, i);
    }
    if ((rc = PMIx_Finalize (NULL, 0)))
        log_msg_exit ("PMIx_Finalize: %s", PMIx_Error_string (rc));
    return 0;
}

// vi:ts=4 sw=4 expandtab
