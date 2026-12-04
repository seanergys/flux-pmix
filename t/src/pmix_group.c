/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
 \************************************************************/

/* pmix_group.c - construct and destruct PMIx groups
 *
 * Usage: pmix_group [--procs=IDSET] [--count=N] [--name=NAME] [--info]
 *        [--expect-status=STATUS]
 *
 * The procs in IDSET construct N groups, one after the other.  Each
 * asks for a context ID.  Each member prints a line for each group:
 *
 *   NAME.I: ctxid=0x... members=IDSET
 *
 * The test compares the lines of the members.
 *
 * With --info, each member puts its rank under PMIX_GROUP_LOCAL_CID in
 * PMIX_GROUP_INFO.  The servers store it, qualified by the context ID.
 * With --check-info, each member also gets the value of each member and
 * checks it.  Open MPI uses this to learn the local context IDs of its
 * peers.  openpmix 4.2 and 5.0 clients store the value without its
 * qualifier when they receive it, so the get fails with these clients,
 * under PRRTE too.
 *
 * With --expect-status, the construct must fail with STATUS.  The
 * program prints "NAME: STATUS" and exits 0.  The status is compared
 * by code, since PMIx_Error_string() of openpmix 4.2.3 and earlier
 * gives other names, such as "NOT-SUPPORTED".
 *
 * With --wildcard, the list of members is the wildcard rank.  With
 * --same-id, all groups have the ID NAME.  With --then=IDSET, the procs in
 * IDSET construct one more group after that.  The two sets can overlap.
 *
 * Procs that are not in IDSET do not take part.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <pmix.h>
#include <pmix_version.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <flux/optparse.h>
#include <flux/idset.h>

#include "src/common/libutil/strlcpy.h"

#include "log.h"

#if PMIX_NUMERIC_VERSION < 0x00040000

int main (int argc, char **argv)
{
    fprintf (stderr, "PMIx groups need a 4.0 or later client\n");
    return 77;
}

#else

const char *opt_usage = "[OPTIONS]";

static struct optparse_option opts[] = {
    { .name = "procs", .has_arg = 1, .arginfo = "IDSET",
      .usage = "Construct over these ranks (default=all)",
    },
    { .name = "count", .has_arg = 1, .arginfo = "N",
      .usage = "Construct N groups, one after the other (default=1)",
    },
    { .name = "name", .has_arg = 1, .arginfo = "NAME",
      .usage = "Group ID prefix (default=grp)",
    },
    { .name = "info", .has_arg = 0,
      .usage = "Exchange PMIX_GROUP_LOCAL_CID in PMIX_GROUP_INFO",
    },
    { .name = "check-info", .has_arg = 0,
      .usage = "With --info, get PMIX_GROUP_LOCAL_CID of each member",
    },
    { .name = "then", .has_arg = 1, .arginfo = "IDSET",
      .usage = "Construct one more group over these ranks",
    },
    { .name = "same-id", .has_arg = 0,
      .usage = "Use the same ID for each group",
    },
    { .name = "wildcard", .has_arg = 0,
      .usage = "Name all ranks with the wildcard rank",
    },
    { .name = "no-context-id", .has_arg = 0,
      .usage = "Do not ask for a context ID",
    },
    { .name = "add-members", .has_arg = 0,
      .usage = "Ask to add rank 0 with PMIX_GROUP_ADD_MEMBERS",
    },
    { .name = "expect-status", .has_arg = 1, .arginfo = "STATUS",
      .usage = "The construct must fail with this status",
    },
    OPTPARSE_TABLE_END,
};

static pmix_proc_t self;

static const struct {
    const char *name;
    pmix_status_t status;
} statustab[] = {
    { "PMIX_ERR_NOT_SUPPORTED", PMIX_ERR_NOT_SUPPORTED },
    { "PMIX_ERR_BAD_PARAM", PMIX_ERR_BAD_PARAM },
};

static pmix_status_t status_decode (const char *name)
{
    for (size_t i = 0; i < sizeof (statustab) / sizeof (statustab[0]); i++) {
        if (!strcmp (statustab[i].name, name))
            return statustab[i].status;
    }
    log_msg_exit ("unknown status %s", name);
}

/* Load info with PMIX_GROUP_INFO, an array with PMIX_GROUP_LOCAL_CID
 * set to value.
 */
static void group_info_load (pmix_info_t *info, size_t value)
{
    pmix_data_array_t darray;
    pmix_info_t *array;

    PMIX_INFO_CREATE (array, 1);
    PMIX_INFO_LOAD (&array[0], PMIX_GROUP_LOCAL_CID, &value, PMIX_SIZE);
    darray.type = PMIX_INFO;
    darray.size = 1;
    darray.array = array;
    PMIX_INFO_LOAD (info, PMIX_GROUP_INFO, &darray, PMIX_DATA_ARRAY);
    PMIX_INFO_FREE (array, 1);
}

/* Get PMIX_GROUP_LOCAL_CID of proc, qualified by ctxid.
 */
static void check_local_cid (const pmix_proc_t *proc, size_t ctxid)
{
    pmix_info_t info[1];
    pmix_value_t *val = NULL;
    size_t got;
    int rc;

    PMIX_INFO_LOAD (&info[0], PMIX_GROUP_CONTEXT_ID, &ctxid, PMIX_SIZE);
    PMIX_INFO_SET_QUALIFIER (&info[0]);
    rc = PMIx_Get (proc, PMIX_GROUP_LOCAL_CID, info, 1, &val);
    if (rc != PMIX_SUCCESS)
        log_msg_exit ("%d: PMIx_Get %d %s ctxid=%#zx: %s",
                      self.rank,
                      proc->rank,
                      PMIX_GROUP_LOCAL_CID,
                      ctxid,
                      PMIx_Error_string (rc));
    if (val->type != PMIX_SIZE)
        log_msg_exit ("%d: %s of %d has type %d",
                      self.rank,
                      PMIX_GROUP_LOCAL_CID,
                      proc->rank,
                      val->type);
    got = val->data.size;
    if (got != proc->rank)
        log_msg_exit ("%d: %s of %d is %zu",
                      self.rank,
                      PMIX_GROUP_LOCAL_CID,
                      proc->rank,
                      got);
    PMIX_VALUE_RELEASE (val);
    PMIX_INFO_DESTRUCT (&info[0]);
}

static char *members_encode (const pmix_info_t *results, size_t nresults)
{
    struct idset *ids;
    char *s = NULL;

    if (!(ids = idset_create (0, IDSET_FLAG_AUTOGROW)))
        log_err_exit ("idset_create");
    for (size_t i = 0; i < nresults; i++) {
        if (PMIX_CHECK_KEY (&results[i], PMIX_GROUP_MEMBERSHIP)
            && results[i].value.type == PMIX_DATA_ARRAY) {
            pmix_data_array_t *darray = results[i].value.data.darray;
            pmix_proc_t *procs = darray->array;
            for (size_t j = 0; j < darray->size; j++) {
                if (idset_set (ids, procs[j].rank) < 0)
                    log_err_exit ("idset_set");
            }
        }
    }
    if (idset_count (ids) > 0)
        s = idset_encode (ids, IDSET_FLAG_RANGE);
    else
        s = strdup ("none");
    idset_destroy (ids);
    return s;
}

/* Construct and destruct one group.
 */
static void run_group (optparse_t *p, const char *grp, struct idset *ids)
{
    const char *expect = optparse_get_str (p, "expect-status", NULL);
    bool info_opt = optparse_hasopt (p, "info");
    bool wildcard = optparse_hasopt (p, "wildcard");
    bool want_ctxid = !optparse_hasopt (p, "no-context-id");
    pmix_proc_t *procs;
    size_t nprocs = wildcard ? 1 : idset_count (ids);
    pmix_info_t info[3];
    size_t ninfo = 0;
    pmix_info_t *results = NULL;
    size_t nresults = 0;
    size_t ctxid = 0;
    bool have_ctxid = false;
    unsigned int r = idset_first (ids);
    char *members;
    int rc;

    PMIX_PROC_CREATE (procs, nprocs);
    for (size_t i = 0; i < nprocs; i++) {
        PMIX_PROC_LOAD (&procs[i],
                        self.nspace,
                        wildcard ? PMIX_RANK_WILDCARD : r);
        r = idset_next (ids, r);
    }
    if (want_ctxid) {
        PMIX_INFO_LOAD (&info[ninfo++],
                        PMIX_GROUP_ASSIGN_CONTEXT_ID,
                        NULL,
                        PMIX_BOOL);
    }
    if (info_opt)
        group_info_load (&info[ninfo++], self.rank);
    if (optparse_hasopt (p, "add-members")) {
        pmix_proc_t proc;
        pmix_data_array_t darray = {
            .type = PMIX_PROC,
            .size = 1,
            .array = &proc,
        };
        PMIX_PROC_LOAD (&proc, self.nspace, 0);
        PMIX_INFO_LOAD (&info[ninfo++],
                        PMIX_GROUP_ADD_MEMBERS,
                        &darray,
                        PMIX_DATA_ARRAY);
    }
    rc = PMIx_Group_construct (grp,
                               procs,
                               nprocs,
                               info,
                               ninfo,
                               &results,
                               &nresults);
    for (size_t j = 0; j < ninfo; j++)
        PMIX_INFO_DESTRUCT (&info[j]);
    if (expect) {
        if (rc != status_decode (expect))
            log_msg_exit ("%d: %s: %s, expected %s",
                          self.rank,
                          grp,
                          PMIx_Error_string (rc),
                          expect);
        if (self.rank == idset_first (ids))
            printf ("%s: %s\n", grp, expect);
        goto done;
    }
    if (rc != PMIX_SUCCESS)
        log_msg_exit ("%d: PMIx_Group_construct %s: %s",
                      self.rank,
                      grp,
                      PMIx_Error_string (rc));
    for (size_t j = 0; j < nresults; j++) {
        if (PMIX_CHECK_KEY (&results[j], PMIX_GROUP_CONTEXT_ID)) {
            ctxid = results[j].value.data.size;
            have_ctxid = true;
        }
    }
    if (want_ctxid && !have_ctxid)
        log_msg_exit ("%d: %s: no context ID", self.rank, grp);
    members = members_encode (results, nresults);
    printf ("%s: ctxid=%#zx members=%s\n", grp, ctxid, members);
    fflush (stdout);
    free (members);
    if (info_opt && optparse_hasopt (p, "check-info")) {
        for (r = idset_first (ids);
             r != IDSET_INVALID_ID;
             r = idset_next (ids, r)) {
            pmix_proc_t proc;
            PMIX_PROC_LOAD (&proc, self.nspace, r);
            check_local_cid (&proc, ctxid);
        }
    }
    PMIX_INFO_FREE (results, nresults);
    if ((rc = PMIx_Group_destruct (grp, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("%d: PMIx_Group_destruct %s: %s",
                      self.rank,
                      grp,
                      PMIx_Error_string (rc));
done:
    PMIX_PROC_FREE (procs, nprocs);
}

int main (int argc, char **argv)
{
    optparse_t *p;
    struct idset *ids = NULL;
    const char *name;
    int count;
    int rc;
    pmix_value_t *val;
    pmix_proc_t proc;

    log_init ("pmix_group");
    if (!(p = optparse_create ("pmix_group"))
        || optparse_add_option_table (p, opts) != OPTPARSE_SUCCESS
        || optparse_set (p, OPTPARSE_USAGE, opt_usage) != OPTPARSE_SUCCESS)
        log_msg_exit ("error setting up option parsing");
    if (optparse_parse_args (p, argc, argv) < 0)
        exit (1);
    name = optparse_get_str (p, "name", "grp");
    count = optparse_get_int (p, "count", 1);

    if ((rc = PMIx_Init (&self, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Init: %s", PMIx_Error_string (rc));

    PMIX_PROC_LOAD (&proc, self.nspace, PMIX_RANK_WILDCARD);
    if ((rc = PMIx_Get (&proc, PMIX_JOB_SIZE, NULL, 0, &val)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Get %s: %s", PMIX_JOB_SIZE, PMIx_Error_string (rc));
    unsigned int size = val->data.uint32;
    PMIX_VALUE_RELEASE (val);

    if (optparse_hasopt (p, "procs")) {
        if (!(ids = idset_decode (optparse_get_str (p, "procs", NULL))))
            log_msg_exit ("could not decode --procs");
    }
    else {
        if (!(ids = idset_create (size, 0))
            || idset_range_set (ids, 0, size - 1) < 0)
            log_msg_exit ("could not create idset");
    }
    for (int i = 0; i < count && idset_test (ids, self.rank); i++) {
        char grp[64];

        if (optparse_hasopt (p, "same-id"))
            snprintf (grp, sizeof (grp), "%s", name);
        else
            snprintf (grp, sizeof (grp), "%s.%d", name, i);
        run_group (p, grp, ids);
    }
    idset_destroy (ids);
    if (optparse_hasopt (p, "then")) {
        if (!(ids = idset_decode (optparse_get_str (p, "then", NULL))))
            log_msg_exit ("could not decode --then");
        if (idset_test (ids, self.rank))
            run_group (p, name, ids);
        idset_destroy (ids);
    }
    if ((rc = PMIx_Finalize (NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Finalize: %s", PMIx_Error_string (rc));
    optparse_destroy (p);
    log_fini ();
    return 0;
}

#endif

// vi:ts=4 sw=4 expandtab
