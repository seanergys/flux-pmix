/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
 \************************************************************/

/* group.c - construct and destruct PMIx groups
 *
 * Each member asks for a context ID and contributes group info, like
 * Open MPI does in MPI_Comm_create_from_group().  Then it checks the
 * results: the members, the group info of each member, which it gets
 * with the context ID as a qualifier, and a key that each member put.
 * There is no fence, so only the construct can exchange them.
 *
 * Each member logs the context ID of each group, so that the test can
 * check that the members agree and that the IDs are unique.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <pmix.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <flux/optparse.h>
#include <flux/idset.h>

#include "src/common/libutil/strlcpy.h"

#include "log.h"

#if PMIX_NUMERIC_VERSION < 0x00050000

int main (int argc, char **argv)
{
    fprintf (stderr, "this client does not support groups\n");
    return 77; // skip
}

#else

const char *opt_usage = "[OPTIONS]";

static struct optparse_option opts[] = {
    { .name = "probe", .has_arg = 0,
      .usage = "Exit with 0 if this client supports groups, or 77 if not",
    },
    { .name = "procs", .has_arg = 1, .arginfo = "IDSET",
      .usage = "Set the members (default=all).  Ranks that are not in the"
               " set do not enter the construct.",
    },
    { .name = "wildcard", .has_arg = 0,
      .usage = "Name all ranks with the wildcard rank",
    },
    { .name = "id", .has_arg = 1, .arginfo = "NAME",
      .usage = "Set the group ID (default=test)",
    },
    { .name = "count", .has_arg = 1, .arginfo = "N",
      .usage = "Construct and destruct the group N times (default=1)",
    },
    { .name = "no-context-id", .has_arg = 0,
      .usage = "Do not ask for a context ID, and do not check group info",
    },
    { .name = "add-members", .has_arg = 0,
      .usage = "Set PMIX_GROUP_ADD_MEMBERS, which is not supported, and"
               " check that the construct fails",
    },
    OPTPARSE_TABLE_END,
};

static size_t local_cid (uint32_t rank, int iter)
{
    return 1000 * (iter + 1) + rank;
}

/* Get the size_t that a member contributed as group info.
 * The server finds the value for this context ID and sends it.  But a 5.x
 * client stores the value without the qualifier, and then does not find
 * it with the qualifier.  This also occurs with PRRTE.  Thus, with a 5.x
 * client, get the stored value without the qualifier.
 */
static void check_group_info (const pmix_proc_t *proc, size_t ctxid, int iter)
{
    pmix_info_t qual[1];
    pmix_value_t *vp;
    int rc;

    PMIX_INFO_LOAD (&qual[0], PMIX_GROUP_CONTEXT_ID, &ctxid, PMIX_SIZE);
    PMIX_INFO_SET_QUALIFIER (&qual[0]);
    rc = PMIx_Get (proc, PMIX_GROUP_LOCAL_CID, qual, 1, &vp);
#if PMIX_VERSION_MAJOR < 6
    if (rc == PMIX_ERR_NOT_FOUND)
        rc = PMIx_Get (proc, PMIX_GROUP_LOCAL_CID, NULL, 0, &vp);
#endif
    if (rc != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Get %s from rank %u: %s",
                      PMIX_GROUP_LOCAL_CID,
                      proc->rank,
                      PMIx_Error_string (rc));
    if (vp->type != PMIX_SIZE
        || vp->data.size != local_cid (proc->rank, iter))
        log_msg_exit ("PMIx_Get %s from rank %u: wrong value",
                      PMIX_GROUP_LOCAL_CID,
                      proc->rank);
    PMIX_VALUE_RELEASE (vp);
}

static void put_key (const pmix_proc_t *self)
{
    pmix_value_t v;
    char buf[64];
    int rc;

    snprintf (buf, sizeof (buf), "endpoint.%u", self->rank);
    v.type = PMIX_STRING;
    v.data.string = buf;
    if ((rc = PMIx_Put (PMIX_GLOBAL, "group.test", &v)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Put: %s", PMIx_Error_string (rc));
    if ((rc = PMIx_Commit ()) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Commit: %s", PMIx_Error_string (rc));
}

static void check_key (const pmix_proc_t *proc)
{
    pmix_value_t *vp;
    char buf[64];
    int rc;

    snprintf (buf, sizeof (buf), "endpoint.%u", proc->rank);
    rc = PMIx_Get (proc, "group.test", NULL, 0, &vp);
    if (rc != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Get group.test from rank %u: %s",
                      proc->rank,
                      PMIx_Error_string (rc));
    if (vp->type != PMIX_STRING || strcmp (vp->data.string, buf) != 0)
        log_msg_exit ("PMIx_Get group.test from rank %u: wrong value",
                      proc->rank);
    PMIX_VALUE_RELEASE (vp);
}

/* Check the members in the results.  They must be in rank order.
 */
static void check_members (const pmix_info_t *info,
                           const pmix_proc_t *members,
                           size_t nmembers)
{
    const pmix_data_array_t *a = info->value.data.darray;
    const pmix_proc_t *procs;

    if (info->value.type != PMIX_DATA_ARRAY
        || a->type != PMIX_PROC
        || a->size != nmembers)
        log_msg_exit ("wrong number of members in the results");
    procs = a->array;
    for (size_t i = 0; i < nmembers; i++) {
        if (procs[i].rank != members[i].rank)
            log_msg_exit ("wrong member in the results");
    }
}

static void group_test (optparse_t *p,
                        const pmix_proc_t *self,
                        const pmix_proc_t *members,
                        size_t nmembers,
                        int iter)
{
    const char *id = optparse_get_str (p, "id", "test");
    bool assign = !optparse_hasopt (p, "no-context-id");
    bool add = optparse_hasopt (p, "add-members");
    pmix_proc_t wild;
    pmix_info_t info[2];
    size_t ninfo = 0;
    pmix_info_t *results = NULL;
    size_t nresults = 0;
    size_t ctxid = 0;
    bool found_members = false;
    int rc;

    if (assign) {
        pmix_data_array_t array;
        size_t cid = local_cid (self->rank, iter);

        PMIX_INFO_LOAD (&info[ninfo],
                        PMIX_GROUP_ASSIGN_CONTEXT_ID,
                        NULL,
                        PMIX_BOOL);
        ninfo++;
        PMIX_DATA_ARRAY_CONSTRUCT (&array, 1, PMIX_INFO);
        PMIX_INFO_LOAD ((pmix_info_t *)array.array,
                        PMIX_GROUP_LOCAL_CID,
                        &cid,
                        PMIX_SIZE);
        PMIX_INFO_LOAD (&info[ninfo],
                        PMIX_GROUP_INFO,
                        &array,
                        PMIX_DATA_ARRAY);
        PMIX_DATA_ARRAY_DESTRUCT (&array);
        ninfo++;
    }
    else if (add) {
        pmix_data_array_t array;

        PMIX_DATA_ARRAY_CONSTRUCT (&array, 1, PMIX_PROC);
        PMIX_LOAD_PROCID ((pmix_proc_t *)array.array, self->nspace, 0);
        PMIX_INFO_LOAD (&info[ninfo],
                        PMIX_GROUP_ADD_MEMBERS,
                        &array,
                        PMIX_DATA_ARRAY);
        PMIX_DATA_ARRAY_DESTRUCT (&array);
        ninfo++;
    }
    PMIX_LOAD_PROCID (&wild, self->nspace, PMIX_RANK_WILDCARD);
    if (optparse_hasopt (p, "wildcard"))
        rc = PMIx_Group_construct (id, &wild, 1, info, ninfo,
                                   &results, &nresults);
    else
        rc = PMIx_Group_construct (id, members, nmembers, info, ninfo,
                                   &results, &nresults);
    if (add) {
        if (rc == PMIX_SUCCESS)
            log_msg_exit ("PMIx_Group_construct did not fail");
        log_msg ("PMIx_Group_construct failed: %s", PMIx_Error_string (rc));
        return;
    }
    if (rc != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Group_construct: %s", PMIx_Error_string (rc));
    for (size_t i = 0; i < nresults; i++) {
        if (!strcmp (results[i].key, PMIX_GROUP_CONTEXT_ID)) {
            PMIX_VALUE_GET_NUMBER (rc, &results[i].value, ctxid, size_t);
            if (rc != PMIX_SUCCESS)
                log_msg_exit ("context ID is not a number");
        }
        else if (!strcmp (results[i].key, PMIX_GROUP_MEMBERSHIP)) {
            check_members (&results[i], members, nmembers);
            found_members = true;
        }
    }
    if (!found_members)
        log_msg_exit ("no members in the results");
    if (assign) {
        if (ctxid == 0)
            log_msg_exit ("no context ID in the results");
        log_msg ("group=%s iter=%d ctxid=%zu", id, iter, ctxid);
        for (size_t i = 0; i < nmembers; i++)
            check_group_info (&members[i], ctxid, iter);
    }
    for (size_t i = 0; i < nmembers; i++)
        check_key (&members[i]);
    if (results)
        PMIX_INFO_FREE (results, nresults);
    if ((rc = PMIx_Group_destruct (id, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Group_destruct: %s", PMIx_Error_string (rc));
}

int main (int argc, char **argv)
{
    optparse_t *p;
    int optindex;
    pmix_proc_t self;
    pmix_proc_t wild;
    pmix_value_t *valp;
    uint32_t size;
    struct idset *ids;
    unsigned int rank;
    const char *s;
    pmix_proc_t *members;
    size_t nmembers;
    char name[512];
    int rc;

    if (!(p = optparse_create ("group"))
        || optparse_add_option_table (p, opts) != OPTPARSE_SUCCESS
        || optparse_set (p, OPTPARSE_USAGE, opt_usage) != OPTPARSE_SUCCESS)
        log_msg_exit ("error setting up option parsing");
    if ((optindex = optparse_parse_args (p, argc, argv)) < 0)
        return 1;
    if (optindex != argc) {
        optparse_print_usage (p);
        return 1;
    }
    if (optparse_hasopt (p, "probe"))
        return 0;

    if ((rc = PMIx_Init (&self, NULL, 0)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Init: %s", PMIx_Error_string (rc));
    snprintf (name, sizeof (name), "%s.%d", self.nspace, self.rank);
    log_init (name);

    PMIX_LOAD_PROCID (&wild, self.nspace, PMIX_RANK_WILDCARD);
    if ((rc = PMIx_Get (&wild, PMIX_JOB_SIZE, NULL, 0, &valp)) != PMIX_SUCCESS)
        log_msg_exit ("PMIx_Get %s: %s", PMIX_JOB_SIZE, PMIx_Error_string (rc));
    size = valp->data.uint32;
    PMIX_VALUE_RELEASE (valp);

    if ((s = optparse_get_str (p, "procs", NULL)))
        ids = idset_decode (s);
    else if ((ids = idset_create (size, 0))
             && idset_range_set (ids, 0, size - 1) < 0)
        log_msg_exit ("error creating idset");
    if (!ids)
        log_msg_exit ("error creating idset");
    nmembers = idset_count (ids);
    if (!(members = calloc (nmembers, sizeof (*members))))
        log_msg_exit ("out of memory");
    rank = idset_first (ids);
    for (size_t i = 0; i < nmembers; i++) {
        PMIX_LOAD_PROCID (&members[i], self.nspace, rank);
        rank = idset_next (ids, rank);
    }
    if (idset_test (ids, self.rank)) {
        int count = optparse_get_int (p, "count", 1);

        put_key (&self);
        for (int i = 0; i < count; i++)
            group_test (p, &self, members, nmembers, i);
        log_msg ("completed %d groups with %zu members", count, nmembers);
    }
    idset_destroy (ids);
    free (members);

    if ((rc = PMIx_Finalize (NULL, 0)))
        log_msg_exit ("PMIx_Finalize: %s", PMIx_Error_string (rc));
    optparse_destroy (p);
    return 0;
}

#endif // PMIX_NUMERIC_VERSION

// vi:ts=4 sw=4 expandtab
