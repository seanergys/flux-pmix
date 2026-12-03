/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* mpi_pset.c - make a communicator from a process set
 *
 * usage: mpi_pset NAME
 *
 * Rank 0 prints the names of all sets.  Each member of the set NAME prints
 * its rank in the communicator.  The barrier at the end keeps the other ranks
 * until the members are done.  Open MPI 6 prints a warning about shared memory
 * if a rank that is not a member exits too early.
 *
 * Without Sessions support, the program exits with 77.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Open MPI 5 cannot make a group from a set that the host defines.
 */
#if (defined(OMPI_MAJOR_VERSION) && OMPI_MAJOR_VERSION < 6) \
    || (!defined(OMPI_MAJOR_VERSION) && MPI_VERSION < 4)

int main (int argc, char **argv)
{
    fprintf (stderr, "this MPI does not support this test\n");
    return 77; // skip
}

#else

static void check (int rc, const char *what)
{
    char s[MPI_MAX_ERROR_STRING];
    int len;

    if (rc != MPI_SUCCESS) {
        MPI_Error_string (rc, s, &len);
        fprintf (stderr, "%s: %s\n", what, s);
        exit (1);
    }
}

int main (int argc, char **argv)
{
    MPI_Session session;
    MPI_Group group, world;
    MPI_Comm comm;
    MPI_Comm wcomm;
    int n, rank, wrank, size, sum = 0;

    if (argc != 2) {
        fprintf (stderr, "usage: mpi_pset NAME\n");
        return 1;
    }
    if (!strcmp (argv[1], "--probe"))
        return 0;
    check (MPI_Session_init (MPI_INFO_NULL, MPI_ERRORS_RETURN, &session),
           "MPI_Session_init");
    check (MPI_Session_get_num_psets (session, MPI_INFO_NULL, &n),
           "MPI_Session_get_num_psets");
    check (MPI_Group_from_session_pset (session, "mpi://WORLD", &world),
           "MPI_Group_from_session_pset mpi://WORLD");
    check (MPI_Comm_create_from_group (world,
                                       "flux.world",
                                       MPI_INFO_NULL,
                                       MPI_ERRORS_RETURN,
                                       &wcomm),
           "MPI_Comm_create_from_group mpi://WORLD");
    MPI_Group_rank (world, &wrank);
    for (int i = 0; wrank == 0 && i < n; i++) {
        char name[MPI_MAX_PSET_NAME_LEN];
        int len = sizeof (name);
        check (MPI_Session_get_nth_pset (session, MPI_INFO_NULL, i, &len, name),
               "MPI_Session_get_nth_pset");
        printf ("pset %d: %s\n", i, name);
    }
    check (MPI_Group_from_session_pset (session, argv[1], &group),
           "MPI_Group_from_session_pset");
    MPI_Group_rank (group, &rank);
    if (rank != MPI_UNDEFINED) {
        check (MPI_Comm_create_from_group (group,
                                           "flux.pset",
                                           MPI_INFO_NULL,
                                           MPI_ERRORS_RETURN,
                                           &comm),
               "MPI_Comm_create_from_group");
        MPI_Comm_size (comm, &size);
        check (MPI_Allreduce (&wrank, &sum, 1, MPI_INT, MPI_SUM, comm),
               "MPI_Allreduce");
        printf ("world %d is %d of %d in %s, sum %d\n",
                wrank,
                rank,
                size,
                argv[1],
                sum);
        MPI_Comm_free (&comm);
    }
    check (MPI_Barrier (wcomm), "MPI_Barrier");
    MPI_Comm_free (&wcomm);
    MPI_Group_free (&group);
    MPI_Group_free (&world);
    MPI_Session_finalize (&session);
    return 0;
}

#endif

// vi: ts=4 sw=4 expandtab
