/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* mpi_name.c - publish an MPI service name and look it up
 *
 * usage: mpi_name publish|lookup|all NAME
 *
 * Rank 0 publishes the port "port-of-NAME" and the last rank looks it up.
 * With "all", rank 0 also unpublishes the name at the end, and the last
 * rank checks that it is gone.
 */

#if HAVE_CONFIG_H
#include "config.h"
#endif
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>

static char port[MPI_MAX_PORT_NAME];

static void fail (const char *msg)
{
    fprintf (stderr, "%s\n", msg);
    MPI_Abort (MPI_COMM_WORLD, 1);
    exit (1);
}

static bool lookup (const char *name)
{
    char result[MPI_MAX_PORT_NAME];

    if (MPI_Lookup_name (name, MPI_INFO_NULL, result) != MPI_SUCCESS)
        return false;
    if (strcmp (result, port) != 0)
        fail ("lookup returned the wrong port");
    return true;
}

int main (int argc, char *argv[])
{
    int rank;
    int size;
    const char *op;
    const char *name;
    bool all;
    bool found = false;

    MPI_Init (&argc, &argv);
    MPI_Comm_rank (MPI_COMM_WORLD, &rank);
    MPI_Comm_size (MPI_COMM_WORLD, &size);
    MPI_Comm_set_errhandler (MPI_COMM_WORLD, MPI_ERRORS_RETURN);
    MPI_Comm_set_errhandler (MPI_COMM_SELF, MPI_ERRORS_RETURN);
    if (argc != 3)
        fail ("usage: mpi_name publish|lookup|all NAME");
    op = argv[1];
    name = argv[2];
    all = !strcmp (op, "all");
    snprintf (port, sizeof (port), "port-of-%s", name);

    if ((all || !strcmp (op, "publish")) && rank == 0) {
        if (MPI_Publish_name (name, MPI_INFO_NULL, port) != MPI_SUCCESS)
            fail ("MPI_Publish_name failed");
    }
    MPI_Barrier (MPI_COMM_WORLD);
    if ((all || !strcmp (op, "lookup")) && rank == size - 1) {
        found = lookup (name);
        printf ("%s %s\n", found ? "found" : "did not find", name);
    }
    MPI_Barrier (MPI_COMM_WORLD);
    if (all) {
        if (rank == 0) {
            if (MPI_Unpublish_name (name, MPI_INFO_NULL, port) != MPI_SUCCESS)
                fail ("MPI_Unpublish_name failed");
        }
        MPI_Barrier (MPI_COMM_WORLD);
        if (rank == size - 1 && lookup (name))
            fail ("the name is still there");
    }
    MPI_Finalize ();
    return 0;
}

// vi: ts=4 sw=4 expandtab
