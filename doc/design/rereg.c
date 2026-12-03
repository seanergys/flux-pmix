/************************************************************\
 * Copyright 2026 Lawrence Livermore National Security, LLC
 * (c.f. AUTHORS, NOTICE.LLNS, COPYING)
 *
 * This file is part of the Flux resource manager framework.
 * For details, see https://github.com/flux-framework.
 *
 * SPDX-License-Identifier: LGPL-3.0
\************************************************************/

/* Register a namespace again with more processes, and see what old and new
 * clients get.  "rereg" is the server, "rereg client OLD" a client. */
#include <pmix.h>
#include <pmix_server.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>
#include <sys/stat.h>
#define NS "testns"
static volatile int done;
static void opcb (pmix_status_t s, void *d) { if (s) printf ("server: op %s\n", PMIx_Error_string (s)); done = 1; }
static void waitop (int rc) { if (rc == PMIX_OPERATION_SUCCEEDED) return; if (rc) { printf ("server: rc %s\n", PMIx_Error_string (rc)); return; } while (!done) usleep (1000); done = 0; }
static pmix_status_t conn (const pmix_proc_t *p, void *o, pmix_op_cbfunc_t cb, void *d) { return PMIX_OPERATION_SUCCEEDED; }
static pmix_status_t fin (const pmix_proc_t *p, void *o, pmix_op_cbfunc_t cb, void *d) { return PMIX_OPERATION_SUCCEEDED; }
static pmix_status_t fence (const pmix_proc_t p[], size_t n, const pmix_info_t i[], size_t ni, char *data, size_t nd, pmix_modex_cbfunc_t cb, void *d)
{ printf ("server: host fence over %zu procs, first rank %u\n", n, p[0].rank); cb (PMIX_SUCCESS, data, nd, d, NULL, NULL); return PMIX_SUCCESS; }
static pmix_status_t dmodex (const pmix_proc_t *p, const pmix_info_t i[], size_t ni, pmix_modex_cbfunc_t cb, void *d)
{ printf ("server: direct modex for rank %u\n", p->rank); cb (PMIX_ERR_NOT_FOUND, NULL, 0, d, NULL, NULL); return PMIX_SUCCESS; }
static pmix_server_module_t mod = { .client_connected = conn, .client_finalized = fin, .fence_nb = fence, .direct_modex = dmodex };

static void reg (int size, int nlocal)
{
    pmix_info_t *info; int n = 0; uint32_t u; char *rx, *ppn; char host[64], peers[256] = "", list[300]; pmix_rank_t r;
    gethostname (host, sizeof host);
    for (int i = 0; i < size; i++) sprintf (peers + strlen (peers), "%s%d", i ? "," : "", i);
    PMIx_generate_regex (host, &rx); PMIx_generate_ppn (peers, &ppn);
    PMIX_INFO_CREATE (info, 6 + size);
    u = size; PMIX_INFO_LOAD (&info[n], PMIX_JOB_SIZE, &u, PMIX_UINT32); n++;
    PMIX_INFO_LOAD (&info[n], PMIX_UNIV_SIZE, &u, PMIX_UINT32); n++;
    PMIX_INFO_LOAD (&info[n], PMIX_LOCAL_SIZE, &u, PMIX_UINT32); n++;
    PMIX_INFO_LOAD (&info[n], PMIX_LOCAL_PEERS, peers, PMIX_STRING); n++;
    PMIX_INFO_LOAD (&info[n], PMIX_NODE_MAP, rx, PMIX_REGEX); n++;
    PMIX_INFO_LOAD (&info[n], PMIX_PROC_MAP, ppn, PMIX_REGEX); n++;
    for (int i = 0; i < size; i++) {
        pmix_info_t *p; uint16_t lr = i; uint32_t g = 100 + i;
        PMIX_INFO_CREATE (p, 3); r = i;
        PMIX_INFO_LOAD (&p[0], PMIX_RANK, &r, PMIX_PROC_RANK);
        PMIX_INFO_LOAD (&p[1], PMIX_LOCAL_RANK, &lr, PMIX_UINT16);
        PMIX_INFO_LOAD (&p[2], PMIX_GLOBAL_RANK, &g, PMIX_UINT32);
        PMIX_LOAD_KEY (info[n].key, PMIX_PROC_DATA); info[n].value.type = PMIX_DATA_ARRAY;
        info[n].value.data.darray = malloc (sizeof (pmix_data_array_t));
        info[n].value.data.darray->type = PMIX_INFO; info[n].value.data.darray->size = 3; info[n].value.data.darray->array = p; n++;
    }
    int rc = PMIx_server_register_nspace (NS, nlocal, info, n, opcb, NULL);
    printf ("server: register_nspace size=%d: %s\n", size, PMIx_Error_string (rc)); waitop (rc);
}
static pid_t spawn (char *exe, int rank, const char *kind)
{
    pmix_proc_t p; char **env = NULL; extern char **environ; pid_t pid; int rc;
    PMIX_LOAD_PROCID (&p, NS, rank);
    rc = PMIx_server_register_client (&p, getuid (), getgid (), NULL, opcb, NULL); waitop (rc);
    for (int i = 0; environ[i]; i++) PMIX_ARGV_APPEND (rc, env, environ[i]);
    PMIx_server_setup_fork (&p, &env);
    fflush (stdout);
    if ((pid = fork ()) == 0) { char *a[] = { exe, "client", (char *)kind, NULL }; execve (exe, a, env); _exit (127); }
    return pid;
}
static void get (pmix_proc_t *me, int rank, const char *key, int optional)
{
    pmix_proc_t p; pmix_value_t *v = NULL; pmix_info_t i; bool t = true; int rc;
    PMIX_LOAD_PROCID (&p, me->nspace, rank); PMIX_INFO_LOAD (&i, optional == 2 ? PMIX_GET_REFRESH_CACHE : PMIX_IMMEDIATE, &t, PMIX_BOOL);
    rc = PMIx_Get (&p, key, optional ? &i : NULL, optional ? 1 : 0, &v);
    if (rc) printf ("  rank %u: get %s of %d: %s\n", me->rank, key, rank, PMIx_Error_string (rc));
    else if (v->type == PMIX_UINT32) printf ("  rank %u: get %s of %d: %u\n", me->rank, key, rank, v->data.uint32);
    else if (v->type == PMIX_STRING) printf ("  rank %u: get %s of %d: %s\n", me->rank, key, rank, v->data.string);
    else printf ("  rank %u: get %s of %d: type %d\n", me->rank, key, rank, v->type);
    fflush (stdout);
}
static int client (const char *kind)
{
    pmix_proc_t me, pr[2]; int rc, isold = !strcmp (kind, "old"); char b[32]; pmix_value_t v; pmix_info_t ci; bool t = true;
    if ((rc = PMIx_Init (&me, NULL, 0))) { printf ("  %s: init %s\n", kind, PMIx_Error_string (rc)); return 1; }
    sprintf (b, "addr-%u", me.rank); PMIX_VALUE_LOAD (&v, b, PMIX_STRING);
    PMIx_Put (PMIX_GLOBAL, "addr", &v); PMIx_Commit ();
    PMIX_INFO_LOAD (&ci, PMIX_COLLECT_DATA, &t, PMIX_BOOL);
    for (int i = 0; i < 2; i++) PMIX_LOAD_PROCID (&pr[i], me.nspace, isold ? i : i + 2);
    rc = PMIx_Fence (pr, 2, &ci, 1);
    printf ("  rank %u: fence over own two: %s\n", me.rank, PMIx_Error_string (rc)); fflush (stdout);
    if (isold) { get (&me, PMIX_RANK_WILDCARD, PMIX_JOB_SIZE, 0); sleep (4); }
    if (me.rank % 2 == 0) {
        get (&me, PMIX_RANK_WILDCARD, PMIX_JOB_SIZE, 0);
        get (&me, PMIX_RANK_WILDCARD, PMIX_JOB_SIZE, 2);
        get (&me, PMIX_RANK_WILDCARD, PMIX_LOCAL_PEERS, 0);
        get (&me, 1, PMIX_GLOBAL_RANK, 0); get (&me, 3, PMIX_GLOBAL_RANK, 0);
        get (&me, 1, "addr", 0); get (&me, 3, "addr", 0);
    }
    sleep (isold ? 1 : 5);
    PMIX_LOAD_PROCID (&pr[0], me.nspace, PMIX_RANK_WILDCARD);
    rc = PMIx_Fence (pr, 1, NULL, 0); printf ("  rank %u: fence over the namespace: %s\n", me.rank, PMIx_Error_string (rc));
    PMIx_Finalize (NULL, 0); return 0;
}
int main (int c, char **a)
{
    setvbuf (stdout, NULL, _IOLBF, 0);
    if (c > 2) return client (a[2]);
    printf ("%s\n", PMIx_Get_version ());
    int rc = PMIx_server_init (&mod, NULL, 0); if (rc) { printf ("init %s\n", PMIx_Error_string (rc)); return 1; }
    reg (2, 2); spawn (a[0], 0, "old"); spawn (a[0], 1, "old"); sleep (2);
    reg (4, 4); spawn (a[0], 2, "new"); spawn (a[0], 3, "new");
    while (wait (NULL) > 0) ;
    PMIx_server_finalize (); return 0;
}
