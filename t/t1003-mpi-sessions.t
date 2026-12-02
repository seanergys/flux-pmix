#!/bin/sh

test_description='Test MPI-4 Sessions over the pmix shell plugin

This covers MPI sessions support in MPICH + PMIx + jobdict and in
Open MPI + PMIx + jobdict.
flux-core covers MPI sessions support in MPICH + PMI-1.2 + jobdict.

Open MPI >= 5 constructs a PMIx group for each communicator that it
makes from a group.  The group gives the communicator its context ID
and exchanges the local context IDs of the members.  This needs an
openpmix server >= 4.2.

MPICH >= 5 uses a PMIx fence over the ranks of the node roots to start
a subset communicator only if:
 - The ch4 device is selected
 - MPIR_CVAR_PMI_DISABLE_GROUP == 0

ch3 makes subset communicators from MPI_COMM_WORLD.  In MPICH main
after 5.0.2, the default of MPIR_CVAR_PMI_DISABLE_GROUP is 1.  Thus,
the test sets it to 0.
See t/src/mpi_sessions.c for what the program does.
'

. `dirname $0`/sharness.sh

MPI_VERSION=${FLUX_BUILD_DIR}/t/src/mpi_version
SESSIONS=${FLUX_BUILD_DIR}/t/src/mpi_sessions

export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

if ! ${MPI_VERSION} >/dev/null 2>&1; then
    skip_all='skipping MPI Sessions tests - MPI unavailable'
    test_done
fi
MPI_FLAVOR=$(${MPI_VERSION} --flavor)
MPI_MAJOR=$(${MPI_VERSION} --major)
case $MPI_FLAVOR in
    ompi|mpich) ;;
    *)
        skip_all='skipping MPI Sessions tests - MPI is not MPICH or Open MPI'
        test_done
        ;;
esac
if ! ${SESSIONS} --probe; then
    skip_all='skipping MPI Sessions tests - MPI-4 Sessions not supported'
    test_done
fi

# See above for what each MPI does.
MPICH_DEVICE=$(${MPI_VERSION} | sed -n 's/^MPICH Device:[ \t]*\([^: \t]*\).*/\1/p')
if test $MPI_FLAVOR = ompi; then
    case "$OPENPMIX_SERVER_VERSION" in
    3.*|4.0.*|4.1.*)
        skip_all='skipping MPI Sessions tests - Open MPI needs a server >= 4.2'
        test_done
        ;;
    esac
    # An openpmix >= 6.0 server refuses a group with a context ID from an
    # older client.  See src/shell/plugins/group.c.
    CLIENT_MAJOR=$(${FLUX_BUILD_DIR}/t/src/version |
        sed 's/^OpenPMIx //; s/\..*//')
    if test ${OPENPMIX_SERVER_VERSION%%.*} -ge 6 \
        -a $CLIENT_MAJOR -lt ${OPENPMIX_SERVER_VERSION%%.*}; then
        skip_all='skipping MPI Sessions tests - server openpmix is too new'
        test_done
    fi
    test_set_prereq GROUP_CONSTRUCT
    test ${OPENPMIX_SERVER_VERSION%%.*} -ge 7 && LEGACY_OFF="-opmix.legacy=off"
else
    test_set_prereq MPICH
    if test "${MPI_MAJOR:-0}" -lt 5; then
        echo "# MPICH ${MPI_MAJOR}.x: subset fences are exercised only" \
             "with MPICH >= 5"
    elif test "${MPICH_DEVICE:-unknown}" != ch4; then
        echo "# MPICH device ${MPICH_DEVICE:-unknown}: subset fences are" \
             "exercised only with ch4"
    else
        test_set_prereq SUBSET_FENCE
    fi
fi

# Open MPI >= 6 cannot connect two shells on one host with tcp.  See
# t1000-mpi-basic.t.
if test $MPI_FLAVOR != ompi -o "${MPI_MAJOR:-0}" -lt 6; then
    test_set_prereq MULTINODE_TCP
fi

export MPIR_CVAR_PMI_DISABLE_GROUP=0

test_under_flux 2

# MPICH leaks shared memory when a job aborts.  Once all tests have
# run, remove leaked segments that no process is using.
cleanup flux python ${SHARNESS_TEST_SRCDIR}/scripts/mpich_shm_cleanup.py

test_expect_success 'MPI Sessions job runs on one node (n=2)' '
	run_timeout 60 flux run ${LEGACY_OFF} -N1 -n2 ${SESSIONS} >one.out &&
	grep "MPI Sessions test OK: size=2" one.out
'

test_expect_success MULTINODE_TCP 'MPI Sessions job runs across nodes (n=4)' '
	run_timeout 60 flux run ${LEGACY_OFF} -N2 -n4 ${SESSIONS} >two.out &&
	grep "MPI Sessions test OK: size=4" two.out
'

# Open MPI constructs and destructs one group for each communicator.
# The group ID starts with the string tag of the communicator.
test_expect_success GROUP_CONSTRUCT,MULTINODE_TCP 'Open MPI constructs a group for each communicator' '
	run_timeout 60 flux run ${LEGACY_OFF} -N2 -n4 -overbose=2 ${SESSIONS} \
		2>group.err >group.out &&
	grep "MPI Sessions test OK: size=4" group.out &&
	for i in 0 1; do
		for g in "world-.*:0-3" "even-.*:0,2" "odd-reversed-.*:1,3"; do
			grep "shell\[$i\].*group construct:flux.sessions.$g:0:.*SUCCESS" \
				group.err || return 1
		done
	done
'

# The WORLD communicator exchanges business cards in a fence that
# collects data.  All shells run this fence first.  ch3 does a fence
# over the wildcard rank, so the tag is all:0.  ch4 does a fence over
# the ranks of the node roots.  With -N2 -n4 and block placement,
# these ranks are 0 and 2, so the tag is 0,2:0.
test_expect_success MPICH 'the WORLD bootstrap is the first fence on each shell' '
	run_timeout 60 flux run ${LEGACY_OFF} -N2 -n4 -overbose=2 ${SESSIONS} \
		2>trace.err >trace.out &&
	grep "MPI Sessions test OK: size=4" trace.out &&
	grep -E "flux-shell\[0\].*completed pmix exchange (all|0,2):0:" \
		trace.err &&
	grep -E "flux-shell\[1\].*completed pmix exchange (all|0,2):0:" \
		trace.err
'

# ch4 also does a fence over the node roots of each subset.  The node
# roots of the even subset {0,2} are 0 and 2.  These are the same ranks
# as for WORLD, so the tag is 0,2:1.  The node roots of the descending
# odd subset (3,1) are 3 and 1, so the tag is 1,3:0.  Both shells are
# in each exchange.
test_expect_success SUBSET_FENCE 'even subset fenced on both shells' '
	grep "flux-shell\[0\].*completed pmix exchange 0,2:1:" trace.err &&
	grep "flux-shell\[1\].*completed pmix exchange 0,2:1:" trace.err
'
test_expect_success SUBSET_FENCE 'descending odd subset fenced on both shells' '
	grep "flux-shell\[0\].*completed pmix exchange 1,3:0:" trace.err &&
	grep "flux-shell\[1\].*completed pmix exchange 1,3:0:" trace.err
'
# MPICH 4.x and ch3 do not do subset fences.  If one occurs, the
# prereq is wrong.
test_expect_success MPICH,!SUBSET_FENCE 'client without subset fences used only whole-job fences' '
	test_must_fail grep "completed pmix exchange 0,2:1:" trace.err &&
	test_must_fail grep "completed pmix exchange 1,3:0:" trace.err
'

test_done
