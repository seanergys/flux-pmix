#!/bin/sh

test_description='Test MPI communicators from process sets

An MPI Sessions program gets a group from a process set that the user
defined with -o pmix.pset.NAME=RANKS, and makes a communicator from it.

Open MPI 5 finds the names of the sets, but cannot make a group from them.
'

. `dirname $0`/sharness.sh

MPI_VERSION=${FLUX_BUILD_DIR}/t/src/mpi_version
MPI_PSET=${FLUX_BUILD_DIR}/t/src/mpi_pset

export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

if ! ${MPI_VERSION} >/dev/null 2>&1; then
    skip_all='skipping MPI process set tests - MPI unavailable'
    test_done
fi
if test "$(${MPI_VERSION} --flavor)" != ompi; then
    skip_all='skipping MPI process set tests - MPI is not Open MPI'
    test_done
fi
if ! ${MPI_PSET} --probe 2>/dev/null; then
    skip_all='skipping MPI process set tests - MPI does not support them'
    test_done
fi
# An openpmix >= 6.0 server refuses a group with a context ID from an
# older client.  See src/shell/plugins/group.c.
CLIENT_MAJOR=$(${FLUX_BUILD_DIR}/t/src/version |
    sed 's/^OpenPMIx //; s/\..*//')
if test ${OPENPMIX_SERVER_VERSION%%.*} -ge 6 \
    -a $CLIENT_MAJOR -lt ${OPENPMIX_SERVER_VERSION%%.*}; then
    skip_all='skipping MPI process set tests - server openpmix is too new'
    test_done
fi
test ${OPENPMIX_SERVER_VERSION%%.*} -ge 7 && LEGACY_OFF="-opmix.legacy=off"

test_under_flux 1

test_expect_success '1n4p communicator from a process set' '
	run_timeout 60 flux run ${LEGACY_OFF} -N1 -n4 \
		-o pmix.pset.ocean=1-3 -o pmix.pset.ice=0 \
		${MPI_PSET} ocean >ocean.out &&
	grep ": ocean$" ocean.out &&
	grep ": ice$" ocean.out &&
	grep "^world 1 is 0 of 3 in ocean, sum 6$" ocean.out &&
	grep "^world 2 is 1 of 3 in ocean, sum 6$" ocean.out &&
	grep "^world 3 is 2 of 3 in ocean, sum 6$" ocean.out
'
test_expect_success 'a group from an unknown set is an error' '
	test_must_fail run_timeout 60 flux run ${LEGACY_OFF} -N1 -n2 \
		${MPI_PSET} land 2>land.err &&
	grep "MPI_Group_from_session_pset" land.err
'

test_done
