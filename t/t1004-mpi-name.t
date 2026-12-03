#!/bin/sh

test_description='Test MPI name publishing over the pmix shell plugin

Open MPI implements MPI_Publish_name(), MPI_Lookup_name(), and
MPI_Unpublish_name() with PMIx_Publish(), PMIx_Lookup(), and
PMIx_Unpublish().  By default, names are visible to other jobs.
'

. `dirname $0`/sharness.sh

MPI_VERSION=${FLUX_BUILD_DIR}/t/src/mpi_version
MPI_NAME=${FLUX_BUILD_DIR}/t/src/mpi_name

export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

if ! ${MPI_VERSION} >/dev/null 2>&1; then
    skip_all='skipping MPI name tests - MPI unavailable'
    test_done
fi
if test "$(${MPI_VERSION} --flavor)" != ompi; then
    skip_all='skipping MPI name tests - MPI is not Open MPI'
    test_done
fi

# Open MPI >= 6 cannot connect two shells on one host with tcp.  See
# t1000-mpi-basic.t.
test "$(${MPI_VERSION} --major)" -lt 6 && test_set_prereq MULTINODE_TCP

test_under_flux 2

test_expect_success '1n2p publish, look up, and unpublish a name' '
	run_timeout 60 flux run -N1 -n2 ${MPI_NAME} all foo >one.out &&
	grep "^found foo" one.out
'
test_expect_success MULTINODE_TCP '2n2p publish, look up, and unpublish a name' '
	run_timeout 60 flux run -N2 -n2 ${MPI_NAME} all foo >two.out &&
	grep "^found foo" two.out
'
test_expect_success 'another job finds the name' '
	run_timeout 60 flux run -n1 ${MPI_NAME} publish bar &&
	run_timeout 60 flux run -n1 ${MPI_NAME} lookup bar >jobs.out &&
	grep "^found bar" jobs.out
'
test_expect_success 'a name that was not published is not found' '
	run_timeout 60 flux run -n1 ${MPI_NAME} lookup baz >none.out &&
	grep "^did not find baz" none.out
'

test_done
