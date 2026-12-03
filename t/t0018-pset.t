#!/bin/sh

test_description='Define process sets and query them

A process set is a name for an ordered list of ranks.  The user defines
sets with -o pmix.pset.NAME=RANKS, and a task with PMIx_Job_control().
'

. `dirname $0`/sharness.sh

QUERY=${FLUX_BUILD_DIR}/t/src/query
PSET=${FLUX_BUILD_DIR}/t/src/pset
export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

# t/src/query --expect runs the same query on all ranks
NUM=pmix.qry.psetnum
NAMES=pmix.qry.psets
MEMBERS=pmix.qry.pmems

${PSET} --probe 2>/dev/null && test_set_prereq CLIENT
case "$OPENPMIX_SERVER_VERSION" in
3.*|4.0.*|4.1.*) ;;
*) test_set_prereq SERVER ;;
esac

test_under_flux 3

# With the openpmix of the DynRes project, each job has a set with all tasks.
if run_timeout 30 flux run -N1 -n1 ${QUERY} pmix.qry.keys 2>/dev/null |
	grep -q pmix.qry.lpset; then
	test_set_prereq LAUNCH_PSET
	NBASE=1
else
	NBASE=0
fi

test_expect_success !LAUNCH_PSET 'a job without process sets has none' '
	run_timeout 30 flux run -N1 -n1 ${QUERY} ${NUM} ${NAMES} >none.out &&
	grep "^${NUM}=0$" none.out
'
test_expect_success '2n4p sets from the command line are on all ranks' '
	run_timeout 30 flux run -N2 -n4 \
		-o pmix.pset.ocean=0-2 -o pmix.pset.ice=3 \
		${QUERY} ${NUM} ${NAMES} >two.out &&
	test $(grep -c "^${NUM}=$((NBASE + 2))$" two.out) -eq 4 &&
	test $(grep -c "^${NAMES}=\(.*/launch_set,\)*ocean,ice$" two.out) -eq 4
'
test_expect_success '2n4p members of a set' '
	run_timeout 30 flux run -N2 -n4 \
		-o pmix.pset.ocean=0,2-3 -o pmix.pset.ice=1 \
		${QUERY} --pset=ocean ${MEMBERS} >members.out &&
	test $(grep -c "^${MEMBERS}=0,2,3$" members.out) -eq 4 &&
	run_timeout 30 flux run -N2 -n4 \
		-o pmix.pset.ocean=0,2-3 -o pmix.pset.ice=1 \
		${QUERY} --pset=ice ${MEMBERS} >members2.out &&
	test $(grep -c "^${MEMBERS}=1$" members2.out) -eq 4
'
test_expect_success 'members of an unknown set are not found' '
	run_timeout 30 flux run -N1 -n1 -o pmix.pset.ocean=0 \
		${QUERY} --expect=PMIX_ERR_NOT_FOUND --pset=land ${MEMBERS} &&
	run_timeout 30 flux run -N1 -n1 -o pmix.pset.ocean=0 \
		${QUERY} --expect=PMIX_ERR_NOT_FOUND ${MEMBERS}
'
test_expect_success 'a set with a rank that is not in the job is an error' '
	test_must_fail run_timeout 30 flux run -N1 -n2 \
		-o pmix.pset.ocean=0-2 true 2>range.err &&
	grep "pmix.pset.ocean: the name or the ranks are not valid" range.err
'
test_expect_success 'a set with bad ranks is an error' '
	test_must_fail run_timeout 30 flux run -N1 -n2 \
		-o pmix.pset.ocean=foo true 2>bad.err &&
	grep "pmix.pset.ocean: the name or the ranks are not valid" bad.err
'
test_expect_success 'a set with the mpi:// prefix is an error' '
	test_must_fail run_timeout 30 flux run -N1 -n2 \
		-o pmix.pset.mpi://x=0 true 2>prefix.err &&
	grep "pmix.pset.mpi://x: the name or the ranks are not valid" prefix.err
'

# The order of the targets is kept.  Each rank gets one event, and finds
# the set on its own shell after the fence.
test_expect_success CLIENT,SERVER '3n6p a task defines a set' '
	run_timeout 30 flux run -N3 -n6 -o pmix.pset.base=0-1 \
		${PSET} --targets=5,0,3 new base 2>define.err &&
	test $(grep -c "query new: 5,0,3$" define.err) -eq 6 &&
	test $(grep -c "query base: 0,1$" define.err) -eq 6 &&
	test $(grep -c "event new: 5,0,3$" define.err) -eq 6
'
test_expect_success CLIENT,SERVER '1n2p a task defines a set of all ranks' '
	run_timeout 30 flux run -N1 -n2 ${PSET} new 2>all.err &&
	test $(grep -c "query new: 0,1$" all.err) -eq 2
'
test_expect_success CLIENT,SERVER '2n2p a name in use is an error' '
	run_timeout 30 flux run -N2 -n2 -o pmix.pset.base=0 \
		${PSET} --expect-error base 2>exists.err &&
	grep "a process set with this name exists" exists.err
'
test_expect_success CLIENT,SERVER '2n2p a rank that is not in the job is an error' '
	run_timeout 30 flux run -N2 -n2 \
		${PSET} --expect-error --targets=0,2 new
'

# The launch set.  Operation 0 is PMIX_PSETOP_NULL, and 11 is
# PMIX_PSETOP_DEFINE.
test_expect_success LAUNCH_PSET '2n4p each rank was launched in the launch set' '
	run_timeout 30 flux run -N2 -n4 ${QUERY} pmix.qry.lpset >launch.out &&
	test $(grep -c "^pmix.qry.lpset=.*/launch_set$" launch.out) -eq 4 &&
	run_timeout 30 flux run -N2 -n4 ${QUERY} --proc=3 pmix.qry.lpset >rank.out &&
	test $(grep -c "^pmix.qry.lpset=.*/launch_set$" rank.out) -eq 4
'
test_expect_success LAUNCH_PSET 'a rank that is not in the job has no launch set' '
	run_timeout 30 flux run -N1 -n1 \
		${QUERY} --expect=PMIX_ERR_NOT_FOUND --proc=1 pmix.qry.lpset
'
test_expect_success LAUNCH_PSET '2n4p members and operation of the launch set' '
	cat >launch.sh <<-EOT &&
	#!/bin/sh
	name=\$(flux job id --to=f58 \$FLUX_JOB_ID)/launch_set
	exec ${QUERY} --pset=\$name ${MEMBERS} pmix.qry.psetsop
	EOT
	chmod +x launch.sh &&
	run_timeout 30 flux run -N2 -n4 ./launch.sh >members3.out &&
	test $(grep -c "^${MEMBERS}=0,1,2,3$" members3.out) -eq 4 &&
	test $(grep -c "^pmix.qry.psetsop=0$" members3.out) -eq 4
'
test_expect_success LAUNCH_PSET 'operation of a set from the command line' '
	run_timeout 30 flux run -N1 -n1 -o pmix.pset.ocean=0 \
		${QUERY} --pset=ocean pmix.qry.psetsop >op.out &&
	grep "^pmix.qry.psetsop=11$" op.out
'

test_done
