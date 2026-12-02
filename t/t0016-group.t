#!/bin/sh

test_description='Construct and destruct PMIx groups

The group program checks the members, the group info, and the keys of
the other members, after each construct.  See t/src/group.c.

The server plugin supports groups with openpmix >= 4.2.  The test needs
a client >= 5.0.
'

. `dirname $0`/sharness.sh

GROUP=${FLUX_BUILD_DIR}/t/src/group
export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

if ! ${GROUP} --probe 2>/dev/null; then
	skip_all='skipping group tests - client openpmix is older than 5.0'
	test_done
fi
case "$OPENPMIX_SERVER_VERSION" in
3.*|4.0.*|4.1.*)
	skip_all='skipping group tests - server openpmix is older than 4.2'
	test_done
	;;
esac


# An openpmix >= 6.0 server refuses a client before 6.0.  See
# src/shell/plugins/group.c.  With a 7.0 server, a context ID needs
# pmix.legacy=off, and then only a client >= 7.0 can connect.
CLIENT_MAJOR=$(${FLUX_BUILD_DIR}/t/src/version | sed 's/^OpenPMIx //; s/\..*//')
SERVER_MAJOR=${OPENPMIX_SERVER_VERSION%%.*}
test $SERVER_MAJOR -ge 7 && LEGACY_OFF="-opmix.legacy=off"

test_under_flux 3

if test $SERVER_MAJOR -ge 6 -a $CLIENT_MAJOR -lt 6 ||
   test $SERVER_MAJOR -ge 7 -a $CLIENT_MAJOR -lt 7; then
	test_expect_success 'context ID is refused for an older client' '
		test_must_fail run_timeout 30 flux run -N2 -n2 ${GROUP} \
			2>refuse.err &&
		grep "PMIx_Group_construct: .*NOT.SUPPORTED" refuse.err
	'
	test_done
fi
test $SERVER_MAJOR -ge 7 && test_expect_success \
	'context ID is refused without pmix.legacy=off' '
	test_must_fail run_timeout 30 flux run -N2 -n2 ${GROUP} 2>refuse.err &&
	grep "a context ID needs pmix.legacy=off" refuse.err
'

# Usage: ctxids GROUP ITER FILE
# List the different context IDs that the members logged.
ctxids() {
	sed -n "s/.*group=$1 iter=$2 ctxid=\([0-9]*\).*/\1/p" $3 | sort -u
}

test_expect_success '1n2p group works' '
	run_timeout 30 flux run ${LEGACY_OFF} -N1 -n2 ${GROUP} 2>one.err &&
	test $(grep -c "completed 1 groups with 2 members" one.err) -eq 2 &&
	test $(ctxids test 0 one.err | wc -l) -eq 1
'
test_expect_success '1n1p group works' '
	run_timeout 30 flux run ${LEGACY_OFF} -N1 -n1 ${GROUP}
'
test_expect_success '2n4p group works' '
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n4 -overbose=2 ${GROUP} 2>two.err &&
	test $(grep -c "completed 1 groups with 4 members" two.err) -eq 4 &&
	test $(ctxids test 0 two.err | wc -l) -eq 1
'
test_expect_success 'both shells did the construct and the destruct' '
	for i in 0 1; do
		grep "shell\[$i\].*completed pmix group construct:test:0-3:0:" \
			two.err &&
		grep "shell\[$i\].*completed pmix group destruct:test:0-3:1:" \
			two.err || return 1
	done
'
test_expect_success '2n4p group over the wildcard rank works' '
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n4 ${GROUP} --wildcard 2>wild.err &&
	test $(grep -c "completed 1 groups with 4 members" wild.err) -eq 4
'
test_expect_success '2n4p group without a context ID works' '
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n4 ${GROUP} --no-context-id 2>noctx.err &&
	test $(grep -c "completed 1 groups with 4 members" noctx.err) -eq 4
'
test_expect_success '3n6p group on two of the shells works' '
	run_timeout 30 flux run ${LEGACY_OFF} -N3 -n6 ${GROUP} --procs=1,4-5 2>sub.err &&
	test $(grep -c "completed 1 groups with 3 members" sub.err) -eq 3 &&
	test $(ctxids test 0 sub.err | wc -l) -eq 1
'
test_expect_success '2n4p group with the same ID can be made again' '
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n4 ${GROUP} --count=5 2>again.err &&
	test $(grep -c "completed 5 groups with 4 members" again.err) -eq 4 &&
	for i in 0 1 2 3 4; do
		ctxids test $i again.err >again.$i &&
		test $(wc -l <again.$i) -eq 1 || return 1
	done &&
	test $(cat again.[0-4] | sort -u | wc -l) -eq 5
'

# The members of two groups are on the same shells.  The delays make the
# two shells see the groups in opposite orders.  The IDs are different,
# because openpmix finds the groups in progress on a node by the ID only.
test_expect_success 'create script for crossed groups' '
	cat >crossed.sh <<-EOT &&
	#!/bin/sh
	case \$FLUX_TASK_RANK in
	    0) procs=0,2; delay=2 ;;
	    2) procs=0,2; delay=0 ;;
	    1) procs=1,3; delay=0 ;;
	    3) procs=1,3; delay=2 ;;
	esac
	sleep \$delay
	exec ${GROUP} --id=g\$procs --procs=\$procs
	EOT
	chmod +x crossed.sh
'
test_expect_success '2n4p crossed groups work' '
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n4 ./crossed.sh 2>crossed.err &&
	test $(grep -c "completed 1 groups with 2 members" crossed.err) -eq 4 &&
	test $(ctxids g0,2 0 crossed.err | wc -l) -eq 1 &&
	test $(ctxids g1,3 0 crossed.err | wc -l) -eq 1 &&
	test $(ctxids g0,2 0 crossed.err) -ne $(ctxids g1,3 0 crossed.err)
'

# Two disjoint groups with the same ID are on different shells.  MPI
# permits that disjoint groups use the same string tag.  Each shell takes
# the context IDs from its own sequence, so all of them are different.
test_expect_success '2n4p groups with the same ID on different shells work' '
	cat >disjoint.sh <<-EOT &&
	#!/bin/sh
	case \$FLUX_TASK_RANK in
	    0|1) procs=0-1 ;;
	    2|3) procs=2-3 ;;
	esac
	exec ${GROUP} --procs=\$procs --count=3
	EOT
	chmod +x disjoint.sh &&
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n4 ./disjoint.sh 2>disjoint.err &&
	test $(grep -c "completed 3 groups with 2 members" disjoint.err) -eq 4 &&
	for i in 0 1 2; do
		ctxids test $i disjoint.err || return 1
	done >disjoint.ids &&
	test $(wc -l <disjoint.ids) -eq 6 &&
	test $(sort -u disjoint.ids | wc -l) -eq 6
'
test_expect_success '2n48p group over a long set of ranks uses a hashed tag' '
	run_timeout 60 flux run ${LEGACY_OFF} -N2 --tasks-per-node=24 -overbose=2 \
		${GROUP} --procs=$(seq -s, 0 2 46) 2>hash.err &&
	test $(grep -c "completed 1 groups with 24 members" hash.err) -eq 24 &&
	grep -E "completed pmix group construct:test:#[0-9a-f]{16}:0:" hash.err
'
test_expect_success '2n2p construct that adds members fails' '
	run_timeout 30 flux run ${LEGACY_OFF} -N2 -n2 ${GROUP} \
		--no-context-id --add-members 2>add.err &&
	test $(grep -c "PMIx_Group_construct failed" add.err) -eq 2
'

test_done
