#!/bin/sh

test_description='Publish, look up, and unpublish data

The steps on the command line of t/src/pubsub are explained there.
Output lines look like "RANK: step N: STATUS" and
"RANK: step N: KEY=VALUE from RANK".
'

. `dirname $0`/sharness.sh

PUBSUB=${FLUX_BUILD_DIR}/t/src/pubsub
export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

test_under_flux 3

# usage: pubsub NNODES NTASKS STEP...  (the output is in "out")
pubsub() {
	n=$1 p=$2
	shift 2
	run_timeout 60 flux run -N$n -n$p ${PUBSUB} "$@" >out 2>&1
	rc=$?
	cat out
	return $rc
}
OK=PMIX_SUCCESS
# openpmix before 4.0 has no status for a duplicate key, or for a lookup
# that finds some of the keys
case "$OPENPMIX_SERVER_VERSION" in
3.*) DUP=.*EXISTS PARTIAL=$OK ;;
*) DUP=.*DUPLICATE.KEY PARTIAL=.*PARTIAL.SUCCESS ;;
esac
NOENT=.*NOT.FOUND

test_expect_success '3n3p all ranks find published data' '
	pubsub 3 3 "0:pub:foo=bar,range=nspace" "*:get:foo" &&
	grep "^0: step 1: $OK" out &&
	test $(grep -c "step 2: foo=bar from 0$" out) -eq 3
'
test_expect_success '3n3p repeat to find lookups with old data' '
	set -- &&
	for i in $(seq 1 20); do
		set -- "$@" "$((i % 3)):pub:k$i=v$i,range=nspace" "*:get:k$i"
	done &&
	pubsub 3 3 "$@" &&
	test $(grep -c "=v[0-9]* from" out) -eq 60
'
test_expect_success '2n2p binary data' '
	pubsub 2 2 "0:pubbin:foo=bar,range=nspace" "1:get:foo" &&
	grep "^1: step 2: foo=bar (3 bytes) from 0$" out
'
test_expect_success '2n2p several keys in one call' '
	pubsub 2 2 "0:pub:a=1/b=2/c=3,range=nspace" "1:get:c/a" &&
	grep "^1: step 2: a=1 from 0$" out &&
	grep "^1: step 2: c=3 from 0$" out
'
test_expect_success 'a key that was not published is not found' '
	pubsub 1 1 "0:get:foo" &&
	grep "^0: step 1: $NOENT" out
'
test_expect_success 'a lookup that finds some keys is a partial success' '
	pubsub 1 1 "0:pub:foo=bar,range=nspace" "0:get:foo/baz" &&
	grep "^0: step 2: $PARTIAL" out
'
test_expect_success '3n3p only one rank can publish a key' '
	pubsub 3 3 "*:pub:foo=bar,range=nspace" "*:get:foo" &&
	test $(grep -c "step 1: $OK" out) -eq 1 &&
	test $(grep -c "step 1: $DUP" out) -eq 2 &&
	test $(grep -c "step 2: foo=bar from" out) -eq 3 &&
	test $(grep "foo=bar" out | sed "s/.*from//" | sort -u | wc -l) -eq 1
'
test_expect_success '2n2p if one key is in use, none is published' '
	pubsub 2 2 "0:pub:foo=bar,range=nspace" \
		"1:pub:baz=1/foo=2,range=nspace" "0:get:baz" "0:get:foo" &&
	grep "^1: step 2: $DUP" out &&
	grep "^0: step 3: $NOENT" out &&
	grep "^0: step 4: foo=bar from 0$" out
'
test_expect_success '2n2p unpublish' '
	pubsub 2 2 "0:pub:foo=bar,range=nspace" \
		"1:unpub:foo" "1:get:foo" \
		"0:unpub:foo" "1:get:foo" \
		"1:pub:foo=new,range=nspace" "0:get:foo" &&
	grep "^1: step 2: $NOENT" out &&
	grep "^1: step 3: foo=bar from 0$" out &&
	grep "^0: step 4: $OK" out &&
	grep "^1: step 5: $NOENT" out &&
	grep "^0: step 7: foo=new from 1$" out
'
test_expect_success '2n2p unpublish only in the given range' '
	pubsub 2 2 "0:pub:foo=bar,range=nspace" \
		"0:unpub:foo,range=session" "1:get:foo" &&
	grep "^0: step 2: $NOENT" out &&
	grep "^1: step 3: foo=bar from 0$" out
'
test_expect_success '2n2p unpublish all data' '
	pubsub 2 2 "0:pub:a=1/b=2,range=nspace" "0:pub:c=3" "0:unpub:" \
		"1:get:a" "1:get:b" "1:get:c" &&
	test $(grep -c "^1: step [456]: $NOENT" out) -eq 3
'
test_expect_success '2n2p wait for data' '
	pubsub 2 2 "1:wait:foo/baz" \
		"+0:pub:foo=1,range=nspace,delay=0.5" \
		"+0:pub:baz=2,delay=0.5" &&
	grep "^1: step 1: foo=1 from 0$" out &&
	grep "^1: step 1: baz=2 from 0$" out
'
test_expect_success '1n2p a lookup that waits does not block others' '
	pubsub 1 2 "1:wait:foo" "+0:pub:a=1,range=nspace,delay=0.5" \
		"+0:get:a" "+0:pub:foo=bar,range=nspace" &&
	grep "^0: step 3: a=1 from 0$" out &&
	grep "^1: step 1: foo=bar from 0$" out
'
test_expect_success 'wait for one of two keys' '
	pubsub 1 1 "0:pub:foo=bar,range=nspace" "0:get:baz/foo,want=1" &&
	grep "^0: step 2: foo=bar from 0$" out
'
test_expect_success 'wait with a timeout' '
	pubsub 1 1 "0:wait:foo,timeout=1" &&
	grep "^0: step 1: .*TIMEOUT" out
'
test_expect_success '3n6p only one lookup gets first-read data' '
	pubsub 3 6 "0:pub:foo=bar,range=nspace,persist=first" "*:get:foo" &&
	test $(grep -c "step 2: foo=bar from 0$" out) -eq 1 &&
	test $(grep -c "step 2: $NOENT" out) -eq 5
'
test_expect_success '3n3p lookups that wait share first-read data' '
	pubsub 3 3 "1:wait:foo" "+2:wait:foo" \
		"+0:pub:foo=one,persist=first,delay=0.5" \
		"+0:pub:foo=two,persist=first,delay=0.5" &&
	test $(grep -c "foo=one from 0$" out) -eq 1 &&
	test $(grep -c "foo=two from 0$" out) -eq 1
'
test_expect_success '2n4p data for the node' '
	pubsub 2 4 "0:pub:foo=n0,range=local" "2:pub:foo=n1,range=local" \
		"*:get:foo" &&
	grep "^2: step 2: $OK" out &&
	test $(grep -c "^[01]: step 3: foo=n0 from 0$" out) -eq 2 &&
	test $(grep -c "^[23]: step 3: foo=n1 from 2$" out) -eq 2
'
test_expect_success '1n2p data for the process' '
	pubsub 1 2 "*:pub:foo=bar,range=proc" "*:get:foo" \
		"0:unpub:foo" "*:get:foo" &&
	grep "^0: step 2: foo=bar from 0$" out &&
	grep "^1: step 2: foo=bar from 1$" out &&
	grep "^0: step 4: $NOENT" out &&
	grep "^1: step 4: foo=bar from 1$" out
'
test_expect_success '2n2p a lookup can ask for data from its node only' '
	pubsub 2 2 "0:pub:foo=bar,range=nspace" "*:get:foo,range=local" &&
	grep "^0: step 2: foo=bar from 0$" out &&
	grep "^1: step 2: $NOENT" out
'
test_expect_success 'the RM range is not supported' '
	pubsub 1 1 "0:pub:foo=bar,range=rm" &&
	grep "^0: step 1: .*NOT.SUPPORTED" out
'

# data of a process set
test_expect_success '2n2p data of a set is separate from other data' '
	pubsub 2 2 "0:pub:foo=none" "0:pub:foo=a,pset=a" "0:pub:foo=b,pset=b/1" \
		"1:get:foo" "1:get:foo,pset=a" "1:get:foo,pset=b/1" \
		"1:get:foo,pset=c" &&
	grep "^1: step 4: foo=none from 0$" out &&
	grep "^1: step 5: foo=a from 0$" out &&
	grep "^1: step 6: foo=b from 0$" out &&
	grep "^1: step 7: $NOENT" out
'
test_expect_success '2n2p publishing again replaces the data of a set' '
	pubsub 2 2 "0:pub:foo=old,pset=a" "1:pub:foo=new,pset=a" \
		"*:get:foo,pset=a" &&
	grep "^1: step 2: $OK" out &&
	test $(grep -c "step 3: foo=new from 1$" out) -eq 2
'
test_expect_success '2n2p wait for data of a set' '
	pubsub 2 2 "1:wait:foo,pset=a" "+0:pub:foo=wrong,delay=0.5" \
		"+0:pub:foo=right,pset=a,delay=0.2" &&
	grep "^1: step 1: foo=right from 0$" out
'

# between jobs
test_expect_success 'another job finds data with the default range' '
	pubsub 1 1 "0:pub:s1=bar" "0:pub:n1=bar,range=nspace" &&
	pubsub 2 2 "1:get:s1" "1:get:n1" "1:get:s1,range=nspace" &&
	grep "^1: step 1: s1=bar from 0$" out &&
	grep "^1: step 2: $NOENT" out &&
	grep "^1: step 3: $NOENT" out
'
test_expect_success 'another job cannot publish the key again' '
	pubsub 1 1 "0:pub:s1=new" "0:pub:s1=new,range=nspace" &&
	grep "^0: step 1: $DUP" out &&
	grep "^0: step 2: $OK" out
'
test_expect_success 'data that does not outlive the process or job is gone' '
	pubsub 2 2 "1:pub:p1=bar,persist=proc" "1:pub:a1=bar,persist=app" \
		"0:get:p1" "0:get:a1" &&
	grep "^0: step 3: p1=bar from 1$" out &&
	grep "^0: step 4: a1=bar from 1$" out &&
	pubsub 1 1 "0:get:p1" "0:get:a1" &&
	test $(grep -c "$NOENT" out) -eq 2
'
test_expect_success 'a job can wait for data from a later job' '
	id=$(flux submit -n1 ${PUBSUB} "0:wait:later") &&
	flux job wait-event $id start &&
	pubsub 1 1 "0:pub:later=bar" &&
	run_timeout 30 flux job attach $id >later.out 2>&1 &&
	grep "^0: step 1: later=bar from 0$" later.out
'
test_expect_success 'a task that exits while it waits does not take the data' '
	test_expect_code 137 run_timeout 30 flux run -n1 \
		timeout -s KILL 2 ${PUBSUB} "0:wait:dead" &&
	pubsub 1 1 "0:pub:dead=bar,persist=first" "0:get:dead" &&
	grep "^0: step 2: dead=bar from 0$" out
'

test_done
