#!/bin/sh

test_description='Exercise the server group callback

PMIx_Group_construct and PMIx_Group_destruct (Standard 14.1) are
collective over the members of a group.  The server gives the
operation to the host when all local members have entered it.  The
host exchanges the endpoint data of the members among the shells that
host them, and assigns a context ID on request.

flux-pmix implements this for openpmix 4.2.4 and later servers.  An older
server does not give the membership to the client.  flux-pmix does not
register the callback with these servers, so they refuse the construct.

A client before 6.0 misreads the reply of a 6.0 or later server.  flux-pmix
refuses what it can recognize.  See src/shell/plugins/group.c.  A context ID
from a 7.0 server needs -o pmix.legacy=off, which admits only 7.0 and later
clients.
'

. `dirname $0`/sharness.sh

GROUP=${FLUX_BUILD_DIR}/t/src/pmix_group

export FLUX_SHELL_RC_PATH=${FLUX_BUILD_DIR}/t/etc

if ! ${GROUP} --help >/dev/null 2>&1; then
	skip_all='skipping group tests - the client has no PMIx groups'
	test_done
fi
case "$OPENPMIX_SERVER_VERSION" in
4.2.[4-9]*|4.2.[1-9][0-9]*|4.[3-9]*|5.*)
	test_set_prereq GROUP
	;;
6.*|7.*)
	SERVER_MAJOR=${OPENPMIX_SERVER_VERSION%%.*}
	CLIENT_MAJOR=$(${FLUX_BUILD_DIR}/t/src/version |
		sed 's/^OpenPMIx //; s/\..*//')
	if test $CLIENT_MAJOR -ge $SERVER_MAJOR; then
		test_set_prereq GROUP
		test_set_prereq QUALIFIED_GET
		test $SERVER_MAJOR -ge 7 && test_set_prereq LEGACY
	else
		test_set_prereq OLD_CLIENT
	fi
	;;
*)
	test_set_prereq NO_GROUP
	;;
esac
test_have_prereq LEGACY && GROUP_OPT="-o pmix.legacy=off"

test_under_flux 4

# Each member prints a line for each group.  The members of a group must
# print the same line.  check_agree FILE COUNT checks that FILE has
# COUNT lines and one distinct line for each group.
check_agree() {
	test $(wc -l <$1) -eq $2 &&
	test $(cut -d: -f1 $1 | sort -u | wc -l) -eq \
		$(sort -u $1 | wc -l)
}

test_expect_success GROUP 'a group on one shell gets a context ID' '
	run_timeout 30 flux run ${GROUP_OPT} -N1 -n2 -overbose=2 ${GROUP} \
		>one.out 2>one.err &&
	check_agree one.out 2 &&
	grep -x "grp.0: ctxid=0x100000000 members=0-1" one.out &&
	grep "completed pmix group exchange construct:grp.0:0-1:0:" one.err
'
test_expect_success GROUP 'a group across shells gets a context ID' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 -overbose=2 ${GROUP} \
		>two.out 2>two.err &&
	check_agree two.out 4 &&
	grep -x "grp.0: ctxid=0x100000000 members=0-3" two.out &&
	for shell in 0 1; do
		grep "flux-shell\[$shell\].*completed pmix group exchange construct:grp.0:0-3:0: .* PMIX_SUCCESS" two.err &&
		grep "flux-shell\[$shell\].*completed pmix group exchange destruct:grp.0:0-3:0: .* PMIX_SUCCESS" two.err ||
		return 1
	done
'
test_expect_success GROUP 'the leader assigns consecutive context IDs' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 ${GROUP} --count=3 >seq.out &&
	check_agree seq.out 12 &&
	grep -x "grp.0: ctxid=0x100000000 members=0-3" seq.out &&
	grep -x "grp.1: ctxid=0x100000001 members=0-3" seq.out &&
	grep -x "grp.2: ctxid=0x100000002 members=0-3" seq.out
'
# With block placement, ranks 2-3 are on shell 1.  Shell 1 leads.
test_expect_success GROUP 'the lowest shell of the members leads' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 ${GROUP} --procs=2-3 >lead.out &&
	check_agree lead.out 2 &&
	grep -x "grp.0: ctxid=0x200000000 members=2-3" lead.out
'
# Ranks 0 and 3 are on different shells.  Ranks 1 and 2 take no part,
# so a shell enters the exchange for one of its two ranks.
test_expect_success GROUP 'a group of some ranks of each shell' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 ${GROUP} --procs=0,3 >ends.out &&
	check_agree ends.out 2 &&
	grep -x "grp.0: ctxid=0x100000000 members=0,3" ends.out
'
# Four shells with tree fanout 2 give the exchange an interior node.
test_expect_success GROUP 'a group over four shells with k=2' '
	run_timeout 30 flux run ${GROUP_OPT} -N4 -n8 -o pmix.exchange.k=2 \
		${GROUP} --count=2 >k2.out &&
	check_agree k2.out 16 &&
	grep -x "grp.1: ctxid=0x100000001 members=0-7" k2.out
'
test_expect_success GROUP 'a group of shells 1 and 3 skips shell 2' '
	run_timeout 30 flux run ${GROUP_OPT} -N4 -n4 -overbose=2 ${GROUP} --procs=1,3 \
		>skip.out 2>skip.err &&
	check_agree skip.out 2 &&
	grep -x "grp.0: ctxid=0x200000000 members=1,3" skip.out &&
	test_must_fail grep "flux-shell\[2\].*pmix group exchange" skip.err
'
# Disjoint groups with the same ID on different shells.  The leaders
# differ, so the context IDs differ.
test_expect_success GROUP 'disjoint groups get different context IDs' '
	{
		run_timeout 30 flux run ${GROUP_OPT} -N4 -n4 ${GROUP} --procs=0-1 \
			--name=a >a.out &
	} &&
	run_timeout 30 flux run ${GROUP_OPT} -N4 -n4 ${GROUP} --procs=2-3 --name=b \
		>b.out &&
	wait &&
	grep -x "a.0: ctxid=0x100000000 members=0-1" a.out &&
	grep -x "b.0: ctxid=0x300000000 members=2-3" b.out
'
test_expect_success GROUP 'group info is accepted' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 ${GROUP} --info --count=2 >info.out &&
	check_agree info.out 8
'
# openpmix 4.2 and 5.0 clients store group info without its qualifier,
# so a qualified get of it fails, under PRRTE too.  Run it only to see
# that it does not hang.
test_expect_success GROUP 'a qualified get of group info does not hang' '
	test_might_fail run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 \
		${GROUP} --info --check-info
'
test_expect_success GROUP,QUALIFIED_GET 'a qualified get of group info works' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 \
		${GROUP} --info --check-info --count=3 >qual.out &&
	check_agree qual.out 12
'
test_expect_success GROUP 'a group can be made again with the same ID' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 \
		${GROUP} --same-id --count=3 >again.out &&
	test $(wc -l <again.out) -eq 12 &&
	test $(sort -u again.out | wc -l) -eq 3
'
# Shell 1 is in both groups, and shell 2 only in the second one.
test_expect_success GROUP 'the same ID can be used again with other members' '
	run_timeout 30 flux run ${GROUP_OPT} -N3 -n3 -overbose=2 \
		${GROUP} --same-id --procs=0-1 --then=1-2 >then.out 2>then.err &&
	test $(grep -c "^grp: ctxid=0x100000000 members=0-1$" then.out) -eq 2 &&
	test $(grep -c "^grp: ctxid=0x200000000 members=1-2$" then.out) -eq 2 &&
	grep "completed pmix group exchange construct:grp:1-2:0: " then.err
'
test_expect_success GROUP 'the wildcard rank is all ranks of the job' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 ${GROUP} --wildcard \
		>wild.out &&
	check_agree wild.out 4 &&
	grep -x "grp.0: ctxid=0x100000000 members=0-3" wild.out
'
# The client sets the context ID to 0 or SIZE_MAX, which means undefined.
test_expect_success GROUP 'a group without a context ID' '
	run_timeout 30 flux run ${GROUP_OPT} -N2 -n4 ${GROUP} --no-context-id \
		>noctx.out &&
	check_agree noctx.out 4 &&
	grep "^grp.0: .* members=0-3$" noctx.out
'
# A group over many ranks has a hash of the ranks in the tag.
test_expect_success GROUP 'a group over a long set of ranks uses a hashed tag' '
	run_timeout 60 flux run ${GROUP_OPT} -N2 --tasks-per-node=24 -overbose=2 \
		${GROUP} --procs=$(seq -s, 0 2 46) >hash.out 2>hash.err &&
	test $(wc -l <hash.out) -eq 24 &&
	grep -E "completed pmix group exchange construct:grp.0:#[0-9a-f]{16}:0: " \
		hash.err
'
# The client gets PMIX_ERR_BAD_PARAM from a 4.2 server.
test_expect_success GROUP 'a construct that adds members is refused' '
	test_must_fail run_timeout 30 flux run ${GROUP_OPT} -N2 -n2 \
		${GROUP} --no-context-id --add-members 2>add.err &&
	grep "pmix.grp.add is not supported" add.err
'
test_expect_success GROUP 'a member outside the job is refused' '
	run_timeout 30 flux run ${GROUP_OPT} -N1 -n2 ${GROUP} --procs=0-2 \
		--expect-status=PMIX_ERR_BAD_PARAM >outside.out 2>outside.err &&
	grep -x "grp.0: PMIX_ERR_BAD_PARAM" outside.out &&
	grep "group grp.0 names rank 2, which is not in the job" outside.err
'
test_expect_success NO_GROUP 'a server without group support refuses a construct' '
	run_timeout 30 flux run ${GROUP_OPT} -N1 -n2 ${GROUP} \
		--expect-status=PMIX_ERR_NOT_SUPPORTED >refuse.out &&
	grep -x "grp.0: PMIX_ERR_NOT_SUPPORTED" refuse.out
'

test_expect_success OLD_CLIENT 'a context ID is refused for an older client' '
	run_timeout 30 flux run -N2 -n2 ${GROUP} --info \
		--expect-status=PMIX_ERR_NOT_SUPPORTED >old.out &&
	grep -x "grp.0: PMIX_ERR_NOT_SUPPORTED" old.out
'
test_expect_success LEGACY 'a context ID needs pmix.legacy=off' '
	run_timeout 30 flux run -N2 -n2 ${GROUP} \
		--expect-status=PMIX_ERR_NOT_SUPPORTED >legacy.out 2>legacy.err &&
	grep "a context ID needs pmix.legacy=off" legacy.err
'

test_done
