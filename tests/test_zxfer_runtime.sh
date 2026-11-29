#!/bin/sh
#
# shunit2 tests for src/zxfer_runtime.sh: the per-run temp root, runtime
# artifacts, cleanup PIDs and the effective TMPDIR.
#
# shellcheck disable=SC1090,SC2030,SC2031,SC2034,SC2154,SC2317,SC2329,SC2016

TESTS_DIR=$(dirname "$0")
TEST_ORIGINAL_PATH=$PATH

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# shellcheck source=tests/helpers/runtime_fixtures.sh
. "$TESTS_DIR/helpers/runtime_fixtures.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_runtime"
}

oneTimeTearDown() {
	chmod -R u+rwx "$TEST_TMPDIR" >/dev/null 2>&1 || true
	zxfer_test_cleanup_tmpdir
}

setUp() {
	if [ ! -d "$TEST_TMPDIR" ]; then
		fail "The suite directory $TEST_TMPDIR vanished before this case; recreating it."
		mkdir -m 700 "$TEST_TMPDIR"
	fi
	zxfer_test_runtime_fixture_setup
}

tearDown() {
	chmod -R u+rwx "$TEST_TMPDIR" >/dev/null 2>&1 || true
	zxfer_test_runtime_fixture_teardown
}

zxfer_runtime_wait_for_path() {
	l_runtime_wait_path=$1
	l_runtime_wait_tries=0

	while [ "$l_runtime_wait_tries" -lt 50 ]; do
		[ -e "$l_runtime_wait_path" ] && return 0
		sleep 0.1 2>/dev/null || sleep 1
		l_runtime_wait_tries=$((l_runtime_wait_tries + 1))
	done

	return 1
}

zxfer_runtime_spawn_term_trap_helper() {
	l_runtime_ready_file=$1
	l_runtime_marker_file=$2

	rm -f "$l_runtime_ready_file" "$l_runtime_marker_file" || return 1
	sh -c '
		l_ready_file=$1
		l_marker_file=$2
		trap '"'"'printf "%s\n" "term" >"$l_marker_file"; exit 143'"'"' TERM
		: >"$l_ready_file" || exit 1
		while :; do
			sleep 1
		done
	' zxfer-runtime-term-helper "$l_runtime_ready_file" "$l_runtime_marker_file" &
	g_zxfer_runtime_term_helper_pid=$!

	zxfer_runtime_wait_for_path "$l_runtime_ready_file"
}

# Purpose: Start a live direct child and return only once it runs its own
# program. Until a forked copy of this shell execs, it still holds shunit2's
# traps: bash can swallow a TERM sent then, or run the EXIT trap in the copy,
# whose oneTimeTearDown removes $TEST_TMPDIR under every later case.
# Usage: zxfer_runtime_spawn_live_child NAME; publishes the PID in
# g_zxfer_runtime_live_child_pid, or returns 1 when the child never reports
# ready. The child is sh, then `sleep 30`; TERM ends either with status 143.
zxfer_runtime_spawn_live_child() {
	l_runtime_live_ready="$TEST_TMPDIR/$1.live-child.ready"

	rm -f "$l_runtime_live_ready" || return 1
	sh -c ': >"$1" && exec sleep 30' zxfer-runtime-live-child \
		"$l_runtime_live_ready" &
	g_zxfer_runtime_live_child_pid=$!

	zxfer_runtime_wait_for_path "$l_runtime_live_ready"
}

test_runtime_workspace_names_paths_and_preserves_private_creation_state() {
	(
		umask 027
		set -C
		zxfer_create_runtime_artifact_workspace discovery source-error sorted raw || exit "$?"
		workspace=$g_zxfer_runtime_artifact_path_result
		assertEquals "A workspace publishes its primary and every named sibling." \
			"$workspace
$workspace.source-error
$workspace.sorted
$workspace.raw" "$g_zxfer_temp_file_group_result"
		while IFS= read -r artifact; do
			printf '%s\n' "$(zxfer_get_path_mode_octal "$artifact")"
		done <<EOF
$g_zxfer_temp_file_group_result
EOF
		printf 'umask=%s\n' "$(umask)"
		case $- in *C*) printf 'noclobber=on\n' ;; *) printf 'noclobber=off\n' ;; esac
	) >"$TEST_TMPDIR/workspace-modes.out"
	output=$(cat "$TEST_TMPDIR/workspace-modes.out")
	assertEquals "All family files are 0600; the caller's umask and noclobber survive." \
		"600
600
600
600
umask=0027
noclobber=on" "$output"
}

test_runtime_workspace_skips_retained_siblings_and_cleans_only_its_family() {
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	# Simulate a subshell whose primary was released but whose raw cache survives.
	retained="$g_zxfer_run_tmp_root/discovery.1.raw"
	printf cache >"$retained"
	g_zxfer_run_tmp_counter=0
	set -f
	zxfer_create_runtime_artifact_workspace discovery sorted raw
	workspace=$g_zxfer_runtime_artifact_path_result
	case $- in *f*) restored_noglob=yes ;; *) restored_noglob=no ;; esac
	set +f
	assertEquals "Namespace collision checks restore the caller's noglob flag." yes "$restored_noglob"
	assertEquals "A retained sibling makes allocation choose another stem." \
		"$g_zxfer_run_tmp_root/discovery.2" "$workspace"
	assertEquals "The previous cache is preserved." cache "$(cat "$retained")"
	zxfer_cleanup_runtime_artifact_path_list "$g_zxfer_temp_file_group_result" "$workspace.raw"
	assertEquals "Retention cleanup succeeds." 0 "$?"
	assertFalse "The primary is released." "[ -e '$workspace' ]"
	assertFalse "The sort scratch is released." "[ -e '$workspace.sorted' ]"
	assertTrue "Only the published raw sibling survives." "[ -f '$workspace.raw' ]"
	assertEquals "Cleanup leaves the other family's cache untouched." cache "$(cat "$retained")"
}

test_runtime_workspace_rejects_invalid_names_and_fixed_file_collisions() {
	for invalid_name in '' . .. ../escape 'two words' "bad$ZXFER_TAB"; do
		g_zxfer_temp_file_group_result=stale
		g_zxfer_runtime_artifact_path_result=stale
		zxfer_create_runtime_artifact_workspace discovery "$invalid_name" >/dev/null 2>&1
		assertEquals "Unsafe workspace names are rejected before allocation." 1 "$?"
		assertEquals "Rejected names publish no group." "" "$g_zxfer_temp_file_group_result"
		assertEquals "Rejected names publish no stem." "" "$g_zxfer_runtime_artifact_path_result"
	done
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	sentinel="$TEST_TMPDIR/workspace-sentinel"
	printf untouched >"$sentinel"
	ln -s "$sentinel" "$g_zxfer_run_tmp_root/discovery.1.raw"
	zxfer_create_runtime_artifact_file discovery.1 raw >/dev/null 2>&1
	assertEquals "Fixed named allocation refuses a symlink collision." 1 "$?"
	assertEquals "A failed allocation publishes nothing." "" "$g_zxfer_runtime_artifact_path_result"
	assertEquals "No write follows the symlink." untouched "$(cat "$sentinel")"
}

test_runtime_workspace_partial_failure_preserves_status_and_releases_allocated_paths() {
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	calls=0
	# shellcheck disable=SC2120 # Called indirectly by the workspace allocator.
	zxfer_get_temp_file() {
		calls=$((calls + 1))
		[ "$calls" -ne 3 ] || return 73
		zxfer_create_runtime_artifact_file "$@"
	}
	g_zxfer_temp_file_group_result=stale
	status=0
	zxfer_create_runtime_artifact_workspace partial sorted raw || status=$?
	group_result=$g_zxfer_temp_file_group_result
	stem_result=$g_zxfer_runtime_artifact_path_result
	leaked=0
	for artifact in "$g_zxfer_run_tmp_root/partial.1" "$g_zxfer_run_tmp_root/partial.1.sorted"; do
		[ ! -e "$artifact" ] || leaked=$((leaked + 1))
	done
	unset -f zxfer_get_temp_file
	zxfer_source_modules_for_tests "$ZXFER_ROOT"
	assertEquals "A partial family preserves the allocation failure status." 73 "$status"
	assertEquals "A partial family publishes no group." "" "$group_result"
	assertEquals "A partial family publishes no stem." "" "$stem_result"
	assertEquals "Every successfully allocated file is released." 0 "$leaked"
}

test_zxfer_register_cleanup_pid_tracks_direct_children_without_identity_captures() {
	# This shell signals the child right after registering it, so the child
	# must already run its own program (see zxfer_runtime_spawn_live_child).
	zxfer_runtime_spawn_live_child tracked ||
		fail "Unable to start the live child."
	tracked_pid=$g_zxfer_runtime_live_child_pid

	zxfer_register_cleanup_pid "$tracked_pid" "unit cleanup helper"
	register_status=$?
	# A repeated registration must neither add nor rewrite the row.
	zxfer_register_cleanup_pid "$tracked_pid" "repeated cleanup helper"
	repeat_status=$?
	zxfer_find_cleanup_pid_record "$tracked_pid"
	find_status=$?

	kill -s TERM "$tracked_pid" >/dev/null 2>&1 || true
	wait "$tracked_pid" 2>/dev/null || true

	assertEquals "Registering a live direct child should succeed." 0 "$register_status"
	assertEquals "Registering a tracked child again should succeed." 0 "$repeat_status"
	assertEquals "Registered helpers should be findable by PID." 0 "$find_status"
	assertEquals "A tracked child should keep one row carrying its first PID, purpose, and signal scope." \
		"$tracked_pid	unit cleanup helper	pid" "$g_zxfer_cleanup_pid_records"
	assertEquals "Record lookups should publish the stored purpose." \
		"unit cleanup helper" "$g_zxfer_cleanup_pid_record_purpose"
}

test_cleanup_registration_retains_a_live_group_or_its_starting_leader() {
	output=$(
		kill() {
			[ "$*" = '-0 -23456' ] || [ "$*" = '-s 0 23457' ]
		}
		zxfer_register_cleanup_pid 23456 'departed leader' pgid
		zxfer_register_cleanup_pid 23457 'starting leader' pgid
		printf '%s\n' "$g_zxfer_cleanup_pid_records"
	)

	assertContains "A live group must remain tracked when its leader has already exited." \
		"$output" '23456	departed leader	pgid'
	assertContains "A new leader must remain tracked before it establishes its group." \
		"$output" '23457	starting leader	pgid'
}

test_zxfer_register_cleanup_pid_rejects_invalid_self_and_dead_pids() {
	zxfer_register_cleanup_pid "not-a-pid" "unit cleanup helper"
	invalid_status=$?
	zxfer_register_cleanup_pid "$$" "current shell"
	self_status=$?
	sh -c 'exit 0' &
	dead_pid=$!
	wait "$dead_pid" 2>/dev/null
	zxfer_register_cleanup_pid "$dead_pid" "already exited helper"
	dead_status=$?

	assertEquals "Non-numeric PIDs should be ignored without error." 0 "$invalid_status"
	assertEquals "The current shell PID should be ignored without error." 0 "$self_status"
	assertEquals "Already-exited helpers should be ignored without error." 0 "$dead_status"
	assertEquals "No registry rows should exist after rejected registrations." \
		"" "$g_zxfer_cleanup_pid_records"
}

test_zxfer_register_cleanup_pid_rejects_a_purpose_that_would_split_a_row() {
	capture_case() {
		zxfer_runtime_spawn_live_child tracked || exit 1
		tracked_pid=$g_zxfer_runtime_live_child_pid
		zxfer_register_cleanup_pid "$tracked_pid" "unit${ZXFER_TAB}helper"
		printf "tab_status=%s\n" "$?"
		zxfer_register_cleanup_pid "$tracked_pid" "unit${ZXFER_LF}helper"
		printf "newline_status=%s\n" "$?"
		printf "records=<%s>\n" "$g_zxfer_cleanup_pid_records"
		kill -s TERM "$tracked_pid" >/dev/null 2>&1 || true
		wait "$tracked_pid" 2>/dev/null || true
	}
	zxfer_test_capture_subshell capture_case
	output=$ZXFER_TEST_CAPTURE_OUTPUT

	assertContains "Registration should fail closed on a purpose with a tab." \
		"$output" "tab_status=1"
	assertContains "Registration should fail closed on a purpose with a line break." \
		"$output" "newline_status=1"
	assertContains "Failed registrations should not leave registry rows behind." \
		"$output" "records=<>"
}

test_zxfer_abort_cleanup_pid_signals_live_tracked_children_until_waited() {
	ready_file="$TEST_TMPDIR/abort_cleanup.ready"
	marker_file="$TEST_TMPDIR/abort_cleanup.marker"
	zxfer_runtime_spawn_term_trap_helper "$ready_file" "$marker_file" ||
		fail "Unable to start TERM-aware cleanup helper."
	tracked_pid=$g_zxfer_runtime_term_helper_pid

	zxfer_register_cleanup_pid "$tracked_pid" "unit cleanup helper"
	zxfer_abort_cleanup_pid "$tracked_pid" TERM
	abort_status=$?
	records_after_signal=$g_zxfer_cleanup_pid_records
	# An abort that never reached the helper would block wait forever. KILL
	# it once its TERM trap has had time to run, so the assertions fail.
	zxfer_runtime_wait_for_path "$marker_file" ||
		kill -s KILL "$tracked_pid" 2>/dev/null
	wait "$tracked_pid" 2>/dev/null
	reaped_status=$?
	zxfer_unregister_cleanup_pid "$tracked_pid"

	assertEquals "Aborting a live tracked helper should succeed." 0 "$abort_status"
	assertEquals "Aborting should leave no failure message." \
		"" "$g_zxfer_cleanup_pid_abort_failure_message"
	assertNotEquals "Signalling should retain the registry row until wait." "" "$records_after_signal"
	assertEquals "Wait/unregister should remove the registry row." "" "$g_zxfer_cleanup_pid_records"
	assertEquals "The aborted helper should have handled the TERM signal." \
		143 "$reaped_status"
	assertEquals "The aborted helper should have recorded its TERM trap." \
		"term" "$(tr -d '[:space:]' <"$marker_file")"
}

test_zxfer_abort_cleanup_pid_handles_untracked_and_already_exited_helpers() {
	zxfer_abort_cleanup_pid 99999 TERM
	untracked_status=$?

	sh -c 'exit 0' &
	dead_pid=$!
	g_zxfer_cleanup_pid_records="$dead_pid	already exited helper"
	wait "$dead_pid" 2>/dev/null
	zxfer_abort_cleanup_pid "$dead_pid" TERM
	dead_status=$?
	dead_records_after_signal=$g_zxfer_cleanup_pid_records
	zxfer_unregister_cleanup_pid "$dead_pid"

	assertEquals "Aborting an untracked PID should be a no-op success." 0 "$untracked_status"
	assertEquals "Aborting a tracked helper that already exited should succeed." 0 "$dead_status"
	assertNotEquals "Already-exited helpers should remain owned until explicit unregister." \
		"" "$dead_records_after_signal"
	assertEquals "Explicit unregister should release an already-exited helper." \
		"" "$g_zxfer_cleanup_pid_records"
	assertEquals "Already-exited helpers should leave no failure message." \
		"" "$g_zxfer_cleanup_pid_abort_failure_message"
}

test_zxfer_abort_cleanup_pid_fails_closed_when_signalling_a_live_helper_fails() {
	capture_case() {
		zxfer_runtime_spawn_live_child tracked || exit 1
		tracked_pid=$g_zxfer_runtime_live_child_pid
		zxfer_register_cleanup_pid "$tracked_pid" "unit cleanup helper"
		kill() {
			case "$2" in
			0)
				command kill -0 "$3" 2>/dev/null
				return $?
				;;
			esac
			return 1
		}
		zxfer_abort_cleanup_pid "$tracked_pid" TERM
		printf "status=%s\n" "$?"
		printf "message=%s\n" "$g_zxfer_cleanup_pid_abort_failure_message"
		printf "records=<%s>\n" "$g_zxfer_cleanup_pid_records"
		unset -f kill
		kill -s TERM "$tracked_pid" >/dev/null 2>&1 || true
		wait "$tracked_pid" 2>/dev/null || true
	}
	zxfer_test_capture_subshell capture_case
	output=$ZXFER_TEST_CAPTURE_OUTPUT

	assertContains "Aborting should fail closed when the signal cannot be delivered to a live helper." \
		"$output" "status=1"
	assertContains "Failed aborts should explain which helper could not be signalled." \
		"$output" "message=Failed to signal cleanup helper [unit cleanup helper] (PID "
	assertNotContains "Failed aborts should preserve the registry row for a later retry." \
		"$output" "records=<>"
}

test_zxfer_abort_helpers_treat_exit_during_failed_signal_as_success_without_duplicate_tracking() {
	capture_case() {
		g_zxfer_cleanup_pid_records="701	already tracked helper"
		kill() {
			case "$2" in
			0) return 0 ;;
			*) return 1 ;;
			esac
		}
		zxfer_abort_direct_child_pid 701 TERM "already tracked helper"
		printf "tracked_status=%s\n" "$?"
		printf "tracked_records=<%s>\n" "$g_zxfer_cleanup_pid_records"

		g_zxfer_cleanup_pid_records=""
		l_test_zero_calls=0
		kill() {
			case "$2" in
			0)
				l_test_zero_calls=$((l_test_zero_calls + 1))
				[ "$l_test_zero_calls" -eq 1 ]
				;;
			*) return 1 ;;
			esac
		}
		zxfer_abort_direct_child_pid 702 TERM "exiting direct helper"
		printf "direct_race_status=%s\n" "$?"
		printf "direct_race_records=<%s>\n" "$g_zxfer_cleanup_pid_records"

		g_zxfer_cleanup_pid_records="703	exiting tracked helper"
		l_test_zero_calls=0
		zxfer_abort_cleanup_pid 703 TERM
		printf "tracked_race_status=%s\n" "$?"
		printf "tracked_race_records=<%s>\n" "$g_zxfer_cleanup_pid_records"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "A failed signal to an already tracked live direct child should remain an error." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_status=1"
	assertContains "An already tracked direct child should not acquire a duplicate cleanup record." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_records=<701	already tracked helper>"
	assertContains "A direct child that exits after a failed signal should be treated as gone." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "direct_race_status=0"
	assertContains "An exited untracked direct child should not be added to cleanup tracking." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "direct_race_records=<>"
	assertContains "A registered helper that exits after a failed signal should be treated as gone." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_race_status=0"
	assertContains "Exit-race handling should retain ownership until the caller explicitly waits and unregisters." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_race_records=<703	exiting tracked helper>"
}

test_zxfer_cleanup_pid_abort_grace_wait_uses_bounded_default_for_invalid_internal_state() {
	capture_case() {
		g_zxfer_cleanup_pid_abort_grace_seconds=invalid
		sleep() {
			printf "sleep:%s\n" "$1"
		}

		zxfer_cleanup_pid_abort_grace_wait
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Invalid internal grace state should fall back to the bounded two-second delay." \
		"sleep:2" "$ZXFER_TEST_CAPTURE_OUTPUT"
	assertEquals "The bounded grace helper should succeed after the fallback delay." \
		0 "$ZXFER_TEST_CAPTURE_STATUS"
}

test_zxfer_abort_direct_child_pid_tracks_live_child_when_immediate_signal_fails() {
	capture_case() {
		zxfer_runtime_spawn_live_child child || exit 1
		child_pid=$g_zxfer_runtime_live_child_pid
		kill() {
			case "$2" in
			0) return 0 ;;
			*) return 1 ;;
			esac
		}
		zxfer_abort_direct_child_pid \
			"$child_pid" TERM "unregistered direct helper"
		printf "status=%s\n" "$?"
		printf "tracked=%s\n" "${g_zxfer_cleanup_pid_records%%"$ZXFER_TAB"*}"
		printf "records=%s\n" "$g_zxfer_cleanup_pid_records"
		unset -f kill
		kill -s TERM "$child_pid" >/dev/null 2>&1 || true
		wait "$child_pid" 2>/dev/null || true
	}
	zxfer_test_capture_subshell capture_case
	tracked_pid=$(printf '%s\n' "$ZXFER_TEST_CAPTURE_OUTPUT" | sed -n 's/^tracked=//p')

	assertContains "A failed immediate direct-child signal should remain a cleanup failure." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=1"
	assertNotNull "A live direct child whose immediate signal failed must remain registered for trap retry." \
		"$tracked_pid"
	assertContains "The retained cleanup row should preserve the direct-child purpose for diagnostics." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "unregistered direct helper"
}

test_zxfer_abort_direct_child_pid_rejects_invalid_self_and_dead_pids() {
	zxfer_abort_direct_child_pid "" TERM "unit direct helper"
	empty_status=$?
	zxfer_abort_direct_child_pid "not-a-pid" TERM "unit direct helper"
	invalid_status=$?
	zxfer_abort_direct_child_pid "$$" TERM "unit direct helper"
	self_status=$?
	sh -c 'exit 0' &
	dead_pid=$!
	wait "$dead_pid" 2>/dev/null
	zxfer_abort_direct_child_pid "$dead_pid" TERM "unit direct helper"
	dead_status=$?

	assertEquals "Empty PIDs should be a no-op success." 0 "$empty_status"
	assertEquals "Non-numeric PIDs should be a no-op success." 0 "$invalid_status"
	assertEquals "The current shell PID must be refused." 1 "$self_status"
	assertEquals "Already-exited children should be a no-op success." 0 "$dead_status"
}

test_zxfer_abort_direct_child_pid_still_signals_with_a_purpose_that_would_split_a_row() {
	capture_case() {
		zxfer_runtime_spawn_live_child child || exit 1
		child_pid=$g_zxfer_runtime_live_child_pid
		zxfer_abort_direct_child_pid "$child_pid" TERM "unit${ZXFER_LF}direct helper"
		printf "status=%s\n" "$?"
		printf "records=<%s>\n" "$g_zxfer_cleanup_pid_records"
		wait "$child_pid" 2>/dev/null
		[ "$?" -gt 128 ] && printf "%s\n" "child=signalled"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "A multi-line purpose must not stop the abort from signalling." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=0"
	assertContains "The child should have died from the signal." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "child=signalled"
	assertContains "A signalled child leaves no cleanup row." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "records=<>"
}

test_zxfer_kill_registered_cleanup_pids_reaps_successes_and_preserves_failures() {
	capture_case() {
		set +e
		g_zxfer_cleanup_pid_abort_grace_seconds=0
		g_zxfer_cleanup_pid_records="401	first helper
402	second helper"
		zxfer_abort_cleanup_pid() {
			if [ "$1" = "401" ]; then
				g_zxfer_cleanup_pid_abort_failure_message="first cleanup abort failed"
				return 1
			fi
			return 0
		}
		kill() {
			[ "$3" = "401" ]
		}

		zxfer_kill_registered_cleanup_pids
		printf "status=%s\n" "$?"
		printf "message=%s\n" "$g_zxfer_cleanup_pid_abort_failure_message"
		printf "remaining=<%s>\n" "$g_zxfer_cleanup_pid_records"
	}
	zxfer_test_capture_subshell capture_case
	output=$ZXFER_TEST_CAPTURE_OUTPUT

	assertContains "Cleanup-helper shutdown should preserve the first abort failure status." \
		"$output" "status=1"
	assertContains "Cleanup-helper shutdown should preserve the first abort failure message." \
		"$output" "message=first cleanup abort failed"
	assertContains "Cleanup-helper shutdown should reap successful helpers and retain only a live failed helper." \
		"$output" "remaining=<401	first helper>"
}

test_zxfer_kill_registered_cleanup_pids_escalates_term_resistant_children() {
	ready_file="$TEST_TMPDIR/cleanup_term_resistant.ready"
	sh -c '
		trap "" TERM
		: >"$1"
		while :; do sleep 1; done
	' zxfer-runtime-term-resistant "$ready_file" &
	child_pid=$!
	zxfer_runtime_wait_for_path "$ready_file" ||
		fail "TERM-resistant cleanup helper did not start."
	zxfer_register_cleanup_pid "$child_pid" "TERM-resistant cleanup helper"
	g_zxfer_cleanup_pid_abort_grace_seconds=0

	zxfer_kill_registered_cleanup_pids
	cleanup_status=$?

	assertEquals "Aggregate cleanup should KILL and reap a helper that ignores TERM." \
		0 "$cleanup_status"
	assertFalse "Aggregate cleanup must not leave the TERM-resistant child alive." \
		"kill -s 0 '$child_pid' 2>/dev/null"
	assertEquals "Aggregate cleanup should unregister the reaped child." \
		"" "$g_zxfer_cleanup_pid_records"
	# Keep a failed assertion from leaving this fixture alive.
	kill -s KILL "$child_pid" 2>/dev/null || :
}

test_cleanup_kills_group_descendants_after_the_leader_exits_on_term() {
	zxfer_reset_background_shell_spawn_mode
	zxfer_init_background_shell_spawn_mode
	if [ "$g_zxfer_background_shell_spawn_mode" = wrapper ]; then
		startSkipping
		return
	fi
	pid_file="$TEST_TMPDIR/group-resistant-child.pid"
	rm -f "$pid_file"
	zxfer_spawn_background_shell 'sh -c '\''trap "" TERM; echo $$ >"$1"; exec sleep 30'\'' zxfer-test "$1" & wait' "" "" "$pid_file"
	group_pid=$g_last_background_pid
	zxfer_register_cleanup_pid "$group_pid" "group cleanup fixture" "$g_zxfer_background_shell_scope"
	zxfer_runtime_wait_for_path "$pid_file" || fail "Group descendant did not start."
	child_pid=$(cat "$pid_file")
	g_zxfer_cleanup_pid_abort_grace_seconds=1
	zxfer_kill_registered_cleanup_pids
	cleanup_status=$?
	attempts=0
	while kill -s 0 "$child_pid" 2>/dev/null && [ "$attempts" -lt 50 ]; do
		sleep 0.1
		attempts=$((attempts + 1))
	done
	assertEquals "Group cleanup succeeds after the leader exits." 0 "$cleanup_status"
	assertFalse "The TERM-resistant descendant is killed after its leader exits." "kill -s 0 '$child_pid' 2>/dev/null"
	# Keep a failed assertion from leaving this fixture alive.
	zxfer_signal_background_shell "$group_pid" pgid KILL || :
	assertEquals "Successful group cleanup clears its registry." "" "$g_zxfer_cleanup_pid_records"
}

test_runtime_artifact_allocators_use_the_per_run_temp_root_for_files_and_dirs() {
	zxfer_create_runtime_artifact_file "runtime-file" >/dev/null
	file_status=$?
	file_path=$g_zxfer_runtime_artifact_path_result
	zxfer_create_private_temp_dir "runtime-dir" >/dev/null
	dir_status=$?
	dir_path=$g_zxfer_runtime_artifact_path_result

	assertEquals "Runtime artifact file allocation should succeed under the per-run temp root." \
		0 "$file_status"
	assertEquals "Runtime artifact directory allocation should succeed under the per-run temp root." \
		0 "$dir_status"
	assertNotEquals "Runtime artifact allocation should publish the per-run temp root." \
		"" "$g_zxfer_run_tmp_root"
	assertEquals "Runtime artifact allocation should retain the exact owner identity used by cleanup." \
		"$g_zxfer_run_tmp_root" "$g_zxfer_owned_run_tmp_root"
	assertContains "The per-run temp root should live under the validated temp root." \
		"$g_zxfer_run_tmp_root" "$TEST_TMPDIR/"
	assertEquals "The per-run temp root should be private to the current user (0700)." \
		"700" "$(zxfer_get_path_mode_octal "$g_zxfer_run_tmp_root")"
	assertContains "Runtime artifact files should be allocated under the per-run temp root." \
		"$file_path" "$g_zxfer_run_tmp_root/"
	assertContains "Runtime artifact directories should be allocated under the per-run temp root." \
		"$dir_path" "$g_zxfer_run_tmp_root/"
	assertTrue "Runtime artifact file allocation should create the requested file." \
		"[ -f \"$file_path\" ]"
	assertEquals "Runtime artifact files should be created owner-only (0600)." \
		"600" "$(zxfer_get_path_mode_octal "$file_path")"
	assertTrue "Runtime artifact directory allocation should create the requested directory." \
		"[ -d \"$dir_path\" ]"
	assertEquals "Runtime artifact directories should be created owner-only (0700)." \
		"700" "$(zxfer_get_path_mode_octal "$dir_path")"
}

test_zxfer_discard_runtime_cleanup_state_drops_inherited_handles_without_acting_on_them() {
	external_root="$TEST_TMPDIR/operator-owned-data"
	mkdir -p "$external_root"
	printf '%s\n' sentinel >"$external_root/sentinel"

	# Simulate an exported caller environment, including forged copies of the
	# internal provenance fields. Startup must discard all of it before any
	# cleanup-capable reset runs.
	g_zxfer_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root_parent=$TEST_TMPDIR
	g_zxfer_owned_run_tmp_root_identity="2	0	700"
	g_zxfer_cleanup_pid_records="424242	operator helper"
	g_zxfer_effective_tmpdir=$external_root
	g_zxfer_effective_tmpdir_requested=$external_root
	g_zxfer_runtime_artifact_path_result="$external_root/inherited-temp-result"

	zxfer_discard_runtime_cleanup_state

	assertTrue "Runtime initialization must not recursively remove an inherited run-root path." \
		"[ -f '$external_root/sentinel' ]"
	assertEquals "Runtime initialization should discard the inherited run-root handle." \
		"" "$g_zxfer_run_tmp_root"
	assertEquals "Runtime initialization should discard inherited run-root object identity." \
		"" "$g_zxfer_owned_run_tmp_root_identity"
	assertEquals "Runtime initialization should discard inherited cleanup PIDs without signalling them." \
		"" "$g_zxfer_cleanup_pid_records"
	assertEquals "Runtime initialization should discard an inherited effective-temp-directory memo." \
		"" "$g_zxfer_effective_tmpdir"
	assertEquals "Runtime initialization should discard inherited temp-file result state." \
		"" "$g_zxfer_runtime_artifact_path_result"
}

test_zxfer_remove_run_tmp_root_rejects_a_forged_or_unsafe_owner_shape() {
	external_root="$TEST_TMPDIR/operator-root"
	mkdir -p "$external_root"
	printf '%s\n' sentinel >"$external_root/sentinel"
	g_zxfer_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root_parent=$TEST_TMPDIR

	zxfer_remove_run_tmp_root
	remove_status=$?

	assertEquals "Whole-root cleanup must reject paths outside the private mktemp naming contract." \
		1 "$remove_status"
	assertTrue "Rejected whole-root cleanup must leave external sentinel data untouched." \
		"[ -f '$external_root/sentinel' ]"
	# Do not carry the deliberately inconsistent fixture into the next setUp.
	g_zxfer_run_tmp_root=""
	g_zxfer_owned_run_tmp_root=""
	g_zxfer_owned_run_tmp_root_parent=""
}

test_zxfer_run_tmp_root_provenance_handles_a_root_temp_parent_without_double_slashes() {
	template_record="$TEST_TMPDIR/root-parent-mktemp-template"
	output=$(
		(
			g_zxfer_run_tmp_root=""
			g_zxfer_owned_run_tmp_root=""
			g_zxfer_owned_run_tmp_root_parent=""
			g_zxfer_effective_tmpdir=""
			g_zxfer_effective_tmpdir_requested=""
			zxfer_try_get_effective_tmpdir() {
				g_zxfer_effective_tmpdir=/
				return 0
			}
			mktemp() {
				printf '%s\n' "$2" >"$template_record"
				printf '/zxfer.%s.ABC123\n' "$$"
			}
			zxfer_get_private_directory_security_record() {
				g_zxfer_private_directory_record_result="2${ZXFER_TAB}501${ZXFER_TAB}700"
			}

			zxfer_ensure_run_tmp_root
			printf 'status=%s\n' "$?"
			printf 'template=%s\n' "$(cat "$template_record")"
			printf 'root=%s\n' "$g_zxfer_run_tmp_root"
			zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_run_tmp_root"
			printf 'shape=%s\n' "$?"
		)
	)

	assertContains "A root temp parent should produce a single-slash mktemp template." \
		"$output" "template=/zxfer.$$.XXXXXX"
	assertContains "A normalized root-parent mktemp result should retain valid owner provenance." \
		"$output" "status=0"
	assertContains "Root-parent provenance validation should accept the direct-child result." \
		"$output" "shape=0"
	assertNotContains "Root-parent template construction must not introduce a double slash." \
		"$output" "template=//"
}

test_zxfer_ensure_run_tmp_root_validates_a_fresh_parent_once() {
	validation_log="$TEST_TMPDIR/fresh-parent-validation.log"
	: >"$validation_log"
	(
		zxfer_validate_temp_root_candidate() {
			printf '%s\n' "$1" >>"$validation_log"
			g_zxfer_temp_root_candidate_result=$1
		}
		g_zxfer_effective_tmpdir=""
		g_zxfer_effective_tmpdir_requested=""
		zxfer_ensure_run_tmp_root || exit 1
		zxfer_remove_run_tmp_root
	)
	assertEquals "A fresh parent is validated once before the first allocation." "$TEST_TMPDIR" "$(cat "$validation_log")"
}

test_zxfer_ensure_run_tmp_root_revalidates_memoized_tmpdir_before_mktemp() {
	effective_parent="$TEST_TMPDIR/effective-parent.$$"
	saved_parent="$TEST_TMPDIR/saved-effective-parent.$$"
	replacement_parent="$TEST_TMPDIR/replacement-parent.$$"
	mkdir -m 700 "$effective_parent" "$replacement_parent"
	TMPDIR=$effective_parent
	zxfer_try_get_effective_tmpdir >/dev/null ||
		fail "Unable to memoize the safe TMPDIR fixture."
	mv "$effective_parent" "$saved_parent"
	ln -s "$replacement_parent" "$effective_parent"

	zxfer_ensure_run_tmp_root >/dev/null 2>&1
	ensure_status=$?

	set -- "$replacement_parent"/zxfer.*
	assertEquals "Run-root allocation must reject a memoized TMPDIR pathname that was replaced before mktemp." \
		1 "$ensure_status"
	assertFalse "Rejected TMPDIR replacement must not allocate a run root in the symlink target." \
		"[ -e '$1' ]"
	rm -f "$effective_parent"
	mv "$saved_parent" "$effective_parent"
	TMPDIR=$TEST_TMPDIR
}

test_zxfer_find_default_tmpdir_skips_missing_and_unsafe_candidates() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	unsafe_tmp="$physical_tmpdir/default_candidate_unsafe"
	safe_tmp="$physical_tmpdir/default_candidate_safe"
	mkdir -p "$unsafe_tmp" "$safe_tmp"
	chmod 0777 "$unsafe_tmp"
	chmod 0700 "$safe_tmp"

	output=$(
		(
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$physical_tmpdir/default_candidate_missing" "$unsafe_tmp" "$safe_tmp"
			}
			zxfer_find_default_tmpdir
			printf 'status=%s result=%s\n' "$?" "$g_zxfer_temp_root_candidate_result"
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$unsafe_tmp"
			}
			zxfer_find_default_tmpdir
			printf 'none=%s result=<%s>\n' "$?" "$g_zxfer_temp_root_candidate_result"
			g_zxfer_temp_root_candidate_result=stale
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$physical_tmpdir/default_candidate_missing"
			}
			zxfer_find_default_tmpdir
			printf 'missing_only=%s result=<%s>\n' "$?" "$g_zxfer_temp_root_candidate_result"
		)
	)
	chmod 0700 "$unsafe_tmp"

	assertContains "The first safe default candidate should win over missing and unsafe ones." \
		"$output" "status=0 result=$safe_tmp"
	assertContains "No safe default candidate should fail with an empty result." \
		"$output" "none=1 result=<>"
	assertContains "Missing candidates must not leave a stale validated path." \
		"$output" "missing_only=1 result=<>"
}

test_zxfer_run_tmp_root_safe_shape_rejects_untrusted_parent_relationships() {
	capture_case() {
		g_zxfer_owned_run_tmp_root="/tmp/zxfer.$$.owned"
		g_zxfer_owned_run_tmp_root_parent="relative-parent"
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_owned_run_tmp_root"
		printf "relative_parent=%s\n" "$?"

		g_zxfer_owned_run_tmp_root="zxfer.$$.owned"
		g_zxfer_owned_run_tmp_root_parent="/"
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_owned_run_tmp_root"
		printf "relative_root=%s\n" "$?"

		g_zxfer_owned_run_tmp_root="/other/zxfer.$$.owned"
		g_zxfer_owned_run_tmp_root_parent="/tmp"
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_owned_run_tmp_root"
		printf "wrong_parent=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Whole-root cleanup should reject a relative recorded parent." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "relative_parent=1"
	assertContains "A root-parent allocation record should still require an absolute child path." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "relative_root=1"
	assertContains "Whole-root cleanup should reject a child outside its exact recorded parent." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "wrong_parent=1"
}

test_zxfer_ensure_run_tmp_root_removes_an_allocation_whose_identity_cannot_be_recorded() {
	candidate_root="$TEST_TMPDIR/zxfer.$$.identity-failure"
	capture_case() {
		g_zxfer_run_tmp_root=""
		g_zxfer_owned_run_tmp_root=""
		g_zxfer_owned_run_tmp_root_parent=""
		g_zxfer_owned_run_tmp_root_identity=""
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		zxfer_validate_temp_root_candidate() {
			g_zxfer_temp_root_candidate_result="$TEST_TMPDIR"
		}
		mktemp() {
			mkdir "$candidate_root" || return 1
			printf "%s\n" "$candidate_root"
		}
		zxfer_get_private_directory_security_record() {
			return 1
		}

		zxfer_ensure_run_tmp_root
		printf "status=%s\n" "$?"
		if [ -e "$candidate_root" ]; then
			printf "candidate_exists=yes\n"
		else
			printf "candidate_exists=no\n"
		fi
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Run-root allocation should fail closed when its object identity cannot be recorded." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=1"
	assertContains "An unidentified run-root allocation should be removed before failure returns." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "candidate_exists=no"
}

test_runtime_artifact_file_helpers_restore_run_umask_and_work_under_noclobber() {
	(
		# Use 027 so the result never depends on the developer's umask.
		umask 027
		zxfer_ensure_run_tmp_root || exit 1
		printf 'recorded=%s\n' "$g_zxfer_run_umask"
		zxfer_create_runtime_artifact_file "mode-probe" >/dev/null || exit 1
		printf 'mode=%s umask=%s\n' \
			"$(zxfer_get_path_mode_octal "$g_zxfer_runtime_artifact_path_result")" "$(umask)"
		case $- in *C*) echo "noclobber=on" ;; *) echo "noclobber=off" ;; esac

		# A caller that already set noclobber keeps it. A signal trap can also
		# run with the allocator's set -C, so the overwriting helpers must work.
		set -C
		zxfer_create_runtime_artifact_file "mode-probe" >/dev/null || exit 1
		case $- in *C*) echo "noclobber=on" ;; *) echo "noclobber=off" ;; esac
		zxfer_write_runtime_artifact_file "$g_zxfer_runtime_artifact_path_result" "payload" &&
			printf 'write=%s\n' "$(cat "$g_zxfer_runtime_artifact_path_result")"
	) >"$TEST_TMPDIR/runtime_alloc_modes.out" 2>&1

	assertEquals "The file allocator should create 0600 files, restore the recorded run umask and the caller's noclobber state, and the overwriting writer should work under noclobber." \
		"recorded=0027
mode=600 umask=0027
noclobber=off
noclobber=on
write=payload" "$(cat "$TEST_TMPDIR/runtime_alloc_modes.out")"
}

test_runtime_artifact_allocators_skip_pre_seeded_counter_names_in_current_shell() {
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	g_zxfer_run_tmp_counter=0
	: >"$g_zxfer_run_tmp_root/skip-file.1"
	zxfer_create_runtime_artifact_file "skip-file" >/dev/null
	file_status=$?
	file_path=$g_zxfer_runtime_artifact_path_result
	mkdir -m 700 "$g_zxfer_run_tmp_root/skip-dir.3"
	zxfer_create_private_temp_dir "skip-dir" >/dev/null
	dir_status=$?
	dir_path=$g_zxfer_runtime_artifact_path_result

	assertEquals "File allocation should succeed after skipping a taken counter name." \
		0 "$file_status"
	assertEquals "File allocation should advance past the taken counter name." \
		"$g_zxfer_run_tmp_root/skip-file.2" "$file_path"
	assertEquals "Directory allocation should succeed after skipping a taken counter name." \
		0 "$dir_status"
	assertEquals "Directory allocation should advance past the taken counter name." \
		"$g_zxfer_run_tmp_root/skip-dir.4" "$dir_path"
}

test_runtime_artifact_allocators_fail_closed_when_the_target_path_rejects_writes() {
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	# A valid prefix longer than NAME_MAX (255 bytes on every supported file
	# system) cannot be created, even by root in the FreeBSD shunit2 guest,
	# where chmod-only fixtures are bypassable. A prefix holding a slash
	# would stop at the prefix check instead.
	long_prefix=z
	while [ "${#long_prefix}" -lt 300 ]; do
		long_prefix=$long_prefix$long_prefix
	done
	zxfer_create_runtime_artifact_file "$long_prefix" >/dev/null 2>&1
	file_status=$?
	file_result=$g_zxfer_runtime_artifact_path_result
	zxfer_create_private_temp_dir "$long_prefix" >/dev/null 2>&1
	dir_status=$?
	dir_result=$g_zxfer_runtime_artifact_path_result

	assertEquals "File allocation should fail closed when the target path rejects writes." \
		1 "$file_status"
	assertEquals "A failed file allocation should publish no path." "" "$file_result"
	assertEquals "Directory allocation should fail closed when the target path rejects writes." \
		1 "$dir_status"
	assertEquals "A failed directory allocation should publish no path." "" "$dir_result"
}

test_runtime_artifact_allocators_skip_taken_names_after_subshell_allocations() {
	# Allocate through command substitutions so the counter bumps never reach
	# this shell; the allocator must still hand out unique, existing paths.
	# The root exists first, as the eager session root does, so both
	# substitutions allocate in it rather than each in a root of its own.
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	# shellcheck disable=SC2119 # Use the default unnamed allocation in a subshell.
	first_path=$(zxfer_get_temp_file && printf '%s' "$g_zxfer_runtime_artifact_path_result")
	printf 'first payload\n' >"$first_path"
	# shellcheck disable=SC2119 # Use the default unnamed allocation in a subshell.
	second_path=$(zxfer_get_temp_file && printf '%s' "$g_zxfer_runtime_artifact_path_result")

	assertEquals "Both subshell allocations should use the shared run root." \
		"$g_zxfer_run_tmp_root $g_zxfer_run_tmp_root" "${first_path%/*} ${second_path%/*}"
	assertNotEquals "Subshell allocations should never reuse a taken temp path." \
		"$first_path" "$second_path"
	assertEquals "Subshell allocations should never truncate earlier allocations." \
		"first payload" "$(cat "$first_path")"
	assertTrue "Subshell allocations should create the later temp file." \
		"[ -f \"$second_path\" ]"
}

test_trap_cleanup_steps_keep_what_rm_could_not_remove() {
	output=$(
		(
			zxfer_ensure_run_tmp_root || exit 90
			rm() {
				return 1
			}
			zxfer_remove_run_tmp_root
			printf 'root_status=%s\n' "$?"
			printf 'root_retained=<%s>\n' "$([ -n "$g_zxfer_run_tmp_root" ] && printf yes || printf no)"
			unset -f rm
			zxfer_remove_run_tmp_root
			printf 'retry_root=<%s>\n' "$g_zxfer_run_tmp_root"
		)
	)

	assertContains "Run-root removal should report a root rm could not remove." \
		"$output" "root_status=1"
	assertContains "A run root rm could not remove should stay tracked for a later sweep." \
		"$output" "root_retained=<yes>"
	assertContains "A later sweep should remove what the failed one kept." \
		"$output" "retry_root=<>"
}

test_zxfer_cleanup_runtime_artifact_path_preserves_failure_when_delete_fails() {
	zxfer_create_runtime_artifact_file "cleanup-failure" >/dev/null ||
		fail "Unable to allocate the cleanup-failure fixture."
	artifact_path=$g_zxfer_runtime_artifact_path_result

	output=$(
		(
			rm() {
				return 1
			}
			zxfer_cleanup_runtime_artifact_path "$artifact_path"
			printf 'status=%s\n' "$?"
		)
	)

	assertContains "Runtime artifact cleanup should preserve failure when an artifact cannot be deleted." \
		"$output" "status=1"
	assertTrue "Runtime artifact cleanup failures should leave the undeleted artifact for whole-root cleanup." \
		"[ -e \"$artifact_path\" ]"
}

test_zxfer_cleanup_runtime_artifact_path_rejects_unowned_outside_paths() {
	outside_path="$TEST_TMPDIR/operator-data"
	mkdir -p "$outside_path"
	: >"$outside_path/must-survive"

	zxfer_cleanup_runtime_artifact_path "$outside_path" >/dev/null 2>&1
	cleanup_status=$?

	assertEquals "Generic runtime cleanup should reject paths outside the private root and exact registry." \
		1 "$cleanup_status"
	assertTrue "Rejected outside paths and their contents must remain untouched." \
		"[ -f '$outside_path/must-survive' ]"
}

test_zxfer_cleanup_runtime_artifact_path_rejects_replaced_run_root_parent() {
	zxfer_create_private_temp_dir "owned-child" >/dev/null
	owned_child=$g_zxfer_runtime_artifact_path_result
	run_root=$g_zxfer_run_tmp_root
	saved_root="$TEST_TMPDIR/saved-run-root.$$"
	external_root="$TEST_TMPDIR/external-run-root.$$"
	mkdir -p "$external_root/owned-child"
	: >"$external_root/owned-child/must-survive"
	mv "$run_root" "$saved_root"
	ln -s "$external_root" "$run_root"

	zxfer_cleanup_runtime_artifact_path "$owned_child" >/dev/null 2>&1
	cleanup_status=$?

	rm -f "$run_root"
	mv "$saved_root" "$run_root"
	zxfer_remove_run_tmp_root >/dev/null
	assertEquals "Child cleanup must reject a run-root pathname replaced by a symlink." \
		1 "$cleanup_status"
	assertTrue "Rejected run-root substitution must not traverse into and delete an external child." \
		"[ -f '$external_root/owned-child/must-survive' ]"
}

test_zxfer_remove_run_tmp_root_rejects_same_mode_owner_directory_replacement() {
	zxfer_create_private_temp_dir "original-child" >/dev/null
	run_root=$g_zxfer_run_tmp_root
	saved_root="$TEST_TMPDIR/saved-owned-run-root.$$"
	mv "$run_root" "$saved_root"
	mkdir -m 700 "$run_root"
	: >"$run_root/must-survive"

	zxfer_remove_run_tmp_root >/dev/null 2>&1
	remove_status=$?

	assertEquals "Whole-root cleanup must reject a same-owner mode-0700 directory that replaced the allocated object." \
		1 "$remove_status"
	assertTrue "Rejected run-root object replacement must not delete its contents." \
		"[ -f '$run_root/must-survive' ]"
	rm -f "$run_root/must-survive"
	rmdir "$run_root"
	mv "$saved_root" "$run_root"
	zxfer_remove_run_tmp_root >/dev/null
}

test_zxfer_run_tmp_root_lifecycle_compares_the_creation_record_without_id() {
	id_log="$TEST_TMPDIR/run-root-id.log"
	fake_id_dir="$TEST_TMPDIR/run-root-fake-id"
	rm -f "$id_log"
	mkdir -p "$fake_id_dir"
	# The effective-UID lookup runs `exec id`, so only a command on PATH can
	# stand in for it.
	printf '#!/bin/sh\nprintf "%%s\\n" "$*" >>"%s"\nexit 1\n' "$id_log" >"$fake_id_dir/id"
	chmod 755 "$fake_id_dir/id"
	output=$(
		(
			zxfer_discard_runtime_cleanup_state
			zxfer_ensure_run_tmp_root || exit 90
			run_root=$g_zxfer_run_tmp_root
			g_zxfer_effective_uid=""
			PATH="$fake_id_dir:$PATH"
			printf 'record_mode=%s\n' "${g_zxfer_owned_run_tmp_root_identity##*"$ZXFER_TAB"}"
			chmod 755 "$run_root"
			zxfer_remove_run_tmp_root
			printf 'widened_status=%s\n' "$?"
			chmod 700 "$run_root"
			zxfer_remove_run_tmp_root
			printf 'restored_status=%s\n' "$?"
			[ -e "$run_root" ] && printf '%s\n' 'root=present'
		)
	)

	assertContains "Root creation should record the private mode with its identity." \
		"$output" "record_mode=700"
	assertContains "Whole-root removal must refuse a root whose mode is no longer 0700." \
		"$output" "widened_status=1"
	assertContains "Whole-root removal should succeed once the recorded state is back." \
		"$output" "restored_status=0"
	assertNotContains "The removed root must not remain." "$output" "root=present"
	assertFalse "Whole-root removal must not run id." "[ -s '$id_log' ]"
}

test_zxfer_ensure_run_tmp_root_refuses_a_mktemp_answer_outside_its_template() {
	foreign_dir="$TEST_TMPDIR/operator-owned-dir.$$"
	mkdir -m 700 "$foreign_dir"
	: >"$foreign_dir/must-survive"
	capture_case() {
		zxfer_discard_runtime_cleanup_state
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		mktemp() {
			printf "%s\n" "$foreign_dir"
		}
		zxfer_ensure_run_tmp_root
		printf "status=%s root=<%s> owned=<%s> parent=<%s>\n" "$?" \
			"$g_zxfer_run_tmp_root" "$g_zxfer_owned_run_tmp_root" \
			"$g_zxfer_owned_run_tmp_root_parent"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Run-root creation should refuse a path outside the zxfer.<pid>.* template and record nothing." \
		"status=1 root=<> owned=<> parent=<>" "$ZXFER_TEST_CAPTURE_OUTPUT"
	assertTrue "A refused mktemp answer must not be removed." \
		"[ -f '$foreign_dir/must-survive' ]"
}

test_zxfer_ensure_run_tmp_root_rejects_a_root_that_is_not_mode_0700() {
	candidate_root="$TEST_TMPDIR/zxfer.$$.wide-mode"
	capture_case() {
		zxfer_discard_runtime_cleanup_state
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		mktemp() {
			mkdir -m 755 "$candidate_root" || return 1
			printf "%s\n" "$candidate_root"
		}
		zxfer_ensure_run_tmp_root
		printf "status=%s root=<%s>\n" "$?" "$g_zxfer_run_tmp_root"
		[ -e "$candidate_root" ] && printf "%s\n" "candidate=present"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Run-root allocation should fail closed when the new root is not private." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=1 root=<>"
	assertNotContains "A rejected run root should be removed before failure returns." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "candidate=present"
}

test_zxfer_ensure_run_tmp_root_accepts_special_bits_in_front_of_mode_0700() {
	candidate_root="$TEST_TMPDIR/zxfer.$$.setgid-mode"
	capture_case() {
		zxfer_discard_runtime_cleanup_state
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		mktemp() {
			mkdir -m 700 "$candidate_root" || return 1
			printf "%s\n" "$candidate_root"
		}
		zxfer_get_private_directory_security_record() {
			g_zxfer_private_directory_record_result="2${ZXFER_TAB}0${ZXFER_TAB}2700"
		}
		zxfer_ensure_run_tmp_root
		printf "status=%s root=<%s>\n" "$?" "$g_zxfer_run_tmp_root"
		zxfer_run_tmp_root_is_current_private_dir "$g_zxfer_run_tmp_root"
		printf "current=%s\n" "$?"
		rmdir "$candidate_root"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "A 0700 root with a GNU-reported setgid bit (2700) should be accepted." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=0 root=<$candidate_root>"
	assertContains "Removal should accept the unchanged 2700 creation record." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "current=0"
}

test_runtime_artifact_allocators_reject_path_components_in_prefixes() {
	escape_path="$TEST_TMPDIR/escape.1"

	zxfer_create_runtime_artifact_file "../escape" >/dev/null 2>&1
	file_status=$?
	zxfer_create_private_temp_dir "../escape" >/dev/null 2>&1
	dir_status=$?

	assertEquals "Runtime artifact file prefixes should reject parent-directory components." \
		1 "$file_status"
	assertEquals "Runtime artifact directory prefixes should reject parent-directory components." \
		1 "$dir_status"
	assertFalse "Rejected prefixes must not allocate outside the private run root." \
		"[ -e '$escape_path' ]"
}

test_zxfer_cleanup_runtime_artifact_path_list_preserves_failures_when_one_path_cannot_be_removed() {
	output_file="$TEST_TMPDIR/runtime_cleanup_paths_failure.out"

	(
		zxfer_cleanup_runtime_artifact_path() {
			case "$1" in
			fail-path) return 1 ;;
			esac
			command printf 'cleaned=%s\n' "$1"
			return 0
		}
		set +e
		zxfer_cleanup_runtime_artifact_path_list "
fail-path

ok-path"
		status=$?
		set -e
		command printf 'status=%s\n' "$status"
	) >"$output_file"
	output=$(cat "$output_file")

	assertContains "List-based runtime artifact cleanup should still attempt later paths after an earlier failure." \
		"$output" "cleaned=ok-path"
	assertContains "List-based runtime artifact cleanup should return failure when any one path cannot be removed." \
		"$output" "status=1"
}

test_zxfer_cleanup_runtime_artifact_path_list_removes_newline_delimited_paths() {
	zxfer_create_runtime_artifact_file "runtime-cleanup-list-file" >/dev/null
	file_path=$g_zxfer_runtime_artifact_path_result
	zxfer_create_private_temp_dir "runtime-cleanup-list-dir" >/dev/null
	dir_path=$g_zxfer_runtime_artifact_path_result
	path_list=$(printf '%s\n%s\n' "$file_path" "$dir_path")

	zxfer_cleanup_runtime_artifact_path_list "$path_list"
	cleanup_status=$?

	assertEquals "List-based runtime artifact cleanup should succeed when every listed artifact is removed." \
		0 "$cleanup_status"
	assertFalse "List-based runtime artifact cleanup should remove listed files." \
		"[ -e \"$file_path\" ]"
	assertFalse "List-based runtime artifact cleanup should remove listed directories." \
		"[ -e \"$dir_path\" ]"
}

test_runtime_file_list_cleanup_batches_rm_and_retains_unowned_paths() {
	zxfer_create_runtime_artifact_file "batch-one" >/dev/null
	first_path=$g_zxfer_runtime_artifact_path_result
	zxfer_create_runtime_artifact_file "batch-two" >/dev/null
	second_path=$g_zxfer_runtime_artifact_path_result
	outside_path="$TEST_TMPDIR/unowned-sentinel"
	printf sentinel >"$outside_path"
	rm_log="$TEST_TMPDIR/batched-rm.log"
	: >"$rm_log"
	(
		rm() {
			printf 'rm\n' >>"$rm_log"
			command rm "$@"
		}
		zxfer_cleanup_runtime_artifact_path_list "$first_path
$outside_path
$second_path" "$outside_path"
	)
	cleanup_status=$?
	assertEquals "An unowned path makes cleanup fail closed." 1 "$cleanup_status"
	assertEquals "Owned regular files use one rm invocation." rm "$(cat "$rm_log")"
	assertFalse "The first owned file is removed." "[ -e '$first_path' ]"
	assertFalse "The second owned file is removed." "[ -e '$second_path' ]"
	assertEquals "Unowned data stays untouched." sentinel "$(cat "$outside_path")"
}

test_runtime_file_list_cleanup_retains_multiple_exact_paths_and_removes_other_siblings() {
	zxfer_create_runtime_artifact_workspace multi-retain sorted raw raw2 destination ||
		fail "Unable to allocate the multi-retain workspace."
	workspace=$g_zxfer_runtime_artifact_path_result
	group_paths=$g_zxfer_temp_file_group_result
	rm_log="$TEST_TMPDIR/multi-retain-rm.log"
	: >"$rm_log"
	(
		rm() {
			printf 'rm\n' >>"$rm_log"
			command rm "$@"
		}
		zxfer_cleanup_runtime_artifact_path_list "$group_paths" "" "$workspace.raw" "$workspace.destination"
	)
	cleanup_status=$?

	assertEquals "Multi-retain cleanup should succeed when every retained path belongs to the run root." \
		0 "$cleanup_status"
	assertEquals "Non-retained siblings should share one batched rm invocation." \
		"rm" "$(cat "$rm_log")"
	assertFalse "The primary workspace file should be removed." "[ -e '$workspace' ]"
	assertFalse "Non-retained siblings should be removed." "[ -e '$workspace.sorted' ]"
	assertFalse "Whole-line matching must not retain a sibling that only shares a prefix." \
		"[ -e '$workspace.raw2' ]"
	assertTrue "The first retained sibling should survive." "[ -f '$workspace.raw' ]"
	assertTrue "The second retained sibling should survive." "[ -f '$workspace.destination' ]"

	outside_path="$TEST_TMPDIR/multi-retain-unowned"
	printf 'keep' >"$outside_path"
	zxfer_cleanup_runtime_artifact_path_list "$workspace.raw
$outside_path
$workspace.destination" "$workspace.raw" "$outside_path"
	outside_status=$?
	assertEquals "Retaining an outside path alongside an owned path must still fail closed." \
		1 "$outside_status"
	assertTrue "The owned retained path should stay untouched." "[ -f '$workspace.raw' ]"
	assertFalse "Unretained owned paths should still be removed." "[ -e '$workspace.destination' ]"
	assertEquals "The outside path must stay untouched." "keep" "$(cat "$outside_path")"
}

test_runtime_file_list_cleanup_preserves_partial_rm_failure() {
	zxfer_create_runtime_artifact_file "partial-one" >/dev/null
	first_path=$g_zxfer_runtime_artifact_path_result
	zxfer_create_runtime_artifact_file "partial-two" >/dev/null
	second_path=$g_zxfer_runtime_artifact_path_result
	(
		rm() {
			command rm -f "$first_path"
			return 1
		}
		zxfer_cleanup_runtime_artifact_path_list "$first_path
$second_path"
	)
	cleanup_status=$?
	assertEquals "A partial rm failure is preserved." 1 "$cleanup_status"
	assertFalse "A file removed before the failure stays removed." "[ -e '$first_path' ]"
	assertTrue "The failed file remains for whole-root cleanup." "[ -f '$second_path' ]"
}

test_zxfer_write_and_read_runtime_artifact_file_preserve_multiline_payloads() {
	read_output_file="$TEST_TMPDIR/runtime-readback.out"
	zxfer_create_runtime_artifact_file "runtime-readback" >/dev/null
	artifact_path=$g_zxfer_runtime_artifact_path_result
	payload=$(printf '%s\n' \
		"line one" \
		"line two")

	zxfer_write_runtime_artifact_file "$artifact_path" "$payload"
	write_status=$?
	zxfer_read_runtime_artifact_file "$artifact_path" >"$read_output_file"
	read_status=$?
	read_output=$(cat "$read_output_file")

	assertEquals "Runtime artifact writes should succeed for multiline payloads." \
		0 "$write_status"
	assertEquals "Runtime artifact reads should succeed for multiline payloads." \
		0 "$read_status"
	assertEquals "Runtime artifact reads should print nothing." \
		"" "$read_output"
	assertEquals "Runtime artifact reads should publish the exact multiline payload in shared scratch state." \
		"$payload" "$g_zxfer_runtime_artifact_read_result"
}

test_zxfer_read_runtime_artifact_file_preserves_trailing_blank_lines_exactly() {
	read_output_file="$TEST_TMPDIR/runtime-readback-trailing.out"
	scratch_output_file="$TEST_TMPDIR/runtime-readback-trailing.scratch"
	expected_hex="6c696e65206f6e650a0a0a"
	zxfer_create_runtime_artifact_file "runtime-readback-trailing" >/dev/null
	artifact_path=$g_zxfer_runtime_artifact_path_result
	printf 'line one\n\n\n' >"$artifact_path"

	zxfer_read_runtime_artifact_file "$artifact_path" >"$read_output_file"
	read_status=$?
	printf '%s' "$g_zxfer_runtime_artifact_read_result" >"$scratch_output_file"
	scratch_output_hex=$(od -An -tx1 -v "$scratch_output_file" | tr -d ' \n')

	assertEquals "Runtime artifact reads with trailing blank lines should succeed." \
		0 "$read_status"
	assertFalse "Runtime artifact reads should print nothing." \
		"[ -s '$read_output_file' ]"
	assertEquals "Runtime artifact reads should preserve trailing blank lines in shared scratch state." \
		"$expected_hex" "$scratch_output_hex"
}

test_zxfer_read_runtime_artifact_file_preserves_nonzero_status_and_clears_scratch() {
	artifact_path="$TEST_TMPDIR/runtime-readback-failure"
	: >"$artifact_path"

	output=$(
		(
			g_zxfer_runtime_artifact_read_result="stale-runtime-readback"
			cat() {
				return 26
			}
			zxfer_read_runtime_artifact_file "$artifact_path" >/dev/null
			status=$?
			printf 'status=%s\n' "$status"
			printf 'scratch=<%s>\n' "$g_zxfer_runtime_artifact_read_result"
		)
	)

	assertContains "Runtime artifact readback failures should preserve the original nonzero status." \
		"$output" "status=26"
	assertContains "Runtime artifact readback failures should clear the shared readback scratch state." \
		"$output" "scratch=<>"
}

test_zxfer_read_runtime_artifact_file_trimmed_strips_one_trailing_newline_from_scratch() {
	read_output_file="$TEST_TMPDIR/runtime-readback-trimmed.out"
	scratch_output_file="$TEST_TMPDIR/runtime-readback-trimmed.scratch"
	expected_scratch_hex="6c696e65206f6e650a0a"
	zxfer_create_runtime_artifact_file "runtime-readback-trimmed" >/dev/null
	artifact_path=$g_zxfer_runtime_artifact_path_result
	printf 'line one\n\n\n' >"$artifact_path"

	zxfer_read_runtime_artifact_file_trimmed "$artifact_path" >"$read_output_file"
	read_status=$?
	printf '%s' "$g_zxfer_runtime_artifact_read_result" >"$scratch_output_file"
	scratch_output_hex=$(od -An -tx1 -v "$scratch_output_file" | tr -d ' \n')

	assertEquals "Trimmed runtime artifact reads should preserve a successful status." \
		0 "$read_status"
	assertFalse "Trimmed runtime artifact reads should print nothing." \
		"[ -s '$read_output_file' ]"
	assertEquals "Trimmed runtime artifact reads should strip exactly one trailing newline in shared scratch state." \
		"$expected_scratch_hex" "$scratch_output_hex"
}

test_zxfer_read_runtime_artifact_file_trimmed_preserves_read_failures() {
	artifact_path="$TEST_TMPDIR/runtime-readback-trimmed-failure"
	: >"$artifact_path"

	output=$(
		(
			g_zxfer_runtime_artifact_read_result="stale-runtime-readback"
			zxfer_read_runtime_artifact_file() {
				g_zxfer_runtime_artifact_read_result=""
				return 29
			}
			zxfer_read_runtime_artifact_file_trimmed "$artifact_path" >/dev/null
			status=$?
			printf 'status=%s\n' "$status"
			printf 'scratch=<%s>\n' "$g_zxfer_runtime_artifact_read_result"
		)
	)

	assertContains "Trimmed runtime artifact reads should preserve lower-level read failures." \
		"$output" "status=29"
	assertContains "Trimmed runtime artifact reads should leave the lower-level failure scratch state intact." \
		"$output" "scratch=<>"
}

test_zxfer_write_runtime_artifact_file_creates_empty_files_without_caller_truncation() {
	artifact_path="$TEST_TMPDIR/runtime-empty-payload"

	zxfer_write_runtime_artifact_file "$artifact_path" ""
	write_status=$?

	assertEquals "Runtime artifact writes should succeed when asked to create an empty file." \
		0 "$write_status"
	assertTrue "Runtime artifact writes should create the destination file for empty payloads." \
		"[ -f \"$artifact_path\" ]"
	assertTrue "Runtime artifact writes should leave empty payload files at zero bytes." \
		"[ ! -s \"$artifact_path\" ]"
}

test_zxfer_write_runtime_artifact_file_suppresses_shell_redirection_stderr() {
	artifact_path="$TEST_TMPDIR/runtime-missing-parent/payload"

	output=$(
		(
			zxfer_write_runtime_artifact_file "$artifact_path" "payload"
			printf 'status=%s\n' "$?"
		) 2>&1
	)

	assertEquals "Runtime artifact write failures should stay silent so callers control the operator-facing error." \
		"status=1" "$output"
}

test_zxfer_write_runtime_artifact_file_preserves_non_redirection_failure_status() {
	artifact_path="$TEST_TMPDIR/runtime-nonredirection-failure"

	output=$(
		(
			printf() {
				return 7
			}
			set +e
			zxfer_write_runtime_artifact_file "$artifact_path" "payload"
			status=$?
			set -e
			command printf 'status=%s\n' "$status"
		)
	)

	assertContains "Runtime artifact writes should preserve non-redirection shell failures from the payload writer." \
		"$output" "status=7"
}

test_zxfer_write_runtime_artifact_lines_writes_truncates_and_normalizes_under_noclobber() {
	artifact_path="$TEST_TMPDIR/runtime-lines-noclobber"

	out=$(
		(
			set -C
			zxfer_write_runtime_artifact_lines "$artifact_path" "alpha" "beta" || exit 10
			first=$(cat "$artifact_path")
			zxfer_write_runtime_artifact_lines "$artifact_path" || exit 11
			empty_size=0
			[ ! -s "$artifact_path" ] || empty_size=1
			zxfer_write_runtime_artifact_lines "$TEST_TMPDIR/missing-dir/lines" "gamma" 2>"$TEST_TMPDIR/lines.err"
			missing_status=$?
			zxfer_write_runtime_artifact_lines "$TEST_TMPDIR/missing-dir/empty" 2>"$TEST_TMPDIR/empty.err"
			missing_empty_status=$?
			printf 'first=<%s> empty=%s missing=%s missing_empty=%s err=<%s>\n' \
				"$first" "$empty_size" "$missing_status" "$missing_empty_status" \
				"$(cat "$TEST_TMPDIR/lines.err")$(cat "$TEST_TMPDIR/empty.err")"
		)
	)
	run_status=$?

	assertEquals "Line writer should overwrite and truncate under set -C." 0 "$run_status"
	assertEquals "Line writer output and silent missing-dir normalization should match." \
		"first=<alpha
beta> empty=0 missing=1 missing_empty=1 err=<>" "$out"
}

test_runtime_artifact_cleanup_takes_only_direct_run_root_children() {
	child_statuses=$(
		(
			zxfer_ensure_run_tmp_root || exit 90
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_run_tmp_root/child"
			printf 'direct=%s ' "$?"
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_run_tmp_root/nested/child"
			printf 'nested=%s ' "$?"
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_run_tmp_root/.."
			printf 'dotdot=%s\n' "$?"
			zxfer_remove_run_tmp_root
		)
	)

	assertEquals "A contained runtime artifact must be one direct run-root child, never a nested or parent path." \
		"direct=0 nested=1 dotdot=1" "$child_statuses"
}

test_try_get_effective_tmpdir_fails_cleanly_when_no_safe_default_exists() {
	output=$(
		(
			unset TMPDIR
			g_zxfer_effective_tmpdir=""
			g_zxfer_effective_tmpdir_requested=""
			# A candidate list with no safe entry exhausts the fallback walk.
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$TEST_TMPDIR/no-such-default-candidate"
			}
			set +e
			zxfer_try_get_effective_tmpdir >/dev/null
			status=$?
			printf 'status=%s\n' "$status"
			printf 'requested=%s\n' "${g_zxfer_effective_tmpdir_requested:-}"
			printf 'effective=<%s>\n' "${g_zxfer_effective_tmpdir:-}"
		)
	)

	assertEquals "Temp-root resolution should fail cleanly when both TMPDIR and the built-in defaults are unavailable." \
		"status=1
requested=__ZXFER_DEFAULT_TMPDIR__
effective=<>" "$output"
}

# Reuse retains owned bytes and allocation counters; inherited outside paths
# are never adopted, even when they point to an existing operator file.
test_runtime_artifact_reuse_keeps_owned_files_and_replaces_outside_paths() {
	zxfer_ensure_runtime_artifact_file "" reusable || return
	reusable_file=$g_zxfer_runtime_artifact_path_result
	printf 'owned bytes\n' >"$reusable_file"
	allocation_count=$g_zxfer_run_tmp_counter
	zxfer_ensure_runtime_artifact_file "$reusable_file" reusable || return
	assertEquals "Reuse should return the owned path without allocating." \
		"$reusable_file|$allocation_count" "$g_zxfer_runtime_artifact_path_result|$g_zxfer_run_tmp_counter"
	assertEquals "Reuse must preserve the file's contents." "owned bytes" "$(cat "$reusable_file")"

	outside_file="$TEST_TMPDIR/reusable-operator-file"
	printf 'operator bytes\n' >"$outside_file"
	ln -s "$outside_file" "$TEST_TMPDIR/reusable-outside-link"
	zxfer_ensure_runtime_artifact_file "$TEST_TMPDIR/reusable-outside-link" reusable || return
	assertNotEquals "An outside path is replaced with a fresh owned file." \
		"$TEST_TMPDIR/reusable-outside-link" "$g_zxfer_runtime_artifact_path_result"
	assertContains "The replacement belongs to this run's root." \
		"$g_zxfer_runtime_artifact_path_result" "$g_zxfer_run_tmp_root/"
	assertEquals "Replacement files remain owner-only." \
		600 "$(zxfer_get_path_mode_octal "$g_zxfer_runtime_artifact_path_result")"
	assertEquals "The outside file is untouched." "operator bytes" "$(cat "$outside_file")"

	# Strict containment: .. escapes, nested paths, deleted children, symlinks,
	# and directories under the run root must never be reused.
	escape_target="$TEST_TMPDIR/reusable-dotdot-escape"
	printf 'escape bytes\n' >"$escape_target"
	nested_dir="$g_zxfer_run_tmp_root/nested-dir"
	mkdir -m 700 "$nested_dir"
	nested_file="$nested_dir/child"
	printf 'nested bytes\n' >"$nested_file"
	child_link="$g_zxfer_run_tmp_root/reusable-child-link"
	ln -s "$outside_file" "$child_link"
	rm -f "$reusable_file"

	for bad_candidate in \
		"$g_zxfer_run_tmp_root/../reusable-dotdot-escape" \
		"$nested_file" \
		"$reusable_file" \
		"$child_link" \
		"$nested_dir"; do
		zxfer_ensure_runtime_artifact_file "$bad_candidate" reusable || return
		replacement=$g_zxfer_runtime_artifact_path_result
		assertNotEquals "Unsafe candidate [$bad_candidate] must never be reused." \
			"$bad_candidate" "$replacement"
		assertTrue "Replacement for [$bad_candidate] must be a fresh regular non-symlink direct child." \
			"zxfer_runtime_artifact_path_is_run_root_child '$replacement' && [ -f '$replacement' ] && [ ! -L '$replacement' ]"
		assertEquals "Replacement for [$bad_candidate] must remain 0600." \
			600 "$(zxfer_get_path_mode_octal "$replacement")"
	done
	assertEquals "Escaped target must stay untouched." "escape bytes" "$(cat "$escape_target")"
	assertEquals "Symlink target must stay untouched." "operator bytes" "$(cat "$outside_file")"
}

test_runtime_artifact_reuse_preserves_allocation_failure_status_and_clears_result() {
	output=$(
		g_zxfer_runtime_artifact_path_result=stale
		zxfer_create_runtime_artifact_file() { return 47; }
		status=0
		zxfer_ensure_runtime_artifact_file "" reusable || status=$?
		printf 'status=%s path=<%s>\n' "$status" "$g_zxfer_runtime_artifact_path_result"
	)
	assertEquals "A failed allocation has no reusable path and retains its status." \
		"status=47 path=<>" "$output"
}

test_get_temp_file_uses_physical_tmpdir_for_symlinked_tmpdir_paths() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	real_tmp="$physical_tmpdir/tmp_real"
	link_tmp="$physical_tmpdir/tmp_link"
	mkdir -p "$real_tmp"
	ln -s "$real_tmp" "$link_tmp"
	TMPDIR="$link_tmp"
	g_zxfer_effective_tmpdir=""
	g_zxfer_effective_tmpdir_requested=""

	file=$(zxfer_get_temp_file && printf '%s' "$g_zxfer_runtime_artifact_path_result")

	case "$file" in
	"$real_tmp"/*) inside_real=0 ;;
	*) inside_real=1 ;;
	esac
	case "$file" in
	"$link_tmp"/*) inside_link=0 ;;
	*) inside_link=1 ;;
	esac

	assertEquals "Temp files should use the physical TMPDIR target instead of the symlinked path." 0 "$inside_real"
	assertEquals "Temp files should not be created through the symlinked TMPDIR path itself." 1 "$inside_link"
	assertTrue "Temp file should exist under the physical TMPDIR path." "[ -f \"$file\" ]"

	rm -f "$file"
	TMPDIR="$TEST_TMPDIR"
}

test_get_temp_file_throws_when_mktemp_fails() {
	set +e
	output=$(
		(
			mktemp() {
				return 1
			}
			zxfer_throw_error() {
				printf '%s\n' "$1"
				exit 1
			}
			zxfer_get_temp_file
		)
	)
	status=$?

	assertEquals "Temporary-file allocation failures should abort." 1 "$status"
	assertContains "Temporary-file allocation failures should use the documented error." \
		"$output" "Error creating temporary file."
}

test_zxfer_cleanup_pid_helpers_ignore_invalid_inputs_in_current_shell() {
	# The entry file's helper returns once the child runs its own program, so
	# the TERM below cannot reach a copy of this shell and its traps.
	zxfer_runtime_spawn_live_child tracked ||
		fail "Unable to start the live child."
	tracked_pid=$g_zxfer_runtime_live_child_pid
	zxfer_register_cleanup_pid "$tracked_pid" "tracked cleanup helper"

	zxfer_register_cleanup_pid ""
	zxfer_register_cleanup_pid "abc"
	assertEquals "Cleanup PID registration should ignore empty and non-numeric inputs." \
		"$tracked_pid	tracked cleanup helper	pid" "$g_zxfer_cleanup_pid_records"

	zxfer_unregister_cleanup_pid ""
	zxfer_unregister_cleanup_pid "abc"
	zxfer_unregister_cleanup_pid "$tracked_pid"
	assertEquals "Cleanup PID unregistration should ignore invalid inputs and drop only the requested row." \
		"" "$g_zxfer_cleanup_pid_records"

	output=$(
		(
			l_stub_pid=7001
			g_zxfer_cleanup_pid_records="abc	forged helper
$l_stub_pid	tracked cleanup helper
$$	self helper"
			g_test_cleanup_abort_calls=""
			# This synthetic PID must not inherit a real host process's liveness.
			kill() { return 1; }
			zxfer_abort_cleanup_pid() {
				g_test_cleanup_abort_calls="${g_test_cleanup_abort_calls}${g_test_cleanup_abort_calls:+ }$1:$2"
				return 0
			}
			zxfer_kill_registered_cleanup_pids
			printf 'abort_calls=<%s>\n' "$g_test_cleanup_abort_calls"
			printf 'remaining=<%s>\n' "$g_zxfer_cleanup_pid_records"
		)
	)

	kill -s TERM "$tracked_pid" >/dev/null 2>&1 || true
	wait "$tracked_pid" 2>/dev/null || true
	assertContains "Cleanup termination should still delegate teardown for the validated helper when invalid entries are present in the PID list." \
		"$output" "abort_calls=<7001:TERM>"
	assertNotContains "Cleanup termination should ignore rows with a non-numeric PID." \
		"$output" "abc:"
	assertContains "Cleanup termination should remove the processed helper without treating malformed or self rows as signal targets." \
		"$output" "remaining=<abc	forged helper
$$	self helper>"

	invalid_only_output=$(
		(
			g_zxfer_cleanup_pid_records="abc	forged helper
*	glob helper
$$	self helper"
			g_zxfer_cleanup_pid_abort_failure_message="stale failure"
			l_grace_called=0
			zxfer_cleanup_pid_abort_grace_wait() {
				l_grace_called=1
			}
			zxfer_abort_cleanup_pid() {
				printf 'unexpected_abort=%s\n' "$1"
			}
			zxfer_kill_registered_cleanup_pids
			printf 'status=%s grace=%s msg=<%s>\n' "$?" "$l_grace_called" \
				"$g_zxfer_cleanup_pid_abort_failure_message"
		)
	)
	assertEquals "Cleanup termination with only invalid or self rows should skip grace wait, avoid glob expansion, and clear stale failure state." \
		"status=0 grace=0 msg=<>" "$invalid_only_output"
}

test_runtime_artifact_helpers_do_not_clobber_generic_caller_locals() {
	output=$(
		(
			l_prefix="caller-prefix"
			l_artifact_name="caller-name"
			l_artifact_path="caller-path"
			l_run_tmp_root="caller-root"
			zxfer_create_private_temp_dir "helper-dir" || exit 11
			zxfer_create_runtime_artifact_file "helper-file" || exit 12
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_runtime_artifact_path_result" || exit 13
			printf '%s|%s|%s|%s\n' "$l_prefix" "$l_artifact_name" \
				"$l_artifact_path" "$l_run_tmp_root"
		)
	)
	status=$?

	assertEquals "Runtime artifact helpers should preserve generic caller local names." \
		"0|caller-prefix|caller-name|caller-path|caller-root" "$status|$output"
}

# The candidates stand in for a memory-backed default listed first and a
# disk-backed one.
test_zxfer_try_get_effective_tmpdir_prefers_a_safe_tmpdir_then_the_first_safe_default() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	explicit_tmp="$physical_tmpdir/effective_tmp_explicit"
	insecure_tmp="$physical_tmpdir/effective_tmp_insecure"
	ram_tmp="$physical_tmpdir/effective_tmp_ram"
	disk_tmp="$physical_tmpdir/effective_tmp_disk"
	mkdir -p "$explicit_tmp" "$insecure_tmp" "$ram_tmp" "$disk_tmp"
	chmod 0777 "$insecure_tmp"
	output=$(
		(
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$ram_tmp" "$disk_tmp"
			}
			# Each row is LABEL:TMPDIR; an empty TMPDIR means unset.
			for tmpdir_row in "unset:" "explicit:$explicit_tmp" \
				"unsafe:$insecure_tmp"; do
				if [ -n "${tmpdir_row#*:}" ]; then
					TMPDIR=${tmpdir_row#*:}
				else
					unset TMPDIR
				fi
				g_zxfer_effective_tmpdir=""
				g_zxfer_effective_tmpdir_requested=""
				zxfer_try_get_effective_tmpdir
				printf '%s=%s <%s> key=<%s>\n' "${tmpdir_row%%:*}" "$?" \
					"$g_zxfer_effective_tmpdir" "$g_zxfer_effective_tmpdir_requested"
			done
		)
	)
	chmod 0700 "$insecure_tmp"

	assertEquals "An unset TMPDIR takes the first safe default under the default key, a safe TMPDIR wins over the defaults, and an unsafe one falls back to the first safe default." \
		"unset=0 <$ram_tmp> key=<__ZXFER_DEFAULT_TMPDIR__>
explicit=0 <$explicit_tmp> key=<$explicit_tmp>
unsafe=0 <$ram_tmp> key=<$insecure_tmp>" "$output"
}

test_zxfer_unsafe_tmpdir_fallback_note_is_held_until_option_parsing_emits_it() {
	# The eager run temp root decides TMPDIR safety in session startup,
	# BEFORE -V parsing; the advisory must be held and replayed once option
	# parsing knows the verbosity state instead of being silently dropped.
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	insecure_tmp="$physical_tmpdir/effective_tmp_note_insecure"
	safe_tmp="$physical_tmpdir/effective_tmp_note_safe"
	mkdir -p "$insecure_tmp" "$safe_tmp"
	chmod 0777 "$insecure_tmp"
	pre_parse_stderr="$TEST_TMPDIR/tmpdir_note_pre_parse.stderr"
	post_parse_stderr="$TEST_TMPDIR/tmpdir_note_post_parse.stderr"
	immediate_stderr="$TEST_TMPDIR/tmpdir_note_immediate.stderr"
	(
		TMPDIR="$insecure_tmp"
		g_option_V_very_verbose=0
		g_zxfer_effective_tmpdir=""
		g_zxfer_effective_tmpdir_requested=""
		g_zxfer_tmpdir_fallback_note=""
		zxfer_list_default_tmpdir_candidates() {
			printf '%s\n' "$safe_tmp"
		}
		zxfer_try_get_effective_tmpdir >/dev/null 2>"$pre_parse_stderr" || exit $?
		g_option_V_very_verbose=1
		zxfer_emit_pending_tmpdir_fallback_note 2>"$post_parse_stderr"
		# A second replay must stay silent: the note is consumed on emission.
		zxfer_emit_pending_tmpdir_fallback_note 2>>"$post_parse_stderr"
	)
	held_status=$?
	(
		TMPDIR="$insecure_tmp"
		g_option_V_very_verbose=1
		g_zxfer_effective_tmpdir=""
		g_zxfer_effective_tmpdir_requested=""
		g_zxfer_tmpdir_fallback_note=""
		zxfer_list_default_tmpdir_candidates() {
			printf '%s\n' "$safe_tmp"
		}
		zxfer_try_get_effective_tmpdir >/dev/null 2>"$immediate_stderr" || exit $?
	)
	immediate_status=$?
	chmod 0700 "$insecure_tmp"

	assertEquals "The held-advisory fallback path should still resolve the temp root cleanly." \
		0 "$held_status"
	assertEquals "No advisory should print while -V state is still unknown." \
		"" "$(cat "$pre_parse_stderr")"
	assertEquals "The held advisory should replay exactly once under -V after option parsing." \
		"Ignoring unsafe TMPDIR $insecure_tmp; using $safe_tmp instead." \
		"$(cat "$post_parse_stderr")"
	assertEquals "The immediate-advisory fallback path should still resolve the temp root cleanly." \
		0 "$immediate_status"
	assertEquals "The advisory should print at decision time when -V is already live." \
		"Ignoring unsafe TMPDIR $insecure_tmp; using $safe_tmp instead." \
		"$(cat "$immediate_stderr")"
}

test_zxfer_try_get_effective_tmpdir_reuses_cached_value_in_current_shell() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	cached_tmp="$physical_tmpdir/effective_tmp_cached"
	mkdir -p "$cached_tmp"
	TMPDIR="$cached_tmp"
	g_zxfer_effective_tmpdir=""
	g_zxfer_effective_tmpdir_requested=""

	first_out="$TEST_TMPDIR/effective_tmp_first.out"
	second_out="$TEST_TMPDIR/effective_tmp_second.out"
	zxfer_try_get_effective_tmpdir && printf '%s\n' "$g_zxfer_effective_tmpdir" >"$first_out"
	first_status=$?
	zxfer_try_get_effective_tmpdir && printf '%s\n' "$g_zxfer_effective_tmpdir" >"$second_out"
	second_status=$?

	assertEquals "The first effective TMPDIR lookup should succeed for a trusted directory." \
		0 "$first_status"
	assertEquals "Repeated effective TMPDIR lookups should reuse the cached value." \
		0 "$second_status"
	assertEquals "The first lookup should return the trusted TMPDIR path." \
		"$cached_tmp" "$(cat "$first_out")"
	assertEquals "The cached lookup should return the same TMPDIR path." \
		"$cached_tmp" "$(cat "$second_out")"
	assertEquals "The cached TMPDIR path should remain stored in the current shell." \
		"$cached_tmp" "$g_zxfer_effective_tmpdir"
	assertEquals "The cached TMPDIR request key should remain stored in the current shell." \
		"$cached_tmp" "$g_zxfer_effective_tmpdir_requested"

	TMPDIR="$TEST_TMPDIR"
}

test_zxfer_create_private_temp_dir_returns_failure_when_effective_tmpdir_lookup_fails_in_current_shell() {
	zxfer_try_get_effective_tmpdir() {
		return 1
	}

	zxfer_create_private_temp_dir "zxfer_private_tmp" >"$TEST_TMPDIR/private_temp_dir.out" 2>/dev/null
	status=$?

	zxfer_source_modules_for_tests "$ZXFER_ROOT"

	assertEquals "Private temp directory creation should fail when the effective temp root cannot be determined." \
		1 "$status"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
