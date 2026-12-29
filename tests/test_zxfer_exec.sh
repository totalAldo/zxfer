#!/bin/sh
#
# shunit2 tests for src/zxfer_exec.sh: command execution, dry runs, background
# commands, background-shell spawn modes, teardown grace polling, and
# cleanup-PID lifecycle.
#
# shellcheck disable=SC1090,SC2016,SC2030,SC2031,SC2034,SC2154,SC2317,SC2329

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# shellcheck source=tests/helpers/exec_fixtures.sh
. "$TESTS_DIR/helpers/exec_fixtures.sh"
# shellcheck source=tests/helpers/send_job_fixtures.sh
. "$TESTS_DIR/helpers/send_job_fixtures.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_shunit"
	TEST_ORIGINAL_PATH=$PATH
	zxfer_test_exec_fixture_one_time_setup
}

oneTimeTearDown() {
	relax_test_tmpdir_permissions
	zxfer_test_cleanup_tmpdir
}

setUp() {
	zxfer_test_exec_fixture_setup
}

tearDown() {
	relax_test_tmpdir_permissions
}

test_exec_direct_load_does_not_require_transport_capability_or_snapshot_state() {
	/bin/sh -c '
		ZXFER_SOURCE_MODULES_ROOT=$1
		. "$1/src/zxfer_modules.sh"
		zxfer_load_modules zxfer_exec.sh || exit 1
		command -v zxfer_render_shell_command_from_argv >/dev/null 2>&1 || exit 2
		command -v zxfer_register_cleanup_pid >/dev/null 2>&1 || exit 3
		command -v zxfer_kill_registered_cleanup_pids >/dev/null 2>&1 || exit 4
		command -v zxfer_wait_for_teardown_grace >/dev/null 2>&1 || exit 5
		[ -r "$ZXFER_CLEANUP_CHILD_WRAPPER" ] || exit 6
		command -v zxfer_ensure_run_tmp_root >/dev/null 2>&1 && exit 7
		command -v zxfer_ssh_shell_command_for_host >/dev/null 2>&1 && exit 8
		command -v zxfer_ensure_remote_host_capabilities >/dev/null 2>&1 && exit 9
		command -v zxfer_reset_destination_existence_cache >/dev/null 2>&1 && exit 10
		exit 0
	' zxfer-exec-direct-load "$ZXFER_ROOT"

	assertEquals "Generic exec and cleanup-PID helpers should load without runtime, transport, capability, or snapshot modules." \
		0 "$?"
}

test_execute_command_respects_dry_run_mode() {
	# With --dry-run enabled, zxfer_execute_rendered_shell_command should not run but still
	# describe the action, so no temp files should be created.
	temp_file="$TEST_TMPDIR/dry_run_output"
	g_option_n_dryrun=1

	zxfer_execute_rendered_shell_command "printf 'should not run' > '$temp_file'"

	assertFalse "Dry run should skip running the command." "[ -f \"$temp_file\" ]"
}

test_signal_background_shell_covers_group_initialization_race() {
	for launch_case in launcher transition gone denied_launcher denied_group; do
		output=$(
			group_live=0
			launcher_live=1
			[ "$launch_case" != gone ] || launcher_live=0
			[ "$launch_case" != denied_group ] || group_live=1
			# The launcher is still in zxfer's own process group.
			ps() { printf ' 777\n'; }
			kill() {
				if [ "$1" != -s ]; then
					# kill -SIG -PGID reaches the process group.
					[ "$1" != -0 ] || return "$((1 - group_live))"
					printf 'group=%s\n' "${1#-}"
					[ "$launch_case" != denied_group ] || return 1
					[ "$group_live" -eq 1 ] || return 1
					group_live=0
				else
					[ "$2" != 0 ] || return "$((1 - launcher_live))"
					printf 'launcher=%s\n' "$2"
					[ "$launch_case" != denied_launcher ] || return 1
					launcher_live=0
					# setsid can establish the group immediately before the
					# direct signal reaches the still-owned launcher PID.
					[ "$launch_case" != transition ] || group_live=1
				fi
				return 0
			}
			zxfer_signal_background_shell 12345 pgid KILL
			printf 'status=%s launcher=%s group=%s\n' "$?" "$launcher_live" "$group_live"
		)
		case "$launch_case" in
		denied_launcher | denied_group)
			assertContains "$launch_case must preserve failed teardown for retry." "$output" 'status=1'
			;;
		*)
			assertContains "$launch_case must leave no owned launch or late-created group alive." \
				"$output" 'status=0 launcher=0 group=0'
			;;
		esac
		if [ "$launch_case" = launcher ] || [ "$launch_case" = transition ]; then
			assertContains "The live launcher must receive KILL before its group is established." \
				"$output" 'launcher=KILL'
		fi
	done
}

test_signal_background_shell_never_signals_a_recycled_pid_outside_its_own_group() {
	output=$(
		# No group exists for the PID, which now belongs to a live, unrelated
		# process in another process group.
		ps() {
			if [ "$4" = 12345 ]; then
				printf ' 9999\n'
			else
				printf ' 777\n'
			fi
		}
		kill() {
			printf 'kill %s\n' "$*"
			[ "$*" = "-s 0 12345" ]
		}
		zxfer_signal_background_shell 12345 pgid KILL
		printf 'status=%s\n' "$?"
	)

	assertContains "A recycled PID outside zxfer's group means the job is gone." \
		"$output" "status=0"
	assertNotContains "The recycled PID itself is never signalled." \
		"$output" "kill -s KILL 12345"
}

test_execute_command_records_last_command_string() {
	g_option_n_dryrun=1
	g_zxfer_failure_last_command=""

	zxfer_execute_rendered_shell_command "printf 'hello'"

	assertEquals "zxfer_execute_rendered_shell_command should redact the exact command string for failure reports by default." "[redacted]" "$g_zxfer_failure_last_command"
}

test_spawn_mode_rejects_setsid_that_does_not_run_the_probe_child() {
	zxfer_test_send_job_fixture_setup
	probe_bin="$TEST_TMPDIR/empty-setsid-bin"
	mkdir -p "$probe_bin"
	printf '#!/bin/sh\nexit 0\n' >"$probe_bin/setsid"
	chmod +x "$probe_bin/setsid"
	mode=$(
		PATH="$probe_bin:$PATH"
		zxfer_reset_background_shell_spawn_mode
		zxfer_init_background_shell_spawn_mode
		printf '%s\n' "$g_zxfer_background_shell_spawn_mode"
	)
	assertNotEquals "A successful launcher status alone does not prove PID/group ownership." setsid "$mode"
}

# The mode is probed once per process but also used from subshells, where
# FreeBSD sh, dash and ksh93 ignore set -m. A pgid scope must name a real
# process group there too.
test_spawn_mode_isolation_holds_inside_subshells() {
	zxfer_test_send_job_fixture_setup
	zxfer_init_background_shell_spawn_mode
	started="$TEST_TMPDIR/spawn-isolation-started"
	rm -f "$started"
	isolation=$(
		zxfer_spawn_background_shell ': >"$1"; sleep 30' /dev/null /dev/null "$started"
		pid=$g_last_background_pid
		scope=$g_zxfer_background_shell_scope
		# setsid(1) creates the group just before it execs the job shell, so
		# check for the group only once the job shell has run.
		tries=0
		while [ ! -e "$started" ] && [ "$tries" -lt 200 ]; do
			sleep 0.1 2>/dev/null || sleep 1
			tries=$((tries + 1))
		done
		if [ "$scope" = wrapper ]; then
			printf 'wrapper\n'
		elif zxfer_signal_process_group 0 "$pid"; then
			printf 'group\n'
		else
			printf 'none\n'
		fi
		zxfer_signal_background_shell "$pid" "$scope" KILL ||
			kill -s KILL "$pid" 2>/dev/null
		wait "$pid" 2>/dev/null
	)

	assertNotEquals "A subshell spawn must get the isolation its recorded scope claims." \
		none "$isolation"
}

# A process group outlives its leader, and the pgid probes must see that
# under every test shell. BusyBox ash's kill took the `--` of
# `kill -s 0 -- -PGID` for a PID and exited 1 even for a live group, so a
# group whose leader was already reaped was never registered for teardown.
test_group_outliving_its_reaped_leader_is_registered_and_stopped() {
	zxfer_test_send_job_fixture_setup
	zxfer_init_background_shell_spawn_mode
	if [ "$g_zxfer_background_shell_spawn_mode" = wrapper ]; then
		startSkipping
		return
	fi
	member_file="$TEST_TMPDIR/orphaned-group-member.pid"
	rm -f "$member_file"
	# The job shell leaves a member in its group and exits at once.
	zxfer_spawn_background_shell 'sleep 30 & printf "%s\n" "$!" >"$1"' \
		/dev/null /dev/null "$member_file"
	group_pid=$g_last_background_pid
	wait "$group_pid"
	member_pid=$(cat "$member_file" 2>/dev/null)
	zxfer_register_cleanup_pid "$group_pid" "orphaned group fixture" pgid
	registered=0
	zxfer_find_cleanup_pid_record "$group_pid" && registered=1
	zxfer_signal_background_shell "$group_pid" pgid KILL
	signal_status=$?
	bgjob_test_wait_for_pid_exit "$member_pid"
	member_status=$?
	zxfer_unregister_cleanup_pid "$group_pid"

	assertNotNull "The job shell recorded the member it left in its group." \
		"$member_pid"
	assertEquals "A live group stays registered after its leader was reaped." \
		1 "$registered"
	assertEquals "The leaderless group is signalled." 0 "$signal_status"
	assertEquals "The member left in the group is stopped." 0 "$member_status"
}

# Job shells are /bin/sh, so a secure PATH without sh (as the integration
# harness narrows ZXFER_SECURE_PATH) still starts them in every spawn mode.
test_spawn_background_shell_runs_bin_sh_without_sh_on_path() {
	zxfer_test_send_job_fixture_setup
	no_sh_path="$TEST_TMPDIR/path-without-sh"
	mkdir -p "$no_sh_path"
	# setsid mode still runs setsid from PATH.
	case $(command -v setsid 2>/dev/null) in
	/*) ln -sf "$(command -v setsid)" "$no_sh_path/setsid" ;;
	esac
	zxfer_init_background_shell_spawn_mode
	full_path_mode=$g_zxfer_background_shell_spawn_mode
	# Production probes lazily, after PATH is already the secure PATH.
	probed_mode=$(
		PATH=$no_sh_path
		zxfer_reset_background_shell_spawn_mode
		zxfer_init_background_shell_spawn_mode
		printf '%s\n' "$g_zxfer_background_shell_spawn_mode"
	)
	assertEquals "The spawn-mode probe does not need sh on PATH." \
		"$full_path_mode" "$probed_mode"
	for spawn_mode in "$probed_mode" wrapper; do
		out_file="$TEST_TMPDIR/spawn-without-sh.$spawn_mode.out"
		rm -f "$out_file"
		status=$(
			g_zxfer_background_shell_spawn_mode=$spawn_mode
			PATH=$no_sh_path
			# The ARG becomes the job shell's $1.
			zxfer_spawn_background_shell 'printf "%s\n" "$1"' "$out_file" "" ok
			wait "$g_last_background_pid"
			printf '%s\n' "$?"
		)
		assertEquals "A $spawn_mode job shell starts without sh on PATH." 0 "$status"
		assertEquals "A $spawn_mode job shell gets its arguments." ok "$(cat "$out_file" 2>/dev/null)"
	done
}

test_signal_background_shell_reports_success_for_exited_children() {
	zxfer_test_send_job_fixture_setup
	sh -c 'exit 0' &
	exited_pid=$!
	wait "$exited_pid"

	assertTrue "Signalling an exited pid scope is not a failure." \
		"zxfer_signal_background_shell '$exited_pid' pid TERM"
	assertTrue "Signalling an exited pgid scope is not a failure." \
		"zxfer_signal_background_shell '$exited_pid' pgid TERM"
	assertTrue "Non-numeric pids are ignored." \
		"zxfer_signal_background_shell 'not-a-pid' pid TERM"
}

test_spawn_background_shell_uses_the_fixed_wrapper_path_and_fails_closed_without_it() {
	zxfer_test_send_job_fixture_setup
	# An exited child: were the wrapper check skipped, teardown would find
	# nothing to stop and return 0.
	sh -c 'exit 0' &
	exited_pid=$!
	wait "$exited_pid"
	output=$(
		(
			g_zxfer_background_shell_spawn_mode=wrapper
			printf 'wrapper=%s\n' "${ZXFER_CLEANUP_CHILD_WRAPPER#"$ZXFER_ROOT"/}"
			ZXFER_CLEANUP_CHILD_WRAPPER="$TEST_TMPDIR/no-such-wrapper.sh"
			zxfer_spawn_background_shell 'exit 0'
			printf 'missing=%s pid=<%s>\n' "$?" "$g_last_background_pid"
			zxfer_kill_background_wrapper "$exited_pid"
			printf 'kill_missing=%s\n' "$?"
		)
	)

	assertEquals "The wrapper path is fixed beside the modules; without a readable wrapper neither spawning nor wrapper teardown runs." \
		"wrapper=src/zxfer_cleanup_child_wrapper.sh
missing=1 pid=<>
kill_missing=1" "$output"
}

test_signal_background_shell_uses_c_locale_and_trims_pgid_whitespace() {
	l_ps_dir="$TEST_TMPDIR/pgid-locale-ps"
	l_ps_log="$TEST_TMPDIR/pgid-locale-ps.log"
	mkdir -p "$l_ps_dir"
	: >"$l_ps_log"
	cat >"$l_ps_dir/ps" <<EOF
#!/bin/sh
printf 'LC_ALL=%s args=%s\n' "\${LC_ALL:-unset}" "\$*" >>"$l_ps_log"
printf '\t  777 \t \n'
EOF
	chmod +x "$l_ps_dir/ps"

	l_out=$(
		PATH="$l_ps_dir:$PATH"
		LC_ALL=POSIX
		export LC_ALL
		l_launcher_live=1
		kill() {
			if [ "$1" != -s ]; then
				return 1
			fi
			[ "$2" != 0 ] || return "$((1 - l_launcher_live))"
			printf 'launcher=%s\n' "$2"
			l_launcher_live=0
			return 0
		}
		zxfer_signal_background_shell 12345 pgid KILL
		printf 'status=%s\n' "$?"
	)

	assertEquals "PGID comparison must trim leading/trailing spaces and tabs and signal the matching launcher." \
		"launcher=KILL
status=0" "$l_out"
	assertEquals "Both ps -o pgid= probes must run under LC_ALL=C." \
		2 "$(grep -c '^LC_ALL=C args=-o pgid= -p ' "$l_ps_log")"
}

test_spawn_background_shell_preserves_preexisting_monitor_mode() {
	zxfer_test_send_job_fixture_setup
	if ! (set -m 2>/dev/null && [ "${-#*m}" != "$-" ]); then
		startSkipping
		assertTrue "Shell does not allow set -m in a subshell; skipped." true
		endSkipping
		return 0
	fi
	l_out=$(
		(
			g_zxfer_background_shell_spawn_mode=monitor
			set +m
			zxfer_spawn_background_shell 'exit 0' /dev/null /dev/null
			wait "$g_last_background_pid" 2>/dev/null || :
			if [ "${-#*m}" != "$-" ]; then
				l_after_off=on
			else
				l_after_off=off
			fi

			set -m
			zxfer_spawn_background_shell 'exit 0' /dev/null /dev/null
			wait "$g_last_background_pid" 2>/dev/null || :
			if [ "${-#*m}" != "$-" ]; then
				l_after_on=on
			else
				l_after_on=off
			fi
			set +m
			printf 'from_off=%s from_on=%s\n' "$l_after_off" "$l_after_on"
		) 2>/dev/null
	)

	assertEquals "Monitor-mode spawning must only turn -m off if it enabled -m itself." \
		"from_off=off from_on=on" "$l_out"
}

test_spawn_background_shell_overwrites_preexisting_logs_under_noclobber() {
	zxfer_test_send_job_fixture_setup
	l_stdout_file="$TEST_TMPDIR/spawn_noclobber.stdout"
	l_stderr_file="$TEST_TMPDIR/spawn_noclobber.stderr"
	printf 'stale\n' >"$l_stdout_file"
	printf 'stale\n' >"$l_stderr_file"

	l_err=$(
		(
			set -C
			zxfer_spawn_background_shell 'printf out; printf err >&2' \
				"$l_stdout_file" "$l_stderr_file" || exit 9
			wait "$g_last_background_pid" 2>/dev/null || :
		) 2>&1
	)
	assertEquals "Background spawn must overwrite pre-allocated stdout/stderr files under set -C." 0 "$?"
	assertEquals "No noclobber error reaches caller stderr." "" "$l_err"
	assertEquals "out" "$(cat "$l_stdout_file")"
	assertEquals "err" "$(cat "$l_stderr_file")"
}

zxfer_exec_wait_for_path() {
	l_exec_wait_path=$1
	l_exec_wait_tries=0

	while [ "$l_exec_wait_tries" -lt 50 ]; do
		[ -e "$l_exec_wait_path" ] && return 0
		sleep 0.1 2>/dev/null || sleep 1
		l_exec_wait_tries=$((l_exec_wait_tries + 1))
	done

	return 1
}

zxfer_exec_spawn_term_trap_helper() {
	l_exec_ready_file=$1
	l_exec_marker_file=$2

	rm -f "$l_exec_ready_file" "$l_exec_marker_file" || return 1
	sh -c '
		l_ready_file=$1
		l_marker_file=$2
		trap '"'"'printf "%s\n" "term" >"$l_marker_file"; exit 143'"'"' TERM
		: >"$l_ready_file" || exit 1
		while :; do
			sleep 1
		done
	' zxfer-exec-term-helper "$l_exec_ready_file" "$l_exec_marker_file" &
	g_zxfer_exec_term_helper_pid=$!

	zxfer_exec_wait_for_path "$l_exec_ready_file"
}

# Purpose: Start a live direct child and return only once it runs its own
# program. Until a forked copy of this shell execs, it still holds shunit2's
# traps: bash can swallow a TERM sent then, or run the EXIT trap in the copy,
# whose oneTimeTearDown removes $TEST_TMPDIR under every later case.
zxfer_exec_spawn_live_child() {
	l_exec_live_ready="$TEST_TMPDIR/$1.live-child.ready"

	rm -f "$l_exec_live_ready" || return 1
	sh -c ': >"$1" && exec sleep 30' zxfer-exec-live-child \
		"$l_exec_live_ready" &
	g_zxfer_exec_live_child_pid=$!

	zxfer_exec_wait_for_path "$l_exec_live_ready"
}

test_zxfer_register_cleanup_pid_tracks_direct_children_without_identity_captures() {
	zxfer_exec_spawn_live_child tracked ||
		fail "Unable to start the live child."
	tracked_pid=$g_zxfer_exec_live_child_pid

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
		zxfer_exec_spawn_live_child tracked || exit 1
		tracked_pid=$g_zxfer_exec_live_child_pid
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
	zxfer_exec_spawn_term_trap_helper "$ready_file" "$marker_file" ||
		fail "Unable to start TERM-aware cleanup helper."
	tracked_pid=$g_zxfer_exec_term_helper_pid

	zxfer_register_cleanup_pid "$tracked_pid" "unit cleanup helper"
	zxfer_abort_cleanup_pid "$tracked_pid" TERM
	abort_status=$?
	records_after_signal=$g_zxfer_cleanup_pid_records
	# An abort that never reached the helper would block wait forever. KILL
	# it once its TERM trap has had time to run, so the assertions fail.
	zxfer_exec_wait_for_path "$marker_file" ||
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

test_zxfer_abort_cleanup_pid_performs_single_registry_lookup() {
	l_mock_pid=$(($$ + 1))
	output=$(
		g_zxfer_cleanup_pid_records="$l_mock_pid	tracked group helper	pgid"
		l_find_calls=0
		zxfer_find_cleanup_pid_record() {
			l_find_calls=$((l_find_calls + 1))
			g_zxfer_cleanup_pid_record_pid=$1
			g_zxfer_cleanup_pid_record_purpose="tracked group helper"
			g_zxfer_cleanup_pid_record_scope=pgid
			return 0
		}
		zxfer_signal_background_shell() {
			printf 'signal=%s:%s:%s\n' "$1" "$2" "$3"
			return 0
		}
		zxfer_abort_cleanup_pid "$l_mock_pid" TERM
		printf 'status=%s lookups=%s\n' "$?" "$l_find_calls"
	)

	assertEquals "Signalling a tracked PID must perform exactly one registry lookup." \
		"signal=$l_mock_pid:pgid:TERM
status=0 lookups=1" "$output"
}

test_zxfer_abort_cleanup_pid_handles_untracked_and_already_exited_helpers() {
	sh -c 'exit 0' &
	dead_pid=$!
	zxfer_abort_cleanup_pid "$dead_pid" TERM
	untracked_status=$?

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
		zxfer_exec_spawn_live_child tracked || exit 1
		tracked_pid=$g_zxfer_exec_live_child_pid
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
	l_tracked_pid=$(($$ + 1))
	l_direct_pid=$(($$ + 2))
	l_exiting_pid=$(($$ + 3))
	capture_case() {
		g_zxfer_cleanup_pid_records="$l_tracked_pid	already tracked helper"
		kill() {
			case "$2" in
			0) return 0 ;;
			*) return 1 ;;
			esac
		}
		zxfer_abort_cleanup_pid "$l_tracked_pid" TERM "already tracked helper" pid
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
		zxfer_abort_cleanup_pid "$l_direct_pid" TERM "exiting direct helper" pid
		printf "direct_race_status=%s\n" "$?"
		printf "direct_race_records=<%s>\n" "$g_zxfer_cleanup_pid_records"

		g_zxfer_cleanup_pid_records="$l_exiting_pid	exiting tracked helper"
		l_test_zero_calls=0
		zxfer_abort_cleanup_pid "$l_exiting_pid" TERM
		printf "tracked_race_status=%s\n" "$?"
		printf "tracked_race_records=<%s>\n" "$g_zxfer_cleanup_pid_records"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "A failed signal to an already tracked live direct child should remain an error." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_status=1"
	assertContains "An already tracked direct child should not acquire a duplicate cleanup record." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_records=<$l_tracked_pid	already tracked helper>"
	assertContains "A direct child that exits after a failed signal should be treated as gone." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "direct_race_status=0"
	assertContains "An exited untracked direct child should not be added to cleanup tracking." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "direct_race_records=<>"
	assertContains "A registered helper that exits after a failed signal should be treated as gone." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_race_status=0"
	assertContains "Exit-race handling should retain ownership until the caller explicitly waits and unregisters." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "tracked_race_records=<$l_exiting_pid	exiting tracked helper>"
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

test_zxfer_wait_for_teardown_grace_rejects_non_numeric_and_leading_zero_knobs() {
	marker="$TEST_TMPDIR/teardown_grace.injected"
	rm -f "$marker"
	output=$(
		g_zxfer_poll_interval_seconds=1
		sleep() { printf 'sleep=%s\n' "$1"; }
		always_live() { return 0; }
		zxfer_wait_for_teardown_grace "x[\$(: >'$marker')]" 1 always_live
		zxfer_wait_for_teardown_grace "08" 2 always_live
	)

	assertFalse "Non-numeric grace values never reach shell arithmetic." "[ -e '$marker' ]"
	assertEquals "Invalid and leading-zero grace values fall back to the caller default ticks." \
		"sleep=1
sleep=1
sleep=1" "$output"
}

test_zxfer_abort_direct_child_pid_tracks_live_child_when_immediate_signal_fails() {
	capture_case() {
		zxfer_exec_spawn_live_child child || exit 1
		child_pid=$g_zxfer_exec_live_child_pid
		kill() {
			case "$2" in
			0) return 0 ;;
			*) return 1 ;;
			esac
		}
		zxfer_abort_cleanup_pid \
			"$child_pid" TERM "unregistered direct helper" pid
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
	zxfer_abort_cleanup_pid "" TERM "unit direct helper" pid
	empty_status=$?
	zxfer_abort_cleanup_pid "not-a-pid" TERM "unit direct helper" pid
	invalid_status=$?
	zxfer_abort_cleanup_pid "$$" TERM "unit direct helper" pid
	self_status=$?
	sh -c 'exit 0' &
	dead_pid=$!
	wait "$dead_pid" 2>/dev/null
	zxfer_abort_cleanup_pid "$dead_pid" TERM "unit direct helper" pid
	dead_status=$?

	assertEquals "Empty PIDs should be a no-op success." 0 "$empty_status"
	assertEquals "Non-numeric PIDs should be a no-op success." 0 "$invalid_status"
	assertEquals "The current shell PID must be refused." 1 "$self_status"
	assertEquals "Already-exited children should be a no-op success." 0 "$dead_status"
}

test_zxfer_abort_direct_child_pid_still_signals_with_a_purpose_that_would_split_a_row() {
	capture_case() {
		zxfer_exec_spawn_live_child child || exit 1
		child_pid=$g_zxfer_exec_live_child_pid
		zxfer_abort_cleanup_pid "$child_pid" TERM "unit${ZXFER_LF}direct helper" pid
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
		zxfer_signal_background_shell() {
			[ "$3" != KILL ] || [ "$1" != 401 ] || return 17
		}
		kill() {
			[ "$3" = 401 ]
		}
		wait() {
			printf 'wait=%s\n' "$1"
		}

		zxfer_kill_registered_cleanup_pids
		printf "status=%s\n" "$?"
		printf "message=%s\n" "$g_zxfer_cleanup_pid_abort_failure_message"
		printf "remaining=<%s>\n" "$g_zxfer_cleanup_pid_records"
	}
	zxfer_test_capture_subshell capture_case
	output=$ZXFER_TEST_CAPTURE_OUTPUT

	assertContains "Cleanup-helper shutdown should preserve the first abort failure status." \
		"$output" "status=17"
	assertContains "Cleanup-helper shutdown should preserve the first abort failure message." \
		"$output" "message=Failed to signal cleanup helper [first helper] (PID 401)."
	assertContains "Cleanup-helper shutdown should reap successful helpers." \
		"$output" "wait=402"
	assertNotContains "Cleanup-helper shutdown must not wait on an unkillable survivor." \
		"$output" "wait=401"
	assertContains "Cleanup-helper shutdown should retain only a live failed helper." \
		"$output" "remaining=<401	first helper>"
}

test_zxfer_kill_registered_cleanup_pids_exits_grace_poll_early_on_term() {
	output=$(
		g_zxfer_cleanup_pid_records="401	fast helper	pid"
		g_zxfer_cleanup_pid_abort_grace_seconds=2
		g_zxfer_poll_interval_seconds=1
		l_signals=""
		l_reaped=0
		l_slept=0
		zxfer_signal_background_shell() {
			l_signals="${l_signals}${l_signals:+ }$1:$3"
			return 0
		}
		command() {
			if [ "${1:-}" = jobs ]; then
				l_reaped=$((l_reaped + 1))
				return 0
			fi
			return 1
		}
		kill() {
			# Dead-on-TERM zombie reports live until `jobs` refreshes it.
			[ "$l_reaped" -eq 0 ]
		}
		sleep() {
			l_slept=$((l_slept + 1))
		}
		wait() { :; }
		zxfer_kill_registered_cleanup_pids
		printf 'status=%s signals=<%s> reaped=%s slept=%s remaining=<%s>\n' \
			"$?" "$l_signals" "$l_reaped" "$l_slept" "$g_zxfer_cleanup_pid_records"
	)

	assertEquals "Cleanup-PID grace polling should refresh jobs and exit without sleeping when TERM stops the helper." \
		"status=0 signals=<401:TERM> reaped=1 slept=0 remaining=<>" "$output"
}

test_zxfer_kill_registered_cleanup_pids_escalates_term_resistant_children() {
	ready_file="$TEST_TMPDIR/cleanup_term_resistant.ready"
	sh -c '
		trap "" TERM
		: >"$1"
		while :; do sleep 1; done
	' zxfer-exec-term-resistant "$ready_file" &
	child_pid=$!
	zxfer_exec_wait_for_path "$ready_file" ||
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
	zxfer_exec_wait_for_path "$pid_file" || fail "Group descendant did not start."
	child_pid=$(cat "$pid_file")
	g_zxfer_cleanup_pid_abort_grace_seconds=1
	zxfer_kill_registered_cleanup_pids
	cleanup_status=$?
	attempts=0
	while kill -s 0 "$child_pid" 2>/dev/null && [ "$attempts" -lt 50 ]; do
		sleep 0.1 2>/dev/null || sleep 1
		attempts=$((attempts + 1))
	done
	assertEquals "Group cleanup succeeds after the leader exits." 0 "$cleanup_status"
	assertFalse "The TERM-resistant descendant is killed after its leader exits." "kill -s 0 '$child_pid' 2>/dev/null"
	# Keep a failed assertion from leaving this fixture alive.
	zxfer_signal_background_shell "$group_pid" pgid KILL || :
	assertEquals "Successful group cleanup clears its registry." "" "$g_zxfer_cleanup_pid_records"
}

test_zxfer_cleanup_pid_helpers_ignore_invalid_inputs_in_current_shell() {
	zxfer_exec_spawn_live_child tracked ||
		fail "Unable to start the live child."
	tracked_pid=$g_zxfer_exec_live_child_pid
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
			l_stub_alive=1
			g_zxfer_cleanup_pid_abort_grace_seconds=0
			g_zxfer_cleanup_pid_records="abc	forged helper
$l_stub_pid	tracked cleanup helper
$$	self helper"
			g_test_cleanup_abort_calls=""
			kill() {
				[ "$3" = "$l_stub_pid" ] && [ "$l_stub_alive" -eq 1 ]
			}
			zxfer_signal_background_shell() {
				g_test_cleanup_abort_calls="${g_test_cleanup_abort_calls}${g_test_cleanup_abort_calls:+ }$1:$3"
				l_stub_alive=0
				return 0
			}
			wait() { :; }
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
			zxfer_wait_for_teardown_grace() {
				l_grace_called=1
			}
			zxfer_signal_background_shell() {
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

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
