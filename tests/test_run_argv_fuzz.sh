#!/bin/sh
#
# shunit2 tests for the seeded argv-boundary fuzz: tests/run_argv_fuzz.sh
# and its helpers tests/helpers/argv_fuzz.sh and tests/helpers/argv_fuzz.awk.
# One fixed seed runs the real ./zxfer against the fake zfs in every mode (the
# argv-fuzz CI job runs a fresh seed on every push); the self-tests prove that
# an injected quoting bug is reported.
#
# shellcheck disable=SC2317,SC2329  # Invoked indirectly by shunit2.

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# shellcheck source=tests/helpers/blackbox.sh
. "$TESTS_DIR/helpers/blackbox.sh"
# shellcheck source=tests/helpers/argv_fuzz.sh
. "$TESTS_DIR/helpers/argv_fuzz.sh"
# shellcheck source=tests/helpers/send_job_fixtures.sh
. "$TESTS_DIR/helpers/send_job_fixtures.sh"

FUZZ_BIN="$ZXFER_ROOT/tests/run_argv_fuzz.sh"

# Purpose: Run the fuzz runner with its work directory inside CASE_DIR; the
# combined output lands in FUZZ_OUT and the status in FUZZ_STATUS.
# Usage: fuzz_run [runner-arg...]
# shellcheck disable=SC2329  # Called from the tests shunit2 invokes.
fuzz_run() {
	FUZZ_OUT=$TEST_TMPDIR/fuzz.out
	FUZZ_STATUS=0
	TMPDIR=$CASE_DIR sh "$FUZZ_BIN" "$@" >"$FUZZ_OUT" 2>&1 || FUZZ_STATUS=$?
}

# Purpose: Fail unless the last fuzz_run output holds TEXT (grep -F, so
# backslashes in the output stay literal).
# Usage: fuzz_assert_output_has MESSAGE TEXT
# shellcheck disable=SC2329  # Called from the tests shunit2 invokes.
fuzz_assert_output_has() {
	grep -F -e "$2" "$FUZZ_OUT" >/dev/null ||
		fail "$1: missing [$2] in: $(cat "$FUZZ_OUT")"
}

test_a_fixed_seed_passes_in_every_mode() {
	fuzz_run --seed 1 --iterations 2
	assertEquals "seed 1 should pass: $(cat "$FUZZ_OUT")" 0 "$FUZZ_STATUS"
	assertEquals "the seed line comes first" "seed=1" "$(sed -n '1p' "$FUZZ_OUT")"
	fuzz_assert_output_has "every mode ran for both cases" \
		"seed=1 cases=2 runs=14 failed_cases=0"
	assertEquals "the work directory is removed" "" "$(ls "$CASE_DIR")"
}

test_split_arguments_are_reported_with_a_reproduction() {
	ZXFER_ARGV_FUZZ_FAULT="split"
	export ZXFER_ARGV_FUZZ_FAULT
	fuzz_run --seed 1 --iterations 1
	unset ZXFER_ARGV_FUZZ_FAULT

	assertEquals "a split argument must fail the fuzz" 1 "$FUZZ_STATUS"
	fuzz_assert_output_has "the failing case is named" "FAIL seed=1 case=1"
	fuzz_assert_output_has "the fake zfs names the broken operand" \
		"operand is not a generated name"
	fuzz_assert_output_has "the recorded argv is shown" "zfs argv, one call per line"
	fuzz_assert_output_has "the run prints a reproduction command" \
		"reproduce: ./tests/run_argv_fuzz.sh --seed 1 --case 1 --iterations 1 --keep"
	fuzz_assert_output_has "the summary counts the failed case" \
		"seed=1 cases=1 runs=7 failed_cases=1"
}

# A value that loses its last byte still replicates, so only the argv check
# can see it.
test_a_changed_property_value_is_reported_although_zxfer_succeeds() {
	ZXFER_ARGV_FUZZ_FAULT="truncate"
	export ZXFER_ARGV_FUZZ_FAULT
	fuzz_run --seed 1 --iterations 1
	unset ZXFER_ARGV_FUZZ_FAULT

	assertEquals "a changed value must fail the fuzz" 1 "$FUZZ_STATUS"
	fuzz_assert_output_has "the value zfs got is compared byte for byte" "]: got ["
	assertFalse "zxfer itself succeeded" "grep -q 'zxfer exited' '$FUZZ_OUT'"
	fuzz_assert_output_has "only the property modes fail" "case 1: FAILED in P L j O T"
}

# A property no source holds, such as one a record-shaped value could
# smuggle in, fails the case even when its value is valid.
test_an_injected_native_property_is_reported() {
	ZXFER_ARGV_FUZZ_FAULT="inject"
	export ZXFER_ARGV_FUZZ_FAULT
	fuzz_run --seed 1 --iterations 1
	unset ZXFER_ARGV_FUZZ_FAULT

	assertEquals "an injected property must fail the fuzz" 1 "$FUZZ_STATUS"
	fuzz_assert_output_has "the injected pair is named" "sets [readonly=on] on ["
	fuzz_assert_output_has "only the property modes fail" "case 1: FAILED in P L j O T"
}

# Seed 1 case 1 keeps its values on one line, so mode P reads the tree
# through the recursive prefetch. A prefetch that reports local sources as
# received breaks every mode that prefetches, and mode L, whose per-dataset
# reads are right, reports that its changes differ from mode P's.
test_a_prefetch_that_disagrees_with_per_dataset_reads_is_reported() {
	ZXFER_ARGV_FUZZ_FAULT="prefetch"
	export ZXFER_ARGV_FUZZ_FAULT
	fuzz_run --seed 1 --iterations 1
	unset ZXFER_ARGV_FUZZ_FAULT

	assertEquals "a lying prefetch must fail the fuzz" 1 "$FUZZ_STATUS"
	fuzz_assert_output_has "the case reads through the prefetch" "(one line each)"
	fuzz_assert_output_has "mode L names the first differing mutation" \
		"per-dataset reads (L) and the recursive prefetch (P) differ at mutation 1"
	fuzz_assert_output_has "only the property modes fail" "case 1: FAILED in P L j O T"
}

test_a_seed_and_case_always_generate_the_same_case() {
	argv_fuzz_generate_case 7 3 "$CASE_DIR/a" || fail "generation failed"
	argv_fuzz_generate_case 7 3 "$CASE_DIR/b" || fail "generation failed"
	argv_fuzz_generate_case 7 4 "$CASE_DIR/c" || fail "generation failed"

	for l_file in model operands expect summary; do
		assertTrue "$l_file must be identical for the same seed and case" \
			"cmp -s '$CASE_DIR/a/$l_file' '$CASE_DIR/b/$l_file'"
	done
	assertFalse "another case must differ" "cmp -s '$CASE_DIR/a/model' '$CASE_DIR/c/model'"
}

test_every_case_holds_each_required_hostile_byte() {
	for l_case in 1 2 3 4 5; do
		argv_fuzz_generate_case 11 "$l_case" "$CASE_DIR/$l_case" ||
			fail "generation failed"
		# The first fz1 row, on the dataset where fz1 starts, holds all of
		# them; the model stores it escaped, a backslash as \\ and other
		# bytes as \ooo.
		# A one-line case turns each LF into a TAB.
		l_value=$(awk -F '\t' '$1 == "P" && $3 ~ /^fz1:/ { print $4; exit }' \
			"$CASE_DIR/$l_case/model")
		# Hide escaped backslashes, so the text "\\001" cannot pass for \001.
		l_bytes=$(printf '%s\n' "$l_value" | sed 's/\\\\/~/g')
		# shellcheck disable=SC1003  # literal escaped pieces
		l_lf='\012'
		if grep -q 'one line each' "$CASE_DIR/$l_case/summary"; then
			# shellcheck disable=SC1003  # literal escaped pieces
			l_lf='\011'
			case $l_bytes in
			*'\012'*) fail "one-line case $l_case holds a LF in [$l_value]" ;;
			esac
		fi
		# shellcheck disable=SC1003,SC2016  # literal escaped pieces
		for l_piece in '\011' "$l_lf" '\015' '\001' "'" '"' '\\' '$(' '`' '%' ',' '='; do
			l_haystack=$l_value
			case $l_piece in \\0*) l_haystack=$l_bytes ;; esac
			case $l_haystack in
			*"$l_piece"*) ;;
			*) fail "case $l_case lacks [$l_piece] in [$l_value]" ;;
			esac
		done
		# A line that ends like a record (TAB, source word, LF) and starts
		# the next one with a name and a TAB.
		# shellcheck disable=SC1003  # literal escaped pieces
		case $l_bytes in
		*'\011local'"$l_lf"*'\011'* | *'\011-'"$l_lf"*'\011'* | \
			*'\011default'"$l_lf"*'\011'* | *'\011received'"$l_lf"*'\011'* | \
			*'\011inherited from '*"$l_lf"*'\011'*) ;;
		*) fail "case $l_case lacks a record-shaped line in [$l_value]" ;;
		esac
	done
}

# A -P pass must set a destination whose source row is local unless the
# destination already holds the source's value locally, so a "never" row
# needs that value and a "must" row needs another or none. A generated other
# value can repeat the source's by chance: seed 437 case 19 drew a lone
# backslash for both, marked the row "must", and failed on main although
# zxfer rightly left the property alone. The verdicts are judged by the
# values now; these 40 cases include that one.
test_every_expectation_matches_the_generated_values() {
	l_case=1
	while [ "$l_case" -le 40 ]; do
		argv_fuzz_generate_case 437 "$l_case" "$CASE_DIR/$l_case" ||
			fail "generation failed"
		# Values are compared as strings: awk compares numeric-looking
		# fields as numbers.
		l_wrong=$(awk -F '\t' '
			FNR == NR {
				if ($1 == "map")
					source_of[$2] = $3
				else if ($1 == "must" || $1 == "never")
					verdict[$2, $3] = $1
				next
			}
			$1 == "P" && $5 == "local" { own[$2, $3] = $4 "" }
			END {
				for (key in verdict) {
					split(key, f, SUBSEP)
					same = (key in own) && ((source_of[f[1]], f[2]) in own) &&
						own[key] == own[source_of[f[1]], f[2]]
					if ((verdict[key] == "must") == same)
						print verdict[key] " " f[2] " on [" f[1] "]"
				}
			}
		' "$CASE_DIR/$l_case/expect" "$CASE_DIR/$l_case/model")
		assertEquals "case $l_case: every verdict must match the values" "" "$l_wrong"
		l_case=$((l_case + 1))
	done
}

test_fake_zfs_answers_whole_names_and_flags_split_ones() {
	argv_fuzz_generate_case 3 1 "$CASE_DIR/case" || fail "generation failed"
	mkdir "$CASE_DIR/state" || fail "Unable to create the state directory."
	cp "$CASE_DIR/case/model" "$CASE_DIR/state/model" || fail "Unable to stage the model."
	argv_fuzz_write_mockbin "$CASE_DIR/mockbin" "$CASE_DIR/state" ||
		fail "Unable to write the mock bin."
	l_source=$(sed -n '1p' "$CASE_DIR/case/operands")

	assertEquals "a whole name is listed" "$l_source" \
		"$("$CASE_DIR/mockbin/zfs" list -H -o name "$l_source")"
	assertFalse "no violation for a whole name" "[ -s '$CASE_DIR/state/violations' ]"

	"$CASE_DIR/mockbin/zfs" list -H -o name "${l_source%/*}" "${l_source##*/}" \
		>/dev/null 2>&1
	assertNotEquals "a name cut at a boundary does not exist" 0 $?
	assertContains "the cut operand is recorded" \
		"$(cat "$CASE_DIR/state/violations")" "operand is not a generated name"
	assertEquals "each call is logged on one line" 2 \
		"$(awk 'END { print NR }' "$CASE_DIR/state/argv.log")"
}

test_bad_arguments_are_usage_errors() {
	for l_args in "--seed abc" "--iterations 0" "--case" "--bogus"; do
		# shellcheck disable=SC2086  # one word per option on purpose
		fuzz_run $l_args
		assertEquals "[$l_args] must be a usage error: $(cat "$FUZZ_OUT")" 2 "$FUZZ_STATUS"
		fuzz_assert_output_has "[$l_args] prints the usage" "Usage: tests/run_argv_fuzz.sh"
	done
}

test_invalid_jobs_values_are_usage_errors() {
	for l_jobs_val in 0 00 -1 abc 1000000000000000 ""; do
		fuzz_run --jobs "$l_jobs_val"
		assertEquals "[--jobs $l_jobs_val] must be a usage error: $(cat "$FUZZ_OUT")" \
			2 "$FUZZ_STATUS"
		fuzz_assert_output_has "[--jobs $l_jobs_val] prints the usage" \
			"Usage: tests/run_argv_fuzz.sh"
	done
	fuzz_run --jobs
	assertEquals "[--jobs] without a value must be a usage error: $(cat "$FUZZ_OUT")" \
		2 "$FUZZ_STATUS"
	fuzz_assert_output_has "[--jobs] prints the usage" "Usage: tests/run_argv_fuzz.sh"
}

# Seed 30 cases 1 and 2 are both one-line small trees, so comparing --jobs 1
# (serial), --jobs 2 (case-parallel: iterations == jobs), and --jobs 4
# (mode-parallel: jobs > iterations) exercises all three execution paths while
# staying fast.
test_parallel_jobs_match_serial_output_byte_for_byte() {
	fuzz_run --seed 30 --iterations 2 --jobs 1
	assertEquals "--jobs 1 should pass: $(cat "$FUZZ_OUT")" 0 "$FUZZ_STATUS"
	cp "$FUZZ_OUT" "$TEST_TMPDIR/serial.out" || fail "Unable to save serial output."
	assertEquals "--jobs 1 removes the work directory" "" "$(ls "$CASE_DIR")"

	fuzz_run --seed 30 --iterations 2 --jobs 2
	assertEquals "--jobs 2 should pass: $(cat "$FUZZ_OUT")" 0 "$FUZZ_STATUS"
	cp "$FUZZ_OUT" "$TEST_TMPDIR/case_par.out" || fail "Unable to save --jobs 2 output."
	assertEquals "--jobs 2 removes the work directory" "" "$(ls "$CASE_DIR")"
	assertTrue "--jobs 2 must match --jobs 1 byte for byte" \
		"cmp -s '$TEST_TMPDIR/serial.out' '$TEST_TMPDIR/case_par.out'"

	fuzz_run --seed 30 --iterations 2 --jobs 4
	assertEquals "--jobs 4 should pass: $(cat "$FUZZ_OUT")" 0 "$FUZZ_STATUS"
	cp "$FUZZ_OUT" "$TEST_TMPDIR/mode_par.out" || fail "Unable to save --jobs 4 output."
	assertEquals "--jobs 4 removes the work directory" "" "$(ls "$CASE_DIR")"
	assertTrue "--jobs 4 must match --jobs 1 byte for byte" \
		"cmp -s '$TEST_TMPDIR/serial.out' '$TEST_TMPDIR/mode_par.out'"
}

test_parallel_jobs_preserve_failure_reporting_and_order() {
	# Case-parallel failure reporting: two failing cases must replay in strict
	# case order (case 1 before case 2) and preserve exit status 1.
	ZXFER_ARGV_FUZZ_FAULT="inject"
	export ZXFER_ARGV_FUZZ_FAULT
	fuzz_run --seed 30 --iterations 2 --jobs 2
	unset ZXFER_ARGV_FUZZ_FAULT

	assertEquals "case-parallel injected fault must fail" 1 "$FUZZ_STATUS"
	fuzz_assert_output_has "case 1 fails in all property modes" \
		"case 1: FAILED in P L j O T"
	fuzz_assert_output_has "case 2 fails in all property modes" \
		"case 2: FAILED in P L j O T"
	fuzz_assert_output_has "summary counts both failed cases" \
		"seed=30 cases=2 runs=14 failed_cases=2"
	l_line1=$(awk '/^case 1: FAILED / { print NR; exit }' "$FUZZ_OUT")
	l_line2=$(awk '/^case 2: FAILED / { print NR; exit }' "$FUZZ_OUT")
	assertTrue "case 1 failure report must precede case 2 ($l_line1 < $l_line2)" \
		"[ -n '$l_line1' ] && [ -n '$l_line2' ] && [ '$l_line1' -lt '$l_line2' ]"
	assertEquals "work directory is removed on case-parallel failure" "" "$(ls "$CASE_DIR")"

	# Mode-parallel failure reporting with --jobs 4 on a single case: mode L's
	# check_same_mutations must still run after mode P completes.
	ZXFER_ARGV_FUZZ_FAULT="prefetch"
	export ZXFER_ARGV_FUZZ_FAULT
	fuzz_run --seed 1 --iterations 1 --jobs 4
	unset ZXFER_ARGV_FUZZ_FAULT

	assertEquals "mode-parallel prefetch fault must fail" 1 "$FUZZ_STATUS"
	fuzz_assert_output_has "mode L still compares against finished mode P" \
		"per-dataset reads (L) and the recursive prefetch (P) differ at mutation 1"
	fuzz_assert_output_has "mode-parallel failure lists modes in canonical order" \
		"case 1: FAILED in P L j O T"
	fuzz_assert_output_has "mode-parallel summary counts the failed case" \
		"seed=1 cases=1 runs=7 failed_cases=1"
	assertEquals "work directory is removed on mode-parallel failure" "" "$(ls "$CASE_DIR")"
}

# Replace a status path in each pool with a directory to fail the write even as root.
# A lost result used to turn an entire batch of failures into a successful
# summary with zero runs, in both the case and mode worker pools.
test_parallel_jobs_reject_unwritable_results() {
	zxfer_test_write_script "$TEST_TMPDIR/failing-launcher" <<'EOF' || fail "Cannot write launcher."
# The mock state lives in WORKDIR/case-N/MODE/state.
pool=${ARGV_FUZZ_STATE%/*/*/*}/.pool
[ -d "$pool" ] || exit 3
mkdir -p "$pool/c-1.status" "$pool/m-1-j.status" || exit 3
exit 42
EOF
	ZXFER_MOCKBIN_ZXFER_BIN=$TEST_TMPDIR/failing-launcher
	export ZXFER_MOCKBIN_ZXFER_BIN
	for l_iterations in 2 1; do
		fuzz_run --seed 30 --iterations "$l_iterations" --jobs 2
		assertEquals "lost worker status must abort the run: $(cat "$FUZZ_OUT")" 2 "$FUZZ_STATUS"
		fuzz_assert_output_has "identify the lost result" "cannot write worker status"
		assertNotContains "an incomplete run cannot pass" "$(cat "$FUZZ_OUT")" "failed_cases=0"
		assertEquals "work directory is removed after a write error" "" "$(ls "$CASE_DIR")"
	done
	unset ZXFER_MOCKBIN_ZXFER_BIN
}

# With two workers the last mode starts after the runner has collected at
# least five results. Remove or corrupt one before the case can be replayed.
test_parallel_jobs_require_complete_results_at_replay() {
	zxfer_test_write_script "$TEST_TMPDIR/damage-result" <<'EOF' || fail "Cannot write launcher."
case $ARGV_FUZZ_STATE in
*/case-1/invalid/state)
	for result in "${ARGV_FUZZ_STATE%/*/*/*}"/.pool/m-1-*.status; do
		case $DAMAGE_RESULT in
		missing) rm -f "$result" ;;
		extra) printf '0\n1\n' >"$result" ;;
		esac
		break
	done
	;;
esac
exit 42
EOF
	ZXFER_MOCKBIN_ZXFER_BIN=$TEST_TMPDIR/damage-result
	export ZXFER_MOCKBIN_ZXFER_BIN DAMAGE_RESULT
	for DAMAGE_RESULT in missing extra; do
		fuzz_run --seed 30 --iterations 1 --jobs 2
		assertEquals "$DAMAGE_RESULT result must interrupt replay: $(cat "$FUZZ_OUT")" 2 "$FUZZ_STATUS"
		case $DAMAGE_RESULT in
		missing) fuzz_assert_output_has "check the run count" "incomplete results" ;;
		extra) fuzz_assert_output_has "reject an extra status" "cannot read worker status" ;;
		esac
	done
	unset ZXFER_MOCKBIN_ZXFER_BIN DAMAGE_RESULT
}

# Purpose: Stage the runner with a fixture in place of the fuzz workload.
# Usage: fuzz_stage_runner <HELPERS
fuzz_stage_runner() {
	l_root=$TEST_TMPDIR/fixture
	mkdir -p "$l_root/tests/helpers" "$l_root/src" || fail "Cannot create runner fixture."
	cp "$FUZZ_BIN" "$l_root/tests/run_argv_fuzz.sh" || fail "Cannot copy runner."
	cp "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" "$l_root/src/" ||
		fail "Cannot copy process identity helpers."
	: >"$l_root/tests/helpers/blackbox.sh"
	cat >"$l_root/tests/helpers/argv_fuzz.sh" || fail "Cannot stage fuzz helpers."
}

test_parallel_jobs_stop_when_workers_exit_without_reporting() {
	# Replace the worker at setup, before it starts any children.
	fuzz_stage_runner <<'EOF'
ARGV_FUZZ_MODES=R
argv_fuzz_write_mockbin() {
	argv_fuzz_case_worker() { exit 42; }
}
EOF
	FUZZ_OUT=$TEST_TMPDIR/early-exit.out
	TMPDIR=$CASE_DIR sh "$l_root/tests/run_argv_fuzz.sh" --seed 30 --iterations 2 --jobs 2 \
		>"$FUZZ_OUT" 2>&1 </dev/null &
	l_runner_pid=$!
	bgjob_test_wait_for_pid_exit "$l_runner_pid" || kill -s TERM "$l_runner_pid" 2>/dev/null
	l_status=0
	wait "$l_runner_pid" || l_status=$?
	assertEquals "missing worker events should abort at EOF: $(cat "$FUZZ_OUT")" 2 "$l_status"
	fuzz_assert_output_has "identify a missing completion" "worker event FIFO closed unexpectedly"
	assertEquals "remove the abandoned worker pool" "" "$(ls "$CASE_DIR")"
}

# Exercise the EXIT trap with synthetic PIDs only. The first worker was
# recycled before teardown. The second still has live descendants, one of
# which exits during the grace period. The third exits during that period.
# Give recycled PIDs matching start times so the parent check matters too.
test_parallel_cleanup_verifies_workers_and_refreshes_before_kill() {
	fuzz_stage_runner <<'EOF'
ARGV_FUZZ_MODES=R
argv_fuzz_write_mockbin() {
	g_argv_fuzz_pool_dir=$g_argv_fuzz_workdir/.pool
	mkdir "$g_argv_fuzz_pool_dir" || exit 1
	g_argv_fuzz_workers="c-1:100000001 m-2-R:100000011 c-3:100000021"
	printf '100000002\n' >"$g_argv_fuzz_pool_dir/c-1.pid"
	printf '100000003\n' >"$g_argv_fuzz_pool_dir/m-2-R.zxfer.pid"
	exit 2
}
ps() {
	if [ "$1" = -A ]; then
		printf '%s\n' 'PID PPID STARTED' "$$ 1 runner" \
			'100000001 1 start 01' '100000002 100000001 start 02' '100000003 1 start 03' \
			"100000011 $$ start 11" '100000012 100000011 start 12' \
			'100000013 100000012 start 13' '100000014 100000012 start 14' \
			'100000016 100000012 start 16'
		if [ -f "$TMPDIR/grace" ]; then
			printf '%s\n' '100000015 1 start 15' '100000021 1 start 21' '100000022 100000021 start 22'
		else
			printf '%s\n' '100000015 100000012 start 15' "100000021 $$ start 21"
		fi
		[ "$FIXTURE" != partial ] || return 1
		[ "$FIXTURE" != fallback ] || [ "${7:-}" = stime ]
		return
	fi
	[ "$1" = -o ] && [ "$3" = -p ] || return 1
	[ "$FIXTURE" != fallback ] || [ "$2" = stime ] || return 1
	printf 'STARTED\n'
	case $4 in
	100000014) printf 'changed between snapshot and signal\n' ;;
	100000016) printf 'start 16\n'; return 1 ;;
	*) printf 'start %s\n' "${4#1000000}" ;;
	esac
}
kill() {
	[ "$2" != 0 ] || return 1
	signal=$2
	shift 2
	for pid do printf '%s %s\n' "$signal" "$pid" >>"$TMPDIR/signals"; done
}
sleep() { : >"$TMPDIR/grace"; }
wait() { printf 'WAIT %s\n' "$1" >>"$TMPDIR/signals"; }
EOF
	for l_fixture in normal fallback partial; do
		l_run=$CASE_DIR/$l_fixture
		mkdir "$l_run" || fail "Cannot stage process table."
		: >"$l_run/signals"
		l_status=0
		TMPDIR=$l_run FIXTURE=$l_fixture sh "$l_root/tests/run_argv_fuzz.sh" \
			--seed 1 --iterations 2 --jobs 2 >"$l_run/out" 2>&1 || l_status=$?
		assertEquals "cleanup should preserve exit status: $(cat "$l_run/out")" 2 "$l_status"
		l_expected=""
		if [ "$l_fixture" != partial ]; then
			l_expected='KILL 100000011
KILL 100000012
KILL 100000013
TERM 100000012
TERM 100000013
TERM 100000015
WAIT 100000011'
		fi
		assertEquals "$l_fixture must signal only verified, current processes" \
			"$l_expected" "$(LC_ALL=C sort "$l_run/signals")"
	done
}

test_parallel_jobs_clean_up_on_sigterm() {
	TMPDIR=$CASE_DIR sh "$FUZZ_BIN" --seed 1 --iterations 4 --jobs 4 \
		>"$TEST_TMPDIR/sig.out" 2>"$TEST_TMPDIR/sig.err" </dev/null &
	l_sig_pid=$!

	l_sig_ready=0
	l_sig_tries=0
	while [ "$l_sig_tries" -lt 100 ]; do
		for l_sig_command in "$CASE_DIR"/zxfer-argv-fuzz.*/case-*/R/command; do
			if [ -f "$l_sig_command" ]; then
				l_sig_ready=1
				break
			fi
		done
		[ "$l_sig_ready" -eq 1 ] && break
		sleep 0.05 2>/dev/null || sleep 1
		l_sig_tries=$((l_sig_tries + 1))
	done
	assertEquals "at least one worker should be active before SIGTERM" 1 "$l_sig_ready"

	kill -s TERM "$l_sig_pid" 2>/dev/null || :
	l_sig_status=0
	wait "$l_sig_pid" || l_sig_status=$?
	assertEquals "SIGTERM should exit 143" 143 "$l_sig_status"
	assertEquals "SIGTERM cleanup removes the work directory" "" "$(ls "$CASE_DIR")"
	assertEquals "SIGTERM cleanup emits no stderr noise" "" "$(cat "$TEST_TMPDIR/sig.err")"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
