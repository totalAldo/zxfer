#!/bin/sh
#
# Seeded argv-boundary fuzz: prove that unusual dataset names and property
# values reach zfs as whole, byte-identical arguments. Each case generates a
# small tree (a root plus 1-4 children, some siblings whose names are
# prefixes of one another, some leaves volumes, 2-3 snapshots, the
# destination missing the newest one and sometimes whole children) with
# names made of alnum, space, - _ . and :, and user properties whose values
# mix bytes 0x01-0x7f with tabs, newlines, CR, quotes, backslashes, $(,
# backticks, %, commas and =, and lines shaped like another `zfs get -H`
# record. A property may start below the root, so some datasets lack it, and
# one case in three keeps every value on one line, so the recursive prefetch
# reads the tree. The real ./zxfer then runs black-box against a fake zfs
# that prints values raw, records every argv exactly and answers from the
# case's model, in the modes listed in tests/helpers/argv_fuzz.sh (local -R
# and -P, -P with per-dataset reads only, -j 2, -O and -T over a mock ssh,
# and an invalid operand that must fail closed). No real zfs, pool or ssh is
# ever used.
#
# A case passes when every run exits 0 (the invalid one non-zero with a
# structured failure report and no mutation), every operand the fake zfs saw
# was a whole generated name, every generated property value reached
# `zfs set` or `zfs create -o` as one byte-identical name=value argument, no
# property the source lacks was set, the destination converged (types,
# snapshots, and every user property byte for byte, or unchanged where the
# source lacks it), and the per-dataset reads mutated exactly as the
# recursive prefetch did. A failure prints the case, the problems, the
# recorded zfs argv, and the command that reproduces it.
#
# The seed alone fixes every case (the generator does not use awk's rand), so
# a reproduction works with any awk. With more than one job a POSIX FIFO
# worker pool runs cases concurrently (or modes concurrently when --jobs
# exceeds --iterations, keeping mode L's check ordered after mode P) and
# replays output in strict case and mode order.
#
# shellcheck disable=SC1091

set -u

case "$0" in
/*) g_argv_fuzz_tests_dir=$(dirname "$0") ;;
*) g_argv_fuzz_tests_dir=${PWD:-.}/$(dirname "$0") ;;
esac
ZXFER_ROOT="$g_argv_fuzz_tests_dir/.."
g_argv_fuzz_tmp_root=${TMPDIR:-/tmp}

# shellcheck source=tests/helpers/blackbox.sh
. "$ZXFER_ROOT/tests/helpers/blackbox.sh"
# shellcheck source=tests/helpers/argv_fuzz.sh
. "$ZXFER_ROOT/tests/helpers/argv_fuzz.sh"

g_argv_fuzz_seed=""
g_argv_fuzz_iterations=50
g_argv_fuzz_first_case=1
g_argv_fuzz_jobs=""
g_argv_fuzz_jobs_set=0
g_argv_fuzz_keep=0
g_argv_fuzz_workdir=""
g_argv_fuzz_mockbin=""
g_argv_fuzz_pool_dir=""
g_argv_fuzz_fifo_open=0
g_argv_fuzz_cleaning=0
g_argv_fuzz_workers=""
g_argv_fuzz_inflight=0
g_argv_fuzz_failures=0
g_argv_fuzz_runs=0
g_argv_fuzz_last_case=0
g_argv_fuzz_next_replay=0
g_argv_fuzz_mode_count=0
# Slowest modes first (longest-processing-time-first) for mode-parallel runs.
g_argv_fuzz_heavy_modes="j T O L P"

# Purpose: Print the help text.
# Usage: argv_fuzz_usage, to stdout for -h and to stderr on argument errors.
argv_fuzz_usage() {
	cat <<'EOF'
Usage: tests/run_argv_fuzz.sh [--seed N] [--iterations N] [--case K] [--jobs N] [--keep]

Runs the real ./zxfer against a fake zfs over seeded cases of unusual dataset
names and property values, and checks that every argument reached zfs whole.

Options:
  --seed N        seed for the case generator (default: the clock)
  --iterations N  number of cases to run (default 50)
  --case K        number of the first case (default 1); with --iterations 1
                  it reruns one reported case
  --jobs N        number of parallel workers (default: CPU count, at most 4)
  --keep          keep the work directory and print its path
  -h, --help      show this help

Prints "seed=N" first and one line per case. Exits 0 when every case passes,
1 when any fails (each failure prints a reproduction command; a run that
cannot be set up fails its case), and 2 on a usage error, a setup failure
or an incomplete set of worker results.
EOF
}

# Purpose: Succeed when VALUE is a decimal integer >= 1 of at most 15 digits.
# Usage: argv_fuzz_positive_int_p VALUE
argv_fuzz_positive_int_p() {
	case ${1:-} in
	'' | *[!0123456789]* | ????????????????*)
		return 1
		;;
	esac
	[ "$1" -ge 1 ]
}

# Purpose: Detect the default worker count (CPU count, capped at 4).
# Usage: argv_fuzz_detect_default_jobs; prints a positive integer.
argv_fuzz_detect_default_jobs() {
	l_detect_jobs=""

	if l_detect_candidate=$(getconf _NPROCESSORS_ONLN 2>/dev/null); then
		if argv_fuzz_positive_int_p "$l_detect_candidate"; then
			l_detect_jobs=$l_detect_candidate
		fi
	fi

	if [ -z "$l_detect_jobs" ] &&
		l_detect_candidate=$(sysctl -n hw.ncpu 2>/dev/null); then
		if argv_fuzz_positive_int_p "$l_detect_candidate"; then
			l_detect_jobs=$l_detect_candidate
		fi
	fi

	if [ -z "$l_detect_jobs" ]; then
		l_detect_jobs=1
	fi

	if [ "$l_detect_jobs" -gt 4 ]; then
		l_detect_jobs=4
	fi

	printf '%s\n' "$l_detect_jobs"
}

# Purpose: List current worker trees, children first. A worker that exited
# without reporting can leave its PID in the pool until EOF. Only trust a
# recorded root if it is still a direct child of this runner.
# Usage: argv_fuzz_worker_records TERM|KILL; only KILL includes the roots.
argv_fuzz_worker_records() {
	# Capture ps before parsing: even a failed ps can print a partial tree.
	# Use the same headered forms and start-time selectors as the wrapper.
	l_wr_selector=lstart
	if ! l_wr_table=$(LC_ALL=C ps -A -o pid -o ppid -o lstart 2>/dev/null); then
		l_wr_selector=stime
		l_wr_table=$(LC_ALL=C ps -A -o pid -o ppid -o stime 2>/dev/null) || return 1
	fi
	printf '%s\n' "$l_wr_table" | LC_ALL=C awk -v runner="$$" -v workers="$g_argv_fuzz_workers" \
		-v selector="$l_wr_selector" -v signal="$1" '
		$1 ~ /^[1-9][0-9]*$/ && $1 > 1 && $2 ~ /^[0-9]+$/ && NF >= 3 {
			if ($1 in parent) invalid = 1
			parent[$1] = $2
			kids[$2] = kids[$2] " " $1
			token[$1] = selector ":" $3
			for (i = 4; i <= NF; i++) token[$1] = token[$1] " " $i
		}
		END {
			if (invalid || !(runner in parent)) exit 1
			count = split(workers, worker, " ")
			for (i = 1; i <= count; i++) {
				split(worker[i], part, ":")
				pid = part[2]
				if (parent[pid] != runner || pid in seen) continue
				seen[pid] = 1
				queue[++n] = pid
			}
			roots = n
			for (i = 1; i <= n; i++) {
				m = split(kids[queue[i]], more, " ")
				for (j = 1; j <= m; j++) {
					pid = more[j]
					if (pid == runner || pid in seen) continue
					seen[pid] = 1
					queue[++n] = pid
				}
			}
			for (i = n; i > 0; i--) {
				if (i <= roots && signal != "KILL") break
				pid = queue[i]
				print pid "\t" (i <= roots ? "worker" : "child") "\t" token[pid]
			}
		}
	'
}

# Purpose: Check every start time again immediately before signalling. Wait
# only for workers we could actually stop, so a missing ps cannot hang exit.
# Usage: argv_fuzz_signal_workers SIGNAL RECORDS
argv_fuzz_signal_workers() {
	while IFS='	' read -r l_sw_pid l_sw_kind l_sw_token; do
		[ -n "$l_sw_pid" ] || continue
		l_sw_now=$(zxfer_cleanup_child_wrapper_get_process_start_token \
			"$l_sw_pid" "${l_sw_token%%:*}") || continue
		[ "$l_sw_now" = "$l_sw_token" ] || continue
		kill -s "$1" "$l_sw_pid" 2>/dev/null || continue
		[ "$l_sw_kind" != worker ] || wait "$l_sw_pid" 2>/dev/null || :
	done <<-EOF
		$2
	EOF
}

# Purpose: Allow descendants to trap TERM, then rediscover survivors for
# KILL. Neither PID files nor the earlier TERM list prove current ownership.
# Usage: argv_fuzz_stop_workers
argv_fuzz_stop_workers() {
	[ -n "$g_argv_fuzz_workers" ] && [ -n "$g_argv_fuzz_pool_dir" ] || return 0
	# Workers still hold the write end. Unlinking the FIFO tells case
	# workers not to launch another mode as the current one handles TERM.
	rm -f "$g_argv_fuzz_pool_dir/events"
	ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY=1
	# shellcheck source=src/zxfer_cleanup_child_wrapper.sh
	. "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh"
	if l_stop_term=$(argv_fuzz_worker_records TERM) && [ -n "$l_stop_term" ]; then
		argv_fuzz_signal_workers TERM "$l_stop_term"
		sleep 0.5 2>/dev/null || sleep 1
	fi
	if l_stop_kill=$(argv_fuzz_worker_records KILL) && [ -n "$l_stop_kill" ]; then
		argv_fuzz_signal_workers KILL "$l_stop_kill"
	fi
	# Where ps is restricted, give active jobs a bounded chance to leave
	# the work directory before removing it. Never signal from jobs output.
	l_stop_tries=0
	while [ "$l_stop_tries" -lt 10 ]; do
		command jobs >/dev/null 2>&1 || break
		command jobs -p >"$g_argv_fuzz_pool_dir/remaining" 2>/dev/null || break
		[ -s "$g_argv_fuzz_pool_dir/remaining" ] || break
		sleep 0.1 2>/dev/null || sleep 1
		l_stop_tries=$((l_stop_tries + 1))
	done
	g_argv_fuzz_workers=""
	g_argv_fuzz_inflight=0
}

# Purpose: Stop workers, close the event FIFO, drop transient pool state, and
# remove the work directory unless --keep asked for it.
# Usage: Registered for EXIT.
argv_fuzz_cleanup() {
	[ "$g_argv_fuzz_cleaning" -eq 0 ] || return 0
	g_argv_fuzz_cleaning=1
	trap '' HUP INT TERM
	argv_fuzz_stop_workers
	argv_fuzz_pool_stop
	[ -n "$g_argv_fuzz_workdir" ] || return 0
	if [ "$g_argv_fuzz_keep" -eq 1 ]; then
		printf 'kept: %s\n' "$g_argv_fuzz_workdir"
	else
		rm -rf "$g_argv_fuzz_workdir"
	fi
	g_argv_fuzz_workdir=""
}

# Purpose: Report a usage error with the help text and exit 2.
# Usage: argv_fuzz_usage_error MESSAGE
argv_fuzz_usage_error() {
	printf 'run_argv_fuzz.sh: %s\n' "$1" >&2
	argv_fuzz_usage >&2
	exit 2
}

# Purpose: Print one failed run: its command, problems, zfs argv and the
# tail of zxfer's stderr.
# Usage: argv_fuzz_report_failure RUN_DIR MODE
argv_fuzz_report_failure() {
	printf '  mode %s: %s\n' "$2" "$(cat "$1/command" 2>/dev/null)"
	printf '    problems:\n'
	if [ -s "$1/problems" ]; then
		sed 's/^/      /' "$1/problems"
	else
		printf '      the run could not be set up\n'
	fi
	printf '    zfs argv, one call per line (bytes outside printable ASCII shown as \\ooo):\n'
	argv_fuzz_render_argv_log "$1/state/argv.log" 2>/dev/null
	printf '    zxfer stderr (last 15 lines):\n'
	tail -n 15 "$1/stderr" 2>/dev/null |
		LC_ALL=C tr '\001-\010\013-\037\177' '[?*]' | sed 's/^/      /'
}

# Purpose: Generate and run every mode of one case, printing its result and
# failure report to stdout.
# Usage: argv_fuzz_run_case CASE_NUM CASE_DIR
# Returns: 0 when every mode passed, 1 when any mode failed, 2 when case
# generation failed.
argv_fuzz_run_case() {
	l_rcase_num=$1
	l_rcase_dir=$2
	if ! argv_fuzz_generate_case "$g_argv_fuzz_seed" "$l_rcase_num" \
		"$l_rcase_dir"; then
		return 2
	fi
	l_rcase_failed=""
	for l_rcase_mode in $ARGV_FUZZ_MODES; do
		[ -z "$g_argv_fuzz_pool_dir" ] || [ -p "$g_argv_fuzz_pool_dir/events" ] || return 2
		argv_fuzz_run_mode "$l_rcase_dir" "$l_rcase_mode" "$g_argv_fuzz_mockbin" && continue
		if [ -z "$l_rcase_failed" ]; then
			printf 'FAIL seed=%s case=%s\n  case:\n' "$g_argv_fuzz_seed" "$l_rcase_num"
			sed 's/^/    /' "$l_rcase_dir/summary"
		fi
		l_rcase_failed="$l_rcase_failed $l_rcase_mode"
		argv_fuzz_report_failure "$l_rcase_dir/$l_rcase_mode" "$l_rcase_mode"
	done
	if [ -z "$l_rcase_failed" ]; then
		printf 'case %s: ok\n' "$l_rcase_num" || return 2
		[ "$g_argv_fuzz_keep" -eq 1 ] || rm -rf "$l_rcase_dir"
		return 0
	fi
	printf '  reproduce: ./tests/run_argv_fuzz.sh --seed %s --case %s --iterations 1 --keep\n' \
		"$g_argv_fuzz_seed" "$l_rcase_num"
	printf 'case %s: FAILED in%s\n' "$l_rcase_num" "$l_rcase_failed"
	return 1
}

# Purpose: Abort an incomplete run, leaving worker teardown to the exit trap.
# Usage: argv_fuzz_pool_error MESSAGE
argv_fuzz_pool_error() {
	printf 'run_argv_fuzz.sh: %s\n' "$1" >&2
	exit 2
}

# Purpose: Create the pool directory and open a read-only event FIFO on fd 4.
# Usage: argv_fuzz_pool_start; exits 2 on failure.
argv_fuzz_pool_start() {
	g_argv_fuzz_pool_dir=$g_argv_fuzz_workdir/.pool
	if ! mkdir -p "$g_argv_fuzz_pool_dir" ||
		! mkfifo "$g_argv_fuzz_pool_dir/events"; then
		argv_fuzz_pool_error "cannot create worker pool FIFO"
	fi
	# Bootstrap the read end without blocking. Only active workers should
	# keep a writer open while the parent waits for a completion.
	exec 3<>"$g_argv_fuzz_pool_dir/events"
	exec 4<"$g_argv_fuzz_pool_dir/events"
	exec 3>&-
	g_argv_fuzz_fifo_open=1
}

# Purpose: Close the event FIFO and remove transient pool files.
# Usage: argv_fuzz_pool_stop
argv_fuzz_pool_stop() {
	if [ "$g_argv_fuzz_fifo_open" -eq 1 ]; then
		exec 4<&-
		g_argv_fuzz_fifo_open=0
	fi
	if [ -n "$g_argv_fuzz_pool_dir" ]; then
		rm -rf "$g_argv_fuzz_pool_dir"
		g_argv_fuzz_pool_dir=""
	fi
}

# Purpose: Open the FIFO writer before forking so the reader cannot see an
# early EOF while the first worker is starting. Only the worker inherits it.
# Usage: argv_fuzz_start_worker ID FUNCTION ARG...
argv_fuzz_start_worker() {
	l_worker_id=$1
	shift
	"$@" 4<&- &
	g_argv_fuzz_workers="${g_argv_fuzz_workers:+$g_argv_fuzz_workers }$l_worker_id:$!"
	g_argv_fuzz_inflight=$((g_argv_fuzz_inflight + 1))
} 3>"$g_argv_fuzz_pool_dir/events"

# Purpose: Reap one finished worker by ID and record its exit status.
# Usage: argv_fuzz_finish_worker ID STATUS
argv_fuzz_finish_worker() {
	l_fw_id=$1
	l_fw_status=$2
	l_fw_kept=""
	l_fw_pid=""
	for l_fw_word in $g_argv_fuzz_workers; do
		if [ "${l_fw_word%%:*}" = "$l_fw_id" ]; then
			l_fw_pid=${l_fw_word#*:}
		else
			l_fw_kept="${l_fw_kept:+$l_fw_kept }$l_fw_word"
		fi
	done
	[ -n "$l_fw_pid" ] || argv_fuzz_pool_error "unknown worker completion"
	g_argv_fuzz_workers=$l_fw_kept
	g_argv_fuzz_inflight=$((g_argv_fuzz_inflight - 1))
	wait "$l_fw_pid" 2>/dev/null || argv_fuzz_pool_error "worker $l_fw_id failed to report"
	case $l_fw_status in
	'' | *[!0123456789]*) argv_fuzz_pool_error "invalid worker status for $l_fw_id" ;;
	esac
	printf '%s\n' "$l_fw_status" >"$g_argv_fuzz_pool_dir/$l_fw_id.status" ||
		argv_fuzz_pool_error "cannot write worker status for $l_fw_id"
}

# Purpose: Reap one worker or fail at EOF if anyone exited without reporting.
# Usage: argv_fuzz_wait_event
argv_fuzz_wait_event() {
	IFS=' ' read -r l_ev_kind l_ev_id l_ev_status <&4 ||
		argv_fuzz_pool_error "worker event FIFO closed unexpectedly"
	[ "$l_ev_kind" = "done" ] || argv_fuzz_pool_error "invalid worker completion"
	argv_fuzz_finish_worker "$l_ev_id" "$l_ev_status"
}

# Purpose: Read exactly one worker status and replay its saved output.
# Usage: argv_fuzz_read_result ID; publishes g_argv_fuzz_status.
argv_fuzz_read_result() {
	l_result_path=$g_argv_fuzz_pool_dir/$1
	l_result_extra=""
	{
		IFS= read -r g_argv_fuzz_status &&
			! IFS= read -r l_result_extra && [ -z "$l_result_extra" ]
	} <"$l_result_path.status" || argv_fuzz_pool_error "cannot read worker status for $1"
	case $g_argv_fuzz_status in
	'' | *[!0123456789]* | ????*) argv_fuzz_pool_error "invalid worker status for $1" ;;
	esac
	case $1:$g_argv_fuzz_status in
	c-*:0 | c-*:1)
		if [ ! -s "$l_result_path.out" ] || ! cat "$l_result_path.out"; then
			argv_fuzz_pool_error "cannot read worker output for $1"
		fi
		;;
	esac
	[ -f "$l_result_path.err" ] && [ -r "$l_result_path.err" ] ||
		argv_fuzz_pool_error "missing worker diagnostics for $1"
	[ ! -s "$l_result_path.err" ] || cat "$l_result_path.err" >&2 ||
		argv_fuzz_pool_error "cannot read worker diagnostics for $1"
}

# Purpose: Run one case in a background worker and report completion on fd 3.
# Usage: argv_fuzz_case_worker CASE_NUM; runs in the background.
argv_fuzz_case_worker() {
	trap - EXIT HUP INT TERM
	l_cw_num=$1
	l_cw_id="c-$l_cw_num"
	l_cw_dir=$g_argv_fuzz_workdir/case-$l_cw_num
	l_cw_out=$g_argv_fuzz_pool_dir/$l_cw_id.out
	l_cw_err=$g_argv_fuzz_pool_dir/$l_cw_id.err
	argv_fuzz_run_case "$l_cw_num" "$l_cw_dir" >"$l_cw_out" 2>"$l_cw_err" 3>&- &
	l_cw_child_pid=$!
	trap '' HUP INT TERM
	wait "$l_cw_child_pid" 2>/dev/null
	printf 'done %s %s\n' "$l_cw_id" "$?" >&3
}

# Purpose: Replay finished case workers in strict case order.
# Usage: argv_fuzz_replay_ready_cases
argv_fuzz_replay_ready_cases() {
	while [ "$g_argv_fuzz_next_replay" -le "$g_argv_fuzz_last_case" ] &&
		[ -f "$g_argv_fuzz_pool_dir/c-$g_argv_fuzz_next_replay.status" ]; do
		l_crep_num=$g_argv_fuzz_next_replay
		l_crep_id="c-$l_crep_num"
		argv_fuzz_read_result "$l_crep_id"
		rm -f "$g_argv_fuzz_pool_dir/$l_crep_id".*
		case $g_argv_fuzz_status in
		0)
			g_argv_fuzz_runs=$((g_argv_fuzz_runs + g_argv_fuzz_mode_count))
			;;
		1)
			g_argv_fuzz_runs=$((g_argv_fuzz_runs + g_argv_fuzz_mode_count))
			g_argv_fuzz_failures=$((g_argv_fuzz_failures + 1))
			;;
		*)
			printf 'run_argv_fuzz.sh: cannot generate case %s\n' "$l_crep_num" >&2
			exit 2
			;;
		esac
		g_argv_fuzz_next_replay=$((l_crep_num + 1))
	done
}

# Purpose: Run all cases sequentially in the foreground (--jobs 1).
# Usage: argv_fuzz_run_serial
argv_fuzz_run_serial() {
	l_ser_case=$g_argv_fuzz_first_case
	while [ "$l_ser_case" -le "$g_argv_fuzz_last_case" ]; do
		l_ser_status=0
		argv_fuzz_run_case "$l_ser_case" "$g_argv_fuzz_workdir/case-$l_ser_case" ||
			l_ser_status=$?
		case $l_ser_status in
		0)
			g_argv_fuzz_runs=$((g_argv_fuzz_runs + g_argv_fuzz_mode_count))
			;;
		1)
			g_argv_fuzz_runs=$((g_argv_fuzz_runs + g_argv_fuzz_mode_count))
			g_argv_fuzz_failures=$((g_argv_fuzz_failures + 1))
			;;
		*)
			printf 'run_argv_fuzz.sh: cannot generate case %s\n' "$l_ser_case" >&2
			exit 2
			;;
		esac
		l_ser_case=$((l_ser_case + 1))
	done
}

# Purpose: Run independent cases across a bounded FIFO worker pool and replay
# results strictly in case order.
# Usage: argv_fuzz_run_parallel_cases
argv_fuzz_run_parallel_cases() {
	argv_fuzz_pool_start
	g_argv_fuzz_next_replay=$g_argv_fuzz_first_case
	l_pc_case=$g_argv_fuzz_first_case
	while [ "$l_pc_case" -le "$g_argv_fuzz_last_case" ]; do
		while [ "$g_argv_fuzz_inflight" -ge "$g_argv_fuzz_jobs" ]; do
			argv_fuzz_wait_event
			argv_fuzz_replay_ready_cases
		done
		argv_fuzz_start_worker "c-$l_pc_case" argv_fuzz_case_worker "$l_pc_case" ||
			argv_fuzz_pool_error "cannot start case worker"
		l_pc_case=$((l_pc_case + 1))
	done
	while [ "$g_argv_fuzz_inflight" -gt 0 ]; do
		argv_fuzz_wait_event
		argv_fuzz_replay_ready_cases
	done
	argv_fuzz_replay_ready_cases
	argv_fuzz_pool_stop
}

# Purpose: Print ARGV_FUZZ_MODES with the slowest modes first so a mode-parallel
# pool avoids a long straggler tail.
# Usage: argv_fuzz_mode_launch_order
argv_fuzz_mode_launch_order() {
	l_mlo_ordered=" "
	for l_mlo_heavy in $g_argv_fuzz_heavy_modes; do
		for l_mlo_mode in $ARGV_FUZZ_MODES; do
			if [ "$l_mlo_mode" = "$l_mlo_heavy" ]; then
				case $l_mlo_ordered in
				*" $l_mlo_mode "*) ;;
				*) l_mlo_ordered="$l_mlo_ordered$l_mlo_mode " ;;
				esac
			fi
		done
	done
	for l_mlo_mode in $ARGV_FUZZ_MODES; do
		case $l_mlo_ordered in
		*" $l_mlo_mode "*) ;;
		*) l_mlo_ordered="$l_mlo_ordered$l_mlo_mode " ;;
		esac
	done
	printf '%s\n' "$l_mlo_ordered"
}

# Purpose: Run one (case, mode) task in a background worker and report
# completion on fd 3. Mode L reports zxfer's exit status, deferring its check
# until replay so check_same_mutations always reads a complete P/state/argv.log.
# Usage: argv_fuzz_mode_worker CASE_NUM MODE; runs in the background.
argv_fuzz_mode_worker() {
	trap - EXIT HUP INT TERM
	l_mw_case=$1
	l_mw_mode=$2
	l_mw_id="m-$l_mw_case-$l_mw_mode"
	l_mw_case_dir=$g_argv_fuzz_workdir/case-$l_mw_case
	l_mw_err=$g_argv_fuzz_pool_dir/$l_mw_id.err
	(
		if [ "$l_mw_mode" = L ]; then
			argv_fuzz_exec_mode "$l_mw_case_dir" L "$g_argv_fuzz_mockbin" || exit $?
			exit "$g_argv_fuzz_exec_status"
		fi
		argv_fuzz_run_mode "$l_mw_case_dir" "$l_mw_mode" "$g_argv_fuzz_mockbin"
	) >/dev/null 2>"$l_mw_err" 3>&- &
	l_mw_child_pid=$!
	trap '' HUP INT TERM
	wait "$l_mw_child_pid" 2>/dev/null
	printf 'done %s %s\n' "$l_mw_id" "$?" >&3
}

# Purpose: Succeed when every mode of CASE_NUM has finished.
# Usage: argv_fuzz_mode_case_ready_p CASE_NUM
argv_fuzz_mode_case_ready_p() {
	l_mr_case=$1
	for l_mr_mode in $ARGV_FUZZ_MODES; do
		[ -f "$g_argv_fuzz_pool_dir/m-$l_mr_case-$l_mr_mode.status" ] || return 1
	done
	return 0
}

# Purpose: Report one finished case from the mode worker pool in canonical
# ARGV_FUZZ_MODES order.
# Usage: argv_fuzz_replay_mode_case CASE_NUM
argv_fuzz_replay_mode_case() {
	l_mrep_num=$1
	l_mrep_dir=$g_argv_fuzz_workdir/case-$l_mrep_num
	l_mrep_failed=""
	for l_mrep_mode in $ARGV_FUZZ_MODES; do
		argv_fuzz_read_result "m-$l_mrep_num-$l_mrep_mode"
		g_argv_fuzz_runs=$((g_argv_fuzz_runs + 1))
		if [ "$l_mrep_mode" = L ]; then
			argv_fuzz_check_mode "$l_mrep_dir" L "$g_argv_fuzz_status" && continue
		elif [ "$g_argv_fuzz_status" = 0 ]; then
			continue
		fi
		if [ -z "$l_mrep_failed" ]; then
			printf 'FAIL seed=%s case=%s\n  case:\n' "$g_argv_fuzz_seed" "$l_mrep_num"
			sed 's/^/    /' "$l_mrep_dir/summary"
		fi
		l_mrep_failed="$l_mrep_failed $l_mrep_mode"
		argv_fuzz_report_failure "$l_mrep_dir/$l_mrep_mode" "$l_mrep_mode"
	done
	if [ -z "$l_mrep_failed" ]; then
		printf 'case %s: ok\n' "$l_mrep_num"
		[ "$g_argv_fuzz_keep" -eq 1 ] || rm -rf "$l_mrep_dir"
	else
		printf '  reproduce: ./tests/run_argv_fuzz.sh --seed %s --case %s --iterations 1 --keep\n' \
			"$g_argv_fuzz_seed" "$l_mrep_num"
		printf 'case %s: FAILED in%s\n' "$l_mrep_num" "$l_mrep_failed"
		g_argv_fuzz_failures=$((g_argv_fuzz_failures + 1))
	fi
	rm -f "$g_argv_fuzz_pool_dir/m-$l_mrep_num"-*
}

# Purpose: Replay every contiguous finished case from the mode worker pool.
# Usage: argv_fuzz_replay_ready_mode_cases
argv_fuzz_replay_ready_mode_cases() {
	while [ "$g_argv_fuzz_next_replay" -le "$g_argv_fuzz_last_case" ] &&
		argv_fuzz_mode_case_ready_p "$g_argv_fuzz_next_replay"; do
		argv_fuzz_replay_mode_case "$g_argv_fuzz_next_replay"
		g_argv_fuzz_next_replay=$((g_argv_fuzz_next_replay + 1))
	done
}

# Purpose: Parallelize modes across cases when --jobs exceeds --iterations,
# keeping mode L's check_same_mutations ordered after mode P.
# Usage: argv_fuzz_run_parallel_modes
argv_fuzz_run_parallel_modes() {
	l_pm_case=$g_argv_fuzz_first_case
	while [ "$l_pm_case" -le "$g_argv_fuzz_last_case" ]; do
		if ! argv_fuzz_generate_case "$g_argv_fuzz_seed" "$l_pm_case" \
			"$g_argv_fuzz_workdir/case-$l_pm_case"; then
			printf 'run_argv_fuzz.sh: cannot generate case %s\n' "$l_pm_case" >&2
			exit 2
		fi
		l_pm_case=$((l_pm_case + 1))
	done

	argv_fuzz_pool_start
	g_argv_fuzz_next_replay=$g_argv_fuzz_first_case
	for l_pm_mode in $(argv_fuzz_mode_launch_order); do
		l_pm_case=$g_argv_fuzz_first_case
		while [ "$l_pm_case" -le "$g_argv_fuzz_last_case" ]; do
			while [ "$g_argv_fuzz_inflight" -ge "$g_argv_fuzz_jobs" ]; do
				argv_fuzz_wait_event
				argv_fuzz_replay_ready_mode_cases
			done
			argv_fuzz_start_worker "m-$l_pm_case-$l_pm_mode" argv_fuzz_mode_worker \
				"$l_pm_case" "$l_pm_mode" || argv_fuzz_pool_error "cannot start mode worker"
			l_pm_case=$((l_pm_case + 1))
		done
	done
	while [ "$g_argv_fuzz_inflight" -gt 0 ]; do
		argv_fuzz_wait_event
		argv_fuzz_replay_ready_mode_cases
	done
	argv_fuzz_replay_ready_mode_cases
	argv_fuzz_pool_stop
}

while [ $# -gt 0 ]; do
	case $1 in
	--seed | --iterations | --case | --jobs)
		[ $# -ge 2 ] || argv_fuzz_usage_error "$1 needs a value"
		case $1 in
		--seed) g_argv_fuzz_seed=$2 ;;
		--iterations) g_argv_fuzz_iterations=$2 ;;
		--case) g_argv_fuzz_first_case=$2 ;;
		*)
			g_argv_fuzz_jobs=$2
			g_argv_fuzz_jobs_set=1
			;;
		esac
		shift 2
		;;
	--keep)
		g_argv_fuzz_keep=1
		shift
		;;
	-h | --help)
		argv_fuzz_usage
		exit 0
		;;
	*) argv_fuzz_usage_error "unknown argument: $1" ;;
	esac
done
# awk's srand() returns the previous seed, so the second call prints the
# time-of-day seed the first one set.
[ -n "$g_argv_fuzz_seed" ] ||
	g_argv_fuzz_seed=$(awk 'BEGIN { srand(); printf "%d\n", srand() }')
[ "$g_argv_fuzz_jobs_set" -eq 1 ] ||
	g_argv_fuzz_jobs=$(argv_fuzz_detect_default_jobs)
for g_argv_fuzz_count in "$g_argv_fuzz_seed" "$g_argv_fuzz_iterations" \
	"$g_argv_fuzz_first_case" "$g_argv_fuzz_jobs"; do
	case $g_argv_fuzz_count in
	'' | *[!0123456789]* | ????????????????*)
		argv_fuzz_usage_error "not a decimal integer of at most 15 digits: $g_argv_fuzz_count"
		;;
	esac
done
[ "$g_argv_fuzz_iterations" -ge 1 ] && [ "$g_argv_fuzz_first_case" -ge 1 ] &&
	[ "$g_argv_fuzz_jobs" -ge 1 ] ||
	argv_fuzz_usage_error "--iterations, --case and --jobs must be at least 1"
# Strip leading zeros so POSIX shell arithmetic never reads them as octal.
while [ "${g_argv_fuzz_jobs#0}" != "$g_argv_fuzz_jobs" ]; do
	g_argv_fuzz_jobs=${g_argv_fuzz_jobs#0}
done

for _g_argv_fuzz_mode in $ARGV_FUZZ_MODES; do
	g_argv_fuzz_mode_count=$((g_argv_fuzz_mode_count + 1))
done

printf 'seed=%s\n' "$g_argv_fuzz_seed"
trap argv_fuzz_cleanup EXIT
trap 'trap "" HUP INT TERM; exit 129' HUP
trap 'trap "" HUP INT TERM; exit 130' INT
trap 'trap "" HUP INT TERM; exit 143' TERM
g_argv_fuzz_workdir=$(mktemp -d "$g_argv_fuzz_tmp_root/zxfer-argv-fuzz.XXXXXX") || {
	printf 'run_argv_fuzz.sh: cannot create a work directory\n' >&2
	exit 2
}
g_argv_fuzz_mockbin=$g_argv_fuzz_workdir/mockbin
if ! argv_fuzz_write_mockbin "$g_argv_fuzz_mockbin"; then
	printf 'run_argv_fuzz.sh: cannot create mock bin\n' >&2
	exit 2
fi

g_argv_fuzz_last_case=$((g_argv_fuzz_first_case + g_argv_fuzz_iterations - 1))
if [ "$g_argv_fuzz_jobs" -eq 1 ]; then
	argv_fuzz_run_serial
elif [ "$g_argv_fuzz_jobs" -gt "$g_argv_fuzz_iterations" ]; then
	argv_fuzz_run_parallel_modes
else
	argv_fuzz_run_parallel_cases
fi

g_argv_fuzz_expected_runs=$((g_argv_fuzz_iterations * g_argv_fuzz_mode_count))
[ "$g_argv_fuzz_runs" -eq "$g_argv_fuzz_expected_runs" ] ||
	argv_fuzz_pool_error "incomplete results: ran $g_argv_fuzz_runs of $g_argv_fuzz_expected_runs modes"

printf 'seed=%s cases=%s runs=%s failed_cases=%s\n' "$g_argv_fuzz_seed" \
	"$g_argv_fuzz_iterations" "$g_argv_fuzz_runs" "$g_argv_fuzz_failures"
[ "$g_argv_fuzz_failures" -eq 0 ]
