#!/bin/sh
# BSD HEADER START
# This file is part of zxfer project.

# Copyright (c) 2024-2026 Aldo Gonzalez
# Copyright (c) 2013-2019 Allan Jude <allanjude@freebsd.org>
# Copyright (c) 2010,2011 Ivan Nash Dreckman
# Copyright (c) 2007,2008 Constantin Gonzalez
# All rights reserved.

# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:

#     * Redistributions of source code must retain the above copyright notice,
#       this list of conditions and the following disclaimer.
#     * Redistributions in binary form must reproduce the above copyright notice,
#       this list of conditions and the following disclaimer in the documentation
#       and/or other materials provided with the distribution.

# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
# ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

# BSD HEADER END
# shellcheck shell=sh disable=SC2034,SC2154

################################################################################
# COMMAND EXECUTION HELPERS
################################################################################

# Module contract:
# owns globals: generic command execution scratch, g_last_background_pid,
# g_zxfer_background_shell_scope, the once-per-process background shell spawn
# mode g_zxfer_background_shell_spawn_mode, the shared poll interval
# g_zxfer_poll_interval_seconds, ZXFER_CLEANUP_CHILD_WRAPPER, and the tracked
# cleanup-PID state (g_zxfer_cleanup_pid_records, g_zxfer_cleanup_pid_record_*,
# g_zxfer_cleanup_pid_abort_failure_message,
# g_zxfer_cleanup_pid_abort_grace_seconds).
# reads globals: dry-run/reporting state, ZXFER_SOURCE_MODULES_ROOT (once, when
# the module is sourced, for ZXFER_CLEANUP_CHILD_WRAPPER), and
# ZXFER_TAB/ZXFER_LF from zxfer_quoting.sh.
# mutates caches: cleanup-PID rows, spawn mode, and poll interval.
# returns via stdout: command output only.
#
# Background shells run `/bin/sh -c CMD` in their own process group whenever
# the host can provide one: setsid(1) when it works, otherwise verified
# non-interactive shell job control (bash) on a process without a
# controlling terminal. One group signal then stops the whole pipeline.
# Without either, the cleanup child wrapper retains descendant ownership;
# its slower process-table checks run only during abnormal teardown.
# Job shells run /bin/sh, the launcher's #! interpreter, so a narrow
# ZXFER_SECURE_PATH never has to list sh.
# Every process-group probe and signal goes through
# zxfer_signal_process_group, which owns the one `kill` form all supported
# shells read; the job-shell probes below use the same form literally.

# The fallback child wrapper ships beside the modules. The launcher sets
# ZXFER_SOURCE_MODULES_ROOT before it sources them, so the path is fixed for
# the run and spawning never forks to find it; users check it is readable.
ZXFER_CLEANUP_CHILD_WRAPPER="${ZXFER_SOURCE_MODULES_ROOT:-.}/src/zxfer_cleanup_child_wrapper.sh"

# Purpose: Forget the probed background spawn mode and poll interval.
# Usage: Called before traps become active so an exported mode cannot select
# a spawn path the host never verified.
zxfer_reset_background_shell_spawn_mode() {
	g_zxfer_background_shell_spawn_mode=""
	g_zxfer_background_shell_scope=""
	g_zxfer_poll_interval_seconds=""
}

# Purpose: Run one command string built by zxfer's hardened renderers; this
# is zxfer's single eval site.
# Usage: zxfer_execute_rendered_shell_command CMD; honors -n, records CMD for
# failure reports, echoes it under -v, and throws when it fails.
zxfer_execute_rendered_shell_command() {
	l_exec_rendered_cmd=$1
	zxfer_record_last_command_string "$l_exec_rendered_cmd"

	if [ "$g_option_n_dryrun" -eq 1 ]; then
		zxfer_echov "Dry run: $l_exec_rendered_cmd"
		return 0
	fi

	zxfer_echov "$l_exec_rendered_cmd"
	eval "$l_exec_rendered_cmd" || zxfer_throw_error "Error when executing command."
}

# Purpose: Decide once per process how background shells are isolated.
# Usage: Called lazily by the first spawn; suites may pre-set
# $g_zxfer_background_shell_spawn_mode to setsid, monitor, or wrapper.
zxfer_init_background_shell_spawn_mode() {
	[ -z "${g_zxfer_background_shell_spawn_mode:-}" ] || return 0
	g_zxfer_background_shell_spawn_mode=wrapper
	# Verify both group isolation and PID preservation. Some setsid variants
	# fork; their launcher PID is not the group ID the parent must signal.
	if command -v setsid >/dev/null 2>&1; then
		l_spawn_mode_probe=$(
			setsid /bin/sh -c 'kill -0 "-$$" && printf "%s\n" "$$"' </dev/null 2>/dev/null &
			l_spawn_mode_probe_pid=$!
			wait "$l_spawn_mode_probe_pid" 2>/dev/null || exit 1
			printf '%s\n' "$l_spawn_mode_probe_pid"
		) || l_spawn_mode_probe=""
		if [ "${l_spawn_mode_probe#*"$ZXFER_LF"}" != "$l_spawn_mode_probe" ] &&
			[ "${l_spawn_mode_probe%%"$ZXFER_LF"*}" = "${l_spawn_mode_probe#*"$ZXFER_LF"}" ]; then
			g_zxfer_background_shell_spawn_mode=setsid
			return 0
		fi
	fi
	# Shell job control also gives every background job its own group, but
	# some shells initialize it by taking over the controlling terminal and
	# stop zxfer when it is not that terminal's foreground job, so it is
	# only tried when there is no controlling terminal to take. The probe
	# runs in a subshell because the mode must hold wherever zxfer spawns,
	# and FreeBSD sh, dash and ksh93 (illumos /bin/sh) ignore set -m there.
	if (
		exec 2>/dev/null
		true </dev/tty && exit 1
		set -m || exit 1
		/bin/sh -c 'kill -0 "-$$"' </dev/null >/dev/null &
		wait "$!"
	); then
		g_zxfer_background_shell_spawn_mode=monitor
	fi
	return 0
}

# Purpose: Start `/bin/sh -c CMD` in the background with the selected
# isolation.
# Usage: zxfer_spawn_background_shell CMD [STDOUT_FILE] [STDERR_FILE] [ARG ...]
# Empty file arguments inherit zxfer's descriptors; stdin is always
# /dev/null; ARGs become the job shell's positional parameters.
# Side effects: Publishes the child pid in $g_last_background_pid and its
# signal scope (pgid or wrapper) in $g_zxfer_background_shell_scope.
zxfer_spawn_background_shell() {
	l_spawn_shell_cmd=$1
	g_last_background_pid=""
	l_spawn_shell_stdout=${2:-}
	l_spawn_shell_stderr=${3:-}
	if [ "$#" -ge 3 ]; then
		shift 3
	else
		shift "$#"
	fi

	zxfer_init_background_shell_spawn_mode
	g_zxfer_background_shell_scope=pgid
	l_spawn_shell_restore_monitor=0
	case $g_zxfer_background_shell_spawn_mode in
	setsid)
		set -- setsid /bin/sh -c "$l_spawn_shell_cmd" zxfer-job "$@"
		;;
	monitor)
		set -- /bin/sh -c "$l_spawn_shell_cmd" zxfer-job "$@"
		case $- in
		*m*) ;;
		*)
			l_spawn_shell_restore_monitor=1
			set -m
			;;
		esac
		;;
	*)
		[ -r "$ZXFER_CLEANUP_CHILD_WRAPPER" ] || return 1
		set -- /bin/sh "$ZXFER_CLEANUP_CHILD_WRAPPER" "$l_spawn_shell_cmd" "$@"
		g_zxfer_background_shell_scope=wrapper
		;;
	esac
	if [ -n "$l_spawn_shell_stdout" ] && [ -n "$l_spawn_shell_stderr" ]; then
		"$@" </dev/null >|"$l_spawn_shell_stdout" 2>|"$l_spawn_shell_stderr" &
	elif [ -n "$l_spawn_shell_stdout" ]; then
		"$@" </dev/null >|"$l_spawn_shell_stdout" &
	elif [ -n "$l_spawn_shell_stderr" ]; then
		"$@" </dev/null 2>|"$l_spawn_shell_stderr" &
	else
		"$@" </dev/null &
	fi
	g_last_background_pid=$!
	[ "$l_spawn_shell_restore_monitor" -eq 0 ] || set +m
}

# Purpose: Stop a fallback wrapper and its validated descendants.
# Usage: Cold KILL escalation only; keep process-table parsing out of normal
# execution. The wrapper is stopped before snapshotting so it cannot spawn
# more children between discovery and signalling.
zxfer_kill_background_wrapper() (
	l_kill_wrapper_pid=$1
	ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY=1
	[ -r "$ZXFER_CLEANUP_CHILD_WRAPPER" ] || return 1
	# shellcheck source=src/zxfer_cleanup_child_wrapper.sh
	. "$ZXFER_CLEANUP_CHILD_WRAPPER"
	kill -s STOP "$l_kill_wrapper_pid" 2>/dev/null || {
		! kill -s 0 "$l_kill_wrapper_pid" 2>/dev/null
		return "$?"
	}
	l_kill_wrapper_status=0
	if l_kill_wrapper_descendants=$(zxfer_cleanup_child_wrapper_list_descendants "$l_kill_wrapper_pid"); then
		zxfer_cleanup_child_wrapper_signal_descendant_records \
			"$l_kill_wrapper_descendants" KILL || l_kill_wrapper_status=$?
	else
		l_kill_wrapper_status=$?
	fi
	kill -s KILL "$l_kill_wrapper_pid" 2>/dev/null || {
		kill -s 0 "$l_kill_wrapper_pid" 2>/dev/null && l_kill_wrapper_status=1
	}
	return "$l_kill_wrapper_status"
)

# Purpose: Send one signal to a whole process group, or probe it with 0.
# Usage: zxfer_signal_process_group SIGNAL PGID; SIGNAL is a name such as
# TERM or KILL, or 0. Returns kill's status. This is the signal-first
# `kill -SIG -PGID` form because it is the one every supported shell reads:
# dash and bash 3.2 reject `kill -s SIG -PGID`, and BusyBox ash takes the
# `--` of `kill -s SIG -- -PGID` for a PID, signalling the group but
# exiting 1.
zxfer_signal_process_group() {
	kill "-$1" "-$2" 2>/dev/null
}

# Purpose: Signal one spawned background shell through its recorded scope.
# Usage: zxfer_signal_background_shell PID SCOPE SIGNAL; a pgid scope
# signals the whole process group. Returns non-zero when a live target cannot
# be signalled or wrapper descendant teardown cannot be verified.
zxfer_signal_background_shell() {
	l_signal_shell_pid=$1
	l_signal_shell_scope=$2
	l_signal_shell_name=$3

	zxfer_is_uint "$l_signal_shell_pid" || return 0
	if [ "$l_signal_shell_scope" = pgid ]; then
		zxfer_signal_process_group "$l_signal_shell_name" "$l_signal_shell_pid" && return 0
		zxfer_signal_process_group 0 "$l_signal_shell_pid" && return 1
		# The parent can reach cleanup before setsid establishes the group.
		# Signal its still-owned launcher, then retry the group in case it
		# was created between the first group signal and the direct signal.
		# Only a launcher still in zxfer's own process group is that case;
		# any other holder of the PID is a recycled, unrelated process.
		if kill -s 0 "$l_signal_shell_pid" 2>/dev/null &&
			l_signal_shell_pgid=$(LC_ALL=C ps -o pgid= -p "$l_signal_shell_pid" 2>/dev/null) &&
			l_signal_shell_own_pgid=$(LC_ALL=C ps -o pgid= -p "$$" 2>/dev/null); then
			zxfer_split_begin
			# shellcheck disable=SC2086 # Trim ps padding into one numeric token.
			set -- $l_signal_shell_pgid
			[ "$#" -eq 1 ] && l_signal_shell_pgid=$1 || l_signal_shell_pgid=""
			# shellcheck disable=SC2086 # Trim ps padding into one numeric token.
			set -- $l_signal_shell_own_pgid
			[ "$#" -eq 1 ] && l_signal_shell_own_pgid=$1 || l_signal_shell_own_pgid=""
			zxfer_split_end
			if zxfer_is_uint "$l_signal_shell_own_pgid" &&
				[ "$l_signal_shell_pgid" = "$l_signal_shell_own_pgid" ]; then
				kill -s "$l_signal_shell_name" "$l_signal_shell_pid" 2>/dev/null || {
					! kill -s 0 "$l_signal_shell_pid" 2>/dev/null || return 1
				}
				zxfer_signal_process_group "$l_signal_shell_name" "$l_signal_shell_pid" && return 0
			fi
		fi
		! zxfer_signal_process_group 0 "$l_signal_shell_pid"
		return "$?"
	elif [ "$l_signal_shell_scope" = wrapper ] && [ "$l_signal_shell_name" = KILL ]; then
		zxfer_kill_background_wrapper "$l_signal_shell_pid"
		return "$?"
	else
		kill -s "$l_signal_shell_name" "$l_signal_shell_pid" 2>/dev/null && return 0
	fi
	! kill -s 0 "$l_signal_shell_pid" 2>/dev/null
}

################################################################################
# POLLING AND TEARDOWN GRACE
################################################################################

# Purpose: Probe once whether sleep(1) accepts sub-second intervals.
# Usage: Called lazily before background-process polling or teardown grace
# waits; suites may pre-set $g_zxfer_poll_interval_seconds.
zxfer_init_poll_interval() {
	[ -z "${g_zxfer_poll_interval_seconds:-}" ] || return 0
	if sleep 0.001 2>/dev/null; then
		g_zxfer_poll_interval_seconds=0.2
	else
		g_zxfer_poll_interval_seconds=1
	fi
}

# Purpose: Wait up to a bounded grace window for background targets to exit.
# Usage: zxfer_wait_for_teardown_grace GRACE_SECONDS DEFAULT_SECONDS [CHECK_FN];
# non-numeric or leading-zero GRACE_SECONDS falls back to DEFAULT_SECONDS.
# With CHECK_FN, refreshes shell jobs and polls CHECK_FN (0 while any target is
# live) at $g_zxfer_poll_interval_seconds; without it, sleeps the whole window.
zxfer_wait_for_teardown_grace() {
	l_grace_seconds=${1:-}
	case $l_grace_seconds in
	0) return 0 ;;
	'' | 0* | *[!0123456789]*) l_grace_seconds=${2:-1} ;;
	esac
	[ "$l_grace_seconds" -gt 0 ] || return 0
	if [ -z "${3:-}" ]; then
		sleep "$l_grace_seconds"
		return 0
	fi
	zxfer_init_poll_interval
	l_grace_ticks=$l_grace_seconds
	[ "$g_zxfer_poll_interval_seconds" != 0.2 ] ||
		l_grace_ticks=$((l_grace_ticks * 5))
	while [ "$l_grace_ticks" -gt 0 ]; do
		# Refresh child status before kill -0 so dead-on-TERM zombies in
		# dash, ksh93, and FreeBSD sh do not stall the grace window.
		command jobs >/dev/null 2>&1 || :
		"$3" || break
		sleep "$g_zxfer_poll_interval_seconds"
		l_grace_ticks=$((l_grace_ticks - 1))
	done
	return 0
}

################################################################################
# CLEANUP-PID LIFECYCLE
################################################################################

# Each row of g_zxfer_cleanup_pid_records is PID<TAB>PURPOSE<TAB>SCOPE: a
# zxfer-owned direct child (pid), a separate process group (pgid), or the
# descendant cleanup wrapper (wrapper).

# Purpose: Clear the cleanup-PID rows, poll interval cache, and abort state.
# Usage: zxfer_reset_cleanup_pid_tracking; drops rows without signalling.
zxfer_reset_cleanup_pid_tracking() {
	g_zxfer_cleanup_pid_records=""
	g_zxfer_cleanup_pid_record_pid=""
	g_zxfer_cleanup_pid_record_purpose=""
	g_zxfer_cleanup_pid_record_scope=""
	g_zxfer_cleanup_pid_abort_failure_message=""
	g_zxfer_cleanup_pid_abort_grace_seconds=2
	g_zxfer_poll_interval_seconds=""
}

# Purpose: Unpack one PID<TAB>PURPOSE[<TAB>SCOPE] row into
# g_zxfer_cleanup_pid_record_{pid,purpose,scope}.
# Usage: zxfer_unpack_cleanup_pid_row ROW; returns 1 on non-numeric or self PIDs.
zxfer_unpack_cleanup_pid_row() {
	g_zxfer_cleanup_pid_record_pid=${1%%"$ZXFER_TAB"*}
	g_zxfer_cleanup_pid_record_purpose=""
	g_zxfer_cleanup_pid_record_scope=pid
	zxfer_is_uint "$g_zxfer_cleanup_pid_record_pid" || return 1
	[ "$g_zxfer_cleanup_pid_record_pid" != "$$" ] || return 1
	case $1 in
	*"$ZXFER_TAB"*)
		l_cleanup_unpack_rest=${1#*"$ZXFER_TAB"}
		g_zxfer_cleanup_pid_record_purpose=${l_cleanup_unpack_rest%%"$ZXFER_TAB"*}
		case $l_cleanup_unpack_rest in
		*"$ZXFER_TAB"*)
			g_zxfer_cleanup_pid_record_scope=${l_cleanup_unpack_rest#*"$ZXFER_TAB"}
			: "${g_zxfer_cleanup_pid_record_scope:=pid}"
			;;
		esac
		;;
	esac
}

# Purpose: Find one tracked cleanup-helper row by PID.
# Usage: zxfer_find_cleanup_pid_record PID; publishes purpose and scope in
# g_zxfer_cleanup_pid_record_{purpose,scope}, or returns 1.
zxfer_find_cleanup_pid_record() {
	g_zxfer_cleanup_pid_record_pid=""
	g_zxfer_cleanup_pid_record_purpose=""
	g_zxfer_cleanup_pid_record_scope=""
	zxfer_is_uint "$1" || return 1
	l_cleanup_find_haystack=$ZXFER_LF${g_zxfer_cleanup_pid_records:-}$ZXFER_LF
	case $l_cleanup_find_haystack in
	*"$ZXFER_LF$1$ZXFER_TAB"*)
		l_cleanup_find_row=${l_cleanup_find_haystack#*"$ZXFER_LF$1$ZXFER_TAB"}
		zxfer_unpack_cleanup_pid_row "$1$ZXFER_TAB${l_cleanup_find_row%%"$ZXFER_LF"*}"
		return "$?"
		;;
	esac
	return 1
}

# Purpose: Add a cleanup-PID row for one live zxfer-owned child.
# Usage: zxfer_register_cleanup_pid PID [PURPOSE] [SCOPE]; ignores invalid,
# own, dead, or already tracked PIDs; returns 1 on multi-line/tab PURPOSE.
# SAFETY: callers register only a zxfer-owned `$!` direct child and remove the
# record after waiting and completing any failure teardown.
zxfer_register_cleanup_pid() {
	l_cleanup_register_pid=$1
	l_cleanup_register_purpose=${2:-cleanup helper}
	l_cleanup_register_scope=${3:-pid}
	zxfer_is_uint "$l_cleanup_register_pid" || return 0
	[ "$l_cleanup_register_pid" != "$$" ] || return 0
	zxfer_value_is_single_line "$l_cleanup_register_purpose" || return 1
	case "$ZXFER_LF${g_zxfer_cleanup_pid_records:-}$ZXFER_LF" in
	*"$ZXFER_LF$l_cleanup_register_pid$ZXFER_TAB"*) return 0 ;;
	esac
	# A group can outlive its leader; immediately after launch the leader
	# can also be alive before setsid creates the group. Keep either case.
	if [ "$l_cleanup_register_scope" != pgid ] ||
		! zxfer_signal_process_group 0 "$l_cleanup_register_pid"; then
		kill -s 0 "$l_cleanup_register_pid" 2>/dev/null || return 0
	fi
	g_zxfer_cleanup_pid_records=${g_zxfer_cleanup_pid_records:+$g_zxfer_cleanup_pid_records$ZXFER_LF}$l_cleanup_register_pid$ZXFER_TAB$l_cleanup_register_purpose$ZXFER_TAB$l_cleanup_register_scope
}

# Purpose: Drop one PID's cleanup row.
# Usage: zxfer_unregister_cleanup_pid PID; ignores non-numeric PIDs.
zxfer_unregister_cleanup_pid() {
	zxfer_is_uint "$1" || return 0
	case "$ZXFER_LF${g_zxfer_cleanup_pid_records:-}$ZXFER_LF" in
	*"$ZXFER_LF$1$ZXFER_TAB"*) ;;
	*) return 0 ;;
	esac
	l_cleanup_unregister_pid=$1
	l_cleanup_unregister_remaining=""
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited cleanup-PID rows; noglob active.
	set -- $g_zxfer_cleanup_pid_records
	zxfer_split_end
	for l_cleanup_unregister_row in "$@"; do
		[ "${l_cleanup_unregister_row%%"$ZXFER_TAB"*}" != "$l_cleanup_unregister_pid" ] || continue
		l_cleanup_unregister_remaining=${l_cleanup_unregister_remaining:+$l_cleanup_unregister_remaining$ZXFER_LF}$l_cleanup_unregister_row
	done
	g_zxfer_cleanup_pid_records=$l_cleanup_unregister_remaining
}

# Purpose: Signal one resolved cleanup helper and record an untracked survivor.
# Usage: zxfer_signal_cleanup_pid PID SIGNAL PURPOSE SCOPE TRACKED; TRACKED=1
# skips re-appending an already tracked row on failure.
zxfer_signal_cleanup_pid() {
	l_cleanup_sig_pid=$1
	l_cleanup_sig_purpose=${3:-cleanup helper}
	l_cleanup_sig_scope=${4:-pid}
	g_zxfer_cleanup_pid_abort_failure_message=""
	zxfer_value_is_single_line "$l_cleanup_sig_purpose" ||
		l_cleanup_sig_purpose="cleanup helper"
	if [ "$l_cleanup_sig_scope" != pgid ] &&
		! kill -s 0 "$l_cleanup_sig_pid" 2>/dev/null; then
		return 0
	fi
	l_cleanup_sig_status=0
	zxfer_signal_background_shell "$l_cleanup_sig_pid" \
		"$l_cleanup_sig_scope" "$2" || l_cleanup_sig_status=$?
	[ "$l_cleanup_sig_status" -ne 0 ] || return 0
	g_zxfer_cleanup_pid_abort_failure_message="Failed to signal cleanup helper [$l_cleanup_sig_purpose] (PID $l_cleanup_sig_pid)."
	[ "$5" -eq 1 ] ||
		g_zxfer_cleanup_pid_records=${g_zxfer_cleanup_pid_records:+$g_zxfer_cleanup_pid_records$ZXFER_LF}$l_cleanup_sig_pid$ZXFER_TAB$l_cleanup_sig_purpose$ZXFER_TAB$l_cleanup_sig_scope
	return "$l_cleanup_sig_status"
}

# Purpose: Signal one zxfer-owned direct child helper before its caller waits.
# Usage: zxfer_abort_direct_child_pid PID [SIGNAL] [PURPOSE] [SCOPE]; keeps a
# registered row's scope and records an unregistered survivor for trap retry.
zxfer_abort_direct_child_pid() {
	g_zxfer_cleanup_pid_abort_failure_message=""
	zxfer_is_uint "$1" || return 0
	[ "$1" != "$$" ] || return 1
	if zxfer_find_cleanup_pid_record "$1"; then
		zxfer_signal_cleanup_pid "$1" "${2:-TERM}" "${3:-cleanup helper}" \
			"$g_zxfer_cleanup_pid_record_scope" 1
		return "$?"
	fi
	zxfer_signal_cleanup_pid "$1" "${2:-TERM}" "${3:-cleanup helper}" "${4:-pid}" 0
}

# Purpose: Signal one registered cleanup helper before its owner waits.
# Usage: zxfer_abort_cleanup_pid PID [SIGNAL]; single registry lookup, returns
# 0 if untracked, keeps row until the owner waits and unregisters it.
zxfer_abort_cleanup_pid() {
	g_zxfer_cleanup_pid_abort_failure_message=""
	zxfer_find_cleanup_pid_record "$1" || return 0
	zxfer_signal_cleanup_pid "$1" "${2:-TERM}" \
		"${g_zxfer_cleanup_pid_record_purpose:-cleanup helper}" \
		"$g_zxfer_cleanup_pid_record_scope" 1
}

# Purpose: Give cleanup helpers one bounded grace window before KILL escalation.
# Usage: zxfer_cleanup_pid_abort_grace_wait [CHECK_FN]; uses
# $g_zxfer_cleanup_pid_abort_grace_seconds (default 2, 0 skips waiting).
zxfer_cleanup_pid_abort_grace_wait() {
	zxfer_wait_for_teardown_grace \
		"${g_zxfer_cleanup_pid_abort_grace_seconds:-2}" 2 "${1:-}"
}

# Purpose: Return 0 while any valid tracked cleanup helper is still alive.
# Usage: Passed as the poll check to zxfer_wait_for_teardown_grace during
# zxfer_kill_registered_cleanup_pids.
zxfer_has_live_cleanup_pid() {
	[ -n "${g_zxfer_cleanup_pid_records:-}" ] || return 1
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited cleanup-PID rows; noglob active.
	set -- $g_zxfer_cleanup_pid_records
	zxfer_split_end
	for l_live_cleanup_row in "$@"; do
		zxfer_unpack_cleanup_pid_row "$l_live_cleanup_row" || continue
		if [ "$g_zxfer_cleanup_pid_record_scope" = pgid ]; then
			zxfer_signal_process_group 0 "$g_zxfer_cleanup_pid_record_pid" && return 0
		fi
		kill -s 0 "$g_zxfer_cleanup_pid_record_pid" 2>/dev/null && return 0
	done
	return 1
}

# Purpose: Stop every helper that still has a cleanup-PID row.
# Usage: zxfer_kill_registered_cleanup_pids; called by zxfer_trap_exit. Sends
# TERM to every valid row, polls up to the bounded grace window, then sends
# KILL to survivors, reaps them, and drops their rows.
zxfer_kill_registered_cleanup_pids() {
	l_cleanup_kill_abort_status=0
	l_cleanup_kill_first_failure_message=""
	l_cleanup_kill_has_valid=0
	g_zxfer_cleanup_pid_abort_failure_message=""
	[ -n "${g_zxfer_cleanup_pid_records:-}" ] || return 0

	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited cleanup-PID rows; noglob active.
	set -- $g_zxfer_cleanup_pid_records
	zxfer_split_end

	for l_cleanup_kill_row in "$@"; do
		zxfer_unpack_cleanup_pid_row "$l_cleanup_kill_row" || continue
		l_cleanup_kill_has_valid=1
		zxfer_signal_cleanup_pid "$g_zxfer_cleanup_pid_record_pid" TERM \
			"${g_zxfer_cleanup_pid_record_purpose:-cleanup helper}" \
			"$g_zxfer_cleanup_pid_record_scope" 1 >/dev/null 2>&1 || :
	done
	[ "$l_cleanup_kill_has_valid" -ne 0 ] || return 0

	zxfer_wait_for_teardown_grace \
		"${g_zxfer_cleanup_pid_abort_grace_seconds:-2}" 2 \
		zxfer_has_live_cleanup_pid

	# Escalate every survivor once, reap, and keep only failed or invalid rows.
	l_cleanup_kill_surviving_rows=""
	for l_cleanup_kill_row in "$@"; do
		if ! zxfer_unpack_cleanup_pid_row "$l_cleanup_kill_row"; then
			l_cleanup_kill_surviving_rows=${l_cleanup_kill_surviving_rows:+$l_cleanup_kill_surviving_rows$ZXFER_LF}$l_cleanup_kill_row
			continue
		fi
		l_cleanup_kill_pid=$g_zxfer_cleanup_pid_record_pid
		l_cleanup_kill_status=0
		zxfer_signal_cleanup_pid "$l_cleanup_kill_pid" KILL \
			"${g_zxfer_cleanup_pid_record_purpose:-cleanup helper}" \
			"$g_zxfer_cleanup_pid_record_scope" 1 ||
			l_cleanup_kill_status=$?
		if [ "$l_cleanup_kill_status" -ne 0 ]; then
			[ -n "$l_cleanup_kill_first_failure_message" ] ||
				l_cleanup_kill_first_failure_message=$g_zxfer_cleanup_pid_abort_failure_message
			[ "$l_cleanup_kill_abort_status" -ne 0 ] ||
				l_cleanup_kill_abort_status=$l_cleanup_kill_status
			l_cleanup_kill_surviving_rows=${l_cleanup_kill_surviving_rows:+$l_cleanup_kill_surviving_rows$ZXFER_LF}$l_cleanup_kill_row
			continue
		fi
		wait "$l_cleanup_kill_pid" 2>/dev/null || :
	done

	g_zxfer_cleanup_pid_records=$l_cleanup_kill_surviving_rows
	g_zxfer_cleanup_pid_abort_failure_message=$l_cleanup_kill_first_failure_message
	return "$l_cleanup_kill_abort_status"
}
