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
# RUNTIME STATE / TEMP FILES / CLEANUP
################################################################################

# Module contract:
# owns globals: the g_zxfer_effective_tmpdir selection memo; the per-run
#   temp root, its validated
#   parent and its creation record (g_zxfer_owned_run_tmp_root_identity:
#   inode, owner and mode); the caller umask recorded with the root
#   (g_zxfer_run_umask); the cleanup-PID rows (g_zxfer_cleanup_pid_records);
#   the allocation, reuse and readback results (g_zxfer_temp_file_group_result,
#   g_zxfer_runtime_artifact_*_result).
#   Default selection publishes path-security's g_zxfer_temp_root_candidate_result.
# reads globals: TMPDIR, g_option_V_very_verbose, ZXFER_SOURCE_MODULES_ROOT
#   (once, when the module is sourced, for ZXFER_CLEANUP_CHILD_WRAPPER), and
#   ZXFER_TAB/ZXFER_LF from zxfer_quoting.sh.
# mutates caches: the cleanup-PID rows.
# returns via stdout: the default temp-directory candidates only; every temp
#   path is a result global.

ZXFER_MAX_YIELD_ITERATIONS=8
# The fallback child wrapper ships beside the modules. The launcher sets
# ZXFER_SOURCE_MODULES_ROOT before it sources them, so the path is fixed for
# the run and spawning never forks to find it; users check it is readable.
ZXFER_CLEANUP_CHILD_WRAPPER="${ZXFER_SOURCE_MODULES_ROOT:-.}/src/zxfer_cleanup_child_wrapper.sh"

################################################################################
# CLEANUP-PID ROWS
################################################################################

# Each row of g_zxfer_cleanup_pid_records is PID<TAB>PURPOSE<TAB>SCOPE: a
# zxfer-owned direct child (pid), a separate process group (pgid), or the
# descendant cleanup wrapper (wrapper).

# Purpose: Clear the cleanup-PID rows and the last abort result.
# Usage: zxfer_reset_cleanup_pid_tracking; drops rows without signalling.
zxfer_reset_cleanup_pid_tracking() {
	g_zxfer_cleanup_pid_records=""
	g_zxfer_cleanup_pid_record_purpose=""
	g_zxfer_cleanup_pid_record_scope=""
	g_zxfer_cleanup_pid_abort_failure_message=""
	g_zxfer_cleanup_pid_abort_grace_seconds=2
}

# Purpose: Find one tracked cleanup-helper row by PID.
# Usage: zxfer_find_cleanup_pid_record PID; publishes the row's purpose and
# signal scope in g_zxfer_cleanup_pid_record_purpose and
# g_zxfer_cleanup_pid_record_scope, or returns 1.
zxfer_find_cleanup_pid_record() {
	l_cleanup_find_pid=$1

	g_zxfer_cleanup_pid_record_purpose=""
	g_zxfer_cleanup_pid_record_scope=""

	while IFS="$ZXFER_TAB" read -r l_cleanup_find_record_pid l_cleanup_find_record_purpose l_cleanup_find_record_scope || [ -n "${l_cleanup_find_record_pid}${l_cleanup_find_record_purpose}" ]; do
		[ -n "$l_cleanup_find_record_pid" ] || continue
		[ "$l_cleanup_find_record_pid" = "$l_cleanup_find_pid" ] || continue
		g_zxfer_cleanup_pid_record_purpose=$l_cleanup_find_record_purpose
		g_zxfer_cleanup_pid_record_scope=${l_cleanup_find_record_scope:-pid}
		return 0
	done <<-EOF
		${g_zxfer_cleanup_pid_records:-}
	EOF

	return 1
}

# Purpose: Append one cleanup-PID row.
# Usage: zxfer_track_cleanup_pid_record PID PURPOSE [SCOPE]; callers have
# already validated PID and PURPOSE. SCOPE defaults to pid.
zxfer_track_cleanup_pid_record() {
	g_zxfer_cleanup_pid_records=${g_zxfer_cleanup_pid_records:+$g_zxfer_cleanup_pid_records$ZXFER_LF}$1$ZXFER_TAB$2$ZXFER_TAB${3:-pid}
}

# Purpose: Add a cleanup-PID row for one live zxfer-owned child.
# Usage: zxfer_register_cleanup_pid PID [PURPOSE] [SCOPE]; called right after
# a helper is spawned. SCOPE is pgid for a child spawned through
# zxfer_spawn_background_shell as its own process group, wrapper for fallback
# shells, otherwise pid. An invalid, own, dead or already tracked PID is
# ignored; a PURPOSE with a tab or line break returns 1.
# SAFETY: callers register only a zxfer-owned `$!` direct child and remove the
# record after waiting and completing any failure teardown. This preserves
# the supervision-lite tradeoff: it avoids process snapshots but does not claim
# that every POSIX shell delays internal reap until that wait call.
zxfer_register_cleanup_pid() {
	l_cleanup_register_pid=$1
	l_cleanup_register_purpose=${2:-cleanup helper}
	l_cleanup_register_scope=${3:-pid}

	zxfer_is_uint "$l_cleanup_register_pid" || return 0
	[ "$l_cleanup_register_pid" = "$$" ] && return 0

	zxfer_value_is_single_line "$l_cleanup_register_purpose" || return 1
	if zxfer_find_cleanup_pid_record "$l_cleanup_register_pid"; then
		return 0
	fi
	# A group can outlive its leader; immediately after launch the leader
	# can also be alive before setsid creates the group. Keep either case.
	if [ "$l_cleanup_register_scope" = pgid ] &&
		zxfer_signal_process_group 0 "$l_cleanup_register_pid"; then
		:
	else
		kill -s 0 "$l_cleanup_register_pid" 2>/dev/null || return 0
	fi
	zxfer_track_cleanup_pid_record \
		"$l_cleanup_register_pid" "$l_cleanup_register_purpose" \
		"$l_cleanup_register_scope"
}

# Purpose: Drop one PID's cleanup row.
# Usage: zxfer_unregister_cleanup_pid PID; called after the helper was waited
# for. A non-numeric PID is ignored.
zxfer_unregister_cleanup_pid() {
	l_cleanup_unregister_pid=$1
	l_cleanup_unregister_remaining=""

	zxfer_is_uint "$l_cleanup_unregister_pid" || return 0
	while IFS= read -r l_cleanup_unregister_row; do
		[ -n "$l_cleanup_unregister_row" ] || continue
		[ "${l_cleanup_unregister_row%%"$ZXFER_TAB"*}" != "$l_cleanup_unregister_pid" ] ||
			continue
		l_cleanup_unregister_remaining=${l_cleanup_unregister_remaining:+$l_cleanup_unregister_remaining$ZXFER_LF}$l_cleanup_unregister_row
	done <<EOF
${g_zxfer_cleanup_pid_records:-}
EOF
	g_zxfer_cleanup_pid_records=$l_cleanup_unregister_remaining
}

# Purpose: Signal one zxfer-owned direct child helper before its caller waits.
# Usage: zxfer_abort_direct_child_pid PID [SIGNAL] [PURPOSE] [SCOPE]; called
# by callers that spawned a helper but could not register it (or registered
# it elsewhere) and must stop it before failing, and by
# zxfer_abort_cleanup_pid for registered helpers. A registered helper keeps
# its row's scope. A pgid scope (from zxfer_spawn_background_shell) signals
# the helper's whole process group. A PURPOSE holding a tab or line break is
# replaced by "cleanup helper", so the signal is always tried. On failure it
# returns 1 with g_zxfer_cleanup_pid_abort_failure_message and tracks an
# unregistered child for the trap's retry.
zxfer_abort_direct_child_pid() {
	l_cleanup_direct_abort_pid=$1
	l_cleanup_direct_abort_signal=${2:-TERM}
	l_cleanup_direct_abort_purpose=${3:-cleanup helper}
	l_cleanup_direct_abort_scope=${4:-pid}
	l_cleanup_direct_abort_tracked=0

	g_zxfer_cleanup_pid_abort_failure_message=""
	zxfer_is_uint "$l_cleanup_direct_abort_pid" || return 0
	[ "$l_cleanup_direct_abort_pid" = "$$" ] && return 1

	zxfer_value_is_single_line "$l_cleanup_direct_abort_purpose" ||
		l_cleanup_direct_abort_purpose="cleanup helper"
	if zxfer_find_cleanup_pid_record "$l_cleanup_direct_abort_pid"; then
		l_cleanup_direct_abort_tracked=1
		l_cleanup_direct_abort_scope=$g_zxfer_cleanup_pid_record_scope
	fi
	if [ "$l_cleanup_direct_abort_scope" != pgid ] &&
		! kill -s 0 "$l_cleanup_direct_abort_pid" 2>/dev/null; then
		return 0
	fi
	if zxfer_signal_background_shell "$l_cleanup_direct_abort_pid" \
		"$l_cleanup_direct_abort_scope" "$l_cleanup_direct_abort_signal"; then
		return 0
	fi
	g_zxfer_cleanup_pid_abort_failure_message="Failed to signal cleanup helper [$l_cleanup_direct_abort_purpose] (PID $l_cleanup_direct_abort_pid)."
	# Retain the owned direct-child handle under runtime for ordered trap retry.
	if [ "$l_cleanup_direct_abort_tracked" -eq 0 ]; then
		zxfer_track_cleanup_pid_record \
			"$l_cleanup_direct_abort_pid" "$l_cleanup_direct_abort_purpose" \
			"$l_cleanup_direct_abort_scope"
	fi
	return 1
}

# Purpose: Signal one registered cleanup helper before its owner waits.
# Usage: zxfer_abort_cleanup_pid PID [SIGNAL]; an untracked PID returns 0, and
# the row stays until the owner waits and unregisters it. The signal goes
# through zxfer_abort_direct_child_pid with the row's purpose.
# SAFETY: direct-child records retain the baseline `$!`/registered/no-user-wait
# invariant and receive a liveness check immediately before signalling,
# without a normal-path process-table spawn.
zxfer_abort_cleanup_pid() {
	g_zxfer_cleanup_pid_abort_failure_message=""
	zxfer_find_cleanup_pid_record "$1" || return 0
	zxfer_abort_direct_child_pid "$1" "${2:-TERM}" \
		"$g_zxfer_cleanup_pid_record_purpose"
}

# Purpose: Give registered cleanup helpers one bounded opportunity to finish
# their TERM handling before shutdown escalates survivors with KILL.
# Usage: Called once per aggregate cleanup pass, never on normal execution
# paths. Suites set the internal grace value to 0 for deterministic speed.
zxfer_cleanup_pid_abort_grace_wait() {
	case "${g_zxfer_cleanup_pid_abort_grace_seconds:-2}" in
	0)
		:
		;;
	'' | *[!0123456789]*)
		sleep 2
		;;
	*)
		sleep "$g_zxfer_cleanup_pid_abort_grace_seconds"
		;;
	esac
	return 0
}

# Purpose: Stop every helper that still has a cleanup-PID row.
# Usage: zxfer_kill_registered_cleanup_pids; called by zxfer_trap_exit. It
# sends TERM to every row, waits once, then sends KILL to survivors, reaps
# them and drops their rows. Returns the first KILL failure and keeps that
# row and its message.
zxfer_kill_registered_cleanup_pids() {
	l_cleanup_kill_abort_status=0
	l_cleanup_kill_first_failure_message=""
	l_cleanup_kill_tracked_pids=""

	# Take each valid non-self PID field first: the loops below signal, wait
	# and unregister, so they must not read the rows through their own stdin.
	while IFS= read -r l_cleanup_kill_row; do
		[ -n "$l_cleanup_kill_row" ] || continue
		l_cleanup_kill_pid=${l_cleanup_kill_row%%"$ZXFER_TAB"*}
		zxfer_is_uint "$l_cleanup_kill_pid" || continue
		[ "$l_cleanup_kill_pid" != "$$" ] || continue
		l_cleanup_kill_tracked_pids="$l_cleanup_kill_tracked_pids $l_cleanup_kill_pid"
	done <<EOF
${g_zxfer_cleanup_pid_records:-}
EOF

	# TERM every owned helper (or its process group) first so they wind down
	# concurrently. A TERM delivery failure is provisional: KILL below may
	# still terminate the same owned direct child safely.
	for l_cleanup_kill_pid in $l_cleanup_kill_tracked_pids; do
		zxfer_abort_cleanup_pid "$l_cleanup_kill_pid" TERM >/dev/null 2>&1 || :
	done

	[ -z "$l_cleanup_kill_tracked_pids" ] ||
		zxfer_cleanup_pid_abort_grace_wait

	# Escalate every survivor once, then reap and unregister it. Only a helper
	# that remains live after KILL failure is retained and reported; this keeps
	# trap shutdown bounded without promoting a recoverable TERM failure.
	for l_cleanup_kill_pid in $l_cleanup_kill_tracked_pids; do
		zxfer_find_cleanup_pid_record "$l_cleanup_kill_pid" || continue
		if [ "$g_zxfer_cleanup_pid_record_scope" = pgid ] ||
			kill -s 0 "$l_cleanup_kill_pid" 2>/dev/null; then
			l_cleanup_kill_status=0
			zxfer_abort_cleanup_pid "$l_cleanup_kill_pid" KILL ||
				l_cleanup_kill_status=$?
			if [ "$l_cleanup_kill_status" -ne 0 ]; then
				[ -n "$l_cleanup_kill_first_failure_message" ] ||
					l_cleanup_kill_first_failure_message=$g_zxfer_cleanup_pid_abort_failure_message
				[ "$l_cleanup_kill_abort_status" -ne 0 ] ||
					l_cleanup_kill_abort_status=$l_cleanup_kill_status
				continue
			fi
		fi
		wait "$l_cleanup_kill_pid" 2>/dev/null || :
		zxfer_unregister_cleanup_pid "$l_cleanup_kill_pid"
	done

	g_zxfer_cleanup_pid_abort_failure_message=$l_cleanup_kill_first_failure_message
	return "$l_cleanup_kill_abort_status"
}

################################################################################
# TEMP DIRECTORY SELECTION
################################################################################

# Purpose: List the default temp directory candidates, most preferred first.
# Usage: zxfer_list_default_tmpdir_candidates; one path per line. Tests
# override it by name to steer candidate selection.
zxfer_list_default_tmpdir_candidates() {
	printf '%s\n' "/dev/shm" "/run/shm" "/tmp"
}

# Purpose: Find the first safe default temp directory, ignoring TMPDIR.
# Usage: zxfer_find_default_tmpdir; publishes its physical path in
# g_zxfer_temp_root_candidate_result, or returns 1 with an empty result
# when no candidate is safe.
zxfer_find_default_tmpdir() {
	g_zxfer_temp_root_candidate_result=""
	l_default_candidates=$(zxfer_list_default_tmpdir_candidates)
	while IFS= read -r l_default_candidate; do
		# A missing candidate (/dev/shm on macOS) costs no fork.
		[ -d "$l_default_candidate" ] || continue
		if zxfer_validate_temp_root_candidate "$l_default_candidate"; then
			return 0
		fi
	done <<EOF
$l_default_candidates
EOF
	g_zxfer_temp_root_candidate_result=""
	return 1
}

# Purpose: Resolve the effective temp directory: a safe TMPDIR when one is
# set, else the first safe default candidate.
# Usage: zxfer_try_get_effective_tmpdir [1]; publishes g_zxfer_effective_tmpdir
# or returns 1. The choice is memoized per requested TMPDIR; pass 1 to
# revalidate a memoized choice before allocating a new root.
zxfer_try_get_effective_tmpdir() {
	if [ -n "${TMPDIR:-}" ]; then
		l_requested_tmpdir=$TMPDIR
		l_request_key=$l_requested_tmpdir
	else
		l_requested_tmpdir=""
		l_request_key="__ZXFER_DEFAULT_TMPDIR__"
	fi

	if [ -n "${g_zxfer_effective_tmpdir:-}" ] &&
		[ "${g_zxfer_effective_tmpdir_requested:-}" = "$l_request_key" ]; then
		if [ "${1:-0}" = 1 ]; then
			zxfer_validate_temp_root_candidate "$g_zxfer_effective_tmpdir" ||
				return 1
			[ "$g_zxfer_temp_root_candidate_result" = "$g_zxfer_effective_tmpdir" ] ||
				return 1
		fi
		return 0
	fi

	l_effective_tmpdir=""
	if [ -n "$l_requested_tmpdir" ] &&
		zxfer_validate_temp_root_candidate "$l_requested_tmpdir"; then
		l_effective_tmpdir=$g_zxfer_temp_root_candidate_result
	fi
	if [ -z "$l_effective_tmpdir" ]; then
		if ! zxfer_find_default_tmpdir; then
			g_zxfer_effective_tmpdir_requested=$l_request_key
			g_zxfer_effective_tmpdir=""
			return 1
		fi
		l_effective_tmpdir=$g_zxfer_temp_root_candidate_result
		if [ -n "$l_requested_tmpdir" ]; then
			# The fallback decision can run before option parsing (the eager
			# run temp root in zxfer_init_session_environment), so hold the
			# advisory and let zxfer_emit_pending_tmpdir_fallback_note replay
			# it once -V state is known; when -V is already live it emits
			# immediately.
			g_zxfer_tmpdir_fallback_note="Ignoring unsafe TMPDIR $l_requested_tmpdir; using $l_effective_tmpdir instead."
			zxfer_emit_pending_tmpdir_fallback_note
		fi
	fi

	g_zxfer_effective_tmpdir_requested=$l_request_key
	g_zxfer_effective_tmpdir=$l_effective_tmpdir
}

# Purpose: Emit the held unsafe-TMPDIR fallback advisory under -V once option
# parsing has made the verbosity state known.
# Usage: Called by zxfer_try_get_effective_tmpdir at decision time and once
# after zxfer_read_command_line_switches; a no-op when no fallback happened or
# -V is off.
zxfer_emit_pending_tmpdir_fallback_note() {
	[ -n "${g_zxfer_tmpdir_fallback_note:-}" ] || return 0
	if [ "${g_option_V_very_verbose:-0}" -eq 1 ]; then
		zxfer_echoV "$g_zxfer_tmpdir_fallback_note"
		g_zxfer_tmpdir_fallback_note=""
	fi
	return 0
}

################################################################################
# PER-RUN TEMP ROOT
################################################################################

# Purpose: Discard inherited cleanup handles without acting on any referenced
# process or path.
# Usage: Called by zxfer_reset_session_state before the traps are installed,
# so exported shell variables can never grant cleanup ownership.
zxfer_discard_runtime_cleanup_state() {
	zxfer_reset_cleanup_pid_tracking
	g_zxfer_run_tmp_root=""
	g_zxfer_owned_run_tmp_root=""
	g_zxfer_owned_run_tmp_root_parent=""
	g_zxfer_owned_run_tmp_root_identity=""
	g_zxfer_run_umask=""
	g_zxfer_run_tmp_counter=0
	g_zxfer_runtime_artifact_path_result=""
	g_zxfer_runtime_artifact_read_result=""
	g_zxfer_effective_tmpdir=""
	g_zxfer_effective_tmpdir_requested=""
	g_zxfer_tmpdir_fallback_note=""
	g_zxfer_temp_file_group_result=""
}

# Purpose: Check that PATH is the run root this process created, by the
# recorded pathname, parent and reserved zxfer.<pid>.* name.
# Usage: zxfer_run_tmp_root_has_safe_owned_shape PATH; lexical checks only.
# Run where the root's pathname enters (creation) and before whole-root
# removal; nothing in between can change it, because the session reset drops
# inherited handles before the root exists.
zxfer_run_tmp_root_has_safe_owned_shape() {
	l_owned_root_shape_path=$1
	l_owned_root_shape_parent=${g_zxfer_owned_run_tmp_root_parent:-}

	[ -n "$l_owned_root_shape_path" ] || return 1
	[ "$l_owned_root_shape_path" = "${g_zxfer_owned_run_tmp_root:-}" ] || return 1
	case "$l_owned_root_shape_parent" in
	/*) l_owned_root_shape_prefix=${l_owned_root_shape_parent%/}/ ;;
	*) return 1 ;;
	esac
	case "$l_owned_root_shape_path" in
	"$l_owned_root_shape_prefix"*)
		l_owned_root_shape_name=${l_owned_root_shape_path#"$l_owned_root_shape_prefix"}
		;;
	*) return 1 ;;
	esac
	case "$l_owned_root_shape_name" in
	"zxfer.$$."?*) ;;
	*) return 1 ;;
	esac
	case "$l_owned_root_shape_name" in
	*/* | *"$ZXFER_LF"*) return 1 ;;
	esac
	return 0
}

# Purpose: Check, without forking, that the run root is still a real
# directory.
# Usage: zxfer_run_tmp_root_is_usable_dir; called on every contained
# allocation and cleanup. Its pathname was checked when the root was created;
# only the directory behind it can change.
zxfer_run_tmp_root_is_usable_dir() {
	[ -n "${g_zxfer_run_tmp_root:-}" ] && [ -d "$g_zxfer_run_tmp_root" ] &&
		[ ! -L "$g_zxfer_run_tmp_root" ]
}

# Purpose: Check that the run root is still the exact private directory this
# process created.
# Usage: zxfer_run_tmp_root_is_current_private_dir PATH; called right before
# whole-root removal, after the shape check. One fresh security record (a
# real directory's inode, owner and mode) must equal the private record taken
# when mktemp created the root.
zxfer_run_tmp_root_is_current_private_dir() {
	zxfer_get_private_directory_security_record "$1" || return 1
	[ "$g_zxfer_private_directory_record_result" = "${g_zxfer_owned_run_tmp_root_identity:-}" ]
}

# Purpose: Create the one per-run private temp root on first need and reuse it
# for every later runtime artifact allocation.
# Usage: zxfer_ensure_run_tmp_root; called from
# zxfer_init_session_environment and by the runtime artifact allocators.
# Creating the root also records the caller's umask in g_zxfer_run_umask and
# the root's security record in g_zxfer_owned_run_tmp_root_identity.
# SAFETY: the root is created mode 0700 (umask 077 + mktemp -d) under the
# validated effective temp directory, so the predictable <prefix>.<counter>
# child names inside it are safe: no other user can traverse, pre-create, or
# replace entries under a private root this process just created.
zxfer_ensure_run_tmp_root() {
	# An inherited handle never reaches this point: the session reset
	# (zxfer_discard_runtime_cleanup_state) drops it before startup.
	if [ -n "${g_zxfer_run_tmp_root:-}" ]; then
		zxfer_run_tmp_root_is_usable_dir
		return
	fi

	# Plain call (no command substitution) so the once-per-run validation
	# memoizes in this shell and a held unsafe-TMPDIR fallback advisory
	# survives until option parsing can emit it.
	zxfer_try_get_effective_tmpdir 1 || return
	l_ensure_run_tmp_root_effective_tmpdir=$g_zxfer_effective_tmpdir

	l_ensure_run_tmp_root_template="${l_ensure_run_tmp_root_effective_tmpdir%/}/zxfer.$$.XXXXXX"
	# One substitution prints the caller's umask on its first line, then
	# creates the root under umask 077 without changing this shell's umask.
	# Recording the umask here spares the file allocator a $(umask) fork.
	l_ensure_run_tmp_root=$(umask && umask 077 && mktemp -d "$l_ensure_run_tmp_root_template" 2>/dev/null) ||
		return
	l_ensure_run_tmp_root_umask=${l_ensure_run_tmp_root%%"$ZXFER_LF"*}
	l_ensure_run_tmp_root=${l_ensure_run_tmp_root#"$l_ensure_run_tmp_root_umask"}
	l_ensure_run_tmp_root=${l_ensure_run_tmp_root#"$ZXFER_LF"}
	# mktemp's answer is the one input that sets the root's pathname, so its
	# shape is checked here, once; a path outside the template is not ours
	# to remove.
	g_zxfer_owned_run_tmp_root=$l_ensure_run_tmp_root
	g_zxfer_owned_run_tmp_root_parent=$l_ensure_run_tmp_root_effective_tmpdir
	if ! zxfer_run_tmp_root_has_safe_owned_shape "$l_ensure_run_tmp_root"; then
		g_zxfer_owned_run_tmp_root=""
		g_zxfer_owned_run_tmp_root_parent=""
		return 1
	fi
	# Record inode, owner and mode now; whole-root removal compares one fresh
	# record against this one instead of asking id again.
	l_ensure_run_tmp_root_record=""
	if zxfer_get_private_directory_security_record "$l_ensure_run_tmp_root"; then
		l_ensure_run_tmp_root_record=$g_zxfer_private_directory_record_result
	fi
	# The mode keeps special bits: a root under a setgid TMPDIR is 2700.
	case $l_ensure_run_tmp_root_record in
	*"$ZXFER_TAB"700 | *"$ZXFER_TAB"[1234567]700) ;;
	*)
		g_zxfer_owned_run_tmp_root=""
		g_zxfer_owned_run_tmp_root_parent=""
		rmdir "$l_ensure_run_tmp_root" 2>/dev/null || :
		return 1
		;;
	esac

	g_zxfer_run_tmp_root=$l_ensure_run_tmp_root
	g_zxfer_owned_run_tmp_root_identity=$l_ensure_run_tmp_root_record
	g_zxfer_run_umask=$l_ensure_run_tmp_root_umask
	g_zxfer_run_tmp_counter=0
	return 0
}

# Purpose: Remove the per-run temp root and every runtime artifact below it.
# Usage: zxfer_remove_run_tmp_root; called by zxfer_trap_exit. Returns 1 and
# keeps the handles when the root is no longer the private directory this
# process created, or when rm fails.
zxfer_remove_run_tmp_root() {
	l_remove_run_tmp_root=${g_zxfer_run_tmp_root:-}

	if [ -z "$l_remove_run_tmp_root" ]; then
		# Owner fields without a root handle are inconsistent state.
		[ -z "${g_zxfer_owned_run_tmp_root:-}${g_zxfer_owned_run_tmp_root_parent:-}${g_zxfer_owned_run_tmp_root_identity:-}" ]
		return
	fi
	zxfer_run_tmp_root_has_safe_owned_shape "$l_remove_run_tmp_root" || return 1
	if [ -e "$l_remove_run_tmp_root" ] || [ -L "$l_remove_run_tmp_root" ]; then
		zxfer_run_tmp_root_is_current_private_dir "$l_remove_run_tmp_root" || return 1
		rm -rf "$l_remove_run_tmp_root" 2>/dev/null ||
			{ [ ! -e "$l_remove_run_tmp_root" ] && [ ! -L "$l_remove_run_tmp_root" ]; } ||
			return 1
		g_zxfer_profile_runtime_artifact_paths_cleaned=$((g_zxfer_profile_runtime_artifact_paths_cleaned + 1))
	fi
	g_zxfer_run_tmp_root=""
	g_zxfer_owned_run_tmp_root=""
	g_zxfer_owned_run_tmp_root_parent=""
	g_zxfer_owned_run_tmp_root_identity=""
	return 0
}

################################################################################
# ARTIFACT CLEANUP
################################################################################

# Purpose: Check whether a path is one direct child of the private run root.
# Usage: Runtime allocations are deliberately flat; contained workspaces own
# their descendants and are removed as one direct-child directory.
zxfer_runtime_artifact_path_is_run_root_child() {
	l_run_root_child_path=$1
	l_run_root_child_root=${g_zxfer_run_tmp_root:-}

	zxfer_run_tmp_root_is_usable_dir || return 1
	case "$l_run_root_child_path" in
	"$l_run_root_child_root"/*)
		l_run_root_child_name=${l_run_root_child_path#"$l_run_root_child_root"/}
		case "$l_run_root_child_name" in
		'' | '.' | '..' | */*) return 1 ;;
		esac
		return 0
		;;
	esac
	return 1
}

# Purpose: Remove one direct child of the run root.
# Usage: zxfer_cleanup_runtime_artifact_path PATH; returns 1 for any other
# path or when rm fails.
zxfer_cleanup_runtime_artifact_path() {
	l_cleanup_path=$1

	[ -n "$l_cleanup_path" ] || return 0
	zxfer_runtime_artifact_path_is_run_root_child "$l_cleanup_path" || return 1
	if [ -d "$l_cleanup_path" ] && [ ! -L "$l_cleanup_path" ]; then
		rm -rf "$l_cleanup_path" 2>/dev/null || return 1
	elif [ -e "$l_cleanup_path" ] || [ -L "$l_cleanup_path" ]; then
		rm -f "$l_cleanup_path" 2>/dev/null || return 1
	fi
	g_zxfer_profile_runtime_artifact_paths_cleaned=$((g_zxfer_profile_runtime_artifact_paths_cleaned + 1))
	return 0
}

# Purpose: Remove a newline-separated list of runtime artifacts.
# Usage: zxfer_cleanup_runtime_artifact_path_list LIST [RETAIN...]; run-root
# files and FIFOs share one non-recursive rm, and every other path goes through
# zxfer_cleanup_runtime_artifact_path. Each non-empty RETAIN is a published
# artifact whose lifetime continues after this operation. Returns 1 when any
# other path stays or a retained path is outside the run root.
zxfer_cleanup_runtime_artifact_path_list() {
	l_cleanup_list_paths=${1:-}
	[ "$#" -eq 0 ] || shift
	l_cleanup_list_retained=""
	for l_cleanup_list_retain_arg in "$@"; do
		[ -n "$l_cleanup_list_retain_arg" ] || continue
		l_cleanup_list_retained=${l_cleanup_list_retained:+$l_cleanup_list_retained$ZXFER_LF}$l_cleanup_list_retain_arg
	done
	l_cleanup_list_status=0
	set --

	while IFS= read -r l_cleanup_list_path || [ -n "$l_cleanup_list_path" ]; do
		[ -n "$l_cleanup_list_path" ] || continue
		case $ZXFER_LF$l_cleanup_list_retained$ZXFER_LF in
		*"$ZXFER_LF$l_cleanup_list_path$ZXFER_LF"*)
			zxfer_runtime_artifact_path_is_run_root_child "$l_cleanup_list_path" || l_cleanup_list_status=1
			continue
			;;
		esac
		if zxfer_runtime_artifact_path_is_run_root_child "$l_cleanup_list_path" &&
			{ [ -f "$l_cleanup_list_path" ] || [ -p "$l_cleanup_list_path" ]; }; then
			set -- "$@" "$l_cleanup_list_path"
		elif ! zxfer_cleanup_runtime_artifact_path "$l_cleanup_list_path"; then
			l_cleanup_list_status=1
		fi
	done <<-EOF
		$l_cleanup_list_paths
	EOF
	if [ "$#" -gt 0 ]; then
		zxfer_run_tmp_root_is_usable_dir || return 1
		rm -f "$@" 2>/dev/null || l_cleanup_list_status=1
		for l_cleanup_list_path; do
			if [ -e "$l_cleanup_list_path" ] ||
				[ -L "$l_cleanup_list_path" ]; then
				l_cleanup_list_status=1
			else
				g_zxfer_profile_runtime_artifact_paths_cleaned=$((g_zxfer_profile_runtime_artifact_paths_cleaned + 1))
			fi
		done
	fi

	return "$l_cleanup_list_status"
}

################################################################################
# ARTIFACT ALLOCATION AND READBACK
################################################################################

# Purpose: Check that a runtime artifact prefix or sibling suffix is a safe
# ASCII path component.
# Usage: zxfer_is_safe_artifact_token TOKEN; returns 1 on empty, "." or "..",
# or any character outside [0-9A-Za-z._-].
zxfer_is_safe_artifact_token() {
	case $1 in
	'' | '.' | '..' | *[!0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ._-]*)
		return 1
		;;
	esac
}

# Purpose: Create a private 0700 scratch directory under the per-run temp
# root.
# Usage: zxfer_create_private_temp_dir [PREFIX]; publishes
# g_zxfer_runtime_artifact_path_result. The run-root removal covers it.
zxfer_create_private_temp_dir() {
	l_private_dir_prefix=${1:-zxfer-temp-dir}

	g_zxfer_runtime_artifact_path_result=""
	zxfer_is_safe_artifact_token "$l_private_dir_prefix" || return 1
	zxfer_ensure_run_tmp_root || return "$?"

	# A taken name means an earlier allocation ran in a subshell and its
	# counter bump never reached this shell; skip ahead to a free name.
	while :; do
		g_zxfer_run_tmp_counter=$((g_zxfer_run_tmp_counter + 1))
		l_private_dir_path="$g_zxfer_run_tmp_root/$l_private_dir_prefix.$g_zxfer_run_tmp_counter"
		if mkdir -m 700 "$l_private_dir_path" 2>/dev/null; then
			break
		fi
		if [ -e "$l_private_dir_path" ] || [ -L "$l_private_dir_path" ]; then
			continue
		fi
		return 1
	done
	g_zxfer_profile_runtime_artifact_dirs_created=$((g_zxfer_profile_runtime_artifact_dirs_created + 1))
	g_zxfer_runtime_artifact_path_result=$l_private_dir_path
}

# Purpose: Create an empty 0600 scratch file under the per-run temp root.
# Usage: zxfer_create_runtime_artifact_file [PREFIX [NAME]]; publishes
# g_zxfer_runtime_artifact_path_result. The run-root removal covers it. It
# restores g_zxfer_run_umask afterwards, so callers must not hold a temporary
# umask across the call. With NAME, PREFIX is a workspace stem basename and
# the fixed sibling PREFIX.NAME is created once; a collision fails closed.
zxfer_create_runtime_artifact_file() {
	l_create_file_prefix=${1:-zxfer-temp}
	l_create_file_name=${2:-}

	g_zxfer_runtime_artifact_path_result=""
	zxfer_is_safe_artifact_token "$l_create_file_prefix" || return 1
	if [ -n "$l_create_file_name" ]; then
		zxfer_is_safe_artifact_token "$l_create_file_name" || return 1
	fi
	zxfer_ensure_run_tmp_root || return "$?"
	# A root that zxfer_ensure_run_tmp_root did not create here has no recorded
	# umask. Read it once; never pass umask an empty value (ksh reads 0777).
	case ${g_zxfer_run_umask:-} in
	'' | *[!01234567]*) g_zxfer_run_umask=$(umask) ;;
	esac

	# Exclusive 0600 creation in this shell: umask 077 plus noclobber, both
	# restored below. printf, not the special builtin :, because a failed
	# redirection on : exits dash and ksh. A taken name means an earlier
	# allocation ran in a subshell and its counter bump never reached this
	# shell, so step ahead to the next free name instead of failing.
	case $- in
	*C*) l_create_file_noclobber_was_set=1 ;;
	*) l_create_file_noclobber_was_set=0 ;;
	esac
	umask 077
	set -C
	l_create_file_status=1
	while :; do
		if [ -n "$l_create_file_name" ]; then
			l_create_file_path="$g_zxfer_run_tmp_root/$l_create_file_prefix.$l_create_file_name"
		else
			g_zxfer_run_tmp_counter=$((g_zxfer_run_tmp_counter + 1))
			l_create_file_path="$g_zxfer_run_tmp_root/$l_create_file_prefix.$g_zxfer_run_tmp_counter"
		fi
		if { printf '' >"$l_create_file_path"; } 2>/dev/null; then
			l_create_file_status=0
			break
		fi
		[ -z "$l_create_file_name" ] || break
		[ -e "$l_create_file_path" ] || [ -L "$l_create_file_path" ] || break
	done
	[ "$l_create_file_noclobber_was_set" -eq 1 ] || set +C
	umask "$g_zxfer_run_umask"
	[ "$l_create_file_status" -eq 0 ] || return 1
	g_zxfer_profile_runtime_artifact_files_created=$((g_zxfer_profile_runtime_artifact_files_created + 1))
	g_zxfer_runtime_artifact_path_result=$l_create_file_path
}

# Purpose: Allocate a named file family without a directory or extra process.
# Usage: zxfer_create_runtime_artifact_workspace PREFIX [NAME...]; publishes the
# primary file/stem in g_zxfer_runtime_artifact_path_result and every path in
# g_zxfer_temp_file_group_result. Siblings are STEM.NAME; every file uses the
# existing exclusive 0600 allocator. Retain both results before another call.
# Returns: Nonzero with empty results after releasing a partial family.
zxfer_create_runtime_artifact_workspace() {
	g_zxfer_temp_file_group_result=""
	g_zxfer_runtime_artifact_path_result=""
	[ "$#" -ge 1 ] || return 1
	l_workspace_prefix=$1
	shift
	for l_workspace_name; do
		zxfer_is_safe_artifact_token "$l_workspace_name" || return 1
	done
	# A subshell may release its primary but retain a cache sibling. Check
	# requested names before creating any sibling; this also works under set -f.
	while :; do
		zxfer_get_temp_file "$l_workspace_prefix" || return "$?"
		l_workspace_stem=$g_zxfer_runtime_artifact_path_result
		l_workspace_taken=""
		for l_workspace_name; do
			[ ! -e "$l_workspace_stem.$l_workspace_name" ] &&
				[ ! -L "$l_workspace_stem.$l_workspace_name" ] || l_workspace_taken=1
		done
		[ -n "$l_workspace_taken" ] || break
		l_workspace_status=0
		zxfer_cleanup_runtime_artifact_path "$l_workspace_stem" || l_workspace_status=$?
		g_zxfer_runtime_artifact_path_result=""
		[ "$l_workspace_status" -eq 0 ] || return "$l_workspace_status"
	done
	l_workspace_paths=$l_workspace_stem
	for l_workspace_name; do
		zxfer_get_temp_file "${l_workspace_stem##*/}" "$l_workspace_name" || {
			l_workspace_status=$?
			zxfer_cleanup_runtime_artifact_path_list "$l_workspace_paths" >/dev/null 2>&1 || :
			g_zxfer_temp_file_group_result=""
			g_zxfer_runtime_artifact_path_result=""
			return "$l_workspace_status"
		}
		l_workspace_paths=$l_workspace_paths$ZXFER_LF$g_zxfer_runtime_artifact_path_result
	done
	g_zxfer_temp_file_group_result=$l_workspace_paths
	g_zxfer_runtime_artifact_path_result=$l_workspace_stem
}

# Purpose: Reuse a run-root scratch file or allocate a fresh one.
# Usage: zxfer_ensure_runtime_artifact_file CURRENT_PATH NAME_PREFIX; publishes
# g_zxfer_runtime_artifact_path_result. Reuse only an existing, non-symlink
# direct child file of this run's root, so callers never write through an
# inherited, escaped, deleted, or symlinked path.
# Returns: Zero with the reusable path, otherwise the allocation status.
zxfer_ensure_runtime_artifact_file() {
	g_zxfer_runtime_artifact_path_result=""
	if zxfer_runtime_artifact_path_is_run_root_child "${1:-}" &&
		[ -f "$1" ] && [ ! -L "$1" ]; then
		g_zxfer_runtime_artifact_path_result=$1
		return 0
	fi
	zxfer_create_runtime_artifact_file "$2"
}

# Purpose: Normalize redirection-open exit statuses across POSIX /bin/sh shells.
# Usage: zxfer_normalize_redirection_write_status STATUS; returns 1 for 1 or 2,
# otherwise returns STATUS unchanged.
zxfer_normalize_redirection_write_status() {
	case "$1" in
	1 | 2)
		# dash reports redirection-open failures as status 2 while other
		# supported /bin/sh implementations collapse the same failure to 1.
		return 1
		;;
	esac

	return "$1"
}

# Purpose: Replace a runtime artifact file's contents with a payload.
# Usage: zxfer_write_runtime_artifact_file PATH PAYLOAD; silent, returning 1
# when PATH cannot be opened and any other writer status unchanged.
zxfer_write_runtime_artifact_file() {
	[ -n "$1" ] || return 1
	l_runtime_write_status=0
	# printf is a regular builtin, so a failed redirection returns a status
	# instead of exiting the shell; the brace group silences its message.
	# >| overwrites even when a signal trap inherits the allocator's set -C.
	{ printf '%s' "$2" >|"$1"; } 2>/dev/null || l_runtime_write_status=$?
	zxfer_normalize_redirection_write_status "$l_runtime_write_status"
}

# Purpose: Replace a runtime artifact file with one line per argument.
# Usage: zxfer_write_runtime_artifact_lines PATH [LINE...]; silent, returning 1
# when PATH cannot be opened and any other writer status unchanged.
zxfer_write_runtime_artifact_lines() {
	l_runtime_lines_path=${1:-}
	[ -n "$l_runtime_lines_path" ] || return 1
	shift
	if [ "$#" -eq 0 ]; then
		# Delegate empty truncation to zxfer_write_runtime_artifact_file, which uses
		# regular builtin printf rather than special builtin ':' (whose failed
		# redirections abort non-interactive POSIX /bin/sh shells).
		zxfer_write_runtime_artifact_file "$l_runtime_lines_path" ""
		return "$?"
	fi
	l_runtime_lines_status=0
	{ printf '%s\n' "$@" >|"$l_runtime_lines_path"; } 2>/dev/null ||
		l_runtime_lines_status=$?
	zxfer_normalize_redirection_write_status "$l_runtime_lines_status"
}

# Purpose: Read a runtime artifact file into the current shell, trailing
# newlines included.
# Usage: zxfer_read_runtime_artifact_file PATH; publishes
# g_zxfer_runtime_artifact_read_result, or returns 1 for an unreadable PATH
# and the cat status when the read fails.
zxfer_read_runtime_artifact_file() {
	l_runtime_read_artifact_path=$1
	l_runtime_read_artifact_contents=""

	g_zxfer_runtime_artifact_read_result=""
	[ -r "$l_runtime_read_artifact_path" ] || return 1

	l_runtime_artifact_read_status=0
	l_runtime_read_artifact_contents=$(
		cat "$l_runtime_read_artifact_path"
		l_runtime_artifact_read_status=$?
		# Keep one non-newline sentinel inside the substitution so trailing
		# blank lines from the artifact survive command substitution intact.
		printf x
		exit "$l_runtime_artifact_read_status"
	) || l_runtime_artifact_read_status=$?
	if [ "$l_runtime_artifact_read_status" -ne 0 ]; then
		return "$l_runtime_artifact_read_status"
	fi
	l_runtime_read_artifact_contents=${l_runtime_read_artifact_contents%?}

	g_zxfer_runtime_artifact_read_result=$l_runtime_read_artifact_contents
}

# Purpose: Read a runtime artifact file without its final newline.
# Usage: zxfer_read_runtime_artifact_file_trimmed PATH; same result and status
# as zxfer_read_runtime_artifact_file.
zxfer_read_runtime_artifact_file_trimmed() {
	zxfer_read_runtime_artifact_file "$1" || return "$?"
	g_zxfer_runtime_artifact_read_result=${g_zxfer_runtime_artifact_read_result%"$ZXFER_LF"}
}

# Purpose: Allocate one scratch file under the run root, or stop the run.
# Usage: zxfer_get_temp_file [PREFIX [NAME]]; same allocation contract as
# zxfer_create_runtime_artifact_file, but reports allocation failure centrally.
zxfer_get_temp_file() {
	zxfer_create_runtime_artifact_file "${1:-zxfer-temp}" "${2:-}" ||
		zxfer_throw_error "Error creating temporary file." "$?"
	zxfer_echoV "New temporary file: $g_zxfer_runtime_artifact_path_result"
	return 0
}
