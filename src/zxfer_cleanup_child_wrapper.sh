#!/bin/sh
# BSD HEADER START
# This file is part of zxfer project.

# Copyright (c) 2024-2027 Aldo Gonzalez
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
# shellcheck shell=sh

# Cleanup child wrapper: runs one rendered command as a background child and,
# on TERM, INT or HUP, tears down that child's descendants, each identified by
# pid plus process start token. Sourced with
# ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY=1 it only defines functions, and
# zxfer_exec.sh reuses the descendant teardown.

# Purpose: Print PID's start time as "SELECTOR:TIME" (whitespace squeezed), the
# token that tells a process from a later one reusing its pid. This is zxfer's
# only per-PID start-token parser.
# Usage: zxfer_cleanup_child_wrapper_get_process_start_token PID
# [lstart|stime] (default lstart); returns 1 for a bad argument or when ps has
# no record. Runs in a subshell so caller IFS and noglob state are untouched.
zxfer_cleanup_child_wrapper_get_process_start_token() (
	l_cleanup_wrapper_token_pid=$1
	l_cleanup_wrapper_token_selector=${2:-lstart}
	case $l_cleanup_wrapper_token_pid in
	'' | *[!0123456789]*) exit 1 ;;
	esac
	case $l_cleanup_wrapper_token_selector in
	lstart | stime) ;;
	*) exit 1 ;;
	esac

	# Always use the portable headered form (FreeBSD rejects `lstart=`) and
	# read the record line immediately after the header.
	l_cleanup_wrapper_token_output=$(LC_ALL=C ps \
		-o "$l_cleanup_wrapper_token_selector" -p \
		"$l_cleanup_wrapper_token_pid" 2>/dev/null) || exit 1
	l_cleanup_wrapper_token_nl='
'
	case $l_cleanup_wrapper_token_output in
	*"$l_cleanup_wrapper_token_nl"*)
		l_cleanup_wrapper_token_output=${l_cleanup_wrapper_token_output#*"$l_cleanup_wrapper_token_nl"}
		l_cleanup_wrapper_token_output=${l_cleanup_wrapper_token_output%%"$l_cleanup_wrapper_token_nl"*}
		;;
	*) exit 1 ;;
	esac
	set -f
	unset IFS
	# shellcheck disable=SC2086 # Intentional whitespace squeezing with noglob and default IFS.
	set -- $l_cleanup_wrapper_token_output
	[ "$#" -gt 0 ] || exit 1
	printf '%s:%s\n' "$l_cleanup_wrapper_token_selector" "$*"
)

# Purpose: Print "PID<TAB>TOKEN" for every descendant of ROOTS from one
# process-table snapshot, highest pid first.
# Usage: zxfer_cleanup_child_wrapper_list_descendants [ROOTS] (default $$; the
# first root must be listed). Tokens are revalidated just before each signal,
# so a recycled pid is never treated as part of the tree.
# Returns: If both ps probes fail, propagate the fallback status and discard
# its output, which can include the wrapper but omit some of its children.
zxfer_cleanup_child_wrapper_list_descendants() {
	l_cleanup_wrapper_snapshot_roots=${1:-$$}
	# -A is required: without it ps only lists same-terminal processes, so a
	# wrapper running without a controlling terminal (cron, CI, supervised
	# background jobs) would miss its own descendants and leak them on TERM.
	# Use the portable headered -o forms (AWK skips non-numeric header rows).
	for l_cleanup_wrapper_snapshot_selector in lstart stime; do
		if l_cleanup_wrapper_snapshot=$(LC_ALL=C ps -A \
			-o pid -o ppid -o "$l_cleanup_wrapper_snapshot_selector" 2>/dev/null); then
			l_cleanup_wrapper_snapshot_status=0
			break
		else
			l_cleanup_wrapper_snapshot_status=$?
		fi
	done
	[ "$l_cleanup_wrapper_snapshot_status" -eq 0 ] || return "$l_cleanup_wrapper_snapshot_status"

	l_cleanup_wrapper_descendants_status=0
	# shellcheck disable=SC2016,SC2154 # awk fields are literal; g_cmd_awk is optional when sourced.
	l_cleanup_wrapper_descendants=$(printf '%s\n' "$l_cleanup_wrapper_snapshot" |
		LC_ALL=C "${g_cmd_awk:-awk}" -v roots="$l_cleanup_wrapper_snapshot_roots" -v selector="$l_cleanup_wrapper_snapshot_selector" '
	{
		pid = $1
		ppid = $2
		if (pid ~ /^[0-9]+$/ && ppid ~ /^[0-9]+$/) {
			parent[pid] = ppid
			seen[pid] = 1
			token = ""
			for (field = 3; field <= NF; field++)
				token = token (token == "" ? "" : " ") $field
			start_token[pid] = selector ":" token
		}
	}
	END {
		root_count = split(roots, root_pid, " ")
		primary_root = root_pid[1]
		if (!(primary_root in seen)) exit 1
		for (root_index = 1; root_index <= root_count; root_index++)
			if (root_pid[root_index] in seen)
				target[root_pid[root_index]] = 1
		changed = 1
		while (changed) {
			changed = 0
			for (pid in seen) {
				if ((parent[pid] in target) && !(pid in target)) {
					target[pid] = 1
					changed = 1
				}
			}
		}
		for (pid in target) {
			if (pid != primary_root) {
				if (start_token[pid] == selector ":") exit 1
				print pid "\t" start_token[pid]
			}
		}
	}') || l_cleanup_wrapper_descendants_status=$?
	[ "$l_cleanup_wrapper_descendants_status" -eq 0 ] ||
		return "$l_cleanup_wrapper_descendants_status"
	[ -n "$l_cleanup_wrapper_descendants" ] || return 0

	printf '%s\n' "$l_cleanup_wrapper_descendants" | LC_ALL=C sort -nr
}

# Purpose: Tell whether PID still runs: it takes signals and is not a zombie.
# Usage: zxfer_cleanup_child_wrapper_pid_is_running PID, for a pid whose
# recorded start token no longer matches or cannot be read. A zombie (a child
# that exited while its parent was stopped) is gone; illumos may report no
# start time for one, which changes its token.
zxfer_cleanup_child_wrapper_pid_is_running() {
	kill -s 0 "$1" 2>/dev/null || return 1
	# BSD and Linux ps call the state column stat; illumos calls it s.
	l_cleanup_wrapper_state=$(LC_ALL=C ps -o stat= -p "$1" 2>/dev/null) ||
		l_cleanup_wrapper_state=$(LC_ALL=C ps -o s= -p "$1" 2>/dev/null) ||
		return 0
	case $l_cleanup_wrapper_state in
	*Z*) return 1 ;;
	esac
	return 0
}

# Purpose: Check one recorded PID against its start token.
# Usage: zxfer_cleanup_child_wrapper_verify_record PID TOKEN; returns 0 when
# PID still matches TOKEN, 1 when PID has already exited, or 2 when PID still
# runs with a mismatched or unreadable start token.
zxfer_cleanup_child_wrapper_verify_record() {
	l_cleanup_wrapper_current_token=$(
		zxfer_cleanup_child_wrapper_get_process_start_token \
			"$1" "${2%%:*}" 2>/dev/null
	) || l_cleanup_wrapper_current_token=""
	if [ -n "$l_cleanup_wrapper_current_token" ] &&
		[ "$l_cleanup_wrapper_current_token" = "$2" ]; then
		return 0
	fi
	if zxfer_cleanup_child_wrapper_pid_is_running "$1"; then
		return 2
	fi
	return 1
}

# Purpose: Send SIGNAL to each recorded pid whose start token still matches.
# Usage: zxfer_cleanup_child_wrapper_signal_descendant_records RECORDS
# [SIGNAL] (default TERM); an exited process counts as success, and a pid
# whose token cannot be matched is never signalled and makes it return 1
# while it still runs.
zxfer_cleanup_child_wrapper_signal_descendant_records() {
	l_cleanup_wrapper_descendants=$1
	l_cleanup_wrapper_descendants_signal=${2:-TERM}
	l_cleanup_wrapper_descendants_status=0

	while IFS='	' read -r l_cleanup_wrapper_pid l_cleanup_wrapper_start_token || [ -n "${l_cleanup_wrapper_pid}${l_cleanup_wrapper_start_token}" ]; do
		[ -n "$l_cleanup_wrapper_pid" ] || continue
		l_cleanup_wrapper_verify_status=0
		zxfer_cleanup_child_wrapper_verify_record \
			"$l_cleanup_wrapper_pid" "$l_cleanup_wrapper_start_token" ||
			l_cleanup_wrapper_verify_status=$?
		case $l_cleanup_wrapper_verify_status in
		0) ;;
		2)
			l_cleanup_wrapper_descendants_status=1
			continue
			;;
		*) continue ;;
		esac
		if ! kill -s "$l_cleanup_wrapper_descendants_signal" \
			"$l_cleanup_wrapper_pid" 2>/dev/null; then
			kill -s 0 "$l_cleanup_wrapper_pid" 2>/dev/null &&
				l_cleanup_wrapper_descendants_status=1
		fi
	done <<-EOF
		$l_cleanup_wrapper_descendants
	EOF
	return "$l_cleanup_wrapper_descendants_status"
}

# Purpose: Give TERMed descendants one second to exit.
# Usage: zxfer_cleanup_child_wrapper_abort_grace_wait (tests replace it).
zxfer_cleanup_child_wrapper_abort_grace_wait() {
	sleep 1
}

# Purpose: Validate recorded descendants as refresh roots, take a fresh
# ancestry snapshot, STOP every seen descendant, and publish deduplicated
# "PID<TAB>TOKEN" records for the final KILL pass.
# Usage: zxfer_cleanup_child_wrapper_extend_stopped_descendant_records RECORDS;
# sets g_zxfer_cleanup_wrapper_extended_records even when an identity cannot be
# proven, returning the first non-zero status so the caller still tears down
# every validated process and fails closed. Call it in the wrapper shell: a
# $(...) subshell would appear in its own snapshot and could STOP itself.
zxfer_cleanup_child_wrapper_extend_stopped_descendant_records() {
	l_cleanup_wrapper_extend_records=$1
	l_cleanup_wrapper_extend_status=0
	l_cleanup_wrapper_extend_roots=$$
	l_cleanup_wrapper_extend_nl='
'
	g_zxfer_cleanup_wrapper_extended_records=""

	# Keep each unique incoming record and add every live matching PID as a
	# refresh root so children of helpers still alive in the grace window are
	# discovered; a live PID with a mismatched or unreadable token fails closed.
	while IFS='	' read -r l_cleanup_wrapper_extend_pid l_cleanup_wrapper_extend_token ||
		[ -n "${l_cleanup_wrapper_extend_pid}${l_cleanup_wrapper_extend_token}" ]; do
		[ -n "$l_cleanup_wrapper_extend_pid" ] || continue
		l_cleanup_wrapper_extend_record="$l_cleanup_wrapper_extend_pid	$l_cleanup_wrapper_extend_token"
		case "$l_cleanup_wrapper_extend_nl$g_zxfer_cleanup_wrapper_extended_records$l_cleanup_wrapper_extend_nl" in
		*"$l_cleanup_wrapper_extend_nl$l_cleanup_wrapper_extend_record$l_cleanup_wrapper_extend_nl"*) continue ;;
		esac
		g_zxfer_cleanup_wrapper_extended_records=${g_zxfer_cleanup_wrapper_extended_records:+$g_zxfer_cleanup_wrapper_extended_records$l_cleanup_wrapper_extend_nl}$l_cleanup_wrapper_extend_record
		l_cleanup_wrapper_extend_verify_status=0
		zxfer_cleanup_child_wrapper_verify_record \
			"$l_cleanup_wrapper_extend_pid" "$l_cleanup_wrapper_extend_token" ||
			l_cleanup_wrapper_extend_verify_status=$?
		case $l_cleanup_wrapper_extend_verify_status in
		0) l_cleanup_wrapper_extend_roots="$l_cleanup_wrapper_extend_roots $l_cleanup_wrapper_extend_pid" ;;
		2) l_cleanup_wrapper_extend_status=1 ;;
		esac
	done <<-EOF
		$l_cleanup_wrapper_extend_records
	EOF

	l_cleanup_wrapper_extend_new_records=""
	l_cleanup_wrapper_extend_list_status=0
	l_cleanup_wrapper_extend_new_records=$(zxfer_cleanup_child_wrapper_list_descendants \
		"$l_cleanup_wrapper_extend_roots") || l_cleanup_wrapper_extend_list_status=$?
	if [ "$l_cleanup_wrapper_extend_list_status" -eq 0 ]; then
		zxfer_cleanup_child_wrapper_signal_descendant_records \
			"$l_cleanup_wrapper_extend_new_records" STOP >/dev/null 2>&1 || {
			l_cleanup_wrapper_extend_stop_status=$?
			[ "$l_cleanup_wrapper_extend_status" -ne 0 ] ||
				l_cleanup_wrapper_extend_status=$l_cleanup_wrapper_extend_stop_status
		}
	elif [ "$l_cleanup_wrapper_extend_status" -eq 0 ]; then
		l_cleanup_wrapper_extend_status=$l_cleanup_wrapper_extend_list_status
	fi

	while IFS='	' read -r l_cleanup_wrapper_extend_pid l_cleanup_wrapper_extend_token ||
		[ -n "${l_cleanup_wrapper_extend_pid}${l_cleanup_wrapper_extend_token}" ]; do
		[ -n "$l_cleanup_wrapper_extend_pid" ] || continue
		l_cleanup_wrapper_extend_record="$l_cleanup_wrapper_extend_pid	$l_cleanup_wrapper_extend_token"
		case "$l_cleanup_wrapper_extend_nl$g_zxfer_cleanup_wrapper_extended_records$l_cleanup_wrapper_extend_nl" in
		*"$l_cleanup_wrapper_extend_nl$l_cleanup_wrapper_extend_record$l_cleanup_wrapper_extend_nl"*) continue ;;
		esac
		g_zxfer_cleanup_wrapper_extended_records=${g_zxfer_cleanup_wrapper_extended_records:+$g_zxfer_cleanup_wrapper_extended_records$l_cleanup_wrapper_extend_nl}$l_cleanup_wrapper_extend_record
	done <<-EOF
		$l_cleanup_wrapper_extend_new_records
	EOF
	return "$l_cleanup_wrapper_extend_status"
}

# Purpose: Bounded signal teardown for hosts without an isolated process
# group: TERM the descendants, wait one grace second, then STOP, refresh twice
# and KILL them; the direct child is always stopped, KILLed and reaped.
# Usage: the TERM/INT/HUP trap of zxfer_cleanup_child_wrapper_main; exits 143,
# or 125 when a teardown step cannot be verified. Refresh is best effort: a
# helper that forks and exits during the grace window can escape a snapshot.
zxfer_cleanup_child_wrapper_on_signal() {
	l_cleanup_wrapper_initial_status=0
	l_cleanup_wrapper_signal_records=$(zxfer_cleanup_child_wrapper_list_descendants) ||
		l_cleanup_wrapper_initial_status=$?
	l_cleanup_wrapper_term_status=$l_cleanup_wrapper_initial_status
	if [ "$l_cleanup_wrapper_initial_status" -eq 0 ]; then
		zxfer_cleanup_child_wrapper_signal_descendant_records \
			"$l_cleanup_wrapper_signal_records" TERM >/dev/null 2>&1 ||
			l_cleanup_wrapper_term_status=$?
	fi
	if [ "$l_cleanup_wrapper_term_status" -ne 0 ] &&
		[ -n "${l_cleanup_wrapper_child_pid:-}" ]; then
		kill -s TERM "$l_cleanup_wrapper_child_pid" 2>/dev/null || :
	fi

	zxfer_cleanup_child_wrapper_abort_grace_wait
	l_cleanup_wrapper_teardown_status=$l_cleanup_wrapper_initial_status
	# STOP the direct child before the refreshed ancestry snapshots. A failed
	# STOP counts only while that un-waited child is still alive.
	if [ -n "${l_cleanup_wrapper_child_pid:-}" ] &&
		kill -s 0 "$l_cleanup_wrapper_child_pid" 2>/dev/null &&
		! kill -s STOP "$l_cleanup_wrapper_child_pid" 2>/dev/null &&
		kill -s 0 "$l_cleanup_wrapper_child_pid" 2>/dev/null; then
		l_cleanup_wrapper_teardown_status=1
	fi

	l_cleanup_wrapper_kill_records=$l_cleanup_wrapper_signal_records
	l_cleanup_wrapper_refresh_pass=1
	while [ "$l_cleanup_wrapper_refresh_pass" -le 2 ]; do
		l_cleanup_wrapper_refresh_status=0
		zxfer_cleanup_child_wrapper_extend_stopped_descendant_records \
			"$l_cleanup_wrapper_kill_records" || l_cleanup_wrapper_refresh_status=$?
		l_cleanup_wrapper_kill_records=$g_zxfer_cleanup_wrapper_extended_records
		[ "$l_cleanup_wrapper_teardown_status" -ne 0 ] ||
			l_cleanup_wrapper_teardown_status=$l_cleanup_wrapper_refresh_status
		l_cleanup_wrapper_refresh_pass=$((l_cleanup_wrapper_refresh_pass + 1))
	done

	l_cleanup_wrapper_kill_status=0
	zxfer_cleanup_child_wrapper_signal_descendant_records \
		"$l_cleanup_wrapper_kill_records" KILL >/dev/null 2>&1 ||
		l_cleanup_wrapper_kill_status=$?
	[ "$l_cleanup_wrapper_teardown_status" -ne 0 ] ||
		l_cleanup_wrapper_teardown_status=$l_cleanup_wrapper_kill_status
	if [ -n "${l_cleanup_wrapper_child_pid:-}" ]; then
		if kill -s 0 "$l_cleanup_wrapper_child_pid" 2>/dev/null &&
			! kill -s KILL "$l_cleanup_wrapper_child_pid" 2>/dev/null &&
			kill -s 0 "$l_cleanup_wrapper_child_pid" 2>/dev/null; then
			l_cleanup_wrapper_teardown_status=1
		else
			wait "$l_cleanup_wrapper_child_pid" 2>/dev/null || :
		fi
	fi
	[ "$l_cleanup_wrapper_teardown_status" -eq 0 ] || exit 125
	exit 143
}

# Purpose: Run CMD under /bin/sh -c as a background child, with the signal
# teardown armed, and wait for it.
# Usage: zxfer_cleanup_child_wrapper_main CMD [ARG...], where the ARGs become
# CMD's $1...; returns CMD's status, or 1 when CMD is missing or empty.
zxfer_cleanup_child_wrapper_main() {
	[ -n "${1:-}" ] || return 1
	l_cleanup_wrapper_exec_cmd=$1
	shift
	trap 'zxfer_cleanup_child_wrapper_on_signal' TERM INT HUP
	l_cleanup_wrapper_status=0
	exec 3<&0 || l_cleanup_wrapper_status=$?
	[ "$l_cleanup_wrapper_status" -eq 0 ] || return "$l_cleanup_wrapper_status"

	# Preserve the wrapper's stdin for background children. Some /bin/sh
	# implementations reattach asynchronous jobs to /dev/null unless stdin is
	# duplicated onto a dedicated descriptor before the background launch.
	/bin/sh -c "$l_cleanup_wrapper_exec_cmd" zxfer-job "$@" <&3 &
	l_cleanup_wrapper_child_pid=$!
	l_cleanup_wrapper_status=0
	wait "$l_cleanup_wrapper_child_pid" || l_cleanup_wrapper_status=$?
	exec 3<&-
	return "$l_cleanup_wrapper_status"
}

if [ "${ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY:-0}" != "1" ]; then
	zxfer_cleanup_child_wrapper_main "$@"
	exit $?
fi
