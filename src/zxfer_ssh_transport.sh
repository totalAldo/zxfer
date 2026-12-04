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
# SSH TRANSPORT / REMOTE CAPABILITY NEGOTIATION / TOOL RESOLUTION
################################################################################

# Module contract:
# owns globals: the ssh policy (g_zxfer_ssh_policy_*) and its once-per-run
#   readiness flag g_zxfer_ssh_transport_ready, the per-role control sockets
#   and their directory (with g_zxfer_ssh_control_socket_short_dir, the short
#   directory this module creates and removes when the run root's socket path
#   is too long), host-spec parse results (g_zxfer_ssh_shell_host_result,
#   g_zxfer_ssh_wrapper_result, g_zxfer_ssh_host_spec_tokens_result,
#   g_zxfer_ssh_shell_context_error_result),
#   g_zxfer_remote_command_context_label_result, the internal
#   g_zxfer_ssh_echoV_to_fd6 flag used by zxfer_run_zfs_cmd_capturing_stderr
#   to route -V remote command traces to caller stderr on FD 6, the append-only
#   remote capability tables g_zxfer_remote_os_cache ("HOST<TAB>OS" lines) and
#   g_zxfer_remote_tool_cache ("HOST<TAB>TOOL<TAB>STATUS<TAB>PATH" lines),
#   the capability/lookup results g_zxfer_remote_capability_tool_status_result,
#   g_zxfer_remote_capability_tool_path_result,
#   g_zxfer_remote_capability_requested_tools_result,
#   g_zxfer_remote_capability_probe_script_result, g_zxfer_os_result, and
#   g_zxfer_resolved_cli_command_result, the probe results
#   g_zxfer_remote_probe_stdout, _stderr, _capture_failed and
#   g_zxfer_remote_probe_stderr_file, and the endpoint reset defaults
#   (g_destination_operating_system and g_{origin,target}_cmd_zfs), published
#   by session initialization. Rendered SSH argv uses quoting's
#   g_zxfer_shell_command_result directly; the full remote command stays in the
#   dispatch's l_ssh_* scratch.
# reads globals: -O/-T and the options that shape tool scope (-j, -e, -k, -z
#   with g_cmd_compress/g_cmd_decompress), g_cmd_zfs, g_origin_cmd_zfs,
#   g_target_cmd_zfs, g_zxfer_secure_path, ZXFER_SSH_*, and runtime/profile
#   helpers. Short socket directories consume path-security's validated
#   candidate result.
# mutates caches: sets g_cmd_ssh on first remote use; opens the per-run ssh
#   control masters (each open is in exec's cleanup-PID registry until it
#   finishes) and closes them at exit; appends validated OS and tool records
#   per host to g_zxfer_remote_os_cache and g_zxfer_remote_tool_cache without
#   overwriting earlier entries (incremental probes ask only for tools not yet
#   cached for a host).
# returns via stdout: remote command output, the OS name (zxfer_get_os), and
#   probe failure messages; role command renderers publish
#   g_zxfer_shell_command_result.

ZXFER_SSH_CONTROL_SOCKET_PATH_MAX=104
ZXFER_SSH_CONTROL_SOCKET_TEMP_SUFFIX_SAMPLE=".Mvij6x1tYLn6woxm"
# Fixed byte-count patterns for zxfer_build_remote_sh_c_command (under LC_ALL=C,
# each `?` matches one byte): 128-byte chunk size and 768-byte plain-form cap.
ZXFER_SSH_SH_C_CHUNK_PATTERN='????????????????????????????????'
ZXFER_SSH_SH_C_CHUNK_PATTERN=$ZXFER_SSH_SH_C_CHUNK_PATTERN$ZXFER_SSH_SH_C_CHUNK_PATTERN$ZXFER_SSH_SH_C_CHUNK_PATTERN$ZXFER_SSH_SH_C_CHUNK_PATTERN
ZXFER_SSH_SH_C_PLAIN_PATTERN=$ZXFER_SSH_SH_C_CHUNK_PATTERN$ZXFER_SSH_SH_C_CHUNK_PATTERN$ZXFER_SSH_SH_C_CHUNK_PATTERN
ZXFER_SSH_SH_C_PLAIN_PATTERN=$ZXFER_SSH_SH_C_PLAIN_PATTERN$ZXFER_SSH_SH_C_PLAIN_PATTERN

################################################################################
# SESSION STATE / LOCAL SSH / TRANSPORT POLICY
################################################################################

# Purpose: Check whether the local ssh supports control sockets.
# Usage: zxfer_ssh_supports_control_sockets; probes `ssh -M -V` (one fork).
zxfer_ssh_supports_control_sockets() {
	[ -n "${g_cmd_ssh:-}" ] || return 1
	"$g_cmd_ssh" -M -V >/dev/null 2>&1
}

# Purpose: Reset all per-run ssh transport state before a new session.
# Usage: Called by zxfer_reset_session_state; clears cached policy, host-spec
# results, control-socket paths, and support state without running ssh.
zxfer_reset_ssh_transport_state() {
	g_zxfer_ssh_transport_error=""
	g_zxfer_ssh_transport_ready=""
	g_zxfer_ssh_policy_options=""
	g_zxfer_ssh_policy_error=""
	g_zxfer_ssh_shell_host_result=""
	g_zxfer_ssh_wrapper_result=""
	g_zxfer_ssh_host_spec_tokens_result=""
	g_zxfer_ssh_shell_context_error_result=""
	g_zxfer_remote_command_context_label_result=""
	g_zxfer_ssh_echoV_to_fd6=0

	# Forget inherited control-socket handles without running ssh or removing
	# any path, so exported globals cannot make early cleanup contact a host.
	g_ssh_origin_control_socket=""
	g_ssh_target_control_socket=""
	g_zxfer_ssh_control_socket_dir_result=""
	g_zxfer_ssh_control_socket_short_dir=""
	g_ssh_supports_control_sockets=0
}

# Purpose: Resolve the local ssh on first remote use, so local-only runs never
# require ssh.
# Usage: zxfer_ensure_local_ssh_command; caches the command in g_cmd_ssh and
# publishes its path in g_zxfer_required_tool_result, or returns 1 with the
# lookup diagnostic there. A cache hit also refreshes this result channel.
zxfer_ensure_local_ssh_command() {
	g_zxfer_required_tool_result=""

	if [ -n "${g_cmd_ssh:-}" ]; then
		g_zxfer_required_tool_result=$g_cmd_ssh
		return 0
	fi

	zxfer_find_required_tool ssh ssh || return 1
	g_cmd_ssh=$g_zxfer_required_tool_result
}

# Purpose: Validate the ZXFER_SSH_* policy and publish the ssh options it adds.
# Usage: zxfer_load_ssh_transport_policy; publishes g_zxfer_ssh_policy_options
# (ssh -o tokens, one per line, empty under ZXFER_SSH_USE_AMBIENT_CONFIG), or
# returns 1 with g_zxfer_ssh_policy_error. zxfer_prepare_ssh_transport calls
# it until it succeeds once.
zxfer_load_ssh_transport_policy() {
	g_zxfer_ssh_policy_options=""
	g_zxfer_ssh_policy_error=""

	case ${ZXFER_SSH_USE_AMBIENT_CONFIG:-} in
	1 | [Yy][Ee][Ss] | [Tt][Rr][Uu][Ee] | [Oo][Nn]) return 0 ;;
	esac

	l_policy_batch_mode=${ZXFER_SSH_BATCH_MODE:-yes}
	l_policy_strict_host_key_checking=${ZXFER_SSH_STRICT_HOST_KEY_CHECKING:-yes}
	l_policy_known_hosts=${ZXFER_SSH_USER_KNOWN_HOSTS_FILE:-}
	if ! zxfer_value_is_single_line "$l_policy_batch_mode"; then
		g_zxfer_ssh_policy_error="ZXFER_SSH_BATCH_MODE must be a single-line non-empty value."
		return 1
	fi
	if ! zxfer_value_is_single_line "$l_policy_strict_host_key_checking"; then
		g_zxfer_ssh_policy_error="ZXFER_SSH_STRICT_HOST_KEY_CHECKING must be a single-line non-empty value."
		return 1
	fi
	l_policy_options="-o${ZXFER_LF}BatchMode=$l_policy_batch_mode${ZXFER_LF}-o${ZXFER_LF}StrictHostKeyChecking=$l_policy_strict_host_key_checking"
	if [ -n "$l_policy_known_hosts" ]; then
		if ! zxfer_value_is_single_line "$l_policy_known_hosts"; then
			g_zxfer_ssh_policy_error="ZXFER_SSH_USER_KNOWN_HOSTS_FILE must be a single-line non-empty value."
			return 1
		fi
		case $l_policy_known_hosts in
		/*) ;;
		*)
			g_zxfer_ssh_policy_error="ZXFER_SSH_USER_KNOWN_HOSTS_FILE must be an absolute path."
			return 1
			;;
		esac
		l_policy_options="$l_policy_options${ZXFER_LF}-o${ZXFER_LF}UserKnownHostsFile=$l_policy_known_hosts"
	fi

	g_zxfer_ssh_policy_options=$l_policy_options
}

# Purpose: Validate the ssh policy and resolve local ssh before ssh argv is
# built.
# Usage: zxfer_prepare_ssh_transport; returns 1 with the diagnostic in
# g_zxfer_ssh_transport_error. The policy comes from the environment, which a
# run never changes, so the first success holds for the rest of the run
# (g_zxfer_ssh_transport_ready, cleared by the session reset).
zxfer_prepare_ssh_transport() {
	[ "${g_zxfer_ssh_transport_ready:-}" != 1 ] || return 0
	g_zxfer_ssh_transport_error=""
	if ! zxfer_load_ssh_transport_policy; then
		g_zxfer_ssh_transport_error=$g_zxfer_ssh_policy_error
		return 1
	fi
	if ! zxfer_ensure_local_ssh_command; then
		g_zxfer_ssh_transport_error=$g_zxfer_required_tool_result
		return 1
	fi
	g_zxfer_ssh_transport_ready=1
}

################################################################################
# HOST SPECS (-O/-T)
################################################################################

# Purpose: Split one host spec into the ssh host and the wrapper tokens (such
# as "pfexec" in "user@host pfexec") that run in front of every remote command.
# Usage: zxfer_parse_ssh_host_spec HOST_SPEC; publishes
# g_zxfer_ssh_shell_host_result (empty for a blank spec), the quoted
# g_zxfer_ssh_wrapper_result and the raw g_zxfer_ssh_host_spec_tokens_result
# (one per line). A spec that needs shell quoting returns 1 with the rejection
# text in g_zxfer_ssh_shell_context_error_result.
zxfer_parse_ssh_host_spec() {
	g_zxfer_ssh_shell_host_result=""
	g_zxfer_ssh_wrapper_result=""
	g_zxfer_ssh_host_spec_tokens_result=""
	g_zxfer_ssh_shell_context_error_result=""
	# Split without a shell parser, so ssh arguments keep their boundaries and
	# characters such as ';' can never start a new command.
	if ! zxfer_check_literal_token_string "$1" "Host spec (-O/-T)"; then
		g_zxfer_ssh_shell_context_error_result=$g_zxfer_literal_token_error_result
		return 1
	fi
	g_zxfer_ssh_host_spec_tokens_result=$g_zxfer_split_tokens_result

	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # One token per line, already checked literal.
	set -- $g_zxfer_ssh_host_spec_tokens_result
	zxfer_split_end
	[ "$#" -gt 0 ] || return 0
	g_zxfer_ssh_shell_host_result=$1
	shift
	[ "$#" -gt 0 ] || return 0
	zxfer_render_shell_command_from_argv "$@"
	g_zxfer_ssh_wrapper_result=$g_zxfer_shell_command_result
}

# Purpose: Validate the -O and -T host specs at CLI parse and session setup.
# Usage: Called whenever -O/-T may have changed (CLI parsing, session setup);
# a spec that needs shell quoting is a usage error with status 2.
zxfer_refresh_remote_zfs_commands() {
	for l_refresh_option in "${g_option_O_origin_host:-}" \
		"${g_option_T_target_host:-}"; do
		[ -n "$l_refresh_option" ] || continue
		zxfer_parse_ssh_host_spec "$l_refresh_option" ||
			zxfer_throw_usage_error "$g_zxfer_ssh_shell_context_error_result" 2
	done
}

################################################################################
# SSH COMMANDS
################################################################################

# Purpose: Build the role and host-spec label for a remote command in the
# current shell for -V output.
# Usage: zxfer_get_remote_command_context_label_into_result HOST_SPEC
# [source|destination|other]; publishes "origin: HOST", "target: HOST",
# "origin/target: HOST", "remote: HOST", or the bare role (for an empty
# HOST_SPEC) in g_zxfer_remote_command_context_label_result.
zxfer_get_remote_command_context_label_into_result() {
	g_zxfer_remote_command_context_label_result=""
	l_context_label_host_spec=${1:-}

	case ${2:-} in
	source) l_context_label_role="origin" ;;
	destination) l_context_label_role="target" ;;
	other) l_context_label_role="remote" ;;
	*)
		l_context_label_role="remote"
		if [ -n "$l_context_label_host_spec" ]; then
			if [ "$l_context_label_host_spec" = "${g_option_O_origin_host:-}" ] &&
				[ "$l_context_label_host_spec" = "${g_option_T_target_host:-}" ]; then
				l_context_label_role="origin/target"
			elif [ "$l_context_label_host_spec" = "${g_option_O_origin_host:-}" ]; then
				l_context_label_role="origin"
			elif [ "$l_context_label_host_spec" = "${g_option_T_target_host:-}" ]; then
				l_context_label_role="target"
			fi
		fi
		;;
	esac

	if [ -n "$l_context_label_host_spec" ]; then
		g_zxfer_remote_command_context_label_result="$l_context_label_role: $l_context_label_host_spec"
	else
		g_zxfer_remote_command_context_label_result=$l_context_label_role
	fi
}

# Purpose: Print one remote command under -V.
# Usage: zxfer_echoV_remote_command_for_host HOST_SPEC PROFILE_SIDE ARG...;
# renders nothing unless -V is on. Routes to caller stderr on FD 6 while
# zxfer_run_zfs_cmd_capturing_stderr captures command stderr.
zxfer_echoV_remote_command_for_host() {
	[ "${g_option_V_very_verbose:-0}" -eq 1 ] || return 0
	l_echo_remote_host_spec=$1
	l_echo_remote_profile_side=$2
	shift 2

	zxfer_get_remote_command_context_label_into_result \
		"$l_echo_remote_host_spec" "$l_echo_remote_profile_side"
	zxfer_render_command_for_report_into_result "" "$@" || :
	l_echo_remote_line="Running remote command [$g_zxfer_remote_command_context_label_result]: $g_zxfer_rendered_report_command_result"
	if [ "${g_zxfer_ssh_echoV_to_fd6:-0}" -eq 1 ]; then
		zxfer_echoV "$l_echo_remote_line" 2>&6
	else
		zxfer_echoV "$l_echo_remote_line"
	fi
}

# Purpose: Build the ssh argv for one host spec and remote shell command, then
# run it, render it, or record it.
# Usage: zxfer_ssh_shell_command_for_host run|run_quiet|render|record
# HOST_SPEC REMOTE_CMD [PROFILE_SIDE]. render publishes
# g_zxfer_shell_command_result; record only stores the argv as the report's
# last command, for a caller that runs it in a subshell; run_quiet executes
# ssh without printing the -V trace (for callers that already logged it); run
# prints the -V trace (via FD 6 inside zxfer_run_zfs_cmd_capturing_stderr,
# closing FD 6 before execing ssh) and returns the ssh status.
# Policy, ssh lookup and host-spec failures throw; an empty host or command
# returns 1.
zxfer_ssh_shell_command_for_host() {
	l_ssh_mode=$1
	l_ssh_host_spec=$2
	l_ssh_remote_cmd=$3
	l_ssh_profile_side=${4:-}

	[ -n "$l_ssh_remote_cmd" ] || return 1
	case $l_ssh_mode in
	run | run_quiet)
		zxfer_profile_record_ssh_invocation "$l_ssh_host_spec" "$l_ssh_profile_side"
		;;
	esac
	zxfer_prepare_ssh_transport ||
		zxfer_throw_error "$g_zxfer_ssh_transport_error"
	zxfer_parse_ssh_host_spec "$l_ssh_host_spec" || {
		l_ssh_context_status=$?
		[ -z "$g_zxfer_ssh_shell_context_error_result" ] ||
			zxfer_throw_error "$g_zxfer_ssh_shell_context_error_result"
		return "$l_ssh_context_status"
	}
	[ -n "$g_zxfer_ssh_shell_host_result" ] || return 1
	[ -z "$g_zxfer_ssh_wrapper_result" ] ||
		l_ssh_remote_cmd="$g_zxfer_ssh_wrapper_result $l_ssh_remote_cmd"
	l_ssh_control_socket=""
	if [ "$l_ssh_host_spec" = "${g_option_O_origin_host:-}" ] &&
		[ -n "${g_ssh_origin_control_socket:-}" ]; then
		l_ssh_control_socket=$g_ssh_origin_control_socket
	elif [ "$l_ssh_host_spec" = "${g_option_T_target_host:-}" ]; then
		l_ssh_control_socket=${g_ssh_target_control_socket:-}
	fi

	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Policy options are checked single-line tokens.
	set -- "$g_cmd_ssh" $g_zxfer_ssh_policy_options
	zxfer_split_end
	[ -z "$l_ssh_control_socket" ] ||
		set -- "$@" -S "$l_ssh_control_socket"
	set -- "$@" "$g_zxfer_ssh_shell_host_result" \
		"$l_ssh_remote_cmd"

	if [ "$l_ssh_mode" = render ]; then
		zxfer_render_shell_command_from_argv "$@"
		return 0
	fi
	zxfer_record_last_command_argv "$@"
	case $l_ssh_mode in
	run)
		zxfer_echoV_remote_command_for_host "$l_ssh_host_spec" "$l_ssh_profile_side" "$@"
		;;
	run_quiet) ;;
	*) return 0 ;;
	esac
	if [ "${g_zxfer_ssh_echoV_to_fd6:-0}" -eq 1 ]; then
		"$@" 6>&-
	else
		"$@"
	fi
}

# Purpose: Render `sh -c SCRIPT` for a remote login shell, csh included,
# without changing the script bytes or consuming its stdin.
# Usage: zxfer_build_remote_sh_c_command SCRIPT; publishes
# g_zxfer_shell_command_result. A single-line command of at most 768
# bytes keeps the plain form; a longer or multi-line script travels as tagged
# chunks that a fixed bootstrap reassembles, so no word reaches illumos csh's
# 1020-byte lexical buffer.
zxfer_build_remote_sh_c_command() {
	l_shc_script=$1
	# In the C locale each `?` in ZXFER_SSH_SH_C_*_PATTERN matches exactly
	# one byte, and every quote byte is escaped.
	zxfer_lc_all_c_begin
	l_shc_chunked=1

	case $l_shc_script in
	*"$ZXFER_LF"*) ;;
	*)
		zxfer_render_shell_command_from_argv sh -c "$l_shc_script"
		# The whole command, not just the script, must stay within 768 bytes.
		case $g_zxfer_shell_command_result in
		$ZXFER_SSH_SH_C_PLAIN_PATTERN?*) ;;
		*) l_shc_chunked=0 ;;
		esac
		;;
	esac

	if [ "$l_shc_chunked" -eq 1 ]; then
		# The bootstrap uses only POSIX sh builtins. A `d` argument carries up
		# to 128 script bytes (at most 515 once quoted) and an `n` argument one
		# newline, so every newline survives, trailing ones included. `exec`
		# keeps stdin and the script's exit status.
		# shellcheck disable=SC2016 # Expanded by the remote bootstrap.
		zxfer_render_shell_command_from_argv sh -c 'l_nl=$(printf "\\nx") || exit $?; l_nl=${l_nl%x}; l_script=; for l_part do case $l_part in d*) l_script=$l_script${l_part#d} ;; n) l_script=$l_script$l_nl ;; *) exit 125 ;; esac; done; exec sh -c "$l_script"' sh
		# Append each chunk already quoted, as the renderer would quote it:
		# one pass, and only chunks holding a quote pay for the escape.
		l_shc_rendered=$g_zxfer_shell_command_result
		while [ -n "$l_shc_script" ]; do
			case $l_shc_script in
			"$ZXFER_LF"*)
				l_shc_rendered="$l_shc_rendered 'n'"
				l_shc_script=${l_shc_script#"$ZXFER_LF"}
				continue
				;;
			esac
			l_shc_chunk=${l_shc_script%%"$ZXFER_LF"*}
			case $l_shc_chunk in
			$ZXFER_SSH_SH_C_CHUNK_PATTERN?*)
				# The unquoted pattern strips exactly 128 bytes; the quoted
				# remainder then trims the chunk to them.
				# shellcheck disable=SC2295
				l_shc_tail=${l_shc_chunk#$ZXFER_SSH_SH_C_CHUNK_PATTERN}
				l_shc_chunk=${l_shc_chunk%"$l_shc_tail"}
				;;
			esac
			l_shc_script=${l_shc_script#"$l_shc_chunk"}
			case $l_shc_chunk in
			*\'*)
				zxfer_escape_single_quotes_into_result "$l_shc_chunk"
				l_shc_chunk=$g_zxfer_escaped_single_quotes_result
				;;
			esac
			l_shc_rendered="$l_shc_rendered 'd$l_shc_chunk'"
		done
		g_zxfer_shell_command_result=$l_shc_rendered
	fi

	zxfer_lc_all_c_end
	return 0
}

# Purpose: Render the ssh command for a remote shell command and publish it,
# or throw.
# Usage: zxfer_publish_prepared_ssh_shell_command_for_host_or_throw HOST_SPEC
# REMOTE_CMD; publishes g_zxfer_shell_command_result. Invalid
# specs, policy and ssh lookup failures throw; an empty spec or command
# returns 1.
zxfer_publish_prepared_ssh_shell_command_for_host_or_throw() {
	l_prepared_remote_cmd=$2
	g_zxfer_shell_command_result=""
	[ -n "$l_prepared_remote_cmd" ] || return 1
	zxfer_parse_ssh_host_spec "$1" ||
		zxfer_throw_error "$g_zxfer_ssh_shell_context_error_result"

	# A wrapper such as doas or pfexec runs one command, so hand it an explicit
	# `sh -c` to run the whole remote pipeline under the wrapper.
	if [ -n "$g_zxfer_ssh_wrapper_result" ]; then
		zxfer_build_remote_sh_c_command "$l_prepared_remote_cmd"
		l_prepared_remote_cmd=$g_zxfer_shell_command_result
	fi
	zxfer_ssh_shell_command_for_host render "$1" "$l_prepared_remote_cmd" || {
		l_prepared_status=$?
		# A failed builder may have left an intermediate quoted wrapper.
		g_zxfer_shell_command_result=""
		return "$l_prepared_status"
	}
}

################################################################################
# ZFS COMMANDS BY ROLE
################################################################################

# Purpose: Select one role's endpoint and run or render its zfs command.
# Usage: zxfer_zfs_command_for_role run|render source|destination|local
# ARG...; run preserves direct local argv execution and returns the zfs/ssh
# status; render publishes g_zxfer_shell_command_result without recording a
# call. The endpoint and command live only in this dispatch; no prepared role
# channel is published for another helper to consume.
zxfer_zfs_command_for_role() {
	l_zfs_dispatch_mode=$1
	l_zfs_dispatch_side=$2
	case $l_zfs_dispatch_mode in
	run | render) ;;
	*) return 1 ;;
	esac
	case $2 in
	source)
		l_zfs_dispatch_host=${g_option_O_origin_host:-}
		l_zfs_dispatch_zfs=${g_origin_cmd_zfs:-$g_cmd_zfs}
		;;
	destination)
		l_zfs_dispatch_host=${g_option_T_target_host:-}
		l_zfs_dispatch_zfs=${g_target_cmd_zfs:-$g_cmd_zfs}
		;;
	local)
		l_zfs_dispatch_host=""
		l_zfs_dispatch_zfs=$g_cmd_zfs
		l_zfs_dispatch_side=other
		;;
	*)
		printf 'zxfer: unknown zfs command role [%s].\n' "$2" >&2
		return 1
		;;
	esac
	shift 2
	[ "$l_zfs_dispatch_mode" != run ] ||
		zxfer_profile_record_zfs_call "$l_zfs_dispatch_side" "$1"
	if [ -z "$l_zfs_dispatch_host" ]; then
		if [ "$l_zfs_dispatch_mode" = render ]; then
			zxfer_render_shell_command_from_argv "$g_cmd_zfs" "$@"
			return 0
		fi
		zxfer_record_last_command_argv "$g_cmd_zfs" "$@"
		"$g_cmd_zfs" "$@"
		return
	fi

	zxfer_render_shell_command_from_argv "$l_zfs_dispatch_zfs" "$@"
	l_zfs_dispatch_use_sh_c=0
	case $g_zxfer_shell_command_result in
	*"$ZXFER_LF"*)
		# csh/tcsh would end a command at a raw newline in an argument.
		l_zfs_dispatch_use_sh_c=1
		;;
	*)
		# illumos csh rejects any single word past its 1020-byte lexical limit;
		# only inspect individual arguments when the full command exceeds 768 bytes.
		zxfer_lc_all_c_begin
		case $g_zxfer_shell_command_result in
		$ZXFER_SSH_SH_C_PLAIN_PATTERN?*)
			for l_zfs_dispatch_arg in "$l_zfs_dispatch_zfs" "$@"; do
				case $l_zfs_dispatch_arg in
				*\'*)
					zxfer_escape_single_quotes_into_result "$l_zfs_dispatch_arg"
					l_zfs_dispatch_arg=$g_zxfer_escaped_single_quotes_result
					;;
				esac
				case $l_zfs_dispatch_arg in
				$ZXFER_SSH_SH_C_PLAIN_PATTERN?*)
					l_zfs_dispatch_use_sh_c=1
					break
					;;
				esac
			done
			;;
		esac
		zxfer_lc_all_c_end
		;;
	esac
	[ "$l_zfs_dispatch_use_sh_c" -eq 0 ] ||
		zxfer_build_remote_sh_c_command "$g_zxfer_shell_command_result"
	zxfer_ssh_shell_command_for_host "$l_zfs_dispatch_mode" "$l_zfs_dispatch_host" \
		"$g_zxfer_shell_command_result" "$l_zfs_dispatch_side"
}

# Purpose: Run zfs for one role: locally, or over ssh when the role has an
# -O/-T host.
# Usage: zxfer_run_zfs_cmd_for_role source|destination|local ARG...; returns
# the zfs or ssh status, or 1 for an unknown role.
zxfer_run_zfs_cmd_for_role() {
	zxfer_zfs_command_for_role run "$@"
}

# Purpose: Render the command zxfer_run_zfs_cmd_for_role would run, for
# display, dry runs and pipelines rendered as shell text.
# Usage: zxfer_render_zfs_command_for_role source|destination|local ARG...;
# publishes g_zxfer_shell_command_result, or returns 1 for an unknown role.
zxfer_render_zfs_command_for_role() {
	zxfer_zfs_command_for_role render "$@"
}

# Purpose: Run zfs on the source side (the -O host when given).
# Usage: zxfer_run_source_zfs_cmd ARG...
zxfer_run_source_zfs_cmd() {
	zxfer_run_zfs_cmd_for_role source "$@"
}

# Purpose: Run zfs on the destination side (the -T host when given).
# Usage: zxfer_run_destination_zfs_cmd ARG...
zxfer_run_destination_zfs_cmd() {
	zxfer_run_zfs_cmd_for_role destination "$@"
}

# Purpose: Run zfs for one role while capturing command stderr without letting
# -V "Running remote command [...]" traces contaminate the captured stream.
# Usage: zxfer_run_zfs_cmd_capturing_stderr source|destination|local
# merge|stderr-only|STDERR_FILE ARG...; "merge" routes command stderr to
# stdout (2>&1), "stderr-only" discards stdout and sends stderr to stdout
# (2>&1 >/dev/null), and any other non-empty target writes command stderr to
# STDERR_FILE (2>|STDERR_FILE). For outermost remote -V captures, routes the
# -V remote command trace to caller stderr on FD 6 while delegating to the
# role runner so unit-test stubs and exit statuses stay intact.
zxfer_run_zfs_cmd_capturing_stderr() {
	l_capture_role=${1:-}
	l_capture_stderr=${2:-}
	[ "$#" -ge 3 ] && [ -n "$l_capture_stderr" ] || return 1
	shift 2

	case $l_capture_role in
	source) l_capture_host=${g_option_O_origin_host:-} ;;
	destination) l_capture_host=${g_option_T_target_host:-} ;;
	local) l_capture_host="" ;;
	*)
		printf 'zxfer: unknown zfs command role [%s].\n' "$l_capture_role" >&2
		return 1
		;;
	esac

	# Open FD 6 only for the outermost remote -V capture: FDs 3/7/8/9 are
	# reserved by the test, coverage, and microbench harnesses, and local or
	# non-verbose runs touch no extra FD. Nested captures reuse the outer FD 6.
	if [ "${g_option_V_very_verbose:-0}" -eq 1 ] && [ -n "$l_capture_host" ] &&
		[ "${g_zxfer_ssh_echoV_to_fd6:-0}" -ne 1 ]; then
		g_zxfer_ssh_echoV_to_fd6=1
		l_capture_status=0
		{ zxfer_run_zfs_cmd_capturing_stderr "$l_capture_role" "$l_capture_stderr" "$@"; } 6>&2 ||
			l_capture_status=$?
		g_zxfer_ssh_echoV_to_fd6=0
		return "$l_capture_status"
	fi

	case $l_capture_role in
	source) set -- zxfer_run_source_zfs_cmd "$@" ;;
	destination) set -- zxfer_run_destination_zfs_cmd "$@" ;;
	local) set -- zxfer_run_zfs_cmd_for_role local "$@" ;;
	esac

	case $l_capture_stderr in
	merge) "$@" 2>&1 ;;
	stderr-only)
		# shellcheck disable=SC2069 # Capture stderr on stdout and discard stdout.
		"$@" 2>&1 >/dev/null
		;;
	*)
		# Pre-open via a regular builtin so a bad path returns 1 instead of
		# aborting FreeBSD /bin/sh on a function redirection failure.
		printf '' >|"$l_capture_stderr" || return 1
		"$@" 2>|"$l_capture_stderr"
		;;
	esac
}

# Purpose: Trace a role's zfs command under -V or unsafe failure-report mode
# without subshell forks or throwing on unvalidated SSH state, otherwise record
# "[redacted]".
# Usage: zxfer_trace_zfs_command_for_role LABEL source|destination|local ARG...
zxfer_trace_zfs_command_for_role() {
	if zxfer_command_trace_enabled; then
		l_trace_label=$1
		l_trace_host=""
		case ${2:-} in
		source) l_trace_host=${g_option_O_origin_host:-} ;;
		destination) l_trace_host=${g_option_T_target_host:-} ;;
		esac
		if [ -z "$l_trace_host" ] ||
			{ zxfer_prepare_ssh_transport &&
				zxfer_parse_ssh_host_spec "$l_trace_host" &&
				[ -n "$g_zxfer_ssh_shell_host_result" ]; }; then
			shift
			if zxfer_render_zfs_command_for_role "$@"; then
				zxfer_trace_rendered_command "$l_trace_label" "$g_zxfer_shell_command_result"
				return 0
			fi
		fi
	fi
	zxfer_record_last_command_opaque
}

################################################################################
# SSH CONTROL SOCKETS
################################################################################

# Purpose: Check that a control-socket path stays within the sun_path limit
# once ssh appends its temporary listener suffix.
# Usage: zxfer_is_ssh_control_socket_path_short_enough PATH.
zxfer_is_ssh_control_socket_path_short_enough() {
	l_socket_temp_listener_path="$1$ZXFER_SSH_CONTROL_SOCKET_TEMP_SUFFIX_SAMPLE"
	# Measure bytes rather than locale characters against sun_path's 104-byte limit.
	zxfer_lc_all_c_begin
	l_socket_path_status=0
	[ "${#l_socket_temp_listener_path}" -lt "$ZXFER_SSH_CONTROL_SOCKET_PATH_MAX" ] ||
		l_socket_path_status=1
	zxfer_lc_all_c_end
	return "$l_socket_path_status"
}

# Purpose: Create the per-run control-socket directory: the private run root,
# or a short private directory when sockets under the run root would pass the
# sun_path limit.
# Usage: zxfer_ensure_ssh_control_socket_dir, once per run; publishes
# g_zxfer_ssh_control_socket_dir_result, or returns 1. A short directory
# lies outside the run root, so this module records it in
# g_zxfer_ssh_control_socket_short_dir and zxfer_trap_exit removes it with
# zxfer_remove_ssh_control_socket_dir once the masters are closed.
zxfer_ensure_ssh_control_socket_dir() {
	g_zxfer_ssh_control_socket_dir_result=""
	zxfer_ensure_run_tmp_root || return 1
	if zxfer_is_ssh_control_socket_path_short_enough \
		"$g_zxfer_run_tmp_root/ssh-target.sock"; then
		g_zxfer_ssh_control_socket_dir_result=$g_zxfer_run_tmp_root
		return 0
	fi

	# A long TMPDIR pushes the run root past the ~104-byte sun_path limit, so
	# the sockets get one private 0700 directory under the default temp root
	# instead. That root may be a shared sticky /tmp, where another local
	# user could create a predictable name first, so mktemp picks a random
	# one.
	zxfer_find_default_tmpdir || return 1
	l_socket_short_dir=$(umask 077 && exec mktemp -d \
		"$g_zxfer_temp_root_candidate_result/zxfer.ssh.XXXXXX" 2>/dev/null) ||
		return 1
	# Only a direct child name from the template is ours; anything else is left alone.
	case $l_socket_short_dir in
	"$g_zxfer_temp_root_candidate_result"/zxfer.ssh.?*)
		l_socket_short_suffix=${l_socket_short_dir#"$g_zxfer_temp_root_candidate_result"/zxfer.ssh.}
		case $l_socket_short_suffix in
		*/* | *"$ZXFER_LF"*) return 1 ;;
		esac
		;;
	*) return 1 ;;
	esac
	if ! zxfer_is_ssh_control_socket_path_short_enough \
		"$l_socket_short_dir/ssh-target.sock"; then
		rmdir "$l_socket_short_dir" 2>/dev/null || :
		return 1
	fi
	g_zxfer_ssh_control_socket_short_dir=$l_socket_short_dir
	zxfer_echoV "Ignoring TMPDIR ${TMPDIR:-} for ssh control sockets; using shorter socket root $l_socket_short_dir."
	g_zxfer_ssh_control_socket_dir_result=$l_socket_short_dir
}

# Purpose: Remove the short control-socket directory once the masters are
# closed.
# Usage: zxfer_remove_ssh_control_socket_dir; called by zxfer_trap_exit after
# zxfer_close_all_ssh_control_sockets. Sockets under the run root need nothing
# here. The removal is not recursive: it unlinks the two role sockets and
# ssh's temporary listener names, then removes the empty directory. Returns 1,
# keeping the handle, when that fails or the path is no longer a real
# directory that this module named.
zxfer_remove_ssh_control_socket_dir() {
	l_socket_remove_dir=${g_zxfer_ssh_control_socket_short_dir:-}
	[ -n "$l_socket_remove_dir" ] || return 0
	case ${l_socket_remove_dir##*/} in
	zxfer.ssh.?*) ;;
	*) return 1 ;;
	esac
	if [ -e "$l_socket_remove_dir" ] || [ -L "$l_socket_remove_dir" ]; then
		[ -d "$l_socket_remove_dir" ] && [ ! -L "$l_socket_remove_dir" ] ||
			return 1
		# ssh binds each master at SOCKET.<random>, links SOCKET to it and
		# unlinks the temporary name; an interrupted open can leave it.
		rm -f "$l_socket_remove_dir/ssh-origin.sock" \
			"$l_socket_remove_dir/ssh-target.sock" \
			"$l_socket_remove_dir"/ssh-*.sock.* 2>/dev/null
		rmdir "$l_socket_remove_dir" 2>/dev/null || return 1
	fi
	g_zxfer_ssh_control_socket_short_dir=""
}

# Purpose: Wait for started control-master opens and fail closed if any
# failed.
# Usage: zxfer_wait_for_ssh_control_masters "ROLE:PID..."; a role whose ssh
# failed forgets its socket (ssh printed its own diagnostic, and no master is
# left to close), then the first such role throws.
zxfer_wait_for_ssh_control_masters() {
	l_wait_failed_role=""
	for l_wait_entry in $1; do
		l_wait_status=0
		wait "${l_wait_entry#*:}" || l_wait_status=$?
		zxfer_unregister_cleanup_pid "${l_wait_entry#*:}"
		[ "$l_wait_status" -ne 0 ] || continue
		if [ "${l_wait_entry%%:*}" = origin ]; then
			g_ssh_origin_control_socket=""
		else
			g_ssh_target_control_socket=""
		fi
		[ -n "$l_wait_failed_role" ] || l_wait_failed_role=${l_wait_entry%%:*}
	done
	[ -z "$l_wait_failed_role" ] ||
		zxfer_throw_error "Error creating ssh control socket for $l_wait_failed_role host."
}

# Purpose: Open the control master of each remote role before its first
# remote command, so every remote command of the run multiplexes over it.
# Usage: zxfer_open_ssh_control_sockets; called by
# zxfer_prepare_remote_host_connections once ssh is resolved, never in a dry
# run. A role that already has a socket keeps it, and a -T spec equal to the
# -O spec shares the origin master. Under BatchMode=yes two masters handshake
# concurrently; otherwise ssh may prompt, so they open one at a time. Any
# failure throws once every started open has finished.
zxfer_open_ssh_control_sockets() {
	zxfer_prepare_ssh_transport ||
		zxfer_throw_error "$g_zxfer_ssh_transport_error"
	l_open_concurrent=0
	case $ZXFER_LF$g_zxfer_ssh_policy_options$ZXFER_LF in
	*"${ZXFER_LF}BatchMode=yes$ZXFER_LF"*) l_open_concurrent=1 ;;
	esac
	l_open_dir=""
	l_open_started=""
	for l_open_role in origin target; do
		if [ "$l_open_role" = origin ]; then
			l_open_host=${g_option_O_origin_host:-}
			l_open_socket=${g_ssh_origin_control_socket:-}
		else
			l_open_host=${g_option_T_target_host:-}
			l_open_socket=${g_ssh_target_control_socket:-}
		fi
		[ -n "$l_open_host" ] || continue
		if [ "${g_ssh_supports_control_sockets:-0}" -ne 1 ]; then
			zxfer_echoV "ssh client does not support control sockets; continuing without connection reuse for $l_open_role host."
			continue
		fi
		# A -T spec equal to the -O spec multiplexes through the origin master.
		if [ "$l_open_role" = target ] &&
			[ "$l_open_host" = "${g_option_O_origin_host:-}" ]; then
			continue
		fi
		[ -z "$l_open_socket" ] || continue

		# Both roles share one directory, checked once.
		if [ -z "$l_open_dir" ]; then
			zxfer_ensure_ssh_control_socket_dir ||
				zxfer_throw_error "Error creating temporary directory for ssh control socket."
			l_open_dir=$g_zxfer_ssh_control_socket_dir_result
		fi
		l_open_socket="$l_open_dir/ssh-$l_open_role.sock"
		# Only this run writes the private socket directory, so a path that
		# already exists is not a socket zxfer can trust.
		if [ -e "$l_open_socket" ] || [ -L "$l_open_socket" ]; then
			zxfer_throw_error "Error creating ssh control socket for $l_open_role host."
		fi
		if ! zxfer_parse_ssh_host_spec "$l_open_host" ||
			[ -z "$g_zxfer_ssh_shell_host_result" ]; then
			[ -z "$g_zxfer_ssh_shell_context_error_result" ] ||
				printf '%s\n' "$g_zxfer_ssh_shell_context_error_result" >&2
			zxfer_throw_error "Error creating ssh control socket for $l_open_role host."
		fi
		# The whole host spec, wrapper tokens included, follows the ssh options.
		zxfer_split_begin "$ZXFER_LF"
		# shellcheck disable=SC2086 # Checked single-line policy and host tokens.
		set -- "$g_cmd_ssh" $g_zxfer_ssh_policy_options -M -S "$l_open_socket" -fN \
			$g_zxfer_ssh_host_spec_tokens_result
		zxfer_split_end
		zxfer_record_last_command_argv "$@"
		if [ "${g_option_V_very_verbose:-0}" -eq 1 ]; then
			zxfer_get_remote_command_context_label_into_result "$l_open_host"
			zxfer_render_command_for_report_into_result "" "$@" || :
			zxfer_echoV "Opening ssh control socket [$g_zxfer_remote_command_context_label_result]: $g_zxfer_rendered_report_command_result"
		fi
		# Record the socket before ssh starts, so trap cleanup also closes a
		# master that comes up after an interrupt.
		if [ "$l_open_role" = origin ]; then
			g_ssh_origin_control_socket=$l_open_socket
		else
			g_ssh_target_control_socket=$l_open_socket
		fi
		"$@" &
		l_open_pid=$!
		zxfer_register_cleanup_pid "$l_open_pid" \
			"ssh control master open" || :
		l_open_started="$l_open_started $l_open_role:$l_open_pid"
		if [ "$l_open_concurrent" -eq 0 ]; then
			zxfer_wait_for_ssh_control_masters "$l_open_started"
			l_open_started=""
		fi
	done
	zxfer_wait_for_ssh_control_masters "$l_open_started"
}

# Purpose: Close one role's ssh control socket and forget it.
# Usage: zxfer_close_ssh_control_socket_for_role origin|target; returns 0 when
# nothing is open or the master is already gone. A failed close keeps the role
# state so trap cleanup reports it instead of claiming a clean run. The socket
# path goes with its directory, which trap cleanup removes next (the run root,
# or zxfer_remove_ssh_control_socket_dir).
zxfer_close_ssh_control_socket_for_role() {
	l_close_role=$1
	case $l_close_role in
	origin)
		l_close_host_spec=${g_option_O_origin_host:-}
		l_close_socket=${g_ssh_origin_control_socket:-}
		;;
	target)
		l_close_host_spec=${g_option_T_target_host:-}
		l_close_socket=${g_ssh_target_control_socket:-}
		;;
	*) return 1 ;;
	esac
	[ -n "$l_close_host_spec" ] && [ -n "$l_close_socket" ] || return 0

	if ! zxfer_prepare_ssh_transport; then
		printf '%s\n' "${g_zxfer_ssh_transport_error:-Error closing $l_close_role ssh control socket.}" >&2
		return 1
	fi
	if ! zxfer_parse_ssh_host_spec "$l_close_host_spec" ||
		[ -z "$g_zxfer_ssh_shell_host_result" ]; then
		printf '%s\n' "${g_zxfer_ssh_shell_context_error_result:-Error closing $l_close_role ssh control socket.}" >&2
		return 1
	fi

	# The whole host spec, wrapper tokens included, follows the ssh options.
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Checked single-line policy and host tokens.
	set -- "$g_cmd_ssh" $g_zxfer_ssh_policy_options -S "$l_close_socket" \
		-O exit $g_zxfer_ssh_host_spec_tokens_result
	zxfer_split_end
	zxfer_record_last_command_argv "$@"
	if [ "${g_option_V_very_verbose:-0}" -eq 1 ]; then
		zxfer_render_shell_command_from_argv "$@"
		zxfer_echoV "Closing $l_close_role ssh control socket: $g_zxfer_shell_command_result"
	fi
	# shellcheck disable=SC2069 # Capture ssh stderr on stdout and discard stdout.
	if ! l_close_stderr=$("$@" 2>&1 >/dev/null); then
		# Only a connect failure on the control socket itself means the master
		# is already gone; any other failure keeps the role handle and fails.
		case $l_close_stderr in
		*"Control socket connect("*"): No such file or directory"* | \
			*"Control socket connect("*"): Connection refused"* | \
			*"Control socket connect("*"): Connection reset by peer"* | \
			*"Control socket connect("*"): Broken pipe"*) ;;
		*)
			printf '%s\n' "${l_close_stderr:-Error closing $l_close_role ssh control socket.}" >&2
			return 1
			;;
		esac
	fi
	if [ "$l_close_role" = origin ]; then
		g_ssh_origin_control_socket=""
	else
		g_ssh_target_control_socket=""
	fi
}

# Purpose: Close both roles' ssh control sockets.
# Usage: zxfer_close_all_ssh_control_sockets; tries both and returns the first
# failure status.
zxfer_close_all_ssh_control_sockets() {
	l_close_all_status=0
	for l_close_all_role in origin target; do
		zxfer_close_ssh_control_socket_for_role "$l_close_all_role" && continue
		l_close_all_role_status=$?
		[ "$l_close_all_status" -ne 0 ] || l_close_all_status=$l_close_all_role_status
	done
	return "$l_close_all_status"
}

################################################################################
# REMOTE CAPABILITY NEGOTIATION / TOOL RESOLUTION
################################################################################

# Purpose: Reset the capability tables, probe results and endpoint contexts.
# Usage: Called by zxfer_reset_session_state. g_origin_cmd_zfs and
# g_target_cmd_zfs copy g_cmd_zfs, which stays empty until
# zxfer_init_session_environment resolves it.
zxfer_reset_remote_host_state() {
	g_zxfer_remote_os_cache=""
	g_zxfer_remote_tool_cache=""
	g_zxfer_remote_capability_tool_status_result=""
	g_zxfer_remote_capability_tool_path_result=""
	g_zxfer_remote_capability_requested_tools_result=""
	g_zxfer_remote_capability_probe_script_result=""
	g_zxfer_os_result=""
	g_zxfer_resolved_cli_command_result=""
	g_zxfer_remote_probe_stdout=""
	g_zxfer_remote_probe_stderr=""
	g_zxfer_remote_probe_stderr_file=""
	g_zxfer_remote_probe_capture_failed=0
	g_destination_operating_system=""
	g_origin_cmd_zfs=$g_cmd_zfs
	g_target_cmd_zfs=$g_cmd_zfs
}

################################################################################
# TOOL SCOPE
################################################################################

# Purpose: Decide whether the active options permit the clean recursive no-op
# proof before full source discovery.
# Usage: zxfer_fast_recursive_noop_options_are_eligible; shared by the origin
# tool scope and snapshot discovery so the safety gates live in one place.
zxfer_fast_recursive_noop_options_are_eligible() {
	[ "${g_option_T_target_host:-}" = "" ] || return 1
	[ "${g_option_R_recursive:-}" != "" ] || return 1
	[ "${g_option_s_make_snapshot:-0}" -eq 0 ] || return 1
	[ "${g_option_m_migrate:-0}" -eq 0 ] || return 1
	[ "${g_option_P_transfer_property:-0}" -eq 0 ] || return 1
	[ -z "${g_option_o_override_property:-}" ] || return 1
	[ "${g_option_e_restore_property_mode:-0}" -eq 0 ] || return 1
	[ "${g_option_k_backup_property_mode:-0}" -eq 0 ] || return 1

	return 0
}

# Purpose: Work out which helpers one capability probe asks a host about.
# Usage: zxfer_get_remote_capability_requested_tools_for_host HOST_SPEC [TOOL];
# publishes the space-separated list in
# g_zxfer_remote_capability_requested_tools_result. The list starts with zfs.
# The -O host adds parallel (-j above 1, unless the fast no-op proof runs
# instead), cat (-e) and the compression command (-z); the -T host adds cat
# (-k) and the decompression command (-z); a host that is both gets the union.
# A TOOL outside that scope narrows the list to "zfs TOOL".
zxfer_get_remote_capability_requested_tools_for_host() {
	l_scope_host=$1
	l_scope_tool=${2:-}
	l_scope_candidates=""

	# A compression command's helper is its first token, split as
	# zxfer_resolve_cli_command_safe splits it; a command it would reject adds
	# nothing.
	if [ -n "${g_option_O_origin_host:-}" ] && [ "$l_scope_host" = "$g_option_O_origin_host" ]; then
		if [ "${g_option_j_jobs:-1}" -gt 1 ] &&
			! zxfer_fast_recursive_noop_options_are_eligible; then
			l_scope_candidates="$l_scope_candidates parallel"
		fi
		[ "${g_option_e_restore_property_mode:-0}" -ne 1 ] ||
			l_scope_candidates="$l_scope_candidates cat"
		if [ "${g_option_z_compress:-0}" -eq 1 ] && [ -n "${g_cmd_compress:-}" ] &&
			zxfer_check_literal_token_string "$g_cmd_compress"; then
			l_scope_candidates="$l_scope_candidates ${g_zxfer_split_tokens_result%%"$ZXFER_LF"*}"
		fi
	fi
	if [ -n "${g_option_T_target_host:-}" ] && [ "$l_scope_host" = "$g_option_T_target_host" ]; then
		[ "${g_option_k_backup_property_mode:-0}" -ne 1 ] ||
			l_scope_candidates="$l_scope_candidates cat"
		if [ "${g_option_z_compress:-0}" -eq 1 ] && [ -n "${g_cmd_decompress:-}" ] &&
			zxfer_check_literal_token_string "$g_cmd_decompress"; then
			l_scope_candidates="$l_scope_candidates ${g_zxfer_split_tokens_result%%"$ZXFER_LF"*}"
		fi
	fi
	zxfer_split_begin
	# shellcheck disable=SC2086 # Space-separated tool names.
	set -- $l_scope_candidates
	zxfer_split_end

	g_zxfer_remote_capability_requested_tools_result=zfs
	for l_scope_candidate in "$@"; do
		case $l_scope_candidate in
		'' | -*) continue ;;
		esac
		case " $g_zxfer_remote_capability_requested_tools_result " in
		*" $l_scope_candidate "*) ;;
		*) g_zxfer_remote_capability_requested_tools_result="$g_zxfer_remote_capability_requested_tools_result $l_scope_candidate" ;;
		esac
	done
	case $l_scope_tool in
	'' | -*) return 0 ;;
	esac
	case " $g_zxfer_remote_capability_requested_tools_result " in
	*" $l_scope_tool "*) ;;
	*) g_zxfer_remote_capability_requested_tools_result="zfs $l_scope_tool" ;;
	esac
}

################################################################################
# CAPABILITY PROBE AND APPEND-ONLY CACHE
################################################################################

# Purpose: Look up HOST's cached operating system in g_zxfer_remote_os_cache.
# Usage: zxfer_lookup_remote_cached_os HOST; publishes g_zxfer_os_result, or
# returns 1 when HOST has no cached OS.
zxfer_lookup_remote_cached_os() {
	g_zxfer_os_result=""
	[ -n "$1" ] || return 1
	l_os_entry=$ZXFER_LF${g_zxfer_remote_os_cache:-}$ZXFER_LF
	case $l_os_entry in
	*"$ZXFER_LF$1$ZXFER_TAB"*) ;;
	*) return 1 ;;
	esac
	l_os_entry=${l_os_entry#*"$ZXFER_LF$1$ZXFER_TAB"}
	l_os_entry=${l_os_entry%%"$ZXFER_LF"*}
	[ -n "$l_os_entry" ] || return 1
	g_zxfer_os_result=$l_os_entry
}

# Purpose: Look up one cached tool record for HOST in
# g_zxfer_remote_tool_cache.
# Usage: zxfer_lookup_remote_cached_tool HOST TOOL; publishes
# g_zxfer_remote_capability_tool_status_result and
# g_zxfer_remote_capability_tool_path_result (empty unless the status is 0),
# or returns 1 when (HOST, TOOL) has no complete record.
zxfer_lookup_remote_cached_tool() {
	g_zxfer_remote_capability_tool_status_result=""
	g_zxfer_remote_capability_tool_path_result=""
	[ -n "$1" ] && [ -n "$2" ] || return 1
	l_tool_entry=$ZXFER_LF${g_zxfer_remote_tool_cache:-}$ZXFER_LF
	case $l_tool_entry in
	*"$ZXFER_LF$1$ZXFER_TAB$2$ZXFER_TAB"*) ;;
	*) return 1 ;;
	esac
	l_tool_entry=${l_tool_entry#*"$ZXFER_LF$1$ZXFER_TAB$2$ZXFER_TAB"}
	l_tool_entry=${l_tool_entry%%"$ZXFER_LF"*}
	case $l_tool_entry in
	*"$ZXFER_TAB"*) ;;
	*) return 1 ;;
	esac
	g_zxfer_remote_capability_tool_status_result=${l_tool_entry%%"$ZXFER_TAB"*}
	g_zxfer_remote_capability_tool_path_result=${l_tool_entry#*"$ZXFER_TAB"}
}

# Purpose: Validate one V2 capability wire response and append any new OS and
# tool records for HOST to g_zxfer_remote_os_cache and
# g_zxfer_remote_tool_cache.
# Usage: zxfer_parse_remote_capability_response HOST RESPONSE [TOOLS]; returns
# 1 without mutating either cache unless HOST is single-line and RESPONSE is
# the V2 header, a non-empty single-line os line, well-formed tool records
# that name each tool at most once and include every space-separated tool in
# TOOLS (default "zfs"), then a final "end" line.
zxfer_parse_remote_capability_response() {
	l_parse_host=$1
	[ -n "$l_parse_host" ] && zxfer_value_is_single_line "$l_parse_host" || return 1

	# Allow one trailing newline, then walk the lines into scratch before
	# committing anything to the shared caches.
	l_parse_os=""
	l_parse_seen_tools=""
	l_parse_new_tools=""
	l_parse_rest=${2%"$ZXFER_LF"}$ZXFER_LF
	l_parse_line_number=0
	l_parse_end_seen=0
	while [ -n "$l_parse_rest" ]; do
		l_parse_line=${l_parse_rest%%"$ZXFER_LF"*}
		l_parse_rest=${l_parse_rest#*"$ZXFER_LF"}
		l_parse_line_number=$((l_parse_line_number + 1))
		case $l_parse_line_number:$l_parse_line in
		1:ZXFER_REMOTE_CAPS_V2) continue ;;
		2:os"$ZXFER_TAB"?*)
			l_parse_os=${l_parse_line#os"$ZXFER_TAB"}
			zxfer_value_is_single_line "$l_parse_os" || return 1
			continue
			;;
		1:* | 2:*) return 1 ;;
		esac
		# Nothing may follow the end line.
		[ "$l_parse_end_seen" -eq 0 ] || return 1
		if [ "$l_parse_line" = end ]; then
			l_parse_end_seen=1
			continue
		fi

		# A record is exactly "tool<TAB>NAME<TAB>STATUS<TAB>PATH", where PATH
		# is "-" unless STATUS is 0.
		case $l_parse_line in
		tool"$ZXFER_TAB"*"$ZXFER_TAB"*"$ZXFER_TAB"*) ;;
		*) return 1 ;;
		esac
		l_parse_fields=${l_parse_line#tool"$ZXFER_TAB"}
		l_parse_tool=${l_parse_fields%%"$ZXFER_TAB"*}
		l_parse_fields=${l_parse_fields#*"$ZXFER_TAB"}
		l_parse_status=${l_parse_fields%%"$ZXFER_TAB"*}
		l_parse_path=${l_parse_fields#*"$ZXFER_TAB"}
		[ -n "$l_parse_tool" ] || return 1
		zxfer_value_is_single_line "$l_parse_tool" || return 1
		zxfer_is_uint "$l_parse_status" || return 1
		# A tab left in PATH means a fifth field.
		zxfer_value_is_single_line "$l_parse_path" || return 1
		if [ "$l_parse_status" -eq 0 ]; then
			[ "$l_parse_path" != "-" ] || return 1
			zxfer_validate_resolved_tool_path "$l_parse_path" "$l_parse_tool" ||
				return 1
			l_parse_path=$g_zxfer_required_tool_result
		else
			[ "$l_parse_path" = "-" ] || return 1
			l_parse_path=""
		fi
		# Each tool may appear only once in one response.
		case $ZXFER_LF$l_parse_seen_tools$ZXFER_LF in
		*"$ZXFER_LF$l_parse_tool$ZXFER_LF"*) return 1 ;;
		esac
		l_parse_seen_tools=${l_parse_seen_tools:+$l_parse_seen_tools$ZXFER_LF}$l_parse_tool
		case $ZXFER_LF${g_zxfer_remote_tool_cache:-}$ZXFER_LF in
		*"$ZXFER_LF$l_parse_host$ZXFER_TAB$l_parse_tool$ZXFER_TAB"*) continue ;;
		esac
		l_parse_new_tools=${l_parse_new_tools:+$l_parse_new_tools$ZXFER_LF}$l_parse_host$ZXFER_TAB$l_parse_tool$ZXFER_TAB$l_parse_status$ZXFER_TAB$l_parse_path
	done
	[ "$l_parse_end_seen" -eq 1 ] || return 1

	# Every requested tool (default zfs) needs a record, so a truncated
	# response fails before mutating either cache.
	zxfer_split_begin
	# shellcheck disable=SC2086 # Space-separated tool names.
	set -- ${3:-zfs}
	zxfer_split_end
	[ "$#" -gt 0 ] || return 1
	for l_parse_tool in "$@"; do
		case $ZXFER_LF$l_parse_seen_tools$ZXFER_LF in
		*"$ZXFER_LF$l_parse_tool$ZXFER_LF"*) ;;
		*) return 1 ;;
		esac
	done

	# Append-only commit: preserve any OS or tool already cached for HOST.
	case $ZXFER_LF${g_zxfer_remote_os_cache:-}$ZXFER_LF in
	*"$ZXFER_LF$l_parse_host$ZXFER_TAB"*) ;;
	*) g_zxfer_remote_os_cache=${g_zxfer_remote_os_cache:+$g_zxfer_remote_os_cache$ZXFER_LF}$l_parse_host$ZXFER_TAB$l_parse_os ;;
	esac
	[ -z "$l_parse_new_tools" ] ||
		g_zxfer_remote_tool_cache=${g_zxfer_remote_tool_cache:+$g_zxfer_remote_tool_cache$ZXFER_LF}$l_parse_new_tools
}

# Purpose: Render the capability probe script for a tool list.
# Usage: zxfer_build_remote_capability_probe_script TOOLS; prints the readable
# script, one command per line and each ending in ";", and publishes its
# transport form in g_zxfer_remote_capability_probe_script_result: the
# nonblank lines joined by spaces, so a csh login shell gets one physical
# line. TOOLS is space-separated. Returns 1 when the secure PATH holds a
# control byte, so joining lines can never rewrite trusted configuration.
zxfer_build_remote_capability_probe_script() {
	g_zxfer_remote_capability_probe_script_result=""
	l_probe_path=${g_zxfer_secure_path:-$ZXFER_DEFAULT_SECURE_PATH}
	zxfer_value_is_single_line "$l_probe_path" || return 1
	zxfer_escape_single_quotes_into_result "$l_probe_path"
	l_probe_path=$g_zxfer_escaped_single_quotes_result

	zxfer_split_begin
	# shellcheck disable=SC2086 # Space-separated tool names.
	set -- ${1:-zfs}
	zxfer_split_end
	l_probe_tools=""
	for l_probe_tool in "$@"; do
		zxfer_escape_single_quotes_into_result "$l_probe_tool"
		l_probe_tools="$l_probe_tools${l_probe_tools:+ }'$g_zxfer_escaped_single_quotes_result'"
	done

	while IFS= read -r l_probe_line; do
		printf '%s\n' "$l_probe_line"
		[ -n "$l_probe_line" ] || continue
		g_zxfer_remote_capability_probe_script_result=$g_zxfer_remote_capability_probe_script_result${g_zxfer_remote_capability_probe_script_result:+ }$l_probe_line
	done <<-EOF
		PATH='$l_probe_path';
		export PATH;

		l_os=\$(uname 2>/dev/null) || exit \$?;
		printf '%s\n' 'ZXFER_REMOTE_CAPS_V2';
		printf '%s\t%s\n' 'os' "\$l_os";

		for l_tool in $l_probe_tools; do
		  [ -n "\$l_tool" ] || continue;
		  l_path=\$(command -v "\$l_tool" 2>/dev/null);
		  l_status=\$?;
		  if [ "\$l_status" -eq 0 ]; then
		    printf '%s\t%s\t0\t%s\n' 'tool' "\$l_tool" "\$l_path";
		  elif [ "\$l_status" -eq 1 ]; then
		    printf '%s\t%s\t1\t-\n' 'tool' "\$l_tool";
		  else
		    printf '%s\t%s\t%s\t-\n' 'tool' "\$l_tool" "\$l_status";
		  fi;
		done;

		printf '%s\n' 'end';
	EOF
}

# Purpose: Run one remote probe command and capture its output in this shell.
# Usage: zxfer_capture_remote_probe_output HOST_SPEC REMOTE_CMD [PROFILE_SIDE]
# [STDOUT_FILE]; an allocated private file captures metadata without retaining
# stdout in memory and leaves g_zxfer_remote_probe_stdout empty. Otherwise
# publishes that string result with trailing newlines dropped. Returns the
# remote status and publishes g_zxfer_remote_probe_stderr. When the staged
# stderr cannot be read it drops stdout, sets
# g_zxfer_remote_probe_capture_failed=1 and returns the read status. The ssh
# argv becomes the failure report's last command. An invalid ssh policy or
# host spec, or a missing ssh, throws.
zxfer_capture_remote_probe_output() {
	g_zxfer_remote_probe_stdout=""
	g_zxfer_remote_probe_stderr=""
	g_zxfer_remote_probe_capture_failed=0
	# ssh runs in the substitution's subshell below, so count it here. Record
	# mode prepares the transport and renders the argv in this shell: a bad
	# policy or host spec throws here, where the report reaches the operator,
	# not in the subshell with stderr redirected, and the argv becomes the
	# report's last command.
	zxfer_profile_record_ssh_invocation "$1" "${3:-}"
	zxfer_ssh_shell_command_for_host record "$1" "$2" "${3:-}" || return
	zxfer_ensure_runtime_artifact_file "${g_zxfer_remote_probe_stderr_file:-}" \
		remote-probe-stderr ||
		zxfer_throw_error "Error creating temporary file." "$?"
	g_zxfer_remote_probe_stderr_file=$g_zxfer_runtime_artifact_path_result
	zxfer_write_runtime_artifact_file "$g_zxfer_remote_probe_stderr_file" "" ||
		zxfer_throw_error "Error creating temporary file." "$?"
	l_probe_stderr_file=$g_zxfer_remote_probe_stderr_file
	if [ "${g_option_V_very_verbose:-0}" -eq 1 ]; then
		zxfer_get_remote_command_context_label_into_result "$1" "${3:-}"
		zxfer_echoV "Running remote probe [$g_zxfer_remote_command_context_label_result]: $2"
	fi
	l_probe_status=0
	if [ -n "${4:-}" ]; then
		# Metadata reads stay file-backed; ordinary capability probes retain
		# their string result and trailing-newline behavior.
		# Keep invocation scratch and its profiling increments in the same
		# subshell as string capture; the parent already recorded this call.
		(zxfer_ssh_shell_command_for_host run_quiet "$1" "$2" "${3:-}" \
			>|"$4" 2>|"$l_probe_stderr_file") || l_probe_status=$?
	else
		g_zxfer_remote_probe_stdout=$(zxfer_ssh_shell_command_for_host \
			run_quiet "$1" "$2" "${3:-}" 2>|"$l_probe_stderr_file") || l_probe_status=$?
	fi

	# The run root owns the file; an empty capture needs no read.
	[ -s "$l_probe_stderr_file" ] || return "$l_probe_status"
	zxfer_read_runtime_artifact_file "$l_probe_stderr_file" || {
		l_probe_status=$?
		g_zxfer_remote_probe_capture_failed=1
		g_zxfer_remote_probe_stdout=""
		g_zxfer_remote_probe_stderr="Failed to read remote probe stderr capture from local staging."
		return "$l_probe_status"
	}
	g_zxfer_remote_probe_stderr=$g_zxfer_runtime_artifact_read_result
	return "$l_probe_status"
}

# Purpose: Print the last remote probe's stderr, or a default message.
# Usage: zxfer_emit_remote_probe_failure_message [DEFAULT_MESSAGE]; prints
# nothing when both are empty.
zxfer_emit_remote_probe_failure_message() {
	l_default_message=${1:-}

	if [ -n "${g_zxfer_remote_probe_stderr:-}" ]; then
		printf '%s\n' "$g_zxfer_remote_probe_stderr"
		return 0
	fi
	[ -z "$l_default_message" ] || printf '%s\n' "$l_default_message"
}

# Purpose: Run a one-line script on a host under the secure PATH.
# Usage: zxfer_run_remote_probe_script HOST_SPEC PROFILE_SIDE SCRIPT; returns
# the status and results of zxfer_capture_remote_probe_output.
zxfer_run_remote_probe_script() {
	zxfer_escape_single_quotes_into_result "${g_zxfer_secure_path:-$ZXFER_DEFAULT_SECURE_PATH}"
	zxfer_build_remote_sh_c_command \
		"PATH='$g_zxfer_escaped_single_quotes_result'; export PATH; $3"
	zxfer_capture_remote_probe_output "$1" "$g_zxfer_shell_command_result" "$2"
}

# Purpose: Probe a host live for its capabilities and append validated records
# to the capability tables.
# Usage: zxfer_fetch_remote_host_capabilities_live HOST_SPEC PROFILE_SIDE TOOLS
# [QUIET]; a failed probe prints its stderr unless QUIET is 1, and returns 1; a
# malformed response returns 1 silently without mutating the caches.
zxfer_fetch_remote_host_capabilities_live() {
	zxfer_build_remote_capability_probe_script "$3" >/dev/null || return 1
	zxfer_build_remote_sh_c_command \
		"$g_zxfer_remote_capability_probe_script_result"
	if ! zxfer_capture_remote_probe_output "$1" "$g_zxfer_shell_command_result" "$2"; then
		[ "${4:-0}" -eq 1 ] || zxfer_emit_remote_probe_failure_message >&2
		return 1
	fi
	zxfer_parse_remote_capability_response "$1" "$g_zxfer_remote_probe_stdout" "$3" ||
		return 1
}

# Purpose: Ensure HOST's OS and requested tools are cached in memory, probing
# only missing tools (or all requested tools when OS is not yet cached).
# Usage: zxfer_ensure_remote_host_capabilities HOST_SPEC [source|destination]
# [TOOL [QUIET]]; the scope comes from
# zxfer_get_remote_capability_requested_tools_for_host. Returns non-zero when
# probing or validation fails, so callers can fall back to direct probes.
zxfer_ensure_remote_host_capabilities() {
	l_caps_host=$1
	l_caps_side=${2:-}
	l_caps_quiet=${4:-0}
	[ -n "$l_caps_host" ] && zxfer_value_is_single_line "$l_caps_host" || return 1
	case $l_caps_side in
	source | destination | '') ;;
	*) return 1 ;;
	esac
	zxfer_get_remote_capability_requested_tools_for_host "$l_caps_host" "${3:-}"
	l_caps_tools=$g_zxfer_remote_capability_requested_tools_result

	# Check whether HOST already has its OS and every requested tool cached;
	# an incremental miss probes only the missing tools and appends them.
	l_caps_has_os=0
	! zxfer_lookup_remote_cached_os "$l_caps_host" || l_caps_has_os=1
	l_caps_missing_tools=""
	zxfer_split_begin
	# shellcheck disable=SC2086 # Space-separated tool names.
	set -- $l_caps_tools
	zxfer_split_end
	for l_caps_tool in "$@"; do
		if [ "$l_caps_has_os" -eq 0 ] ||
			! zxfer_lookup_remote_cached_tool "$l_caps_host" "$l_caps_tool"; then
			l_caps_missing_tools=${l_caps_missing_tools:+$l_caps_missing_tools }$l_caps_tool
		fi
	done

	if [ "$l_caps_has_os" -eq 1 ] && [ -z "$l_caps_missing_tools" ]; then
		g_zxfer_profile_remote_capability_bootstrap_memory=$((g_zxfer_profile_remote_capability_bootstrap_memory + 1))
		return 0
	fi

	zxfer_fetch_remote_host_capabilities_live "$l_caps_host" "$l_caps_side" \
		"$l_caps_missing_tools" "$l_caps_quiet" || return
	g_zxfer_profile_remote_capability_bootstrap_live=$((g_zxfer_profile_remote_capability_bootstrap_live + 1))
}

# Purpose: Probe a configured -O or -T host's capabilities during startup.
# Usage: zxfer_preload_remote_host_capabilities HOST_SPEC source|destination;
# ordinary probe stderr reaches the operator only under -v or -V, while fatal
# internal errors always reach stderr and traps.
zxfer_preload_remote_host_capabilities() {
	l_preload_quiet=1
	if [ "${g_option_v_verbose:-0}" -eq 1 ] || [ "${g_option_V_very_verbose:-0}" -eq 1 ]; then
		l_preload_quiet=0
	fi
	zxfer_ensure_remote_host_capabilities "$1" "${2:-}" "" "$l_preload_quiet"
}

################################################################################
# REMOTE OS AND TOOL RESOLUTION
################################################################################

# Purpose: Find the operating system of the local host or of a remote host.
# Usage: zxfer_get_os HOST_SPEC [PROFILE_SIDE]; publishes it in
# g_zxfer_os_result and prints it. An empty HOST_SPEC runs local uname. A
# remote host answers from its capabilities, else from one direct uname probe;
# a failed probe prints its stderr and returns 1.
zxfer_get_os() {
	g_zxfer_os_result=""
	if [ -z "$1" ]; then
		g_zxfer_os_result=$(uname) || return
	elif zxfer_ensure_remote_host_capabilities "$1" "${2:-}" &&
		zxfer_lookup_remote_cached_os "$1"; then
		:
	elif zxfer_run_remote_probe_script "$1" "${2:-}" "uname 2>/dev/null"; then
		g_zxfer_os_result=${g_zxfer_remote_probe_stdout%%"$ZXFER_LF"*}
		[ -n "$g_zxfer_os_result" ] || return 1
	else
		zxfer_emit_remote_probe_failure_message
		return 1
	fi
	printf '%s\n' "$g_zxfer_os_result"
}

# Purpose: Resolve a CLI command's first token, on the local secure PATH or on
# a remote host, and requote the command around the resolved path.
# Usage: zxfer_resolve_cli_command_safe HOST_SPEC STRING [LABEL]
# [PROFILE_SIDE]; an empty HOST_SPEC resolves locally. Publishes the command,
# each token single-quoted, in g_zxfer_resolved_cli_command_result, or
# returns 1 with the operator message there.
zxfer_resolve_cli_command_safe() {
	l_cli_label=${3:-command}
	if ! zxfer_check_literal_token_string "$2" "$l_cli_label"; then
		g_zxfer_resolved_cli_command_result=$g_zxfer_literal_token_error_result
		return 1
	fi
	l_cli_tokens=$g_zxfer_split_tokens_result
	if [ -z "$l_cli_tokens" ]; then
		g_zxfer_resolved_cli_command_result="Required dependency \"$l_cli_label\" must not be empty or whitespace-only."
		return 1
	fi
	if [ -n "$1" ]; then
		zxfer_resolve_remote_required_tool "$1" "${l_cli_tokens%%"$ZXFER_LF"*}" \
			"$l_cli_label" "${4:-}"
	else
		zxfer_find_required_tool "${l_cli_tokens%%"$ZXFER_LF"*}" "$l_cli_label"
	fi || {
		g_zxfer_resolved_cli_command_result=$g_zxfer_required_tool_result
		return 1
	}

	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # One checked token per line.
	set -- $l_cli_tokens
	zxfer_split_end
	shift
	zxfer_render_shell_command_from_argv "$g_zxfer_required_tool_result" "$@"
	g_zxfer_resolved_cli_command_result=$g_zxfer_shell_command_result
}

# Purpose: Resolve one helper on a remote host to its absolute path.
# Usage: zxfer_resolve_remote_required_tool HOST_SPEC TOOL [LABEL]
# [PROFILE_SIDE]; publishes the path in g_zxfer_required_tool_result, or
# returns 1 with the operator message there. The capability record answers;
# a tool without one gets one direct probe.
zxfer_resolve_remote_required_tool() {
	l_tool_host=$1
	l_tool_name=$2
	l_tool_label=${3:-$2}
	l_tool_side=${4:-}
	g_zxfer_required_tool_result=""
	[ -n "$l_tool_host" ] || return 1

	l_tool_found_in_cache=0
	if zxfer_ensure_remote_host_capabilities "$l_tool_host" "$l_tool_side" \
		"$l_tool_name" &&
		zxfer_lookup_remote_cached_tool "$l_tool_host" "$l_tool_name"; then
		l_tool_status=$g_zxfer_remote_capability_tool_status_result
		l_tool_found_in_cache=1
	fi
	if [ "$l_tool_found_in_cache" -eq 0 ]; then
		case $l_tool_name in
		'' | -*) l_tool_status=1 ;;
		*)
			g_zxfer_profile_remote_cli_tool_direct_probes=$((g_zxfer_profile_remote_cli_tool_direct_probes + 1))
			zxfer_escape_single_quotes_into_result "$l_tool_name"
			l_tool_probe_cmd="l_path=\$(command -v '$g_zxfer_escaped_single_quotes_result' 2>/dev/null); l_status=\$?;"
			l_tool_probe_cmd="$l_tool_probe_cmd if [ \"\$l_status\" -eq 0 ]; then printf '%s\n' \"\$l_path\";"
			l_tool_probe_cmd="$l_tool_probe_cmd elif [ \"\$l_status\" -eq 1 ]; then exit 10; else exit \"\$l_status\"; fi"
			zxfer_run_remote_probe_script "$l_tool_host" "$l_tool_side" "$l_tool_probe_cmd"
			case $? in
			0)
				zxfer_validate_resolved_tool_path "$g_zxfer_remote_probe_stdout" \
					"$l_tool_label" "host $l_tool_host"
				return
				;;
			10) l_tool_status=1 ;;
			*)
				if [ -n "${g_zxfer_remote_probe_stderr:-}" ]; then
					g_zxfer_required_tool_result=$g_zxfer_remote_probe_stderr
					return 1
				fi
				l_tool_status=2
				;;
			esac
			;;
		esac
	fi

	case $l_tool_status in
	0)
		g_zxfer_required_tool_result=$g_zxfer_remote_capability_tool_path_result
		;;
	1)
		g_zxfer_required_tool_result="Required dependency \"$l_tool_label\" not found on host $l_tool_host in secure PATH (${g_zxfer_secure_path:-$ZXFER_DEFAULT_SECURE_PATH}). Set ZXFER_SECURE_PATH/ZXFER_SECURE_PATH_APPEND for the remote host or install the binary."
		return 1
		;;
	*)
		g_zxfer_required_tool_result="Failed to query dependency \"$l_tool_label\" on host $l_tool_host."
		return 1
		;;
	esac
}
