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
# PATH SECURITY / OWNER / MODE VALIDATION
################################################################################

# Module contract:
# owns globals: the effective-UID memo g_zxfer_effective_uid; the results of
#   one metadata read (g_zxfer_path_inode_result,
#   g_zxfer_path_owner_uid_result, g_zxfer_path_link_count_result,
#   g_zxfer_path_mode_result and g_zxfer_path_permissions_result); the
#   private-directory record
#   g_zxfer_private_directory_record_result; the parent-directory,
#   symlink-refusal, and trust-check results (g_zxfer_path_parent_dir_result,
#   g_zxfer_symlink_refusal_result, g_zxfer_path_security_reason_result, and
#   g_zxfer_path_security_message_result); and the validated temp root
#   g_zxfer_temp_root_candidate_result.
# reads globals: ZXFER_TAB/ZXFER_LF from zxfer_quoting.sh.
# mutates caches: g_zxfer_effective_uid, filled once per process.
# returns via stdout: expected-owner descriptions and symlink paths. The
#   backup-metadata symlink refusal wrapper prints to stderr.
#
# Every owner, mode and inode read is one `ls -ldin` line, parsed by
# zxfer_parse_path_metadata_line. Temp roots validate once per run through
# the single-subshell check in zxfer_validate_temp_root_candidate; the
# component-walk symlink scanner only serves the cold backup-metadata and
# ZXFER_ERROR_LOG checks whose "path component ... is a symlink" errors are
# pinned public output.

# Purpose: Forget the effective-UID memo and every path-security result.
# Usage: Called by zxfer_reset_session_state, so an exported value can never
# stand in for the real effective UID.
zxfer_reset_path_security_state() {
	g_zxfer_effective_uid=""
	g_zxfer_path_inode_result=""
	g_zxfer_path_owner_uid_result=""
	g_zxfer_path_link_count_result=""
	g_zxfer_path_mode_result=""
	g_zxfer_path_permissions_result=""
	g_zxfer_private_directory_record_result=""
	g_zxfer_path_parent_dir_result=""
	g_zxfer_symlink_refusal_result=""
	g_zxfer_path_security_reason_result=""
	g_zxfer_path_security_message_result=""
	g_zxfer_temp_root_candidate_result=""
}

# Purpose: Parse one `ls -ldin` line into the path metadata results.
# Usage: zxfer_parse_path_metadata_line LINE; publishes
# g_zxfer_path_inode_result, g_zxfer_path_owner_uid_result,
# g_zxfer_path_link_count_result,
# g_zxfer_path_permissions_result (the mode string) and
# g_zxfer_path_mode_result (octal, as GNU `stat -c %a` prints it: 600, or
# 2700 when the set-group-ID bit is set), or returns 1 with every result empty.
# The line holds the fields POSIX gives `ls -l`, and GNU coreutils, FreeBSD,
# macOS, illumos and BusyBox print them alike. Only the first four are read:
# 1 the inode (-i; BusyBox and illumos pad it with blanks), 2 the mode string,
# 3 the link count and 4 the numeric owner (-n). The name comes last, so
# blanks, a leading - or a line feed in it cannot move them.
zxfer_parse_path_metadata_line() {
	g_zxfer_path_inode_result=""
	g_zxfer_path_owner_uid_result=""
	g_zxfer_path_link_count_result=""
	g_zxfer_path_mode_result=""
	g_zxfer_path_permissions_result=""
	IFS=' 	' read -r l_metadata_inode l_metadata_permissions l_metadata_links \
		l_metadata_owner l_metadata_rest <<EOF
$1
EOF
	for l_metadata_number in "$l_metadata_inode" "$l_metadata_links" \
		"$l_metadata_owner"; do
		case $l_metadata_number in
		'' | *[!0123456789]*) return 1 ;;
		esac
	done
	# A type character and nine permission characters, then at most one
	# alternate-access marker (+ for an ACL, @ for macOS extended attributes,
	# . for an SELinux context). illumos writes l instead of S for
	# set-group-ID without group execute (mandatory locking).
	case $l_metadata_permissions in
	?[-r][-w][-xsS][-r][-w][-xsSl][-r][-w][-xtT] | \
		?[-r][-w][-xsS][-r][-w][-xsSl][-r][-w][-xtT]?) ;;
	*) return 1 ;;
	esac

	# Walk the owner, group and other triplets; the special bit of each is
	# set-user-ID (4), set-group-ID (2) and sticky (1).
	l_metadata_rest=${l_metadata_permissions#?}
	l_metadata_special=0
	l_metadata_mode=""
	for l_metadata_special_bit in 4 2 1; do
		l_metadata_digit=0
		case $l_metadata_rest in r*) l_metadata_digit=4 ;; esac
		l_metadata_rest=${l_metadata_rest#?}
		case $l_metadata_rest in w*) l_metadata_digit=$((l_metadata_digit + 2)) ;; esac
		l_metadata_rest=${l_metadata_rest#?}
		case $l_metadata_rest in
		[xst]*) l_metadata_digit=$((l_metadata_digit + 1)) ;;
		esac
		case $l_metadata_rest in
		[sStTl]*) l_metadata_special=$((l_metadata_special + l_metadata_special_bit)) ;;
		esac
		l_metadata_rest=${l_metadata_rest#?}
		l_metadata_mode=$l_metadata_mode$l_metadata_digit
	done
	# Drop leading zeros as `stat -c %a` does: 0700 is 700, 0 stays 0.
	l_metadata_mode=$l_metadata_special$l_metadata_mode
	while :; do
		case $l_metadata_mode in
		0?*) l_metadata_mode=${l_metadata_mode#0} ;;
		*) break ;;
		esac
	done

	g_zxfer_path_inode_result=$l_metadata_inode
	g_zxfer_path_owner_uid_result=$l_metadata_owner
	g_zxfer_path_link_count_result=$l_metadata_links
	g_zxfer_path_mode_result=$l_metadata_mode
	g_zxfer_path_permissions_result=$l_metadata_permissions
}

# Purpose: Read one path's inode, owner, link count and mode with one `ls -ldin`.
# Usage: zxfer_read_path_metadata PATH; publishes the results of
# zxfer_parse_path_metadata_line, or returns 1 with them empty when ls fails
# or prints a line that does not parse. A symlink is described, not
# followed. ls replaces the substitution's subshell, so bash 3.2 forks once.
zxfer_read_path_metadata() {
	# A leading - would read as an ls option.
	case $1 in
	-*) l_metadata_path=./$1 ;;
	*) l_metadata_path=$1 ;;
	esac
	l_metadata_line=$(exec ls -ldin "$l_metadata_path" 2>/dev/null) ||
		l_metadata_line=""
	zxfer_parse_path_metadata_line "$l_metadata_line"
}

# Purpose: Record one real directory's inode, owner UID and mode from a single
# metadata read.
# Usage: zxfer_get_private_directory_security_record DIR; publishes
# INODE<TAB>UID<TAB>MODE in g_zxfer_private_directory_record_result, or
# returns 1 with it empty. Runtime records it when it creates the run root
# and compares a fresh one right before removing the root. The parent is
# fixed, so a device number would add nothing short of a mount at that exact
# path: a directory swapped in while the original still exists has another
# inode on the same file system.
zxfer_get_private_directory_security_record() {
	g_zxfer_private_directory_record_result=""
	[ -d "$1" ] && [ ! -L "$1" ] || return 1
	zxfer_read_path_metadata "$1" || return 1
	g_zxfer_private_directory_record_result=$g_zxfer_path_inode_result$ZXFER_TAB$g_zxfer_path_owner_uid_result$ZXFER_TAB$g_zxfer_path_mode_result
}

# Purpose: Check that one ls -l permission string describes a directory that is
# safe to share: well-formed and either free of group/other write bits or
# protected by the sticky bit.
# Usage: zxfer_validate_shared_dir_permission_string PERMS, from the temp-root
# and trusted-symlink validators; pattern match only, no spawns.
zxfer_validate_shared_dir_permission_string() {
	case $1 in
	?????????[tT]*) return 0 ;;
	?????w* | ????????w*) return 1 ;;
	??????????*) return 0 ;;
	*) return 1 ;;
	esac
}

# Purpose: Look up the effective user UID once per process.
# Usage: zxfer_get_effective_user_uid; publishes g_zxfer_effective_uid, or
# returns 1 when id is missing or prints anything but a number. Call it
# outside $(...) so later checks reuse the memo.
zxfer_get_effective_user_uid() {
	[ -z "${g_zxfer_effective_uid:-}" ] || return 0
	l_effective_uid_output=$(exec id -u 2>/dev/null) || return 1
	case $l_effective_uid_output in
	'' | *[!0123456789]*) return 1 ;;
	esac
	g_zxfer_effective_uid=$l_effective_uid_output
}

# Purpose: Check that a backup path owner is root or the effective user.
# Usage: zxfer_backup_owner_uid_is_allowed UID; returns 1 otherwise.
zxfer_backup_owner_uid_is_allowed() {
	[ "$1" != 0 ] || return 0
	zxfer_get_effective_user_uid || return 1
	[ "$1" = "$g_zxfer_effective_uid" ]
}

# Purpose: Print the allowed backup owners for an operator message.
# Usage: zxfer_describe_expected_backup_owner; prints "root (UID 0)" plus
# " or UID N" when the effective user is not root.
zxfer_describe_expected_backup_owner() {
	if zxfer_get_effective_user_uid && [ "$g_zxfer_effective_uid" != 0 ]; then
		printf '%s\n' "root (UID 0) or UID $g_zxfer_effective_uid"
	else
		printf '%s\n' "root (UID 0)"
	fi
}

# Purpose: Check that a path neither is nor traverses an untrusted symlink.
# Usage: zxfer_check_path_without_symlinks PATH [LABEL]; clears
# g_zxfer_symlink_refusal_result and returns 0 when clean, else sets the refusal
# message in g_zxfer_symlink_refusal_result and returns 1.
zxfer_check_path_without_symlinks() {
	g_zxfer_symlink_refusal_result=""
	l_symlink_label=${2:-backup metadata}
	l_backup_metadata_symlink=$(zxfer_find_symlink_path_component "$1") ||
		return 0
	if [ "$l_backup_metadata_symlink" = "$1" ]; then
		g_zxfer_symlink_refusal_result="Refusing to use $l_symlink_label $1 because it is a symlink."
	else
		g_zxfer_symlink_refusal_result="Refusing to use $l_symlink_label $1 because path component $l_backup_metadata_symlink is a symlink."
	fi
	return 1
}

# Purpose: Refuse a backup metadata path that is, or passes through, an
# untrusted symlink.
# Usage: zxfer_require_backup_metadata_path_without_symlinks PATH [LABEL];
# returns 0 when no component is a symlink, else prints one refusal to stderr
# and returns 1.
zxfer_require_backup_metadata_path_without_symlinks() {
	zxfer_check_path_without_symlinks "$1" "${2:-backup metadata}" && return 0
	printf '%s\n' "$g_zxfer_symlink_refusal_result" >&2
	return 1
}

# Purpose: Print the first component of a path that is an untrusted symlink.
# Usage: zxfer_find_symlink_path_component PATH; returns 1 when there is none.
# Root-owned top-level system symlinks (zxfer_is_trusted_symlink_path_component)
# are skipped when traversed as ancestors, but always reported if they are the
# final target path itself.
zxfer_find_symlink_path_component() {
	[ -n "$1" ] || return 1

	l_find_symlink_rest=$1/
	l_find_symlink_candidate=""
	case $l_find_symlink_rest in
	/*)
		l_find_symlink_candidate=/
		l_find_symlink_rest=${l_find_symlink_rest#/}
		;;
	esac
	while [ -n "$l_find_symlink_rest" ]; do
		l_find_symlink_component=${l_find_symlink_rest%%/*}
		l_find_symlink_rest=${l_find_symlink_rest#*/}
		[ -n "$l_find_symlink_component" ] || continue
		case $l_find_symlink_candidate in
		'') l_find_symlink_candidate=$l_find_symlink_component ;;
		/) l_find_symlink_candidate=/$l_find_symlink_component ;;
		*) l_find_symlink_candidate=$l_find_symlink_candidate/$l_find_symlink_component ;;
		esac
		if [ -L "$l_find_symlink_candidate" ]; then
			case $l_find_symlink_rest in
			*[!/]*)
				if zxfer_is_trusted_symlink_path_component "$l_find_symlink_candidate"; then
					continue
				fi
				;;
			esac
			printf '%s\n' "$l_find_symlink_candidate"
			return 0
		fi
	done

	return 1
}

# Purpose: Check that a symlink is a root-owned entry of a root-owned, safely
# permissioned /.
# Usage: zxfer_is_trusted_symlink_path_component PATH; returns 0 only for such
# a top-level system symlink (for example /tmp -> private/tmp on macOS).
zxfer_is_trusted_symlink_path_component() {
	case $1 in
	/*/* | /) return 1 ;;
	/*) ;;
	*) return 1 ;;
	esac
	[ -L "$1" ] || return 1

	zxfer_read_path_metadata "$1" || return 1
	[ "$g_zxfer_path_owner_uid_result" = 0 ] || return 1
	zxfer_read_path_metadata / || return 1
	[ "$g_zxfer_path_owner_uid_result" = 0 ] || return 1
	zxfer_validate_shared_dir_permission_string "$g_zxfer_path_permissions_result"
}

# Purpose: Check that a directory is a safe parent for zxfer temp files and
# publish its physical path.
# Usage: zxfer_validate_temp_root_candidate DIR; DIR must be absolute. The
# directory it resolves to (cd -P) must be owned by root or the effective
# user and must not be group- or world-writable unless it is sticky.
# Publishes the physical path in g_zxfer_temp_root_candidate_result, or
# returns 1 with it empty. zxfer_try_get_effective_tmpdir memoizes the
# result.
zxfer_validate_temp_root_candidate() {
	g_zxfer_temp_root_candidate_result=""
	case $1 in
	/*) ;;
	*) return 1 ;;
	esac

	# One subshell: cd -P and pwd print the physical path, then ls replaces
	# the subshell and lists that directory as ".". The ls line is the last
	# line, and everything before it is the path, line feeds included.
	l_candidate_output=$(CDPATH='' cd -P "$1" 2>/dev/null && pwd &&
		exec ls -ldin . 2>/dev/null) || return 1
	l_candidate_physical=${l_candidate_output%"$ZXFER_LF"*}
	case $l_candidate_physical in
	/*) ;;
	*) return 1 ;;
	esac
	[ -d "$l_candidate_physical" ] || return 1
	zxfer_parse_path_metadata_line "${l_candidate_output##*"$ZXFER_LF"}" ||
		return 1
	zxfer_backup_owner_uid_is_allowed "$g_zxfer_path_owner_uid_result" ||
		return 1
	zxfer_validate_shared_dir_permission_string \
		"$g_zxfer_path_permissions_result" || return 1

	g_zxfer_temp_root_candidate_result=$l_candidate_physical
}

# Purpose: Publish the parent directory of a path without forking.
# Usage: zxfer_get_path_parent_dir_into_result PATH; publishes
# g_zxfer_path_parent_dir_result, using / for a top-level or slash-free PATH.
zxfer_get_path_parent_dir_into_result() {
	case $1 in
	?*/*) g_zxfer_path_parent_dir_result=${1%/*} ;;
	*) g_zxfer_path_parent_dir_result=/ ;;
	esac
}

# Purpose: Report whether PATH contains a "." or ".." component.
# Usage: zxfer_path_has_dot_component PATH; returns 0 when found, 1 otherwise.
zxfer_path_has_dot_component() {
	case $1 in
	'.' | '..' | ./* | ../* | */. | */.. | */./* | */../*) return 0 ;;
	esac
	return 1
}

# Purpose: Record a path-security refusal reason and message, then fail.
# Usage: zxfer_fail_path_security REASON MESSAGE; always returns 1.
zxfer_fail_path_security() {
	g_zxfer_path_security_reason_result=$1
	g_zxfer_path_security_message_result=$2
	return 1
}

# Purpose: Format the last path-security refusal for a backup path.
# Usage: zxfer_format_backup_path_error LABEL PATH; prints the operator message.
zxfer_format_backup_path_error() {
	if [ "$g_zxfer_path_security_reason_result" = owner_unknown ]; then
		printf '%s\n' "Cannot determine the owner of $1 $2."
	else
		printf '%s\n' "Refusing to use $1 $2 $g_zxfer_path_security_message_result"
	fi
}

# Purpose: Read PATH's metadata and verify its owner is root or the effective
# user.
# Usage: zxfer_check_trusted_path_owner PATH; publishes metadata results on
# success, or returns 1 with g_zxfer_path_security_{reason,message}_result.
zxfer_check_trusted_path_owner() {
	g_zxfer_path_security_reason_result=""
	g_zxfer_path_security_message_result=""
	zxfer_read_path_metadata "$1" ||
		zxfer_fail_path_security owner_unknown "because its owner could not be determined." || return
	l_trusted_owner_uid=$g_zxfer_path_owner_uid_result
	zxfer_backup_owner_uid_is_allowed "$l_trusted_owner_uid" ||
		zxfer_fail_path_security owner_mismatch \
			"because it is owned by UID $l_trusted_owner_uid instead of $(zxfer_describe_expected_backup_owner)."
}

# Purpose: Validate a target path's lexical safety, optional symlink chain, and
# containing directory (must exist and pass zxfer_validate_temp_root_candidate).
# Usage: zxfer_check_trusted_parent_path PATH [REQUIRE_ABSOLUTE]
# [CHECK_SYMLINKS]; both flags default to 1. Publishes
# g_zxfer_path_parent_dir_result and g_zxfer_path_security_{reason,message}_result.
zxfer_check_trusted_parent_path() {
	g_zxfer_path_parent_dir_result=""
	g_zxfer_path_security_reason_result=""
	g_zxfer_path_security_message_result=""
	l_trusted_parent_target=$1

	if [ "${2:-1}" -eq 1 ]; then
		case $l_trusted_parent_target in
		/*) ;;
		*) zxfer_fail_path_security not_absolute "because it is not absolute." || return ;;
		esac
	fi
	! zxfer_path_has_dot_component "$l_trusted_parent_target" ||
		zxfer_fail_path_security dot_component "because it must not contain '.' or '..' path components." || return
	if [ "${3:-1}" -eq 1 ] &&
		l_trusted_parent_symlink=$(zxfer_find_symlink_path_component "$l_trusted_parent_target"); then
		zxfer_fail_path_security symlink "because path component \"$l_trusted_parent_symlink\" is a symlink." || return
	fi
	zxfer_get_path_parent_dir_into_result "$l_trusted_parent_target"
	l_trusted_parent_dir=$g_zxfer_path_parent_dir_result
	[ -d "$l_trusted_parent_dir" ] ||
		zxfer_fail_path_security missing_parent "because parent directory \"$l_trusted_parent_dir\" does not exist." || return
	zxfer_validate_temp_root_candidate "$l_trusted_parent_dir" ||
		zxfer_fail_path_security untrusted_parent \
			"because parent directory \"$l_trusted_parent_dir\" is not owned by root or the effective user, or is writable by others without sticky-bit protection."
}

# Purpose: Validate that PATH is a private regular 0600 file owned by root or
# the effective user, optionally enforcing a single hard link and narrowing a
# newly created file to 0600 before re-checking its mode.
# Usage: zxfer_check_trusted_regular_file PATH [REQUIRE_SINGLE_LINK]
# [NARROW_NEW_FILE]; returns 0 when valid, or 1 with
# g_zxfer_path_security_{reason,message}_result.
zxfer_check_trusted_regular_file() {
	g_zxfer_path_security_reason_result=""
	g_zxfer_path_security_message_result=""
	l_trusted_file_path=$1

	[ ! -L "$l_trusted_file_path" ] ||
		zxfer_fail_path_security symlink "because it is a symlink." || return
	[ ! -e "$l_trusted_file_path" ] || [ -f "$l_trusted_file_path" ] ||
		zxfer_fail_path_security not_regular "because it is not a regular file." || return
	zxfer_check_trusted_path_owner "$l_trusted_file_path" || return
	l_trusted_file_links=$g_zxfer_path_link_count_result
	l_trusted_file_mode=$g_zxfer_path_mode_result
	if [ "${2:-0}" -eq 1 ]; then
		case $l_trusted_file_links in
		1) ;;
		'' | *[!0123456789]*)
			zxfer_fail_path_security links_unknown "because its link count could not be determined." || return
			;;
		*)
			zxfer_fail_path_security hard_links "because it has $l_trusted_file_links hard links." || return
			;;
		esac
	fi
	# Narrow a newly created file only after proving it is a single-link regular
	# file owned by root or the effective user, since chmod follows symlinks and
	# a default ACL can widen creation permissions.
	if [ "${3:-0}" -eq 1 ]; then
		chmod 600 "$l_trusted_file_path" 2>/dev/null || :
		if [ -e "$l_trusted_file_path" ] && zxfer_read_path_metadata "$l_trusted_file_path"; then
			l_trusted_file_mode=$g_zxfer_path_mode_result
		else
			l_trusted_file_mode=""
		fi
	fi
	[ -n "$l_trusted_file_mode" ] ||
		zxfer_fail_path_security mode_unknown "because its permissions could not be determined." || return
	[ "$l_trusted_file_mode" = "600" ] ||
		zxfer_fail_path_security mode_mismatch "because its permissions ($l_trusted_file_mode) are not 0600."
}

# Purpose: Check that a backup metadata file is a regular 0600 file owned by
# root or the effective user.
# Usage: zxfer_check_secure_backup_file PATH [DISPLAY_PATH]; prints the
# operator message and returns 1 when a check fails or cannot run.
zxfer_check_secure_backup_file() {
	zxfer_check_trusted_regular_file "$1" 0 0 && return 0
	zxfer_format_backup_path_error "backup metadata" "${2:-$1}"
	return 1
}
