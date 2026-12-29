#!/bin/sh
# Shared shunit lifecycle, temporary-directory, and default-state helpers.
# shellcheck disable=SC2034,SC2317,SC2329

# Suites can inherit TEST_TMPDIR from their caller. Only the directory this
# suite successfully created belongs to its teardown.
zxfer_test_owned_tmpdir=""

zxfer_test_create_tmpdir() {
	l_prefix=$1

	TEST_TMPDIR=$(mktemp -d -t "${l_prefix}.XXXXXX") || {
		echo "Unable to create test temp directory with prefix ${l_prefix}." >&2
		exit 1
	}
	zxfer_test_owned_tmpdir=$TEST_TMPDIR
}

zxfer_test_cleanup_tmpdir() {
	if [ -n "$zxfer_test_owned_tmpdir" ]; then
		rm -rf "$zxfer_test_owned_tmpdir" || return "$?"
		zxfer_test_owned_tmpdir=""
	fi
}

# Purpose: Remove the run root between test cases, then clear the allocation
# results.
# Usage: zxfer_reset_runtime_artifact_state; returns 1 when the root cannot be
# removed and keeps its handles. Production code relies on zxfer_trap_exit
# instead.
zxfer_reset_runtime_artifact_state() {
	l_cleanup_status=0
	zxfer_remove_run_tmp_root || l_cleanup_status=1
	g_zxfer_run_tmp_counter=0
	g_zxfer_runtime_artifact_path_result=""
	g_zxfer_runtime_artifact_read_result=""
	return "$l_cleanup_status"
}

# Purpose: Reset every owner module the way zxfer_reset_session_state does at
# startup, then set the default secure PATH and g_cmd_awk.
# Usage: Call first in setUp, then override only what the suite needs. It
# never creates a run root or narrows PATH. A run root an earlier case left is
# removed first; returns 1 when that removal fails, after the full reset.
zxfer_test_reset_all_owner_state() {
	l_owner_reset_status=0
	if [ -n "${g_zxfer_run_tmp_root:-}" ] &&
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_run_tmp_root"; then
		zxfer_reset_runtime_artifact_state || l_owner_reset_status=1
	fi
	# 0 skips the start-clock read the profile reset takes for a -V run.
	g_zxfer_profile_prescan=0
	zxfer_reset_session_state
	unset g_zxfer_profile_prescan
	zxfer_reset_failure_context "unit"
	g_zxfer_secure_path=$ZXFER_DEFAULT_SECURE_PATH
	zxfer_initialize_dependency_reporting_defaults
	return "$l_owner_reset_status"
}

# Purpose: Allocate a genuine zxfer run root below a disposable test directory.
# Usage: Suites that exercise runtime-artifact cleanup call this from setUp and
# place mocked direct-child artifacts below $g_zxfer_run_tmp_root. This avoids
# forging owner globals, which production correctly refuses to trust.
zxfer_test_allocate_runtime_root() {
	l_test_runtime_parent=$1

	[ -d "$l_test_runtime_parent" ] || return 1
	if [ -n "${g_zxfer_run_tmp_root:-}" ] &&
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_run_tmp_root"; then
		zxfer_reset_runtime_artifact_state || return "$?"
	else
		zxfer_discard_runtime_cleanup_state
	fi

	l_test_runtime_tmpdir_was_set=0
	l_test_runtime_old_tmpdir=""
	if [ "${TMPDIR+x}" = x ]; then
		l_test_runtime_tmpdir_was_set=1
		l_test_runtime_old_tmpdir=$TMPDIR
	fi
	l_test_runtime_old_effective_tmpdir=${g_zxfer_effective_tmpdir:-}
	l_test_runtime_old_effective_request=${g_zxfer_effective_tmpdir_requested:-}

	TMPDIR=$l_test_runtime_parent
	g_zxfer_effective_tmpdir=""
	g_zxfer_effective_tmpdir_requested=""
	if zxfer_ensure_run_tmp_root; then
		l_test_runtime_status=0
	else
		l_test_runtime_status=$?
	fi

	if [ "$l_test_runtime_tmpdir_was_set" -eq 1 ]; then
		TMPDIR=$l_test_runtime_old_tmpdir
	else
		unset TMPDIR
	fi
	g_zxfer_effective_tmpdir=$l_test_runtime_old_effective_tmpdir
	g_zxfer_effective_tmpdir_requested=$l_test_runtime_old_effective_request

	return "$l_test_runtime_status"
}

# Purpose: Replace zxfer_throw_error with a stub that prints the message to
# stdout and exits, so a subshell capture sees what would have been thrown.
# Usage: zxfer_test_stub_throw_error_to_stdout [MODE [ARGS...]]
# Modes (call inside the subshell under test):
#   (none)                  print "$1", exit 1
#   status [PREFIX]         print "[PREFIX]$1", exit "${2:-1}"
#   pipe-status             print "$1|${2:-}", exit "${2:-1}"
#   status-prefix PREFIX    print "PREFIX${2:-1}:$1", exit "${2:-1}"
#   exit CODE [PREFIX]      print "[PREFIX]$1", exit CODE
zxfer_test_stub_throw_error_to_stdout() {
	zxfer_test_throw_mode=${1:-default}
	zxfer_test_throw_exit=1
	zxfer_test_throw_prefix=""
	case "$zxfer_test_throw_mode" in
	default) ;;
	status | status-prefix)
		zxfer_test_throw_prefix=${2:-}
		;;
	pipe-status) ;;
	exit)
		zxfer_test_throw_exit=${2:-1}
		zxfer_test_throw_prefix=${3:-}
		;;
	*)
		printf '%s\n' "Unknown zxfer_test_stub_throw_error_to_stdout mode: $zxfer_test_throw_mode" >&2
		return 1
		;;
	esac
	zxfer_throw_error() {
		case "$zxfer_test_throw_mode" in
		pipe-status)
			printf '%s|%s\n' "${1:-}" "${2:-}"
			exit "${2:-1}"
			;;
		status-prefix)
			printf '%s%s:%s\n' "$zxfer_test_throw_prefix" "${2:-1}" "${1:-}"
			exit "${2:-1}"
			;;
		status)
			printf '%s%s\n' "$zxfer_test_throw_prefix" "${1:-}"
			exit "${2:-1}"
			;;
		*)
			printf '%s%s\n' "$zxfer_test_throw_prefix" "${1:-}"
			exit "$zxfer_test_throw_exit"
			;;
		esac
	}
}

# Purpose: Write a POSIX /bin/sh script to PATH and mark it executable.
# Usage: zxfer_test_write_script PATH [LINE...]
# When LINE arguments are given, writes #!/bin/sh followed by each LINE;
# otherwise reads the script body from stdin. Returns non-zero before chmod
# if writing fails.
zxfer_test_write_script() {
	[ "$#" -ge 1 ] || return 1
	l_write_script_path=$1
	shift
	if [ "$#" -gt 0 ]; then
		printf '%s\n' '#!/bin/sh' "$@" >"$l_write_script_path" || return "$?"
	else
		{
			printf '%s\n' '#!/bin/sh' && cat
		} >"$l_write_script_path" || return "$?"
	fi
	chmod +x "$l_write_script_path"
}

# Most suites only need zxfer_usage() to exist so zxfer_throw_usage_error() has a target.
zxfer_usage() {
	:
}

# Test-only permission helper moved from src/zxfer_path_security.sh (no production callers).
zxfer_get_path_mode_octal() {
	[ -e "$1" ] || return 1
	zxfer_read_path_metadata "$1" || return 1
	# shellcheck disable=SC2154 # Assigned by zxfer_read_path_metadata.
	printf '%s\n' "$g_zxfer_path_mode_result"
}

oneTimeSetUp() {
	:
}

oneTimeTearDown() {
	zxfer_test_cleanup_tmpdir
}

setUp() {
	:
}

tearDown() {
	:
}

# Provide sane defaults for globals that zxfer helpers expect.
: "${g_option_n_dryrun:=0}"
: "${g_option_v_verbose:=0}"
: "${g_option_V_very_verbose:=0}"
: "${g_option_b_beep_always:=0}"
: "${g_option_B_beep_on_success:=0}"
