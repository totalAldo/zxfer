#!/bin/sh
#
# Shared helpers for zxfer shunit2 test suites.
#

if [ -n "${TESTS_DIR:-}" ]; then
	ZXFER_ROOT=$TESTS_DIR/..
else
	case "$0" in
	/*)
		ZXFER_ROOT=$(dirname "$0")/..
		;;
	*)
		ZXFER_ROOT=${PWD:-.}/$(dirname "$0")/..
		;;
	esac
fi
SHUNIT2_BIN="$ZXFER_ROOT/tests/shunit2/shunit2"
# The launcher the black-box suites run. tests/run_coverage.sh points
# ZXFER_COVERAGE_ZXFER_BIN at a wrapper that traces each run for coverage.
# shellcheck disable=SC2034 # Read by the suites that source this file.
ZXFER_TEST_ZXFER_BIN=${ZXFER_COVERAGE_ZXFER_BIN:-$ZXFER_ROOT/zxfer}

if [ ! -r "$SHUNIT2_BIN" ]; then
	echo "Missing shunit2 dependency at $SHUNIT2_BIN" >&2
	exit 1
fi

# Keep this file as the stable compatibility entry. Focused helpers are sourced
# in dependency order so suites continue to need only tests/test_helper.sh.
# shellcheck source=tests/helpers/test_catalog.sh
. "$ZXFER_ROOT/tests/helpers/test_catalog.sh"

# Purpose: Load every src module into the test shell, in manifest order.
# Usage: zxfer_source_modules_for_tests ROOT
# Loading again restores every src function a test replaced.
zxfer_source_modules_for_tests() {
	ZXFER_SOURCE_MODULES_ROOT=$1
	export ZXFER_SOURCE_MODULES_ROOT

	# shellcheck source=src/zxfer_modules.sh
	. "$1/src/zxfer_modules.sh"
	zxfer_load_modules
}

# Every suite loads every src module; the secure PATH and g_cmd_awk then start
# from the values a session would compute, without creating a run root.
zxfer_source_modules_for_tests "$ZXFER_ROOT" || exit 1
zxfer_refresh_secure_path_state ||
	zxfer_reject_invalid_secure_path_configuration
zxfer_initialize_dependency_reporting_defaults

# Test suites should not inherit runner-only environment knobs from the
# developer's shell unless a specific case opts in explicitly.
unset ZXFER_UNSAFE_FAILURE_REPORT_COMMANDS
unset ZXFER_TEST_SHELL
unset ZXFER_VALIDATE_JOBS

# shellcheck source=tests/helpers/lifecycle.sh
. "$ZXFER_ROOT/tests/helpers/lifecycle.sh"
# shellcheck source=tests/helpers/process_capture.sh
. "$ZXFER_ROOT/tests/helpers/process_capture.sh"
