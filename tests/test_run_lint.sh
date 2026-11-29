#!/bin/sh
#
# shunit2 tests for the lint runner script.
#
# shellcheck disable=SC2317,SC2329  # Invoked indirectly by shunit2.

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_run_lint"
	RUN_LINT_BIN="$ZXFER_ROOT/tests/run_lint.sh"
}

write_fake_lint_toolchain() {
	l_tool_root=$1
	# These are shell-script fakes, so use one pinned asset tuple independently
	# of the host running this unit suite. A companion uname fake makes the lint
	# runner resolve the same tuple on FreeBSD and other supported test guests.
	l_host_os=linux
	l_host_arch=amd64

	set -- \
		"$l_tool_root/checkbashisms/2.25.33/checkbashisms" \
		"$l_tool_root/shfmt/3.13.0/$l_host_os-$l_host_arch/shfmt" \
		"$l_tool_root/shellcheck/0.11.0/$l_host_os-$l_host_arch/shellcheck"
	for l_tool_path in "$@"; do
		mkdir -p "$(dirname "$l_tool_path")"
		cat >"$l_tool_path" <<'EOF'
#!/bin/sh
l_tool_name=$(basename "$0")
for l_tool_arg in "$@"; do
	printf '%s\t%s\n' "$l_tool_name" "$l_tool_arg" >>"${LINT_CAPTURE_LOG:?}"
done
EOF
		chmod +x "$l_tool_path"
	done
}

write_fake_lint_host_uname() {
	l_fake_bin=$1
	mkdir -p "$l_fake_bin"
	cat >"$l_fake_bin/uname" <<'EOF'
#!/bin/sh
case "${1:-}" in
-m) printf '%s\n' x86_64 ;;
-s | '') printf '%s\n' Linux ;;
*) exit 1 ;;
esac
EOF
	chmod +x "$l_fake_bin/uname"
}

initialize_fake_lint_repository() {
	l_fake_root=$1
	mkdir -p "$l_fake_root/tests"
	ln -s "$RUN_LINT_BIN" "$l_fake_root/tests/run_lint.sh"
	(
		cd "$l_fake_root"
		git init -q
		git config user.email zxfer-tests@example.invalid
		git config user.name "zxfer tests"
	)
}

lint_capture_path_count() {
	l_capture_path=$1
	l_expected_path=$2
	awk -F '\t' -v path="$l_expected_path" '$2 == path { count++ } END { print count + 0 }' \
		"$l_capture_path"
}

test_run_lint_budget_skips_download_toolchain_preflight() {
	l_fake_root="$TEST_TMPDIR/fake-root"
	l_blocked_parent="$TEST_TMPDIR/not-a-directory"
	mkdir -p "$l_fake_root/tests"
	ln -s "$RUN_LINT_BIN" "$l_fake_root/tests/run_lint.sh"
	cat >"$l_fake_root/tests/run_budget_check.sh" <<'EOF'
#!/bin/sh
printf '%s\n' "isolated budget passed"
EOF
	chmod +x "$l_fake_root/tests/run_budget_check.sh"
	: >"$l_blocked_parent"

	set +e
	output=$(
		env -i \
			PATH="${PATH:-/usr/bin:/bin}" \
			ZXFER_LINT_TOOL_DIR="$l_blocked_parent/cache" \
			"$l_fake_root/tests/run_lint.sh" budget 2>&1
	)
	status=$?
	set -e

	assertEquals "The dependency-free budget target should not initialize the downloadable lint toolchain." \
		0 "$status"
	assertContains "The isolated budget command should still be dispatched normally." \
		"$output" "isolated budget passed"
	assertNotContains "A dependency-free target should never try to create the configured lint cache." \
		"$output" "not a directory"

	l_copied_root="$TEST_TMPDIR/copied-root"
	mkdir -p "$l_copied_root/tests"
	cp "$RUN_LINT_BIN" "$l_copied_root/tests/run_lint.sh"
	chmod +x "$l_copied_root/tests/run_lint.sh"
	copied_status=0
	copied_output=$("$l_copied_root/tests/run_lint.sh" --help 2>&1) ||
		copied_status=$?
	assertEquals "A standalone copy without runner_common.sh should exit 1 cleanly." \
		1 "$copied_status"
	assertContains "Missing runner_common.sh should emit an explicit diagnostic." \
		"$copied_output" "Unable to locate tests/helpers/runner_common.sh"
}

test_run_lint_shell_targets_include_existing_sources_once_and_skip_deletions() {
	l_fake_root="$TEST_TMPDIR/source-list-root"
	l_tool_root="$TEST_TMPDIR/source-list-tools"
	l_fake_bin="$TEST_TMPDIR/source-list-bin"
	l_capture_log="$TEST_TMPDIR/source-list.log"
	initialize_fake_lint_repository "$l_fake_root"
	write_fake_lint_toolchain "$l_tool_root"
	write_fake_lint_host_uname "$l_fake_bin"
	: >"$l_capture_log"

	mkdir -p "$l_fake_root/src" "$l_fake_root/tests/split fragments"
	printf '%s\n' '#!/bin/sh' >"$l_fake_root/zxfer"
	printf '%s\n' '#!/bin/sh' >"$l_fake_root/src/tracked.sh"
	printf '%s\n' '#!/bin/sh' >"$l_fake_root/src/deleted.sh"
	printf '%s\n' '#!/bin/sh' >"$l_fake_root/src/untracked.sh"
	printf '%s\n' '#!/bin/sh' >"$l_fake_root/tests/split fragments/untracked helper.sh"
	printf '%s\n' '#!/bin/sh' >"$l_fake_root/ignored.sh"
	printf '%s\n' 'ignored.sh' >"$l_fake_root/.gitignore"
	(
		cd "$l_fake_root"
		git add .gitignore zxfer src/tracked.sh src/deleted.sh tests/run_lint.sh
		git commit -qm baseline
	)

	rm "$l_fake_root/src/deleted.sh"

	PATH="$l_fake_bin:${PATH:-/usr/bin:/bin}" \
		LINT_CAPTURE_LOG="$l_capture_log" \
		ZXFER_LINT_TOOL_DIR="$l_tool_root" \
		"$l_fake_root/tests/run_lint.sh" checkbashisms shfmt shellcheck >/dev/null

	for l_path in zxfer src/tracked.sh src/untracked.sh \
		"tests/split fragments/untracked helper.sh"; do
		assertEquals "Each shell target should receive $l_path exactly once." \
			3 "$(lint_capture_path_count "$l_capture_log" "$l_path")"
	done
	assertEquals "Unstaged deletions must remain outside every lint target." \
		0 "$(lint_capture_path_count "$l_capture_log" src/deleted.sh)"
	assertEquals "Ignored shell sources must remain outside every lint target." \
		0 "$(lint_capture_path_count "$l_capture_log" ignored.sh)"
}

test_run_lint_shell_targets_skip_tool_invocation_for_an_empty_source_list() {
	l_fake_root="$TEST_TMPDIR/empty-source-root"
	l_tool_root="$TEST_TMPDIR/empty-source-tools"
	l_fake_bin="$TEST_TMPDIR/empty-source-bin"
	l_capture_log="$TEST_TMPDIR/empty-source.log"
	initialize_fake_lint_repository "$l_fake_root"
	write_fake_lint_toolchain "$l_tool_root"
	write_fake_lint_host_uname "$l_fake_bin"
	: >"$l_capture_log"
	printf '%s\n' 'tests/' '*.sh' 'zxfer' >"$l_fake_root/.gitignore"

	PATH="$l_fake_bin:${PATH:-/usr/bin:/bin}" \
		LINT_CAPTURE_LOG="$l_capture_log" \
		ZXFER_LINT_TOOL_DIR="$l_tool_root" \
		"$l_fake_root/tests/run_lint.sh" checkbashisms shfmt shellcheck >/dev/null

	assertEquals "An empty NUL stream should not invoke any shell lint tool." \
		"" "$(cat "$l_capture_log")"
}

test_codespell_skips_generated_coverage_trees() {
	l_codespell_skip=$(awk -F '=' '
		$1 ~ /^[[:space:]]*skip[[:space:]]*$/ {
			value = $2
			gsub(/[[:space:]]/, "", value)
			print value
			exit
		}
	' "$ZXFER_ROOT/.codespellrc")

	assertContains "Generated coverage traces must stay outside documentation spelling output." \
		",$l_codespell_skip," ",./coverage,"
	assertContains "Alternate generated coverage trees must stay outside documentation spelling output." \
		",$l_codespell_skip," ",./coverage-codex,"
}

# Purpose: Run the shellcheck target, and so the test-helper eval policy, in
# a fake repository whose shared helpers hold the files given on stdin.
# Usage: run_eval_policy_fixture NAME <<EOF ... EOF, one "path<TAB>line" per
# helper line; the target's output lands in EVAL_POLICY_OUTPUT and its status
# in EVAL_POLICY_STATUS.
# shellcheck disable=SC2329  # Invoked by shunit2 test functions.
run_eval_policy_fixture() {
	l_fake_root="$TEST_TMPDIR/$1-root"
	l_tool_root="$TEST_TMPDIR/$1-tools"
	l_fake_bin="$TEST_TMPDIR/$1-bin"
	initialize_fake_lint_repository "$l_fake_root"
	write_fake_lint_toolchain "$l_tool_root"
	write_fake_lint_host_uname "$l_fake_bin"
	mkdir -p "$l_fake_root/tests/helpers"
	while IFS="$(printf '\t')" read -r l_helper_path l_helper_line; do
		printf '%s\n' "$l_helper_line" >>"$l_fake_root/$l_helper_path"
	done
	EVAL_POLICY_STATUS=0
	EVAL_POLICY_OUTPUT=$(PATH="$l_fake_bin:${PATH:-/usr/bin:/bin}" \
		LINT_CAPTURE_LOG="$TEST_TMPDIR/$1.log" \
		ZXFER_LINT_TOOL_DIR="$l_tool_root" \
		"$l_fake_root/tests/run_lint.sh" shellcheck 2>&1) || EVAL_POLICY_STATUS=$?
}

test_test_helper_eval_policy_accepts_command_captures_and_comments() {
	tab=$(printf '\t')
	run_eval_policy_fixture eval-accept <<EOF
tests/helpers/process_capture.sh${tab}zxfer_test_capture_subshell() {
tests/helpers/process_capture.sh${tab}	"\$@"
tests/helpers/process_capture.sh${tab}}
tests/helpers/process_capture.sh${tab}zxfer_test_capture_subshell_split() { shift 2; "\$@"; }
tests/helpers/process_capture.sh${tab}# a comment may say eval
EOF

	assertEquals "Literal command execution and comments should pass. Output: $EVAL_POLICY_OUTPUT" \
		0 "$EVAL_POLICY_STATUS"
	assertNotContains "A passing policy should report nothing." \
		"$EVAL_POLICY_OUTPUT" "eval in a shared test helper"
}

test_test_helper_eval_policy_rejects_a_new_eval_in_a_shared_helper() {
	tab=$(printf '\t')
	run_eval_policy_fixture eval-reject <<EOF
tests/helpers/process_capture.sh${tab}early_capture() { eval "\$1"; }
tests/helpers/process_capture.sh${tab}zxfer_test_capture_subshell() { eval "\$1"; }
tests/helpers/process_capture.sh${tab}zxfer_test_capture_subshell_split() {
tests/helpers/process_capture.sh${tab}	eval "\$3"
tests/helpers/process_capture.sh${tab}	eval "\$4"
tests/helpers/process_capture.sh${tab}}
tests/helpers/process_capture.sh${tab}third_capture() { eval "\$1"; }
tests/helpers/new_capture.sh${tab}#!/bin/sh
tests/helpers/new_capture.sh${tab}new_capture() { eval "\$1"; }
EOF

	assertNotEquals "A new eval in a shared helper must fail the shellcheck target." \
		0 "$EVAL_POLICY_STATUS"
	assertContains "An eval above the legacy helpers must be named, not counted as one of them." \
		"$EVAL_POLICY_OUTPUT" "tests/helpers/process_capture.sh:1: eval in a shared test helper"
	assertContains "The former legacy capture helper has no exemption." \
		"$EVAL_POLICY_OUTPUT" "tests/helpers/process_capture.sh:2: eval in a shared test helper"
	assertContains "The former legacy split helper has no exemption." \
		"$EVAL_POLICY_OUTPUT" "tests/helpers/process_capture.sh:4: eval in a shared test helper"
	assertContains "A second eval in a legacy helper should be named." \
		"$EVAL_POLICY_OUTPUT" "tests/helpers/process_capture.sh:5: eval in a shared test helper"
	assertContains "An eval in another function of the legacy file should be named." \
		"$EVAL_POLICY_OUTPUT" "tests/helpers/process_capture.sh:7: eval in a shared test helper"
	assertContains "An eval in another helper should be named." \
		"$EVAL_POLICY_OUTPUT" "tests/helpers/new_capture.sh:2: eval in a shared test helper"
}

test_run_lint_sha256_file_distinguishes_missing_tool_from_unreadable_file() {
	l_sha_fake_bin="$TEST_TMPDIR/sha-fake-bin"
	l_sha_tool_root="$TEST_TMPDIR/sha-tool-root"
	write_fake_lint_host_uname "$l_sha_fake_bin"
	printf '#!/bin/sh\nexit 0\n' >"$l_sha_fake_bin/curl"
	chmod +x "$l_sha_fake_bin/curl"

	l_missing_status=0
	l_missing_file_out=$(
		PATH="$l_sha_fake_bin:${PATH:-/usr/bin:/bin}" \
			ZXFER_LINT_TOOL_DIR="$l_sha_tool_root" \
			"$RUN_LINT_BIN" --bootstrap-only shfmt 2>&1
	) || l_missing_status=$?
	assertEquals "Missing downloaded files must fail sha256_file." 1 "$l_missing_status"
	assertContains "Missing downloaded files must report checksum failure rather than missing tool." \
		"$l_missing_file_out" "Failed to compute SHA-256 checksum for"

	l_vm_status=0
	l_vm_out=$(
		sh -c '
			. "$1/tests/helpers/runner_common.sh"
			. "$1/tests/vm/common.sh"
			zxfer_vm_sha256_file "$2/does-not-exist"
		' sh "$ZXFER_ROOT" "$TEST_TMPDIR" 2>&1
	) || l_vm_status=$?
	assertEquals "Missing files must fail zxfer_vm_sha256_file." 1 "$l_vm_status"
	assertContains "zxfer_vm_sha256_file must report checksum failure rather than missing tool." \
		"$l_vm_out" "Failed to compute SHA-256 checksum for"
}

test_run_lint_download_retries_http2_errors_over_http11() {
	l_dl_fake_bin="$TEST_TMPDIR/dl-fake-bin"
	l_dl_tool_root="$TEST_TMPDIR/dl-tool-root"
	l_dl_log="$TEST_TMPDIR/dl-curl.log"
	write_fake_lint_host_uname "$l_dl_fake_bin"
	cat >"$l_dl_fake_bin/sha256sum" <<'EOF'
#!/bin/sh
printf '%s  -\n' 70aa99784703a8d6569bbf0b1e43e1a91906a4166bf1a79de42050a6d0de7551
EOF
	cat >"$l_dl_fake_bin/curl" <<'EOF'
#!/bin/sh
printf '%s\n' "$*" >>"${FAKE_CURL_LOG:?}"
l_http11=0
l_out=""
while [ "$#" -gt 0 ]; do
	case "$1" in
	--http1.1) l_http11=1 ;;
	-o)
		shift
		l_out=${1:-}
		;;
	esac
	shift
done
if [ "$l_http11" -eq 1 ]; then
	printf '%s\n' '#!/bin/sh' >"$l_out"
	exit 0
fi
printf 'partial' >"$l_out"
exit "${FAKE_CURL_FAIL_CODE:-92}"
EOF
	chmod +x "$l_dl_fake_bin/sha256sum" "$l_dl_fake_bin/curl"

	: >"$l_dl_log"
	l_dl_status=0
	(
		PATH="$l_dl_fake_bin:${PATH:-/usr/bin:/bin}" \
			ZXFER_LINT_TOOL_DIR="$l_dl_tool_root" \
			FAKE_CURL_LOG="$l_dl_log" \
			FAKE_CURL_FAIL_CODE=92 \
			"$RUN_LINT_BIN" --bootstrap-only shfmt >/dev/null 2>&1
	) || l_dl_status=$?
	assertEquals "HTTP/2 stream reset (exit 92) should recover via HTTP/1.1 fallback." 0 "$l_dl_status"
	assertEquals "HTTP/2 fallback should call curl twice." 2 "$(wc -l <"$l_dl_log" | tr -d ' ')"
	assertContains "Second curl attempt must pass --http1.1." "$(sed -n '2p' "$l_dl_log")" "--http1.1"
	l_dl_exec_status=0
	[ -x "$l_dl_tool_root/shfmt/3.13.0/linux-amd64/shfmt" ] || l_dl_exec_status=$?
	assertEquals "Recovered tool binary must be executable." 0 "$l_dl_exec_status"

	: >"$l_dl_log"
	l_dl_fail_root="$TEST_TMPDIR/dl-tool-root-fail"
	l_dl_fail_status=0
	(
		PATH="$l_dl_fake_bin:${PATH:-/usr/bin:/bin}" \
			ZXFER_LINT_TOOL_DIR="$l_dl_fail_root" \
			FAKE_CURL_LOG="$l_dl_log" \
			FAKE_CURL_FAIL_CODE=22 \
			"$RUN_LINT_BIN" --bootstrap-only shfmt >/dev/null 2>&1
	) || l_dl_fail_status=$?
	assertEquals "Non-HTTP/2 curl errors must fail closed with curl's exit status." 22 "$l_dl_fail_status"
	assertEquals "Non-HTTP/2 errors must not retry with --http1.1." 1 "$(wc -l <"$l_dl_log" | tr -d ' ')"
	assertEquals "Failed downloads must remove temporary partial files." "" \
		"$(find "$l_dl_fail_root/downloads" -name '*.tmp.*' 2>/dev/null)"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
