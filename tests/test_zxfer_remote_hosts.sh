#!/bin/sh
#
# shunit2 suite for remote capability negotiation in src/zxfer_ssh_transport.sh: the remote capability
# handshake and cache, helper lookup, and local/remote CLI command resolution.
#
# Test definitions use the remote-host fixture.
#
# shellcheck disable=SC1090,SC2030,SC2031,SC2034,SC2154,SC2218,SC2317,SC2329

TESTS_DIR=$(dirname "$0")
TEST_ORIGINAL_PATH=$PATH

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# shellcheck source=tests/helpers/remote_host_fixtures.sh
. "$TESTS_DIR/helpers/remote_host_fixtures.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_remote_hosts"
	zxfer_test_remote_host_fixture_one_time_setup
}

oneTimeTearDown() {
	zxfer_test_remote_host_fixture_one_time_teardown
	zxfer_test_cleanup_tmpdir
}

setUp() {
	zxfer_test_remote_host_fixture_setup
}

tearDown() {
	zxfer_test_remote_host_fixture_teardown
}

zxfer_test_stub_remote_probe_capture() {
	zxfer_capture_remote_probe_output() {
		l_test_probe_count=$(($(cat "$ZXFER_TEST_PROBE_COUNT_FILE") + 1))
		printf '%s\n' "$l_test_probe_count" >"$ZXFER_TEST_PROBE_COUNT_FILE"
		printf '%s %s\n' "${3:-}" "$2" >>"$ZXFER_TEST_PROBE_LOG"
		g_zxfer_remote_probe_stdout=$ZXFER_TEST_PROBE_RESPONSE
		if [ "${3:-}" = destination ] && [ -n "${ZXFER_TEST_TARGET_PROBE_RESPONSE:-}" ]; then
			g_zxfer_remote_probe_stdout=$ZXFER_TEST_TARGET_PROBE_RESPONSE
		fi
		g_zxfer_remote_probe_stderr=""
		return 0
	}
}

# Stand in for ssh in the direct tool probe: DIRECT_CASE picks the outcome.
zxfer_test_stub_direct_tool_probe_invoke() {
	zxfer_ssh_shell_command_for_host() {
		[ "$1" != record ] || return 0
		case $DIRECT_CASE in
		missing) return 10 ;;
		stderr)
			printf '%s\n' "Host key verification failed." >&2
			return 255
			;;
		noise)
			printf '%s\n' "wrapper startup noise"
			return 255
			;;
		*) printf '%s\n' "bin/zstd" ;;
		esac
	}
}

# Reset the probe count and log used by zxfer_test_stub_remote_probe_capture.
zxfer_test_reset_remote_probe_counters() {
	ZXFER_TEST_PROBE_COUNT_FILE="$TEST_TMPDIR/remote-probe.count"
	ZXFER_TEST_PROBE_LOG="$TEST_TMPDIR/remote-probe.log"
	printf '0\n' >"$ZXFER_TEST_PROBE_COUNT_FILE"
	: >"$ZXFER_TEST_PROBE_LOG"
	ZXFER_TEST_PROBE_RESPONSE=$(fake_remote_capability_response)
	ZXFER_TEST_TARGET_PROBE_RESPONSE=""
}

# Set the options a host's capability scope depends on, then print the
# requested tools for each HOST:TOOL operand (TOOL may be empty), one per line.
# Usage: zxfer_test_print_capability_scopes O_HOST T_HOST R_SOURCE JOBS
# RESTORE BACKUP COMPRESS COMPRESS_CMD DECOMPRESS_CMD HOST:TOOL...
zxfer_test_print_capability_scopes() {
	g_option_O_origin_host=$1
	g_option_T_target_host=$2
	g_option_R_recursive=$3
	g_option_j_jobs=$4
	g_option_e_restore_property_mode=$5
	g_option_k_backup_property_mode=$6
	g_option_z_compress=$7
	g_cmd_compress=$8
	g_cmd_decompress=$9
	shift 9
	for l_scope_operand in "$@"; do
		zxfer_get_remote_capability_requested_tools_for_host \
			"${l_scope_operand%%:*}" "${l_scope_operand#*:}"
		printf '%s\n' "$g_zxfer_remote_capability_requested_tools_result"
	done
}

################################################################################
# Parser
################################################################################

test_parse_remote_capability_response_accepts_well_formed_answers() {
	tab=$(printf '\t')
	# One answer holds every accepted record shape: a found tool whose path
	# OmniOS sh quotes, a missing one (status 1), another status, and a tool
	# zxfer did not ask about. It is parsed with IFS unset and globbing off,
	# which the parser must restore.
	answer="ZXFER_REMOTE_CAPS_V2
os${tab}SunOS
tool${tab}zfs${tab}0${tab}'/usr/sbin/zfs'
tool${tab}parallel${tab}1${tab}-
tool${tab}cat${tab}127${tab}-
tool${tab}weirdtool${tab}0${tab}/remote/bin/weirdtool
end
"
	(
		unset IFS
		set -f
		zxfer_parse_remote_capability_response origin.example "$answer" "zfs parallel cat" || exit 8
		[ "${IFS+set}" != set ] || exit 9
		[ "${-#*f}" != "$-" ] || exit 10
		zxfer_lookup_remote_cached_os origin.example || exit 11
		printf 'os=%s\n' "$g_zxfer_os_result"
		for l_test_tool in zfs parallel cat weirdtool absent ""; do
			zxfer_lookup_remote_cached_tool origin.example "$l_test_tool"
			printf '%s=%s:%s:%s\n' "$l_test_tool" "$?" \
				"$g_zxfer_remote_capability_tool_status_result" \
				"$g_zxfer_remote_capability_tool_path_result"
		done
		# A stored record without its path field is never returned.
		g_zxfer_remote_tool_cache=$(printf 'origin.example\tzfs\t0')
		zxfer_lookup_remote_cached_tool origin.example zfs
		printf 'partial=%s\n' "$?"
	) >"$TEST_TMPDIR/accepted_answer.out"
	status=$?

	assertEquals "Parsing must restore an unset IFS and disabled globbing." 0 "$status"
	assertEquals "Each record should keep its status, and a validated, unquoted path only for status 0." \
		"os=SunOS
zfs=0:0:/usr/sbin/zfs
parallel=0:1:
cat=0:127:
weirdtool=0:0:/remote/bin/weirdtool
absent=1::
=1::
partial=1" "$(cat "$TEST_TMPDIR/accepted_answer.out")"
}

test_parse_remote_capability_response_rejects_every_malformed_answer() {
	tab=$(printf '\t')
	cr=$(printf '\r')
	header="ZXFER_REMOTE_CAPS_V2
os${tab}RemoteOS"
	zfs_record="tool${tab}zfs${tab}0${tab}/remote/bin/zfs"
	failures=""
	# Each case: name|the whole answer. A malformed line anywhere fails it all.
	for case_spec in \
		"retired V1 header|ZXFER_REMOTE_CAPS_V1
os${tab}RemoteOS
$zfs_record
end" \
		"os line without a value|ZXFER_REMOTE_CAPS_V2
os
$zfs_record
end" \
		"no end line|$header
$zfs_record" \
		"a line after end|$header
$zfs_record
end
extra${tab}line" \
		"non-numeric status|$header
tool${tab}zfs${tab}oops${tab}/remote/bin/zfs
end" \
		"five fields|$header
$zfs_record${tab}extra
end" \
		"three fields|$header
tool${tab}zfs${tab}0
end" \
		"empty tool name|$header
tool${tab}${tab}0${tab}/remote/bin/zfs
end" \
		"carriage return in a tool name|$header
tool${tab}zfs${cr}${tab}0${tab}/remote/bin/zfs
end" \
		"carriage return in a path|$header
tool${tab}zfs${tab}0${tab}/remote/bin/zfs${cr}
end" \
		"empty status|$header
tool${tab}zfs${tab}${tab}/remote/bin/zfs
end" \
		"found tool without a path|$header
tool${tab}zfs${tab}0${tab}-
end" \
		"missing tool with a path|$header
$zfs_record
tool${tab}cat${tab}1${tab}/remote/bin/cat
end" \
		"relative helper path|$header
tool${tab}zfs${tab}0${tab}bin/zfs
end" \
		"unknown record kind|$header
$zfs_record
helper${tab}cat${tab}0${tab}/remote/bin/cat
end" \
		"no zfs record|$header
tool${tab}cat${tab}0${tab}/remote/bin/cat
end" \
		"blank record line|$header
$zfs_record

end" \
		"duplicate tool|$header
$zfs_record
tool${tab}zfs${tab}0${tab}/remote/bin/zfs-second
end"; do
		if zxfer_parse_remote_capability_response origin.example "${case_spec#*|}"; then
			failures="$failures [${case_spec%%|*}]"
		fi
	done
	# An answer without a record for a requested tool is truncated.
	if zxfer_parse_remote_capability_response origin.example "$header
$zfs_record
end" "zfs parallel"; then
		failures="$failures [missing requested tool]"
	fi
	# A host containing a delimiter byte cannot enter the cache tables.
	if zxfer_parse_remote_capability_response "bad${tab}host" "$header
$zfs_record
end" "zfs"; then
		failures="$failures [tab in host]"
	fi

	assertEquals "Every malformed answer should fail as a whole." "" "$failures"
	assertEquals "Rejected answers must leave the OS cache untouched." "" "$g_zxfer_remote_os_cache"
	assertEquals "Rejected answers must leave the tool cache untouched." "" "$g_zxfer_remote_tool_cache"
}

################################################################################
# Probe script and tool scope
################################################################################

test_remote_capability_probe_script_matches_the_golden_and_refuses_a_multiline_secure_path() {
	actual_script="$TEST_TMPDIR/remote-capability-probe-script.actual"
	golden_script="$ZXFER_ROOT/tests/golden/remote_capability_probe_script.golden"
	g_zxfer_secure_path='/secure/bin:/usr/bin'

	zxfer_build_remote_capability_probe_script "zfs parallel" >"$actual_script"
	build_status=$?
	expected_transport=$(awk 'NF' "$golden_script" | paste -s -d ' ' -)

	assertEquals "The capability probe renderer should succeed for a fixed secure PATH and requested-tool scope." \
		0 "$build_status"
	assertEquals "The rendered remote capability probe must retain the exact framed V2 protocol, including its end sentinel." \
		"$(cat "$golden_script")" "$(cat "$actual_script")"
	assertEquals "The transport form should be the nonblank lines joined by single spaces." \
		"$expected_transport" "$g_zxfer_remote_capability_probe_script_result"

	g_zxfer_secure_path=$(printf "/opt/trusted/bin\n/opt/translated/bin")
	probe_script=$(zxfer_build_remote_capability_probe_script "zfs")
	probe_status=$?
	zxfer_build_remote_capability_probe_script "zfs" >/dev/null

	assertEquals "Capability rendering must fail before a secure PATH newline can be translated by one-line transport." \
		1 "$probe_status"
	assertEquals "Rejected secure-PATH configuration must not print a partial capability script." \
		"" "$probe_script"
	assertEquals "Rejected secure-PATH configuration must not publish a transport script." \
		"" "$g_zxfer_remote_capability_probe_script_result"
}

test_remote_capability_requested_tools_follow_each_host_role() {
	output=$(
		# -O asks parallel (-j), cat (-e) and the compression head; -T asks
		# cat (-k) and the decompression head; any other host only zfs.
		zxfer_test_print_capability_scopes origin.example target.example "" 4 1 1 1 \
			"zstd -T0 -9" "xz -d" origin.example: target.example: other.example:
		# A host that is both -O and -T gets the union, each helper once.
		zxfer_test_print_capability_scopes shared.example shared.example "" 4 0 1 1 \
			"zstd -3" "zstd -d" shared.example:
		# The fast no-op proof defers parallel until an on-demand lookup.
		zxfer_test_print_capability_scopes origin.example "" tank/src 4 0 0 0 "" "" \
			origin.example: origin.example:parallel
		# A tool inside the scope keeps it (so the cache is shared); one
		# outside narrows the probe to zfs and that tool.
		zxfer_test_print_capability_scopes origin.example "" "" 1 1 0 0 "" "" \
			origin.example:cat origin.example:zfs origin.example:xz
		# Heads split as the resolver splits them; a command it rejects adds
		# nothing.
		zxfer_test_print_capability_scopes origin.example target.example "" 1 0 0 1 \
			"zstd|x -3" "'zstd' -d" origin.example: target.example:
	)
	(
		unset IFS
		set +f
		zxfer_test_print_capability_scopes origin.example "" "" 1 0 0 1 "zst* -3" "" \
			origin.example: >"$TEST_TMPDIR/literal_scope.out"
		[ "${IFS+set}" != set ] || exit 9
		[ "${-#*f}" = "$-" ] || exit 10
	)
	literal_status=$?

	assertEquals "Each host should ask for exactly the helpers its roles need." \
		"zfs parallel cat zstd
zfs cat xz
zfs
zfs parallel zstd cat
zfs
zfs parallel
zfs cat
zfs cat
zfs xz
zfs zstd|
zfs" "$output"
	assertEquals "A head must be taken literally, and IFS and globbing restored." \
		"0|zfs zst*" "$literal_status|$(cat "$TEST_TMPDIR/literal_scope.out")"
}

################################################################################
# Append-only capability cache
################################################################################

test_remote_host_capabilities_are_cached_per_host_and_tool_scope() {
	zxfer_test_reset_remote_probe_counters
	output=$(
		(
			set +e
			zxfer_test_stub_remote_probe_capture
			tab=$(printf '\t')
			# First probe returns only zfs and cat so requesting parallel
			# later triggers a targeted incremental probe for parallel only.
			ZXFER_TEST_PROBE_RESPONSE="ZXFER_REMOTE_CAPS_V2
os${tab}RemoteOS
tool${tab}zfs${tab}0${tab}/remote/bin/zfs
tool${tab}cat${tab}0${tab}/remote/bin/cat
end"
			g_option_V_very_verbose=1
			g_zxfer_profile_remote_capability_bootstrap_live=0
			g_zxfer_profile_remote_capability_bootstrap_memory=0
			g_zxfer_profile_remote_cli_tool_direct_probes=0
			g_option_O_origin_host=origin.example
			g_option_T_target_host=target.example
			g_option_e_restore_property_mode=1
			zxfer_ensure_remote_host_capabilities origin.example source >"$TEST_TMPDIR/miss.out" || exit 11
			zxfer_ensure_remote_host_capabilities origin.example source >"$TEST_TMPDIR/hit.out" || exit 12
			zxfer_get_os origin.example source >"$TEST_TMPDIR/cached_os.out" || exit 20
			zxfer_resolve_remote_required_tool origin.example cat cat source || exit 13
			printf 'resolved_cat=%s direct_probes=%s\n' "$g_zxfer_required_tool_result" \
				"$g_zxfer_profile_remote_cli_tool_direct_probes"
			# A tool outside the scope probes only that missing tool and
			# appends it without losing earlier cached tools.
			ZXFER_TEST_PROBE_RESPONSE="ZXFER_REMOTE_CAPS_V2
os${tab}RemoteOS
tool${tab}parallel${tab}0${tab}/opt/bin/parallel
end"
			zxfer_ensure_remote_host_capabilities origin.example source parallel >/dev/null || exit 14
			# Without a side the -T host populates the cache and then answers
			# destination lookups; an unlisted host appends without evicting.
			ZXFER_TEST_PROBE_RESPONSE=$(fake_remote_capability_response)
			zxfer_ensure_remote_host_capabilities target.example >/dev/null || exit 15
			zxfer_ensure_remote_host_capabilities target.example destination >/dev/null || exit 16
			zxfer_ensure_remote_host_capabilities unlisted.example >/dev/null || exit 17
			# Bad lookups and roles fail without probing.
			zxfer_ensure_remote_host_capabilities origin.example other >/dev/null && exit 18
			zxfer_ensure_remote_host_capabilities "" source >/dev/null && exit 19
			# A failed probe keeps its status and mutates neither cache.
			zxfer_fetch_remote_host_capabilities_live() {
				return 37
			}
			zxfer_ensure_remote_host_capabilities failing.example destination >/dev/null
			l_failed_status=$?
			zxfer_lookup_remote_cached_os failing.example
			l_failing_cached=$?
			zxfer_lookup_remote_cached_os origin.example
			l_origin_still=$g_zxfer_os_result
			zxfer_lookup_remote_cached_os target.example
			l_target_still=$g_zxfer_os_result
			zxfer_lookup_remote_cached_os unlisted.example
			l_unlisted_still=$g_zxfer_os_result
			printf 'failed_probe=%s failing_cached=%s\n' "$l_failed_status" "$l_failing_cached"
			printf 'live=%s memory=%s\n' "$g_zxfer_profile_remote_capability_bootstrap_live" \
				"$g_zxfer_profile_remote_capability_bootstrap_memory"
			printf 'cached_hosts=%s|%s|%s\n' "$l_origin_still" "$l_target_still" "$l_unlisted_still"
		) 2>/dev/null
	)
	status=$?

	assertEquals "Every lookup should behave as expected." 0 "$status"
	assertEquals "Four live probes and four memory hits should retain all three hosts." \
		"resolved_cat=/remote/bin/cat direct_probes=0
failed_probe=37 failing_cached=1
live=4 memory=4
cached_hosts=RemoteOS|RemoteOS|RemoteOS" "$output"
	assertEquals "The probe count should match." 4 "$(cat "$ZXFER_TEST_PROBE_COUNT_FILE")"
	assertEquals "Preparation publishes cache state without duplicating wire output." \
		"" "$(cat "$TEST_TMPDIR/miss.out" "$TEST_TMPDIR/hit.out")"
	assertEquals "A cached OS lookup reads the append-only OS cache." \
		"RemoteOS" "$(cat "$TEST_TMPDIR/cached_os.out")"
	assertContains "The first probe should ask for the whole scope." \
		"$(sed -n '1p' "$ZXFER_TEST_PROBE_LOG")" "for l_tool in '\\''zfs'\\'' '\\''cat'\\''; do"
	assertContains "An incremental probe on a warm host should ask only for the missing tool." \
		"$(sed -n '2p' "$ZXFER_TEST_PROBE_LOG")" "for l_tool in '\\''parallel'\\''; do"
}

test_incremental_remote_tool_probe_appends_without_overwriting_cached_tools() {
	zxfer_test_reset_remote_probe_counters
	output=$(
		(
			set +e
			zxfer_test_stub_remote_probe_capture
			tab=$(printf '\t')
			g_option_O_origin_host=origin.example
			g_option_T_target_host=""
			g_option_R_recursive=tank/src
			g_option_j_jobs=4
			g_option_z_compress=1
			g_cmd_compress="zstd -3"
			g_zxfer_profile_remote_capability_bootstrap_live=0
			g_zxfer_profile_remote_capability_bootstrap_memory=0
			g_zxfer_profile_remote_cli_tool_direct_probes=0

			# Startup preload on -O -j -z -R defers parallel and caches zfs + zstd.
			ZXFER_TEST_PROBE_RESPONSE="ZXFER_REMOTE_CAPS_V2
os${tab}FreeBSD
tool${tab}zfs${tab}0${tab}/sbin/zfs
tool${tab}zstd${tab}0${tab}/usr/local/bin/zstd
end"
			zxfer_preload_remote_host_capabilities origin.example source || exit 11

			# Requesting parallel later probes only parallel and keeps zfs + zstd.
			ZXFER_TEST_PROBE_RESPONSE="ZXFER_REMOTE_CAPS_V2
os${tab}FreeBSD
tool${tab}parallel${tab}0${tab}/usr/local/bin/parallel
end"
			zxfer_resolve_remote_required_tool origin.example parallel parallel source || exit 12
			l_parallel_path=$g_zxfer_required_tool_result

			# Subsequent lookups for zstd, zfs, and OS all hit memory without probing again.
			zxfer_resolve_remote_required_tool origin.example zstd "compression command" source || exit 13
			l_zstd_path=$g_zxfer_required_tool_result
			zxfer_resolve_remote_required_tool origin.example zfs zfs source || exit 14
			l_zfs_path=$g_zxfer_required_tool_result
			l_os=$(zxfer_get_os origin.example source) || exit 15

			printf 'os=%s zfs=%s zstd=%s parallel=%s\n' \
				"$l_os" "$l_zfs_path" "$l_zstd_path" "$l_parallel_path"
			printf 'live=%s memory=%s direct=%s\n' \
				"$g_zxfer_profile_remote_capability_bootstrap_live" \
				"$g_zxfer_profile_remote_capability_bootstrap_memory" \
				"$g_zxfer_profile_remote_cli_tool_direct_probes"
		)
	)
	status=$?

	assertEquals "Incremental tool resolution should keep every earlier cached tool intact." 0 "$status"
	assertEquals "OS, zfs, zstd, and parallel should all resolve with only two live probes and no thrashing." \
		"os=FreeBSD zfs=/sbin/zfs zstd=/usr/local/bin/zstd parallel=/usr/local/bin/parallel
live=2 memory=2 direct=0" "$output"
	assertEquals "Exactly two probes (initial zfs+zstd, incremental parallel) should have run." \
		2 "$(cat "$ZXFER_TEST_PROBE_COUNT_FILE")"
	assertContains "Initial preload should probe zfs and zstd." \
		"$(sed -n '1p' "$ZXFER_TEST_PROBE_LOG")" "for l_tool in '\\''zfs'\\'' '\\''zstd'\\''; do"
	assertContains "Incremental probe should request only parallel." \
		"$(sed -n '2p' "$ZXFER_TEST_PROBE_LOG")" "for l_tool in '\\''parallel'\\''; do"
}

test_shared_host_lookups_read_one_validated_cache_without_reparsing() {
	zxfer_test_reset_remote_probe_counters
	output=$(
		(
			zxfer_test_stub_remote_probe_capture
			g_option_O_origin_host=shared.example
			g_option_T_target_host=shared.example
			zxfer_ensure_remote_host_capabilities shared.example source || exit 11
			zxfer_parse_remote_capability_response() { return 29; }
			zxfer_get_os shared.example destination || exit 12
			zxfer_resolve_remote_required_tool shared.example zfs zfs destination || exit 13
			printf 'zfs=%s\n' "$g_zxfer_required_tool_result"
		)
	)
	status=$?
	assertEquals "Both roles should read the same validated cache without reparsing." 0 "$status"
	assertEquals "The shared host cache supplies the destination OS and tool." \
		"RemoteOS
zfs=/remote/bin/zfs" "$output"
	assertEquals "A shared host and scope should need one live probe." \
		1 "$(cat "$ZXFER_TEST_PROBE_COUNT_FILE")"
}

################################################################################
# Live probe, remote OS and probe capture
################################################################################

test_zxfer_fetch_remote_host_capabilities_live_handles_csh_remote_shell() {
	l_csh_shell=$(find_csh_shell_for_tests)
	if [ "$l_csh_shell" = "" ]; then
		return 0
	fi

	realistic_ssh_bin="$TEST_TMPDIR/fake_ssh_caps_csh_exec"
	realistic_ssh_log="$TEST_TMPDIR/fake_ssh_caps_csh_exec.log"
	secure_bin_dir="$TEST_TMPDIR/remote_caps_csh_secure_bin"
	stdout_file="$TEST_TMPDIR/remote_caps_csh.out"
	stderr_file="$TEST_TMPDIR/remote_caps_csh.err"
	mkdir -p "$secure_bin_dir"
	create_fake_ssh_join_csh_exec_bin "$realistic_ssh_bin" "$l_csh_shell"
	cat >"$secure_bin_dir/uname" <<'EOF'
#!/bin/sh
printf '%s\n' "RemoteOS"
EOF
	chmod +x "$secure_bin_dir/uname"
	cat >"$secure_bin_dir/zfs" <<'EOF'
#!/bin/sh
exit 0
EOF
	chmod +x "$secure_bin_dir/zfs"

	g_cmd_ssh="$realistic_ssh_bin"
	g_option_O_origin_host="backup@example.com"
	g_zxfer_secure_path="$secure_bin_dir"
	FAKE_SSH_LOG="$realistic_ssh_log"
	export FAKE_SSH_LOG

	zxfer_fetch_remote_host_capabilities_live "backup@example.com" source "zfs" \
		2>"$stderr_file"
	status=$?
	printf '%s\n' "$g_zxfer_remote_probe_stdout" >"$stdout_file"

	unset FAKE_SSH_LOG

	assertEquals "Live remote capability probes should succeed when the remote login shell is csh/tcsh." \
		0 "$status"
	assertEquals "Live remote capability probes should not emit unmatched-quote syntax errors through csh/tcsh." \
		"" "$(cat "$stderr_file")"
	assertContains "Live remote capability probes should still advertise the negotiated V2 payload." \
		"$(cat "$stdout_file")" "ZXFER_REMOTE_CAPS_V2"
	assertContains "Live remote capability probes should preserve the remote operating-system record through csh/tcsh." \
		"$(cat "$stdout_file")" "os	RemoteOS"
	assertContains "Live remote capability probes should preserve the requested remote zfs helper through csh/tcsh." \
		"$(cat "$stdout_file")" "tool	zfs	0	$secure_bin_dir/zfs"
	assertEquals "The csh/tcsh transport should receive one physical command line after the logged host line." \
		2 "$(sed -n '$=' "$realistic_ssh_log")"
}

test_get_os_fails_closed_when_the_direct_probe_fails_or_prints_nothing() {
	failed_output=$(
		(
			zxfer_ensure_remote_host_capabilities() {
				return 1
			}
			zxfer_ssh_shell_command_for_host() {
				[ "$1" != record ] || return 0
				printf '%s\n' "Permission denied (publickey)." >&2
				return 255
			}
			zxfer_get_os origin.example source
		)
	)
	failed_status=$?
	empty_output=$(
		(
			zxfer_ensure_remote_host_capabilities() {
				return 1
			}
			zxfer_ssh_shell_command_for_host() {
				return 0
			}
			zxfer_get_os origin.example source
		)
	)
	empty_status=$?

	assertEquals "A failed direct probe should fail and print the probe's stderr." \
		"1|Permission denied (publickey)." "$failed_status|$failed_output"
	assertEquals "A direct probe that prints nothing should fail silently." \
		"1|" "$empty_status|$empty_output"
}

test_get_os_treats_local_ssh_path_as_literal() {
	marker="$TEST_TMPDIR/get_os_ssh_marker"
	old_cmd_ssh=${g_cmd_ssh:-}
	g_cmd_ssh="/bin/echo; touch $marker #"

	if zxfer_get_os "backup@example.com" >/dev/null 2>&1; then
		status=0
	else
		status=$?
	fi
	g_cmd_ssh=$old_cmd_ssh

	: "$status"
	assertFalse "Local ssh helper paths should not execute shell metacharacters during OS detection." \
		"[ -e '$marker' ]"
}

test_zxfer_capture_remote_probe_output_throws_before_staging_or_running_ssh() {
	# ssh runs in a command substitution with stderr staged, so a bad policy
	# or host spec must throw here first, where the report reaches the
	# operator.
	l_never_ssh="$TEST_TMPDIR/capture_never_ssh"
	printf '#!/bin/sh\nprintf "ssh ran\\n"\n' >"$l_never_ssh"
	chmod +x "$l_never_ssh"
	for l_capture_case in policy host_spec; do
		l_capture_spec=origin.example
		[ "$l_capture_case" = policy ] || l_capture_spec='origin.example "pfexec"'
		output=$(
			(
				g_cmd_ssh=$l_never_ssh
				[ "$l_capture_case" != policy ] ||
					ZXFER_SSH_USER_KNOWN_HOSTS_FILE=relative/known_hosts
				zxfer_ensure_runtime_artifact_file() {
					printf 'staged\n'
				}
				zxfer_throw_error() {
					printf 'throw: %s\n' "$1"
					exit 7
				}
				zxfer_capture_remote_probe_output "$l_capture_spec" "'true'" source
			) 2>&1
		)
		status=$?
		l_capture_message="Host spec (-O/-T) must use literal whitespace-delimited tokens only; shell quotes and backslash escapes are not supported."
		[ "$l_capture_case" != policy ] ||
			l_capture_message="ZXFER_SSH_USER_KNOWN_HOSTS_FILE must be an absolute path."

		assertEquals "[$l_capture_case] should throw before staging stderr or running ssh." \
			"7|throw: $l_capture_message" "$status|$output"
	done
}

test_zxfer_capture_remote_probe_output_rethrows_tempfile_allocation_failures() {
	set +e
	output=$(
		(
			zxfer_create_runtime_artifact_file() {
				return 1
			}
			zxfer_throw_error() {
				printf 'message=%s\n' "$1" >&2
				exit 1
			}
			zxfer_capture_remote_probe_output "origin.example" "'sh' '-c' 'printf ok'" source
		) 2>&1
	)
	status=$?

	assertEquals "Remote probe capture should fail closed when it cannot stage stderr." \
		1 "$status"
	assertContains "Remote probe capture should keep the temp-file diagnostic." \
		"$output" "message=Error creating temporary file."
}

test_zxfer_capture_remote_probe_output_reports_stderr_capture_failures() {
	set +e
	output=$(
		(
			zxfer_ssh_shell_command_for_host() {
				[ "$1" != record ] || return 0
				printf '%s\n' "probe-stdout"
				printf '%s\n' "Permission denied (publickey)." >&2
				return 255
			}
			zxfer_read_runtime_artifact_file() {
				return 9
			}
			zxfer_capture_remote_probe_output "origin.example" "'sh' '-c' 'printf ok'" source
			printf 'status=%s\n' "$?"
			printf 'capture_failed=%s\n' "${g_zxfer_remote_probe_capture_failed:-0}"
			printf 'stdout=<%s>\n' "$g_zxfer_remote_probe_stdout"
			printf 'stderr=<%s>\n' "$g_zxfer_remote_probe_stderr"
		) 2>&1
	)

	assertContains "A stderr read failure should return the read status." \
		"$output" "status=9"
	assertContains "A stderr read failure should be flagged as a capture failure." \
		"$output" "capture_failed=1"
	assertContains "A failed capture should drop stdout." \
		"$output" "stdout=<>"
	assertContains "A failed capture should explain what could not be read." \
		"$output" "stderr=<Failed to read remote probe stderr capture from local staging.>"
}

test_zxfer_capture_remote_probe_output_reuses_and_truncates_stderr_file_across_probes() {
	output=$(
		(
			set +e
			g_option_O_origin_host=origin.example
			g_option_V_very_verbose=1
			l_probe_err_log="$TEST_TMPDIR/probe-reuse-V.err"
			: >"$l_probe_err_log"
			l_probe_turn=0
			zxfer_ssh_shell_command_for_host() {
				[ "$1" != record ] || return 0
				if [ "$l_probe_turn" -eq 1 ]; then
					printf 'first-out\n'
					printf 'first stderr warning\n' >&2
					return 255
				elif [ "$l_probe_turn" -eq 2 ]; then
					printf 'second-out\n'
					return 0
				else
					printf 'third-out\n'
					printf 'third stderr detail\n' >&2
					return 7
				fi
			}

			l_probe_turn=1
			zxfer_capture_remote_probe_output "origin.example" "'true'" source 2>>"$l_probe_err_log"
			l_status1=$?
			l_path1=$g_zxfer_remote_probe_stderr_file
			l_counter1=$g_zxfer_run_tmp_counter
			l_err1=$g_zxfer_remote_probe_stderr
			l_label1=$g_zxfer_remote_command_context_label_result

			l_probe_turn=2
			zxfer_capture_remote_probe_output "origin.example" "'true'" source 2>>"$l_probe_err_log"
			l_status2=$?
			l_path2=$g_zxfer_remote_probe_stderr_file
			l_counter2=$g_zxfer_run_tmp_counter
			l_err2=$g_zxfer_remote_probe_stderr

			l_probe_turn=3
			zxfer_capture_remote_probe_output "origin.example" "'true'" source 2>>"$l_probe_err_log"
			l_status3=$?
			l_path3=$g_zxfer_remote_probe_stderr_file
			l_counter3=$g_zxfer_run_tmp_counter
			l_err3=$g_zxfer_remote_probe_stderr

			same_path=no
			[ "$l_path1" = "$l_path2" ] && [ "$l_path2" = "$l_path3" ] && same_path=yes
			same_counter=no
			[ "$l_counter1" = "$l_counter2" ] && [ "$l_counter2" = "$l_counter3" ] && same_counter=yes

			zxfer_reset_remote_host_state
			printf 'same_path=%s same_counter=%s label=<%s>\n' "$same_path" "$same_counter" "$l_label1"
			printf 'p1=%s:<%s>\n' "$l_status1" "$l_err1"
			printf 'p2=%s:<%s>\n' "$l_status2" "$l_err2"
			printf 'p3=%s:<%s>\n' "$l_status3" "$l_err3"
			printf 'after_reset=<%s>\n' "$g_zxfer_remote_probe_stderr_file"
			printf 'err_line1=%s\n' "$(sed -n '1p' "$l_probe_err_log")"
		)
	)

	assertEquals "Consecutive remote probes should reuse one stderr capture file, truncate stale bytes before ssh, render the -V label in-shell, and reset the handle." \
		"same_path=yes same_counter=yes label=<origin: origin.example>
p1=255:<first stderr warning
>
p2=0:<>
p3=7:<third stderr detail
>
after_reset=<>
err_line1=Running remote probe [origin: origin.example]: 'true'" "$output"

	trunc_output=$(
		(
			set +e
			zxfer_write_runtime_artifact_file() {
				return 13
			}
			zxfer_ssh_shell_command_for_host() {
				[ "$1" != record ] || return 0
				printf 'ssh ran\n'
			}
			zxfer_throw_error() {
				printf 'throw=%s:%s\n' "${2:-1}" "$1"
				exit "${2:-1}"
			}
			zxfer_capture_remote_probe_output "origin.example" "'true'" source
		) 2>&1
	)
	trunc_status=$?
	assertEquals "A failed stderr-file truncation must fail closed before ssh runs." \
		"13|throw=13:Error creating temporary file." "$trunc_status|$trunc_output"
}

test_zxfer_capture_remote_probe_output_keeps_probe_stderr_clean_under_very_verbose() {
	l_fake_ssh="$TEST_TMPDIR/probe_clean_ssh"
	cat >"$l_fake_ssh" <<'EOF'
#!/bin/sh
printf 'probe-ok\n'
[ -z "${PROBE_SSH_STDERR:-}" ] || printf '%s\n' "$PROBE_SSH_STDERR" >&2
exit "${PROBE_SSH_STATUS:-0}"
EOF
	chmod +x "$l_fake_ssh"
	l_caller_err="$TEST_TMPDIR/probe_clean_caller.err"
	: >"$l_caller_err"

	l_out=$(
		g_cmd_ssh=$l_fake_ssh
		g_option_O_origin_host=origin.example
		g_option_V_very_verbose=1
		zxfer_refresh_remote_zfs_commands

		l_reads=0
		zxfer_read_runtime_artifact_file() {
			l_reads=$((l_reads + 1))
			g_zxfer_runtime_artifact_read_result=$(cat "$1")
		}
		PROBE_SSH_STDERR=""
		PROBE_SSH_STATUS=0
		export PROBE_SSH_STDERR PROBE_SSH_STATUS
		zxfer_capture_remote_probe_output origin.example "'true'" source 2>>"$l_caller_err"
		printf 'clean=%s|reads=%s|stderr=<%s>|file_nonempty=%s\n' \
			"$?" "$l_reads" "$g_zxfer_remote_probe_stderr" \
			"$([ -s "$g_zxfer_remote_probe_stderr_file" ] && printf 1 || printf 0)"

		PROBE_SSH_STDERR="Permission denied (publickey)."
		PROBE_SSH_STATUS=255
		zxfer_capture_remote_probe_output origin.example "'true'" source 2>>"$l_caller_err"
		printf 'fail=%s|stderr=<%s>\n' "$?" "$g_zxfer_remote_probe_stderr"
	)

	assertEquals "Clean -V remote probes must leave stderr staging empty without reading it, and failed probes must hold only remote stderr." \
		"clean=0|reads=0|stderr=<>|file_nonempty=0
fail=255|stderr=<Permission denied (publickey).>" "$l_out"
	assertEquals "-V probes must log Running remote probe without leaking Running remote command." \
		"2|0" "$(grep -c -F "Running remote probe [origin: origin.example]: 'true'" "$l_caller_err")|$(grep -c -F "Running remote command [" "$l_caller_err")"
}

test_zxfer_emit_remote_probe_failure_message_prefers_staged_stderr() {
	default_output=$(zxfer_emit_remote_probe_failure_message "default probe failure.")
	default_status=$?
	g_zxfer_remote_probe_stderr="staged probe failure"
	staged_output=$(zxfer_emit_remote_probe_failure_message "ignored default")
	staged_status=$?

	assertEquals "Remote probe failure message emission should print the default message when staged stderr is empty." \
		"default probe failure." "$default_output"
	assertEquals "Remote probe failure message emission should succeed when printing the default message." \
		0 "$default_status"
	assertEquals "Remote probe failure message emission should prefer staged stderr over the default message." \
		"staged probe failure" "$staged_output"
	assertEquals "Remote probe failure message emission should succeed when printing staged stderr." \
		0 "$staged_status"
}

################################################################################
# Tool resolution
################################################################################

test_resolve_remote_required_tool_maps_each_capability_record_status() {
	output=$(
		(
			set +e
			g_zxfer_secure_path="/secure/bin"
			zxfer_fetch_remote_host_capabilities_live() {
				l_test_response='ZXFER_REMOTE_CAPS_V2
os	RemoteOS
tool	zfs	0	/remote/bin/zfs
tool	parallel	1	-
tool	cat	2	-
end'
				zxfer_parse_remote_capability_response "$1" "$l_test_response"
			}
			zxfer_run_remote_probe_script() {
				printf 'unexpected direct probe\n'
				return 1
			}
			# The caller's label names the tool in its messages.
			for l_test_case in zfs:zfs "parallel:GNU parallel" cat:cat; do
				l_test_tool=${l_test_case%%:*}
				zxfer_resolve_remote_required_tool origin.example \
					"$l_test_tool" "${l_test_case#*:}" source
				printf '%s_status=%s\n' "$l_test_tool" "$?"
				printf '%s=%s\n' "$l_test_tool" "$g_zxfer_required_tool_result"
			done
		)
	)

	assertContains "Status 0 should succeed." "$output" "zfs_status=0"
	assertContains "Status 0 should print the stored helper path." \
		"$output" "zfs=/remote/bin/zfs"
	assertContains "Status 1 should report the missing dependency on the secure PATH." \
		"$output" "parallel=Required dependency \"GNU parallel\" not found on host origin.example in secure PATH (/secure/bin). Set ZXFER_SECURE_PATH/ZXFER_SECURE_PATH_APPEND for the remote host or install the binary."
	assertContains "A missing dependency should fail." "$output" "parallel_status=1"
	assertContains "Any other status should report a failed query." \
		"$output" "cat=Failed to query dependency \"cat\" on host origin.example."
	assertContains "A failed query should fail." "$output" "cat_status=1"
	assertNotContains "Recorded tools must not need a direct probe." \
		"$output" "unexpected direct probe"
}

test_resolve_remote_required_tool_maps_each_direct_probe_outcome() {
	output=$(
		(
			set +e
			g_zxfer_secure_path="/secure/bin"
			zxfer_ensure_remote_host_capabilities() {
				return 1
			}
			zxfer_test_stub_direct_tool_probe_invoke
			for DIRECT_CASE in missing stderr noise relative; do
				zxfer_resolve_remote_required_tool origin.example zstd \
					"compression command" source
				printf '%s=%s|%s\n' "$DIRECT_CASE" "$?" "$g_zxfer_required_tool_result"
			done
		)
	)

	assertContains "Exit 10 should report the missing dependency." \
		"$output" "missing=1|Required dependency \"compression command\" not found on host origin.example in secure PATH (/secure/bin)."
	assertContains "Other failures should print the probe's stderr." \
		"$output" "stderr=1|Host key verification failed."
	assertContains "Stdout-only noise should not replace the generic query failure." \
		"$output" "noise=1|Failed to query dependency \"compression command\" on host origin.example."
	assertContains "A relative path should be rejected by path validation." \
		"$output" "relative=1|Required dependency \"compression command\" on host origin.example resolved to \"bin/zstd\""
}

test_remote_probe_file_capture_preserves_bytes_status_and_empty_string_result() {
	zxfer_create_runtime_artifact_file probe-stdout
	staging=$g_zxfer_runtime_artifact_path_result
	for probe_status in 0 12; do
		output=$(
			(
				g_option_V_very_verbose=1
				g_zxfer_profile_source_ssh_shell_invocations=0
				zxfer_echoV() { :; }
				zxfer_ssh_shell_command_for_host() {
					[ "$1" != record ] || return 0
					zxfer_profile_record_ssh_invocation "$2" source
					printf 'partial\n\n'
					return "$probe_status"
				}
				g_zxfer_remote_probe_stdout=stale
				zxfer_capture_remote_probe_output origin.example "'true'" source "$staging"
				printf '%s <%s> ssh=%s' "$?" "$g_zxfer_remote_probe_stdout" \
					"$g_zxfer_profile_source_ssh_shell_invocations"
			)
		)
		assertEquals "File capture preserves the producer status." "$probe_status <> ssh=1" "$output"
		assertEquals "Trailing newlines are retained in staging." 9 "$(wc -c <"$staging" | tr -d ' ')"
	done
}

test_zxfer_resolve_cli_command_safe_delegates_the_remote_head_to_the_tool_resolver() {
	log_file="$TEST_TMPDIR/resolve_remote_cli_head.log"

	result=$(
		(
			zxfer_resolve_remote_required_tool() {
				printf '%s:%s:%s:%s\n' "$1" "$2" "$3" "$4" >"$log_file"
				g_zxfer_required_tool_result=/remote/bin/xz
			}
			zxfer_resolve_cli_command_safe "target.example" "xz -d -T0" "decompression command" destination
			printf '%s\n' "$g_zxfer_resolved_cli_command_result"
		)
	)

	assertEquals "The command head should be resolved with the host, label and side." \
		"target.example:xz:decompression command:destination" "$(cat "$log_file")"
	assertEquals "The resolved head should be requoted with the remaining arguments." \
		"'/remote/bin/xz' '-d' '-T0'" "$result"
}

test_zxfer_resolve_cli_command_safe_rejects_blank_commands_and_surfaces_remote_lookup_failures() {
	zxfer_resolve_cli_command_safe "origin.example" "   " "compression command" source
	blank_status=$?
	blank_message=$g_zxfer_resolved_cli_command_result

	lookup_output=$(
		(
			zxfer_resolve_remote_required_tool() {
				g_zxfer_required_tool_result="remote helper lookup failed"
				return 1
			}
			zxfer_resolve_cli_command_safe "origin.example" "zstd -T0 -9" "compression command" source
			printf 'status=%s %s\n' "$?" "$g_zxfer_resolved_cli_command_result"
		)
	)

	assertEquals "Blank remote CLI commands should be rejected." 1 "$blank_status"
	assertEquals "Blank remote CLI command failures should use the documented validation message." \
		"Required dependency \"compression command\" must not be empty or whitespace-only." "$blank_message"
	assertEquals "Remote CLI command resolution should surface the remote helper lookup failure verbatim." \
		"status=1 remote helper lookup failed" "$lookup_output"
}

test_zxfer_resolve_cli_command_safe_rejects_shell_quoting_before_any_remote_lookup() {
	output=$(
		(
			zxfer_resolve_remote_required_tool() {
				printf '%s\n' "unexpected remote lookup"
			}
			zxfer_resolve_cli_command_safe \
				"origin.example" \
				'"/opt/zstd dir/zstd" -T0 -9' \
				"compression command" \
				source
			printf 'status=%s %s\n' "$?" "$g_zxfer_resolved_cli_command_result"
		)
	)

	assertEquals "Remote CLI command resolution should report only the literal-token diagnostic before any remote lookup." \
		"status=1 compression command must use literal whitespace-delimited tokens only; shell quotes and backslash escapes are not supported." "$output"
}

test_dash_leading_remote_tool_is_rejected_without_calling_command_v() {
	output=$(
		(
			g_option_O_origin_host="origin.example"
			g_cmd_compress="-p foo"
			g_option_z_compress=1
			zxfer_get_remote_capability_requested_tools_for_host origin.example -p
			printf 'scope=<%s>\n' "$g_zxfer_remote_capability_requested_tools_result"
			g_zxfer_profile_remote_cli_tool_direct_probes=0
			zxfer_resolve_cli_command_safe "origin.example" "-p foo" "compression command" source
			printf 'status=%s probes=%s msg=%s\n' "$?" \
				"$g_zxfer_profile_remote_cli_tool_direct_probes" \
				"$g_zxfer_resolved_cli_command_result"
		)
	)
	assertContains "$output" "scope=<zfs>"
	assertContains "$output" 'status=1 probes=0 msg=Required dependency "compression command" not found'
}

test_preload_remote_host_capabilities_suppresses_probe_stderr_unless_verbose_without_silencing_throw_error() {
	quiet_stderr=$TEST_TMPDIR/preload_quiet.err
	verbose_stderr=$TEST_TMPDIR/preload_verbose.err
	fatal_stderr=$TEST_TMPDIR/preload_fatal.err

	quiet_status=0
	(
		g_option_v_verbose=0
		g_option_V_very_verbose=0
		zxfer_capture_remote_probe_output() {
			g_zxfer_remote_probe_stdout=""
			g_zxfer_remote_probe_stderr="ssh: ordinary probe stderr"
			return 255
		}
		zxfer_preload_remote_host_capabilities origin.example source
	) 2>"$quiet_stderr" || quiet_status=$?

	verbose_status=0
	(
		g_option_v_verbose=1
		g_option_V_very_verbose=0
		zxfer_capture_remote_probe_output() {
			g_zxfer_remote_probe_stdout=""
			g_zxfer_remote_probe_stderr="ssh: ordinary probe stderr"
			return 255
		}
		zxfer_preload_remote_host_capabilities origin.example source
	) 2>"$verbose_stderr" || verbose_status=$?

	fatal_status=0
	(
		g_option_v_verbose=0
		g_option_V_very_verbose=0
		zxfer_capture_remote_probe_output() {
			zxfer_throw_error "Simulated capability staging failure." 9
		}
		zxfer_preload_remote_host_capabilities origin.example source
	) 2>"$fatal_stderr" || fatal_status=$?

	assertEquals "Quiet preload failure returns 1." 1 "$quiet_status"
	assertEquals "Quiet preload suppresses ordinary probe failure stderr." "" "$(cat "$quiet_stderr")"
	assertEquals "Verbose preload failure returns 1." 1 "$verbose_status"
	assertEquals "Verbose preload preserves ordinary probe failure stderr." \
		"ssh: ordinary probe stderr" "$(cat "$verbose_stderr")"
	assertEquals "Fatal internal throw_error during preload preserves exit status." 9 "$fatal_status"
	assertTrue "Fatal internal throw_error during preload still emits diagnostic stderr." \
		"grep -Fq 'Simulated capability staging failure.' '$fatal_stderr'"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
