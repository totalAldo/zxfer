#!/bin/sh
#
# shunit2 tests for CLI parsing in src/zxfer_session.sh: option defaults, switch parsing, and
# the -z/-Z compression refresh it owns. Parser cases stub the resolver and
# remote zfs refresh; command lookup is also exercised through the real resolver. The usage errors of the consistency check and the parser
# are pinned by the golden transcripts in tests/test_contract_cli_golden.sh.
#
# shellcheck disable=SC1090,SC2016,SC2030,SC2031,SC2034,SC2154,SC2317,SC2329

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_cli"
}

setUp() {
	OPTIND=1
	zxfer_init_cli_option_defaults
	g_cmd_compress="zstd -3"
	g_cmd_decompress="zstd -d"
	zxfer_resolve_cli_command_safe() {
		g_zxfer_resolved_cli_command_result=$2
	}
	zxfer_refresh_remote_zfs_commands() {
		:
	}
}

# Purpose: Parse one switch set from the option defaults and print every
# parsed option as a <name=value> line.
# Usage: cli_test_parse_options ARG...
cli_test_parse_options() {
	(
		zxfer_init_cli_option_defaults
		OPTIND=1
		zxfer_read_command_line_switches "$@"
		printf '<%s>\n' \
			"b=$g_option_b_beep_always" "B=$g_option_B_beep_on_success" \
			"c=$g_option_c_services" "d=$g_option_d_delete_destination_snapshots" \
			"D=$g_option_D_display_progress_bar" "e=$g_option_e_restore_property_mode" \
			"F=$g_option_F_force_rollback" "g=$g_option_g_grandfather_protection" \
			"I=$g_option_I_ignore_properties" "j=$g_option_j_jobs" \
			"k=$g_option_k_backup_property_mode" "m=$g_option_m_migrate" \
			"n=$g_option_n_dryrun" "N=$g_option_N_nonrecursive" \
			"o=$g_option_o_override_property" "O=$g_option_O_origin_host" \
			"P=$g_option_P_transfer_property" "R=$g_option_R_recursive" \
			"s=$g_option_s_make_snapshot" "T=$g_option_T_target_host" \
			"U=$g_option_U_skip_unsupported_properties" "v=$g_option_v_verbose" \
			"V=$g_option_V_very_verbose" "w=$g_option_w_raw_send" \
			"x=$g_option_x_exclude_datasets" "Y=$g_option_Y_yield_iterations" \
			"z=$g_option_z_compress" "compress=$g_cmd_compress"
	)
}

test_zxfer_init_cli_option_defaults_resets_complete_owned_state() {
	g_option_b_beep_always=9
	g_option_j_jobs=9
	g_option_O_origin_host="dirty-origin"
	g_option_Y_yield_iterations=9
	zxfer_init_cli_option_defaults

	boolean_defaults="$g_option_b_beep_always:$g_option_B_beep_on_success:$g_option_d_delete_destination_snapshots:$g_option_e_restore_property_mode:$g_option_k_backup_property_mode:$g_option_P_transfer_property:$g_option_m_migrate:$g_option_n_dryrun:$g_option_s_make_snapshot:$g_option_U_skip_unsupported_properties:$g_option_v_verbose:$g_option_V_very_verbose:$g_option_w_raw_send:$g_option_z_compress"
	string_defaults="$g_option_c_services$g_option_D_display_progress_bar$g_option_F_force_rollback$g_option_g_grandfather_protection$g_option_I_ignore_properties$g_option_o_override_property$g_option_O_origin_host$g_option_R_recursive$g_option_N_nonrecursive$g_option_T_target_host$g_option_x_exclude_datasets"

	assertEquals "Every boolean CLI option should reset to disabled." \
		"0:0:0:0:0:0:0:0:0:0:0:0:0:0" "$boolean_defaults"
	assertEquals "Every string CLI option should reset to empty." "" "$string_defaults"
	assertEquals "Parallelism should retain the safe single-job default." 1 "$g_option_j_jobs"
	assertEquals "Yield retries should retain the one-iteration default." 1 "$g_option_Y_yield_iterations"
}

# Each row parses one switch from the defaults: flag|argument|expected option.
# A flag with several effects has one row per effect.
test_read_command_line_switches_sets_each_flag_on_its_own() {
	while IFS='|' read -r cli_flag cli_value cli_expected; do
		if [ -n "$cli_value" ]; then
			cli_output=$(cli_test_parse_options "$cli_flag" "$cli_value")
		else
			cli_output=$(cli_test_parse_options "$cli_flag")
		fi
		assertContains "zxfer $cli_flag $cli_value should leave <$cli_expected>." \
			"$cli_output" "<$cli_expected>"
	done <<EOF
-b||b=1
-B||B=1
-c|svc:/network/nfs/server|c=svc:/network/nfs/server
-d||d=1
-D|pv -N %%title%%|D=pv -N %%title%%
-e||e=1
-e||P=1
-F||F=-F
-g|7|g=7
-I|mountpoint|I=mountpoint
-j|4|j=4
-k||k=1
-k||P=1
-m||m=1
-m||s=1
-m||P=1
-n||n=1
-N|tank/nonrecursive|N=tank/nonrecursive
-o|user:note=value\,with\,commas=and;semi|o=user:note=value\,with\,commas=and;semi
-O|origin.example pfexec|O=origin.example pfexec
-P||P=1
-R|tank/src|R=tank/src
-s||s=1
-s||m=0
-s||P=0
-T|target.example doas|T=target.example doas
-U||U=1
-v||v=1
-V||V=1
-V||v=1
-w||w=1
-x|child|x=child
-Y||Y=$ZXFER_MAX_YIELD_ITERATIONS
-z||z=1
-Z|zstd -9|z=1
-Z|zstd -9|compress=zstd -9
EOF
}

test_read_command_line_switches_resets_stale_optind() {
	output=$(
		(
			zxfer_init_cli_option_defaults
			OPTIND=5
			zxfer_read_command_line_switches -v -R tank/src backup/dst
			printf 'first:v=%s:R=%s:optind=%s\n' \
				"$g_option_v_verbose" "$g_option_R_recursive" "$OPTIND"

			zxfer_init_cli_option_defaults
			zxfer_read_command_line_switches -n -N tank/other backup/other
			printf 'second:n=%s:N=%s:optind=%s\n' \
				"$g_option_n_dryrun" "$g_option_N_nonrecursive" "$OPTIND"
		)
	)

	assertEquals "zxfer_read_command_line_switches should reset OPTIND on entry for every call." \
		"first:v=1:R=tank/src:optind=4
second:n=1:N=tank/other:optind=4" "$output"
}

test_refresh_compression_commands_clears_stale_safe_commands_without_z() {
	g_option_z_compress=0
	g_cmd_compress_safe="evil"
	g_cmd_decompress_safe="evil"

	zxfer_refresh_compression_commands

	assertEquals "Without -z no safe compression command should survive a refresh." \
		"<>|<>" "<$g_cmd_compress_safe>|<$g_cmd_decompress_safe>"
}

test_refresh_compression_commands_marks_dependency_failure_for_decompression_lookup() {
	capture_case() {
		zxfer_throw_error() {
			printf "class=%s\n" "${g_zxfer_failure_class:-}"
			printf "msg=%s\n" "$1"
			exit "${2:-1}"
		}
		zxfer_resolve_cli_command_safe() {
			if [ "$3" = "decompression command" ]; then
				g_zxfer_resolved_cli_command_result="decompression lookup failed"
				return 1
			fi
			g_zxfer_resolved_cli_command_result=$2
		}
		g_option_z_compress=1
		g_cmd_compress="zstd -3"
		g_cmd_decompress="zstd -d"
		zxfer_refresh_compression_commands
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Decompression-helper lookup failures should abort command refresh." \
		1 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "Decompression-helper lookup failures should be classified as dependency errors." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "class=dependency"
	assertContains "Decompression-helper lookup failures should preserve the lookup error." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "msg=decompression lookup failed"
}

test_refresh_compression_commands_rejects_shell_quoted_decompression_command() {
	capture_case() {
		zxfer_throw_error() {
			printf "%s\n" "$1"
			exit "${2:-1}"
		}
		g_option_z_compress=1
		g_cmd_compress="zstd -3"
		g_cmd_decompress="\"/opt/zstd dir/zstd\" -d"
		zxfer_refresh_compression_commands
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Quoted decompression commands should fail validation instead of being silently re-tokenized." \
		1 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "Quoted decompression command failures should explain the literal-token requirement." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "Decompression command must use literal whitespace-delimited tokens only; shell quotes and backslash escapes are not supported."
}

# A blank decompressor is a runtime error; blank -Z is a usage error
# pinned by the golden CLI suite.
test_refresh_compression_commands_rejects_a_missing_or_blank_decompress_command() {
	for l_decompress in "" "   "; do
		set +e
		output=$(
			(
				zxfer_test_stub_throw_error_to_stdout
				g_option_z_compress=1
				g_cmd_compress="zstd -3"
				g_cmd_decompress=$l_decompress
				zxfer_refresh_compression_commands
			)
		)
		status=$?

		assertEquals "Compression validation should fail for the decompressor [$l_decompress]." \
			1 "$status"
		assertContains "A missing decompressor should use the documented runtime error." \
			"$output" "Compression requested but decompression command missing."
	done
}

test_refresh_compression_commands_resolves_each_head_and_quotes_every_token() {
	# A -Z command is resolved and quoted token by token, so the shell never
	# runs the raw string; the decompressor resolves the same way.
	zstd_dir="$TEST_TMPDIR/custom_pipeline_bin"
	mkdir -p "$zstd_dir"
	printf '#!/bin/sh\nexit 0\n' >"$zstd_dir/zstd"
	chmod 755 "$zstd_dir/zstd"

	result=$(
		# Restore the real resolver within this case only.
		zxfer_source_modules_for_tests "$ZXFER_ROOT"
		g_zxfer_secure_path=$zstd_dir
		g_option_z_compress=1
		g_cmd_compress="zstd -3;touch /tmp/pwn"
		g_cmd_decompress="zstd -d"
		zxfer_refresh_compression_commands
		printf 'compress=%s\n' "$g_cmd_compress_safe"
		printf 'decompress=%s\n' "$g_cmd_decompress_safe"
	)

	assertEquals "Both heads should resolve on the secure PATH, and every token should be quoted." \
		"compress='$zstd_dir/zstd' '-3;' 'touch' '/tmp/pwn'
decompress='$zstd_dir/zstd' '-d'" "$result"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
