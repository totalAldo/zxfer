#!/bin/sh
#
# shunit2 tests for src/zxfer_replication.sh: what only a unit test can pin.
# The black-box suites pin the rest through the real launcher: seeding, the
# re-plan after a -d destroy, the -j ready queue, the post-seed property
# pass, -s/-m snapshots, dry-run previews and -Y passes in
# tests/test_contract_send_receive.sh; ordering, divergence, -d/-g and
# failure stages in tests/test_contract_planning.sh; and the fail-closed
# sweep in tests/test_contract_failures.sh.
#
# Pinned here: operand validation, the -U probe decision and the iteration
# list's order (one table each); the -s/-m snapshot name and the gate that
# takes it once per run; SMF migration-service list splitting and exit-time
# restart recovery; the guard that never sends a snapshot incrementally to
# itself; and fail-closed branches no mock can reach (a discovery or backup
# preflight that fails without throwing, awk, sort and record-split failures)
# plus the post-seed queue's dedupe and sort.
#
# shellcheck disable=SC1090,SC2030,SC2031,SC2034,SC2154,SC2317,SC2329

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# shellcheck source=tests/helpers/replication_fixtures.sh
. "$TESTS_DIR/helpers/replication_fixtures.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_replication"
}

setUp() {
	zxfer_test_replication_fixture_setup
}

# ---------------------------------------------------------------------------
# Pure decisions, one table each. Table cells spell LF as \n and TAB as \t.

# Row: -R|-N|destination|-c|-m|status|output. A usage or runtime error
# prints its message; status 0 prints the published roots and the
# trailing-slash flag. A -c row runs where no svcadm can be found.
test_prepare_zfs_mode_roots_validates_the_source_and_destination_operands() {
	no_svcadm_dir="$TEST_TMPDIR/no_svcadm"
	mkdir -p "$no_svcadm_dir"
	while IFS='|' read -r row_R row_N row_destination row_c row_m row_status row_output; do
		[ -n "$row_status" ] || continue
		output=$(
			g_option_R_recursive=$(printf '%b' "$row_R")
			g_option_N_nonrecursive=$(printf '%b' "$row_N")
			g_destination=$(printf '%b' "$row_destination")
			g_option_c_services=$row_c
			g_option_m_migrate=$row_m
			[ -z "$row_c" ] || PATH=$no_svcadm_dir
			(
				trap - EXIT INT TERM HUP QUIT
				zxfer_prepare_zfs_mode_roots >/dev/null
				printf 'roots=%s|%s|%s\n' "$g_initial_source" "$g_destination" \
					"$g_initial_source_had_trailing_slash"
			) 2>&1
			printf 'status=%s\n' "$?"
		)
		assertContains "[$row_R|$row_N|$row_destination|$row_c|$row_m] exits $row_status" \
			"$output" "status=$row_status"
		assertContains "[$row_R|$row_N|$row_destination|$row_c|$row_m] prints the verdict" \
			"$output" "$row_output"
	done <<'EOF'
tank/src///||backup/target//||0|0|roots=tank/src|backup/target|1
tank/src||backup/target||0|0|roots=tank/src|backup/target|0
tank/app.v1||backup/target||0|0|roots=tank/app.v1|backup/target|0
tank/my [src]||backup/target||0|0|roots=tank/my [src]|backup/target|0
/tank/src||backup/target||0|2|Source and destination must not begin with "/". Note the example.
tank/src||/backup/target||0|2|Source and destination must not begin with "/". Note the example.
|tank/src\ntank/other|backup/target||0|2|Source and destination must not contain control characters.
tank/src\n/tank/other||backup/target||0|2|Source and destination must not contain control characters.
tank/src||backup/target\nbackup/other||0|2|Source and destination must not contain control characters.
tank/src||backup/tar\tget||0|2|Source and destination must not contain control characters.
tank/src||backup/tar\033get||0|2|Source and destination must not contain control characters.
tank/src@snap1||backup/target||0|1|Snapshots are not allowed as a source.
tank/src||backup/target|svc:/network/nfs/server|0|1|When using -c, -m needs to be specified as well.
tank/src||backup/target|svc:/network/nfs/server|1|2|The -c service-management option requires Solaris/illumos SMF (svcadm).
EOF
}

# Row: -U|-P|-o|-e|-k|-R|source deltas|verdict (0 probes). Without -U there
# is no probe; a property mode, a non-recursive run or recursive send work
# can use its result, and a recursive run with nothing to send cannot.
test_unsupported_property_scan_runs_only_when_its_result_can_be_used() {
	while IFS='|' read -r row_U row_P row_o row_e row_k row_R row_sources row_verdict; do
		[ -n "$row_verdict" ] || continue
		g_option_U_skip_unsupported_properties=$row_U
		g_option_P_transfer_property=$row_P
		g_option_o_override_property=$row_o
		g_option_e_restore_property_mode=$row_e
		g_option_k_backup_property_mode=$row_k
		g_option_R_recursive=$row_R
		g_recursive_source_list=$row_sources
		verdict=0
		zxfer_unsupported_property_scan_is_required || verdict=$?
		assertEquals "-U probe verdict for [$row_U|$row_P|$row_o|$row_e|$row_k|$row_R|$row_sources]" \
			"$row_verdict" "$verdict"
	done <<'EOF'
0|1||1|1|tank/src|tank/src|1
1|1||0|0|tank/src||0
1|0|compression=lz4|0|0|tank/src||0
1|0||1|0|tank/src||0
1|0||0|1|tank/src||0
1|0||0|0|||0
1|0||0|0|tank/src|tank/src/child|0
1|0||0|0|tank/src||1
EOF
}

# Row: -R|-d|property pass|source deltas|source datasets|destination-only
# deltas|list. Parents come before descendants and siblings stay together,
# so -j can overlap independent receives; a dataset in several lists appears
# once; a destination-only delta can be a source parent; the source datasets
# join only a recursive property pass.
test_copy_filesystems_orders_parents_first_and_lists_each_dataset_once() {
	while IFS='|' read -r row_R row_d row_property row_sources row_datasets row_extras row_list; do
		[ -n "$row_list" ] || continue
		g_option_R_recursive=$row_R
		g_option_d_delete_destination_snapshots=$row_d
		g_recursive_source_list=$(printf '%b' "$row_sources")
		g_recursive_source_dataset_list=$(printf '%b' "$row_datasets")
		g_recursive_destination_extra_dataset_list=$(printf '%b' "$row_extras")
		g_option_P_transfer_property=$row_property
		output=$(
			zxfer_process_replication_ready_queue() { printf '%s\n' "$1"; }
			zxfer_copy_filesystems
		)
		assertEquals "iteration list for [$row_R|$row_d|$row_property|$row_sources|$row_datasets|$row_extras]" \
			"$(printf '%b' "$row_list")" "$output"
	done <<'EOF'
tank/src|1|1|tank/src|tank/src\ntank/src/child|tank/src/child\ntank/src/extra|1\ttank/src\n2\ttank/src/child\n3\ttank/src/extra
tank/src|0|0|tank/src/j/amp\ntank/src/j/amp/root\ntank/src/j/mail\ntank/src/j/mail/root|||1\ttank/src/j/amp\n2\ttank/src/j/mail\n3\ttank/src/j/amp/root\n4\ttank/src/j/mail/root
tank/src|1|0|tank/src/child||tank/src|1\ttank/src\n2\ttank/src/child
tank/src|0|0|tank/src/child|tank/src|tank/src/extra|1\ttank/src/child
|0|1|tank/src|tank/src\ntank/src/child||1\ttank/src
EOF
}

# ---------------------------------------------------------------------------
# The -s/-m snapshot name and the send guard.

test_newsnap_names_the_snapshot_lazily_once_per_run() {
	log="$TEST_TMPDIR/newsnap_lazy_name.log"
	: >"$log"
	# The suite stubs zxfer_newsnap: load the real one in a subshell only.
	first_name=$(
		g_option_R_recursive=""
		g_zxfer_new_snapshot_name="zxfer_inherited"
		# shellcheck source=src/zxfer_replication.sh
		. "$ZXFER_ROOT/src/zxfer_replication.sh"
		# The session reset drops an inherited name.
		zxfer_reset_replication_runtime_state
		zxfer_run_source_zfs_cmd() {
			printf '%s\n' "$*" >>"$log"
		}
		zxfer_newsnap "tank/src" >/dev/null
		l_name=$g_zxfer_new_snapshot_name
		zxfer_newsnap "tank/src" >/dev/null
		printf '%s\n' "$l_name"
	)

	name_shape="unexpected <$first_name>"
	case $first_name in
	"zxfer_$$_"*)
		l_stamp=${first_name#"zxfer_$$_"}
		if zxfer_is_uint "$l_stamp" && [ "${#l_stamp}" -eq 14 ]; then
			name_shape=ok
		fi
		;;
	esac
	assertEquals "The first snapshot should get the zxfer_PID_YYYYmmddHHMMSS name." ok "$name_shape"
	assertEquals "Later snapshots in the same run should reuse the name." \
		"snapshot tank/src@$first_name
snapshot tank/src@$first_name" "$(cat "$log")"
}

test_copy_snapshots_skips_when_last_common_matches_final_snapshot() {
	g_actual_dest="backup/target/src"
	g_dest_has_snapshots=1
	g_option_V_very_verbose=1
	g_last_common_snap="tank/src@snap2	222"
	g_src_snapshot_transfer_first="tank/src@snap1	111"
	g_src_snapshot_transfer_final="tank/src@snap2	222"
	log="$TEST_TMPDIR/copy_skip_same.log"
	: >"$log"

	output=$(
		(
			COPY_LOG="$log"
			zxfer_reconcile_live_destination_snapshot_state() {
				printf 'recheck %s\n' "$1" >>"$COPY_LOG"
			}
			zxfer_rollback_destination_to_last_common_snapshot() {
				printf 'rollback\n' >>"$COPY_LOG"
			}
			zxfer_zfs_send_receive() {
				printf 'send\n' >>"$COPY_LOG"
			}
			zxfer_copy_snapshots "tank/src"
		) 2>&1
	)

	assertEquals "No rollback or transfer should occur when the last common snapshot is already the final one." \
		"recheck tank/src" "$(cat "$log")"
	assertContains "The skip should be reported under -V." \
		"$output" "No new snapshots to copy for backup/target/src."
}

# ---------------------------------------------------------------------------
# Fail-closed branches no mock can reach: a step that fails without
# throwing, and awk, sort and record-split failures.

test_run_zfs_mode_stops_before_replication_when_backup_preflight_fails() {
	log="$TEST_TMPDIR/zxfer_run_zfs_mode_backup_failure.log"
	: >"$log"

	set +e
	output=$(
		(
			RUN_LOG="$log"
			zxfer_prepare_zfs_mode_roots() { :; }
			zxfer_check_backup_storage_dir_if_needed() { return 37; }
			zxfer_initialize_replication_context() { printf 'unexpected-context\n' >>"$RUN_LOG"; }
			zxfer_throw_error() {
				printf 'throw=%s status=%s\n' "$1" "$2"
				exit "$2"
			}

			zxfer_run_zfs_mode
		) 2>&1
	)
	status=$?

	assertEquals "Backup preflight failures should retain their exact status at the replication boundary." \
		37 "$status"
	assertContains "Backup preflight failures should enter structured error reporting." \
		"$output" "throw=Failed to prepare backup metadata storage. status=37"
	assertEquals "Replication planning must not begin after backup storage preflight fails." \
		"" "$(cat "$log")"
}

test_run_zfs_mode_fails_closed_before_migration_when_discovery_returns_failure() {
	g_option_R_recursive="tank/src"
	g_option_m_migrate=1
	g_option_e_restore_property_mode=0
	g_recursive_source_list="tank/src"

	set +e
	output=$(
		(
			zxfer_get_zfs_list() {
				return 1
			}
			zxfer_check_backup_storage_dir_if_needed() { :; }
			zxfer_throw_error() {
				printf 'throw=%s status=%s\n' "$1" "$2"
				exit "$2"
			}
			zxfer_run_zfs_mode
		) 2>&1
	)
	status=$?

	assertEquals "A discovery that returns failure without throwing must stop the pass with its status." \
		1 "$status"
	assertContains "The discovery failure should be reported through the error helper." \
		"$output" "throw=Failed to retrieve the snapshot lists for [tank/src] and [backup/target]. status=1"
	assertEquals "No -m unmount, snapshot, or send may follow a failed discovery." \
		"" "$(cat "$STUB_ZFS_CMD_LOG")$(cat "$STUB_NEW_SNAP_LOG")"
}

# Row: g_zxfer_new_snapshot_taken|steps. Only an exact 1 (a snapshot an
# earlier -Y pass of the run took) skips the -s snapshot and the -m
# preparation; any other value, even a malformed one, takes both. Every row
# must still reach the copy step.
test_run_zfs_mode_skips_the_snapshot_steps_only_after_the_run_took_its_snapshot() {
	g_option_s_make_snapshot=1
	while IFS='|' read -r row_taken row_steps; do
		: >"$STUB_NEW_SNAP_LOG"
		(
			g_zxfer_new_snapshot_taken=$row_taken
			zxfer_prepare_zfs_mode_roots() { g_initial_source="tank/src"; }
			zxfer_check_backup_storage_dir_if_needed() { :; }
			zxfer_initialize_replication_context() { :; }
			zxfer_refresh_dataset_iteration_state() { :; }
			zxfer_prepare_migration_services() {
				printf 'prepare migration\n' >>"$STUB_NEW_SNAP_LOG"
			}
			zxfer_perform_grandfather_protection_checks() { :; }
			zxfer_copy_filesystems() {
				printf 'copy filesystems\n' >>"$STUB_NEW_SNAP_LOG"
			}
			zxfer_run_zfs_mode
		) >/dev/null 2>&1
		assertEquals "snapshot steps with taken=[$row_taken]" \
			"$(printf '%b' "$row_steps")" "$(cat "$STUB_NEW_SNAP_LOG")"
	done <<'EOF'
1|copy filesystems
0|tank/src\nprepare migration\ncopy filesystems
|tank/src\nprepare migration\ncopy filesystems
stale|tank/src\nprepare migration\ncopy filesystems
EOF
}

test_copy_filesystems_rethrows_iteration_list_dedupe_failures() {
	g_option_P_transfer_property=1
	g_option_R_recursive="tank/src"
	g_initial_source="tank/src"
	g_recursive_source_list="tank/src"
	g_recursive_source_dataset_list="tank/src
tank/src/child"
	g_recursive_destination_extra_dataset_list="tank/src/extra"
	log="$TEST_TMPDIR/iteration_list_dedupe_failure.log"
	: >"$log"

	set +e
	output=$(
		(
			ITERATION_LOG="$log"
			g_cmd_awk="awk"
			awk() {
				printf '%s\n' "awk failed" >&2
				return 9
			}
			zxfer_set_actual_dest() {
				printf 'set %s\n' "$1" >>"$ITERATION_LOG"
			}
			zxfer_throw_error() {
				printf '%s\n' "$1"
				exit 1
			}

			zxfer_copy_filesystems
		) 2>&1
	)
	status=$?

	assertEquals "Iteration-list dedupe failures should abort the copy loop." \
		"1" "$status"
	assertContains "Iteration-list dedupe failures should preserve the underlying awk error." \
		"$output" "awk failed"
	assertContains "Iteration-list dedupe failures should be reported with iteration-list context." \
		"$output" "Failed to prepare replication dataset iteration list."
	assertEquals "Iteration-list dedupe failures should stop before dataset iteration begins." \
		"" "$(cat "$log")"
}

test_iteration_list_awk_failure_clears_previous_result() {
	g_recursive_source_list="tank/src
tank/src/child"
	g_zxfer_replication_iteration_list_result="stale"
	saved_awk=${g_cmd_awk:-awk}
	g_cmd_awk=false

	zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
	status=$?
	g_cmd_awk=$saved_awk

	assertEquals "A failed merge must propagate failure." 1 "$status"
	assertEquals "A failed merge must not publish stale work." "" "$g_zxfer_replication_iteration_list_result"
}

test_iteration_list_fast_path_handles_empty_and_single_dataset_without_awk() {
	output=$(
		(
			g_cmd_awk=false
			g_option_R_recursive="tank/src"
			g_recursive_source_dataset_list="   ${ZXFER_LF}tank/src${ZXFER_LF}${ZXFER_TAB}  "
			zxfer_build_replication_iteration_list 1 "tank/src${ZXFER_LF}tank/src${ZXFER_LF}"
			printf 'dedup=%s|<%s>\n' "$?" "$g_zxfer_replication_iteration_list_result"

			g_option_R_recursive=""
			zxfer_build_replication_iteration_list 0 "  ${ZXFER_LF}tank/my data${ZXFER_LF}${ZXFER_TAB}"
			printf 'space=%s|<%s>\n' "$?" "$g_zxfer_replication_iteration_list_result"

			zxfer_build_replication_iteration_list 0 "   ${ZXFER_LF}${ZXFER_TAB}  ${ZXFER_LF}"
			printf 'empty=%s|<%s>\n' "$?" "$g_zxfer_replication_iteration_list_result"
		)
	)

	assertEquals "Empty and single-dataset queues should resolve in-shell without awk, stripping blank/whitespace lines and deduping identical entries." \
		"dedup=0|<1${ZXFER_TAB}tank/src>
space=0|<1${ZXFER_TAB}tank/my data>
empty=0|<>" "$output"
}

test_prepare_migration_services_returns_zero_when_migrate_disabled() {
	g_option_m_migrate=0
	zxfer_prepare_migration_services
	assertEquals "Migration preparation must return 0 when -m is disabled." 0 "$?"
}

test_iteration_list_split_failure_clears_previous_result() {
	g_recursive_source_list="tank/src
tank/src/child"
	g_zxfer_replication_iteration_list_result="stale"
	g_zxfer_replication_preflight_list_result="stale-preflight"
	g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/split_failure_source.records"
	g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/split_failure_destination.records"
	printf '%s\n' "tank/src@snap1	111" "tank/src/child@snap1	222" >"$g_zxfer_source_snapshot_record_cache_file"
	: >"$g_zxfer_destination_snapshot_record_cache_file"
	l_real_awk=${g_cmd_awk:-awk}
	l_fail_plan_awk="$TEST_TMPDIR/fail_plan_awk.sh"
	# shellcheck disable=SC2016 # Wrapper expands ZXFER_AWK_SLICE_BASE at runtime.
	printf '#!/bin/sh\n[ -z "${ZXFER_AWK_SLICE_BASE:-}" ] || exit 7\nexec "%s" "$@"\n' \
		"$l_real_awk" >"$l_fail_plan_awk"
	chmod +x "$l_fail_plan_awk"

	output=$(
		g_cmd_awk=$l_fail_plan_awk
		build_status=0
		zxfer_build_replication_iteration_list 0 "$g_recursive_source_list" || build_status=$?
		printf 'status=%s published=<%s> preflight=<%s> slices=<%s>\n' "$build_status" \
			"$g_zxfer_replication_iteration_list_result" \
			"$g_zxfer_replication_preflight_list_result" "$g_zxfer_snapshot_slice_records"
	)

	assertEquals "A failed snapshot-plan pass must propagate its status and publish neither queues nor slices." \
		"status=7 published=<> preflight=<> slices=<>" "$output"
}

test_iteration_list_prepares_snapshot_plans_for_single_and_multi_queues() {
	output=$(
		(
			g_option_g_grandfather_protection=""
			g_recursive_source_list="tank/src"
			g_zxfer_snapshot_slice_records="stale-records"
			g_zxfer_snapshot_slice_key="1"
			g_zxfer_snapshot_slice_source="tank/old"
			g_zxfer_snapshot_slice_destination="backup/old"
			zxfer_prepare_snapshot_plans() {
				printf 'prepare:%s\n' "$(printf '%s' "$1" | tr '\n' '|')"
				if [ -n "$1" ]; then
					g_zxfer_snapshot_slice_records="prepared"
				else
					zxfer_forget_snapshot_slices
				fi
			}

			zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
			printf 'single_no_g=%s|list=<%s>|slices=<%s>\n' "$?" \
				"$g_zxfer_replication_iteration_list_result" \
				"$g_zxfer_snapshot_slice_records"

			g_option_g_grandfather_protection=30
			zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
			printf 'single_with_g=%s|preflight=<%s>|slices=<%s>\n' "$?" \
				"$g_zxfer_replication_preflight_list_result" "$g_zxfer_snapshot_slice_records"

			g_option_g_grandfather_protection=""
			g_recursive_source_list="tank/src
tank/src/child"
			zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
			printf 'multi_no_g=%s|slices=<%s>\n' "$?" "$g_zxfer_snapshot_slice_records"

			zxfer_build_replication_iteration_list 0 ""
			printf 'empty=%s|list=<%s>|slices=<%s:%s>\n' "$?" \
				"$g_zxfer_replication_iteration_list_result" \
				"$g_zxfer_snapshot_slice_records" "$g_zxfer_snapshot_slice_key"
		)
	)

	assertContains "A single-dataset non--g queue should prepare its plan through the unified planner." \
		"$output" "prepare:1${ZXFER_TAB}tank/src
single_no_g=0|list=<1${ZXFER_TAB}tank/src>|slices=<prepared>"
	assertContains "A single-dataset -g queue should publish preflight rows and prepare its plan." \
		"$output" "prepare:1${ZXFER_TAB}tank/src
single_with_g=0|preflight=<1${ZXFER_TAB}tank/src>|slices=<prepared>"
	assertContains "A multi-dataset queue should prepare grouped snapshot plans." \
		"$output" "prepare:1${ZXFER_TAB}tank/src|2${ZXFER_TAB}tank/src/child
multi_no_g=0|slices=<prepared>"
	assertContains "An empty queue should clear stale snapshot slices." \
		"$output" "empty=0|list=<>|slices=<:>"
}

test_full_send_queue_waits_before_rescanning_deferred_rows() {
	output=$(
		g_option_j_jobs=2
		g_count_zfs_send_jobs=1
		g_zxfer_send_jobs=active
		g_option_v_verbose=0
		row_reads=0
		read() {
			# shellcheck disable=SC2162 # Forward the queue reader's flags.
			command read "$@" || return 1
			row_reads=$((row_reads + 1))
		}
		zxfer_wait_for_any_send_job() {
			printf 'wait %s\n' "$1"
			g_count_zfs_send_jobs=1
		}
		zxfer_map_destination_dataset() {
			printf 'map %s\n' "$1"
			g_zxfer_destination_dataset_result=backup/${1##*/}
		}
		zxfer_send_job_conflicts_with_destination() {
			printf 'check %s\n' "$1"
			return 1
		}
		zxfer_process_source_dataset() {
			printf 'process %s\n' "$1"
			g_count_zfs_send_jobs=2
		}
		zxfer_process_replication_ready_queue "1${ZXFER_TAB}tank/first
2${ZXFER_TAB}tank/second" 0
		printf 'rows read %s\n' "$row_reads"
	)
	assertEquals "The free slot starts the first job, then only reaping makes the deferred row worth scanning again." \
		"map tank/first
check backup/first
process tank/first
wait job limit
map tank/second
check backup/second
process tank/second
rows read 3" "$output"
}

test_grandfather_preflight_reuses_full_queue_positions_in_original_snapshot_order() {
	g_initial_source=tank/src
	g_option_R_recursive=$g_initial_source
	g_option_g_grandfather_protection=30
	g_recursive_source_dataset_list="tank/src
tank/src/a
tank/src/p"
	l_snapshot_sources="tank/src/z
tank/src/a"
	log="$TEST_TMPDIR/preflight_projection.log"
	: >"$log"
	l_awk_log="$TEST_TMPDIR/preflight_projection_awk.log"
	: >"$l_awk_log"
	l_real_awk=${g_cmd_awk:-awk}
	l_counting_awk="$TEST_TMPDIR/preflight_counting_awk.sh"
	cat >"$l_counting_awk" <<EOF
#!/bin/sh
printf 'awk\n' >>"$l_awk_log"
exec "$l_real_awk" "\$@"
EOF
	chmod +x "$l_counting_awk"

	(
		PREFLIGHT_LOG=$log
		g_cmd_awk=$l_counting_awk
		zxfer_prepare_snapshot_plans() {
			g_zxfer_snapshot_slice_records=prepared
		}
		zxfer_build_replication_iteration_list 1 "$l_snapshot_sources"
		# Preflight consumes the already-projected rows with zero second awk pass.
		g_cmd_awk=false
		zxfer_inspect_delete_snap() {
			printf '%s:%s:%s\n' "$1" "$2" "$g_zxfer_snapshot_slice_key" >>"$PREFLIGHT_LOG"
		}
		zxfer_perform_grandfather_protection_checks
	)
	assertEquals "Combined queue and -g preflight projection should run awk once." \
		1 "$(wc -l <"$l_awk_log" | tr -d ' ')"
	assertEquals "Preflight reuses plans in snapshot-work order, omitting property-only rows." \
		"0:tank/src/z:4
0:tank/src/a:2" "$(cat "$log")"
}

test_copy_filesystems_preflights_snapshot_work_at_its_full_queue_positions() {
	g_initial_source=tank/src
	g_destination=backup
	g_option_R_recursive=$g_initial_source
	g_option_P_transfer_property=1
	g_option_d_delete_destination_snapshots=1
	g_option_g_grandfather_protection=30
	g_recursive_source_dataset_list="tank/src
tank/src/a
tank/src/p"
	g_recursive_source_list="tank/src/z
tank/src/a
tank/src/z"
	g_recursive_destination_extra_dataset_list="tank/src/a
tank/src/extra
tank/src/extra"
	zxfer_test_stage_source_records "tank/src/z@send	101
tank/src/a@send	102"
	g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/preflight_destination.records"
	printf 'backup/src/extra@old\t103\n' >"$g_zxfer_destination_snapshot_record_cache_file"

	output=$(
		zxfer_enforce_destination_divergence_contract() {
			printf 'inspect %s at %s\n' "$1" "$g_zxfer_snapshot_slice_key"
		}
		zxfer_prepare_snapshot_delete_creation_state() { printf 'protect %s\n' "$g_zxfer_plan_destroy_target"; }
		zxfer_process_replication_ready_queue() { printf 'queue\n%s\n' "$1"; }
		zxfer_copy_filesystems
	)
	assertEquals "Preflight must use each snapshot dataset's prepared plan once, including extra-only deletes, and skip property-only datasets." \
		"inspect tank/src/z at 4
inspect tank/src/a at 2
inspect tank/src/extra at 5
protect backup/src/extra@old
queue
1	tank/src
2	tank/src/a
3	tank/src/p
4	tank/src/z
5	tank/src/extra" "$output"
}

test_copy_filesystems_replays_each_seeded_dataset_once_in_sorted_order() {
	g_option_P_transfer_property=1
	g_initial_source="tank/src"
	g_recursive_source_list="tank/src"
	log="$TEST_TMPDIR/post_seed_dedupe.log"
	: >"$log"

	(
		QUEUE_LOG="$log"
		# A dataset queued twice must still be reconciled once.
		zxfer_build_replication_iteration_list() {
			g_zxfer_replication_iteration_list_result="tank/src/b
tank/src/my a
tank/src/b"
		}
		zxfer_set_actual_dest() {
			g_actual_dest="backup/$1"
		}
		zxfer_inspect_delete_snap() {
			:
		}
		zxfer_transfer_properties() {
			printf 'props %s\n' "$1" >>"$QUEUE_LOG"
		}
		zxfer_copy_snapshots() {
			g_dest_seed_requires_property_reconcile=1
		}
		zxfer_note_destination_dataset_exists() {
			:
		}
		zxfer_reset_destination_property_iteration_cache() {
			printf 'reset\n' >>"$QUEUE_LOG"
		}

		zxfer_copy_filesystems
	)

	assertEquals "The post-seed pass should reconcile each seeded dataset once, sorted, after the queue drains." \
		"props tank/src/b
props tank/src/my a
props tank/src/b
reset
props tank/src/b
props tank/src/my a" "$(cat "$log")"
}

test_copy_filesystems_sorts_post_seed_queue_under_c_locale() {
	g_option_P_transfer_property=1
	g_initial_source="tank/src"
	g_recursive_source_list="tank/src"
	log="$TEST_TMPDIR/post_seed_lc_all.log"
	: >"$log"

	(
		QUEUE_LOG="$log"
		zxfer_build_replication_iteration_list() {
			g_zxfer_replication_iteration_list_result="tank/src/a
tank/src/B"
		}
		zxfer_set_actual_dest() { g_actual_dest="backup/$1"; }
		zxfer_inspect_delete_snap() { :; }
		zxfer_transfer_properties() { printf 'props %s\n' "$1" >>"$QUEUE_LOG"; }
		zxfer_copy_snapshots() { g_dest_seed_requires_property_reconcile=1; }
		zxfer_note_destination_dataset_exists() { :; }
		zxfer_reset_destination_property_iteration_cache() { :; }
		sort() {
			printf 'sort_lc=%s\n' "${LC_ALL-unset}" >>"$QUEUE_LOG"
			LC_ALL=C command sort "$@"
		}
		LC_ALL=POSIX
		export LC_ALL
		zxfer_copy_filesystems
	)

	assertEquals "Post-seed queue sorting must run under LC_ALL=C for deterministic byte order." \
		"props tank/src/a
props tank/src/B
sort_lc=C
props tank/src/B
props tank/src/a" "$(cat "$log")"
}

test_copy_filesystems_rethrows_post_seed_queue_dedupe_failures() {
	g_option_P_transfer_property=1
	g_option_n_dryrun=0
	g_initial_source="tank/src"
	g_recursive_source_list="tank/src"
	g_recursive_dest_list=""
	log="$TEST_TMPDIR/post_seed_queue_dedupe_failure.log"
	: >"$log"

	set +e
	output=$(
		(
			QUEUE_LOG="$log"
			zxfer_build_replication_iteration_list() {
				g_zxfer_replication_iteration_list_result="tank/src"
			}
			zxfer_set_actual_dest() {
				g_actual_dest="backup/target/src"
				printf 'set %s\n' "$1" >>"$QUEUE_LOG"
			}
			zxfer_inspect_delete_snap() {
				printf 'inspect %s %s\n' "$1" "$2" >>"$QUEUE_LOG"
			}
			zxfer_transfer_properties() {
				printf 'props %s skip=%s\n' "$1" "${2:-0}" >>"$QUEUE_LOG"
			}
			zxfer_copy_snapshots() {
				g_dest_seed_requires_property_reconcile=1
				printf 'copy %s\n' "$g_actual_dest" >>"$QUEUE_LOG"
			}
			zxfer_note_destination_dataset_exists() {
				printf 'note %s\n' "$1" >>"$QUEUE_LOG"
			}
			zxfer_wait_for_zfs_send_jobs() {
				printf 'wait %s\n' "$1" >>"$QUEUE_LOG"
			}
			sort() {
				printf '%s\n' "sort failed" >&2
				return 9
			}
			zxfer_throw_error() {
				printf '%s\n' "$1"
				exit 1
			}

			zxfer_copy_filesystems
		) 2>&1
	)
	status=$?

	assertEquals "Post-seed queue dedupe failures should abort the copy loop." \
		"1" "$status"
	assertContains "Post-seed queue dedupe failures should surface the underlying dedupe error." \
		"$output" "sort failed"
	assertContains "Post-seed queue dedupe failures should be reported with queue context." \
		"$output" "Failed to prepare post-seed property reconcile source queue."
	assertNotContains "Post-seed queue dedupe failures should stop before the deferred reconcile pass resets destination caches." \
		"$(cat "$log")" "reset-destination-cache"
	assertNotContains "Post-seed queue dedupe failures should not run the second property pass." \
		"$(cat "$log")" "skip=1"
}

test_grandfather_prepass_batches_creation_queries_and_reuses_single_date_read() {
	l_now=$(date +%s)
	l_older_epoch=$((l_now - 4 * 86400))
	l_common_epoch=$((l_now - 2 * 86400))
	l_newer_epoch=$((l_now - 1 * 86400))
	l_zfs_log="$TEST_TMPDIR/g_batch_zfs.log"
	l_date_log="$TEST_TMPDIR/g_batch_date.log"
	l_send_log="$TEST_TMPDIR/g_batch_send.log"

	(
		: >"$l_zfs_log"
		: >"$l_date_log"
		: >"$l_send_log"
		g_option_R_recursive="tank/src"
		g_initial_source="tank/src"
		g_initial_source_had_trailing_slash=0
		g_destination="backup"
		g_option_d_delete_destination_snapshots=1
		g_option_F_force_rollback="-F"
		g_option_g_grandfather_protection=30
		g_recursive_source_list="tank/src
tank/src/a
tank/src/b"
		g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/g_batch_src.records"
		g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/g_batch_dst.records"
		printf '%s\n' \
			"tank/src@snap1	11" "tank/src@snap2	12" \
			"tank/src/a@snap1	21" "tank/src/a@snap2	22" \
			"tank/src/b@snap1	31" "tank/src/b@snap2	32" \
			>"$g_zxfer_source_snapshot_record_cache_file"
		printf '%s\n' \
			"backup/src@snap1	11" "backup/src@old	19" \
			"backup/src/a@snap1	21" "backup/src/a@newer	29" \
			"backup/src/b@snap1	31" "backup/src/b@old	39" \
			>"$g_zxfer_destination_snapshot_record_cache_file"

		date() {
			printf '%s\n' "$*" >>"$l_date_log"
			printf '%s\n' "$l_now"
		}
		zxfer_run_destination_zfs_cmd() {
			printf '%s\n' "$*" >>"$l_zfs_log"
			[ "$1" = get ] || return 0
			printf '%s\n' \
				"backup/src@snap1	$l_common_epoch" "backup/src@old	$l_older_epoch" \
				"backup/src/a@snap1	$l_common_epoch" "backup/src/a@newer	$l_newer_epoch" \
				"backup/src/b@snap1	$l_common_epoch" "backup/src/b@old	$l_older_epoch"
		}
		zxfer_reconcile_live_destination_snapshot_state() { :; }
		zxfer_destination_exists() { return 0; }
		zxfer_zfs_send_receive() {
			printf 'send %s -> %s (%s)\n' "$1" "$2" "$3" >>"$l_send_log"
		}

		zxfer_copy_filesystems
	)
	l_run_status=$?
	assertEquals "Multi-dataset -d -F -g pre-pass and delete pass should succeed." 0 "$l_run_status"
	assertEquals "Pre-pass and delete pass combined should issue one batched zfs get creation query." \
		1 "$(grep -c '^get -H -o name,value -p creation ' "$l_zfs_log")"
	assertEquals "Pre-pass and delete pass combined should read date +%s once." \
		1 "$(wc -l <"$l_date_log" | tr -d ' ')"
	assertEquals "All three datasets should destroy their extra snapshots." \
		3 "$(grep -c '^destroy ' "$l_zfs_log")"
	assertEquals "Only backup/src/a (whose deleted snapshot was newer than @snap1) should roll back." \
		"rollback -r backup/src/a@snap1" "$(grep '^rollback ' "$l_zfs_log")"
	assertEquals "All three datasets should complete incremental send." \
		3 "$(wc -l <"$l_send_log" | tr -d ' ')"
}

test_grandfather_prepass_preserves_turn_order_and_failure_context_on_divergence_and_refusal() {
	l_now=$(date +%s)
	l_young_epoch=$((l_now - 2 * 86400))
	l_old_epoch=$((l_now - 50 * 86400))
	l_zfs_log="$TEST_TMPDIR/g_order_zfs.log"
	l_date_log="$TEST_TMPDIR/g_order_date.log"

	# Case 1: Row 1 diverges -> fails before any -g creation query or date call.
	: >"$l_zfs_log"
	: >"$l_date_log"
	l_case1_status=0
	l_case1_out=$(
		(
			g_option_R_recursive="tank/src"
			g_initial_source="tank/src"
			g_initial_source_had_trailing_slash=0
			g_destination="backup"
			g_option_d_delete_destination_snapshots=1
			g_option_F_force_rollback=""
			g_option_g_grandfather_protection=30
			g_recursive_source_list="tank/src
tank/src/a"
			g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/g_ord1_src.records"
			g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/g_ord1_dst.records"
			printf '%s\n' "tank/src@snap1	11" "tank/src/a@snap1	21" \
				>"$g_zxfer_source_snapshot_record_cache_file"
			printf '%s\n' "backup/src@snap1	99" \
				"backup/src/a@snap1	21" "backup/src/a@old	29" \
				>"$g_zxfer_destination_snapshot_record_cache_file"
			date() {
				printf '%s\n' "$*" >>"$l_date_log"
				printf '%s\n' "$l_now"
			}
			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$*" >>"$l_zfs_log"
			}
			zxfer_throw_error() {
				printf 'ERR|src=%s|dst=%s|stage=%s|msg=%s\n' \
					"$g_zxfer_failure_current_source" \
					"$g_zxfer_failure_current_destination" \
					"$g_zxfer_failure_stage" "$1"
				exit "${2:-1}"
			}
			zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
			zxfer_perform_grandfather_protection_checks
		) 2>&1
	) || l_case1_status=$?
	assertEquals "Row 1 divergence must fail closed." 1 "$l_case1_status"
	assertContains "Row 1 divergence must report row 1 context." \
		"$l_case1_out" "ERR|src=tank/src|dst=backup/src|stage=divergence reconciliation|"
	assertEquals "Row 1 divergence must trigger zero zfs commands." "" "$(cat "$l_zfs_log")"
	assertEquals "Row 1 divergence must trigger zero date calls." "" "$(cat "$l_date_log")"

	# Case 2: Row 1 -g refusal fires with row 1 context before row 2 divergence.
	: >"$l_zfs_log"
	l_case2_status=0
	l_case2_out=$(
		(
			g_option_R_recursive="tank/src"
			g_initial_source="tank/src"
			g_initial_source_had_trailing_slash=0
			g_destination="backup"
			g_option_d_delete_destination_snapshots=1
			g_option_F_force_rollback=""
			g_option_g_grandfather_protection=30
			g_recursive_source_list="tank/src
tank/src/a"
			g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/g_ord2_src.records"
			g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/g_ord2_dst.records"
			printf '%s\n' "tank/src@snap1	11" "tank/src/a@snap1	21" \
				>"$g_zxfer_source_snapshot_record_cache_file"
			printf '%s\n' "backup/src@snap1	11" \
				"backup/src@old	19" "backup/src/a@snap1	99" \
				>"$g_zxfer_destination_snapshot_record_cache_file"
			date() {
				[ "$1" = "+%s" ] && printf '%s\n' "$l_now" || printf 'Thu Jan 1\n'
			}
			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$*" >>"$l_zfs_log"
				[ "$1" = get ] || return 0
				printf '%s\n' "backup/src@snap1	$l_young_epoch" "backup/src@old	$l_old_epoch"
			}
			zxfer_throw_usage_error() {
				printf 'USAGE|src=%s|dst=%s|msg=%s\n' \
					"$g_zxfer_failure_current_source" \
					"$g_zxfer_failure_current_destination" "$1"
				exit 2
			}
			zxfer_throw_error() {
				printf 'ERR|src=%s|dst=%s|msg=%s\n' \
					"$g_zxfer_failure_current_source" \
					"$g_zxfer_failure_current_destination" "$1"
				exit "${2:-1}"
			}
			zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
			zxfer_perform_grandfather_protection_checks
		) 2>&1
	) || l_case2_status=$?
	assertEquals "Row 1 -g refusal must stop with usage status 2." 2 "$l_case2_status"
	assertContains "Row 1 -g refusal must carry row 1 failure context." \
		"$l_case2_out" "USAGE|src=tank/src|dst=backup/src|"
	assertContains "Row 1 -g refusal must name row 1's protected snapshot." \
		"$l_case2_out" "Snapshot name: backup/src@old"
	assertNotContains "Row 2 divergence must never fire ahead of row 1's -g refusal." \
		"$l_case2_out" "backup/src/a"
	assertEquals "Row 1 -g query must skip non-converging diverged row 2." \
		"get -H -o name,value -p creation backup/src@snap1 backup/src@old" "$(cat "$l_zfs_log")"

	# Case 3: Row 1 passes -g, row 2 diverges before row 3's -g refusal fires.
	: >"$l_zfs_log"
	: >"$l_date_log"
	l_case3_status=0
	l_case3_out=$(
		(
			g_option_R_recursive="tank/src"
			g_initial_source="tank/src"
			g_initial_source_had_trailing_slash=0
			g_destination="backup"
			g_option_d_delete_destination_snapshots=1
			g_option_F_force_rollback=""
			g_option_g_grandfather_protection=30
			g_recursive_source_list="tank/src
tank/src/a
tank/src/b"
			g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/g_ord3_src.records"
			g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/g_ord3_dst.records"
			printf '%s\n' "tank/src@snap1	11" "tank/src/a@snap1	21" "tank/src/b@snap1	31" \
				>"$g_zxfer_source_snapshot_record_cache_file"
			printf '%s\n' "backup/src@snap1	11" "backup/src@young	19" \
				"backup/src/a@snap1	99" \
				"backup/src/b@snap1	31" "backup/src/b@old	39" \
				>"$g_zxfer_destination_snapshot_record_cache_file"
			date() {
				printf '%s\n' "$*" >>"$l_date_log"
				[ "$1" = "+%s" ] && printf '%s\n' "$l_now" || printf 'Thu Jan 1\n'
			}
			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$*" >>"$l_zfs_log"
				[ "$1" = get ] || return 0
				printf '%s\n' "backup/src@snap1	$l_young_epoch" "backup/src@young	$l_young_epoch" \
					"backup/src/b@snap1	$l_young_epoch" "backup/src/b@old	$l_old_epoch"
			}
			zxfer_throw_usage_error() {
				printf 'USAGE|src=%s|dst=%s\n' \
					"$g_zxfer_failure_current_source" "$g_zxfer_failure_current_destination"
				exit 2
			}
			zxfer_throw_error() {
				printf 'ERR|src=%s|dst=%s|stage=%s\n' \
					"$g_zxfer_failure_current_source" \
					"$g_zxfer_failure_current_destination" "$g_zxfer_failure_stage"
				exit "${2:-1}"
			}
			zxfer_build_replication_iteration_list 0 "$g_recursive_source_list"
			zxfer_perform_grandfather_protection_checks
		) 2>&1
	) || l_case3_status=$?
	assertEquals "Row 2 divergence must fail before row 3's deferred -g refusal." 1 "$l_case3_status"
	assertEquals "Row 2 divergence must carry row 2's failure context and stage." \
		"ERR|src=tank/src/a|dst=backup/src/a|stage=divergence reconciliation" "$l_case3_out"
	assertEquals "Batched query covers row 1 and row 3 while excluding non-converging diverged row 2." \
		"get -H -o name,value -p creation backup/src@snap1 backup/src@young backup/src/b@snap1 backup/src/b@old" \
		"$(cat "$l_zfs_log")"
	assertEquals "Row 1's -g check should read date +%s once." \
		1 "$(wc -l <"$l_date_log" | tr -d ' ')"
}

test_grandfather_verbose_and_unsupported_scan_after_newsnap() {
	l_gf_out=$(
		g_option_v_verbose=1
		g_option_g_grandfather_protection=7
		zxfer_perform_grandfather_protection_checks ""
	)
	assertEquals "Empty -g preflight under -v still confirms Grandfather check passed." \
		"Grandfather check passed." "$l_gf_out"

	l_order_out=$(
		(
			g_option_m_migrate=0
			g_option_s_make_snapshot=1
			g_option_n_dryrun=0
			g_option_U_skip_unsupported_properties=1
			g_option_P_transfer_property=1
			g_zxfer_new_snapshot_taken=0
			zxfer_prepare_zfs_mode_roots() { g_initial_source="tank/src"; }
			zxfer_check_backup_storage_dir_if_needed() { :; }
			zxfer_initialize_replication_context() { printf 'init_context\n'; }
			zxfer_maybe_capture_preflight_snapshot() { printf 'preflight_snap\n'; }
			zxfer_prepare_migration_services() { printf 'migration_prep\n'; }
			zxfer_calculate_unsupported_properties() { printf 'unsupported_scan\n'; }
			zxfer_copy_filesystems() { printf 'copy_filesystems\n'; }
			zxfer_run_zfs_mode
		)
	)
	assertEquals "-U scan runs after -s/-m snapshot capture and before zxfer_copy_filesystems." \
		"init_context
preflight_snap
migration_prep
unsupported_scan
copy_filesystems" "$l_order_out"
}

# ---------------------------------------------------------------------------
# SMF migration services: service-list splitting and EXIT-trap restart decisions.

# Both operations own their service arguments. Splitting preserves wildcard
# patterns, caller IFS and noglob, even when service calls replace split scratch.
test_service_lists_split_on_whitespace_and_keep_patterns_literal() {
	work_dir="$TEST_TMPDIR/service-pattern-cwd"
	svcadm_log="$TEST_TMPDIR/service-split-svcadm.log"
	mkdir -p "$work_dir/svc:/site"
	: >"$work_dir/svc:/site/local-match"
	: >"$svcadm_log"
	output=$(
		# Restore the real zxfer_stopsvcs over the replication fixture stub.
		zxfer_source_modules_for_tests "$ZXFER_ROOT"
		zxfer_test_reset_all_owner_state
		cd "$work_dir" || exit 90
		svcadm() {
			printf '%s|%s|%s\n' "$1" "${2:-}" "${3:-}" >>"$svcadm_log"
			zxfer_split_tokens_into_result 'unrelated helper scratch'
		}
		for l_caller_ifs in default colon; do
			if [ "$l_caller_ifs" = colon ]; then
				IFS=:
				set -f
			fi
			for l_list in "" "$(printf ' \t\n ')" \
				"$(printf 'svc:/a\nsvc:/b    svc:/c')" 'svc:/site/*'; do
				zxfer_stopsvcs "$l_list"
				printf 'queue=<%s>\n' "$g_zxfer_services_to_restart"
				zxfer_restore_migration_services_status_only
				printf 'restored=<%s>\n' "$g_zxfer_services_to_restart"
			done
			l_flags=$-
			if [ "${l_flags#*f}" != "$l_flags" ]; then
				printf 'noglob kept, ifs=<%s>\n' "$IFS"
			else
				printf '%s\n' 'globbing kept'
			fi
		done
	)
	assertEquals "Operations keep literal ordered names and caller shell modes." \
		"queue=<>
restored=<>
queue=<>
restored=<>
queue=< svc:/a svc:/b svc:/c>
restored=<>
queue=< svc:/site/*>
restored=<>
globbing kept
queue=<>
restored=<>
queue=<>
restored=<>
queue=< svc:/a svc:/b svc:/c>
restored=<>
queue=< svc:/site/*>
restored=<>
noglob kept, ifs=<:>" "$output"
	l_expected_calls="disable|-st|svc:/a
disable|-st|svc:/b
disable|-st|svc:/c
enable|svc:/a|
enable|svc:/b|
enable|svc:/c|
disable|-st|svc:/site/*
enable|svc:/site/*|"
	assertEquals "Empty lists do nothing; every literal name stops and restarts in order." \
		"$l_expected_calls
$l_expected_calls" "$(cat "$svcadm_log")"
}

test_relaunch_returns_success_when_no_services_are_pending_in_current_shell() {
	g_zxfer_services_to_restart=""
	g_services_relaunch_in_progress=1

	zxfer_relaunch

	assertEquals "Empty zxfer_relaunch queues should clear the in-progress guard." \
		"0" "$g_services_relaunch_in_progress"
}

test_restore_retains_only_failed_services_and_exit_does_not_retry_them() {
	(
		svcadm() {
			printf '%s\n' "$*" >>"$TEST_TMPDIR/service-restore-calls"
			zxfer_split_tokens_into_result 'unrelated restore scratch'
			[ "$2" != svc:/bad1 ] && [ "$2" != svc:/bad2 ]
		}
		g_zxfer_services_to_restart=' svc:/good svc:/bad1 svc:/bad2'
		l_test_restore_status=0
		zxfer_restore_migration_services_status_only || l_test_restore_status=$?
		printf 'status=%s queue=<%s> guard=%s\nmessage=%s\n' \
			"$l_test_restore_status" "$g_zxfer_services_to_restart" \
			"$g_services_relaunch_in_progress" "$g_zxfer_migration_service_restore_failure_message"
		zxfer_restore_migration_services_on_exit
		svcadm() { return 0; }
		zxfer_restore_migration_services_status_only
		printf 'retry=%s queue=<%s> guard=%s message=<%s>\n' "$?" \
			"$g_zxfer_services_to_restart" "$g_services_relaunch_in_progress" \
			"$g_zxfer_migration_service_restore_failure_message"
	) >"$TEST_TMPDIR/service-restore-results"
	assertEquals "A partial restore retains failed names and its diagnostic; an explicit retry clears recovery state." \
		"status=1 queue=<svc:/bad1 svc:/bad2> guard=1
message=Couldn't re-enable services: svc:/bad1 svc:/bad2.
retry=0 queue=<> guard=0 message=<>" "$(cat "$TEST_TMPDIR/service-restore-results")"
	assertEquals "Exit must not repeat a failed ordinary restore." \
		"enable svc:/good
enable svc:/bad1
enable svc:/bad2" "$(cat "$TEST_TMPDIR/service-restore-calls")"
}

test_restore_migration_services_on_exit_restarts_pending_services_and_reports_failures() {
	output=$(
		(
			zxfer_echoV() { printf 'verbose=%s\n' "$1"; }
			zxfer_warn_stderr() { printf 'warning=%s\n' "$1"; }
			zxfer_restore_migration_services_status_only() {
				printf '%s\n' restore-attempt
				g_zxfer_migration_service_restore_failure_message=$l_test_restore_message
				return "$l_test_restore_status"
			}

			g_zxfer_services_to_restart=""
			zxfer_restore_migration_services_on_exit
			printf 'none=%s\n' "$?"

			g_zxfer_services_to_restart="svc:/pending:default"
			g_services_relaunch_in_progress=1
			zxfer_restore_migration_services_on_exit
			printf 'in_progress=%s\n' "$?"

			g_services_relaunch_in_progress=0
			l_test_restore_status=0
			l_test_restore_message=""
			zxfer_restore_migration_services_on_exit
			printf 'restored=%s\n' "$?"

			l_test_restore_status=37
			g_zxfer_failure_message=""
			zxfer_restore_migration_services_on_exit
			printf 'failed=%s message=<%s>\n' "$?" \
				"$g_zxfer_migration_service_restore_failure_message"

			l_test_restore_message="Couldn't re-enable service svc:/broken:default."
			g_zxfer_failure_message="primary replication failure"
			zxfer_restore_migration_services_on_exit
			printf 'after_primary=%s\n' "$?"
		)
	)

	assertEquals "Exit-time restore should skip when nothing waits or a relaunch already failed, restart pending services, and warn about a failed restart only beside an earlier failure." \
		"none=0
verbose=zxfer exiting with services still stopped after a failed zxfer_relaunch attempt.
in_progress=0
verbose=zxfer exiting early; restarting stopped services.
restore-attempt
restored=0
verbose=zxfer exiting early; restarting stopped services.
restore-attempt
failed=37 message=<Failed to restore stopped migration services during exit.>
verbose=zxfer exiting early; restarting stopped services.
restore-attempt
warning=Couldn't re-enable service svc:/broken:default.
after_primary=37" "$output"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
