#!/bin/sh
#
# shunit2 tests for src/zxfer_snapshot_plan.sh: the planning decisions no
# contract case isolates (retention, rollback eligibility, -g, divergence
# records, prepared plans, and the live re-plan table below)
# and the failures the fault injector cannot reach (awk, date, record files).
# tests/test_contract_planning.sh pins the deletes, the divergence contract
# and the re-plan end to end.
#
# shellcheck disable=SC1090,SC2030,SC2031,SC2034,SC2154,SC2317,SC2329

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# The live re-plan cases stage source records with its helper.
# shellcheck source=tests/helpers/replication_fixtures.sh
. "$TESTS_DIR/helpers/replication_fixtures.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_snapshot_plan"
}

reset_snapshot_plan_test_options() {
	g_option_n_dryrun=0
	g_option_v_verbose=0
	g_option_V_very_verbose=0
	g_option_b_beep_always=0
	g_option_B_beep_on_success=0
	g_option_g_grandfather_protection=""
	g_option_d_delete_destination_snapshots=0
	g_option_F_force_rollback=""
	g_cmd_awk=${g_cmd_awk:-$(command -v awk 2>/dev/null || printf '%s\n' awk)}
	g_cmd_zfs="/sbin/zfs"
}

reset_snapshot_plan_test_state() {
	g_zxfer_source_snapshot_record_cache_file=""
	g_zxfer_destination_snapshot_record_cache_file=""
	g_zxfer_snapshot_discovery_generation=0
	g_actual_dest=""
	zxfer_reset_snapshot_plan_session_state
}

# Stage the flat record files discovery publishes: source rows oldest first
# (raw creation order), destination rows with real destination names.
stage_plan_record_files() {
	g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/staged_source.records"
	g_zxfer_destination_snapshot_record_cache_file="$TEST_TMPDIR/staged_destination.records"
	printf '%s\n' "$1" >"$g_zxfer_source_snapshot_record_cache_file"
	printf '%s\n' "$2" >"$g_zxfer_destination_snapshot_record_cache_file"
}

setUp() {
	zxfer_source_modules_for_tests "$ZXFER_ROOT"
	zxfer_test_allocate_runtime_root "$TEST_TMPDIR" || return "$?"
	reset_snapshot_plan_test_options
	reset_snapshot_plan_test_state
	zxfer_reset_failure_context "unit"
}

test_snapshot_plan_owner_operations_publish_and_validate_state() {
	zxfer_publish_snapshot_transfer_plan \
		"tank/src@snap1" "tank/src@snap2" "tank/src@snap3" 1 "private-plan"

	assertEquals "Publishing a transfer plan should update the last common snapshot." \
		"tank/src@snap1" "$g_last_common_snap"
	assertEquals "Publishing a transfer plan should update the first pending record." \
		"tank/src@snap2" "$g_src_snapshot_transfer_first"
	assertEquals "Publishing a transfer plan should update destination snapshot presence." \
		1 "$g_dest_has_snapshots"

	invalid_plan_status=0
	zxfer_publish_snapshot_transfer_plan "" "" "" invalid "" || invalid_plan_status=$?
	assertEquals "Transfer-plan publication should reject invalid destination presence values." \
		2 "$invalid_plan_status"

}

# Stub the destination zfs runner for creation-time tests. `zfs get` prints
# CREATION_ROWS ("path<TAB>epoch" lines; leave a path out to model a missing
# row) and `zfs destroy` succeeds. Every argv is logged to CREATION_LOG.
stub_creation_rows() {
	CREATION_ROWS=$1
	CREATION_LOG=${2:-$TEST_TMPDIR/creation_rows.log}
	: >"$CREATION_LOG"
	zxfer_run_destination_zfs_cmd() {
		printf '%s\n' "$*" >>"$CREATION_LOG"
		[ "$1" = get ] || return 0
		[ -z "$CREATION_ROWS" ] || printf '%s\n' "$CREATION_ROWS"
	}
}

# Stage tagged delete rows; creation policy consumes the same checked format as
# pass and live plans, including non-delete records that must be ignored.
prepare_test_delete_creation_state() {
	delete_plan_file=$TEST_TMPDIR/creation.plan
	printf 'send\ttank/src@ignored\t99\n' >"$delete_plan_file"
	printf '%s\n' "$1" | awk 'NF { print "delete\t" $0 }' >>"$delete_plan_file"
	zxfer_prepare_snapshot_delete_creation_state "$delete_plan_file"
}

plan_delete_records() {
	awk 'substr($0, 1, 7) == "delete\t" { print substr($0, 8) }' "$g_zxfer_plan_file"
}

test_prepare_snapshot_delete_creation_state_decides_rollback_eligibility() {
	g_actual_dest="backup/dst"
	g_last_common_snap="tank/src@common	111"
	creation_file=""

	# common epoch|delete list (space separated)|expected rollback eligibility
	for rollback_case in "200|backup/dst@old1 backup/dst@old2|0" \
		"200|backup/dst@equal|0" \
		"200|backup/dst@old1 backup/dst@newer|1" \
		"00200|backup/dst@old1|0" \
		"9223372036854775809|backup/dst@old1|1" \
		"unknown|backup/dst@old1|1" \
		"9e99|backup/dst@old1|1" \
		"200|backup/dst@unknown|1" \
		"200|backup/dst@unlisted|1"; do
		common_epoch=${rollback_case%%"|"*}
		rollback_rest=${rollback_case#*"|"}
		delete_list=$(printf '%s\n' "${rollback_rest%%"|"*}" | tr ' ' '\n')
		stub_creation_rows "backup/dst@common	$common_epoch
backup/dst@old1	00100
backup/dst@old2	150
backup/dst@equal	200
backup/dst@newer	300
backup/dst@unknown	-"

		prepare_test_delete_creation_state "$delete_list"

		assertEquals "Rollback eligibility for [$rollback_case]." \
			"${rollback_rest#*"|"}" "$g_deleted_dest_newer_snapshots"
		assertEquals "One batched query should serve the common snapshot and the deletes [$rollback_case]." \
			1 "$(grep -c '^get -H -o name,value -p creation backup/dst@common ' "$CREATION_LOG")"
		creation_file=${creation_file:-$g_zxfer_snapshot_creation_file}
		assertEquals "Every plan should reuse one creation-time file [$rollback_case]." \
			"$creation_file" "$g_zxfer_snapshot_creation_file"
	done
	case $creation_file in
	"$g_zxfer_run_tmp_root"/?*) creation_file_under_root=yes ;;
	*) creation_file_under_root=no ;;
	esac
	assertEquals "The creation-time file should live under the run root." yes "$creation_file_under_root"
}

test_prepare_snapshot_delete_creation_state_batches_128_paths_per_query() {
	log_file="$TEST_TMPDIR/creation_batches.log"
	g_actual_dest="tank/fs"
	g_last_common_snap="tank/src@snap0	0"
	delete_list=$("${g_cmd_awk:-awk}" 'BEGIN { for (i = 1; i <= 128; i++) printf "tank/fs@snap%d\n", i }')

	# A zfs stand-in that drains stdin, as ssh would: it must not see the
	# delete list.
	zxfer_run_destination_zfs_cmd() {
		l_stdin=$(cat)
		printf '%s stdin=<%s>\n' "$#" "$l_stdin" >>"$log_file"
		shift 6
		for l_snapshot_path in "$@"; do
			printf '%s\t100\n' "$l_snapshot_path"
		done
	}

	# The caller's stdin carries data too (the -g pre-pass loops over a
	# here-doc): neither batch may read it.
	prepare_test_delete_creation_state "$delete_list" <<-EOF
		caller stdin must stay unread
	EOF

	# Each zfs argv is "get -H -o name,value -p creation" plus the paths.
	assertEquals "The common snapshot plus 128 deletes should take one full batch and one trailing batch, and never expose the delete list or the caller's stdin." \
		"134 stdin=<>
7 stdin=<>" "$(cat "$log_file")"
	assertEquals "Every path should be read, including the last batch's." \
		0 "$g_deleted_dest_newer_snapshots"
}

test_prepare_snapshot_delete_creation_state_stops_after_a_failed_full_batch() {
	log_file="$TEST_TMPDIR/creation_full_batch_failure.log"
	g_actual_dest="tank/fs"
	g_last_common_snap="tank/src@snap0	0"
	delete_list=$("${g_cmd_awk:-awk}" 'BEGIN { for (i = 1; i <= 200; i++) printf "tank/fs@snap%d\n", i }')

	status=0
	output=$(
		(
			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$#" >>"$log_file"
				return 28
			}
			zxfer_test_stub_throw_error_to_stdout status
			prepare_test_delete_creation_state "$delete_list"
		)
	) || status=$?

	assertEquals "A failed full batch should keep its status." 28 "$status"
	assertEquals "A failed full batch (6 zfs words plus 128 paths) should stop before the next batch." \
		134 "$(cat "$log_file")"
	assertContains "A failed full batch should report the query failure." \
		"$output" "Failed to query destination snapshot creation times while planning snapshot deletions."
}

test_prepare_snapshot_delete_creation_state_preserves_backslashes_and_handles_reset_failure() {
	g_actual_dest='backup/a\tb'
	g_last_common_snap="tank/src@common${ZXFER_TAB}111"
	stub_creation_rows 'backup/a\tb@common	200
backup/a\tb@old	100'
	delete_plan_file=$TEST_TMPDIR/creation_backslash.plan
	printf 'delete\tbackup/a\\tb@old\n' >"$delete_plan_file"
	set -C
	zxfer_prepare_snapshot_delete_creation_state "$delete_plan_file"
	backslash_status=$?
	set +C
	assertEquals "Creation-time evaluation should succeed under noclobber with literal backslashes." \
		0 "$backslash_status"
	assertEquals "Literal backslash sequences in the common snapshot path must match creation rows." \
		0 "$g_deleted_dest_newer_snapshots"

	reset_status=0
	reset_output=$(
		(
			stub_creation_rows "backup/dst@common	200"
			zxfer_write_runtime_artifact_file() { return 47; }
			zxfer_test_stub_throw_error_to_stdout status
			prepare_test_delete_creation_state "backup/dst@old"
		)
	) || reset_status=$?
	assertEquals "A failed creation-file reset should preserve the write helper status." \
		47 "$reset_status"
	assertEquals "A failed creation-file reset should report the reset failure." \
		"Failed to reset the snapshot creation-time file." "$reset_output"
}

test_grandfather_policy_allows_young_snapshots_and_blocks_the_first_old_or_unknown_one_in_the_calling_shell() {
	g_option_g_grandfather_protection=5
	current_epoch=$(date +%s)
	young_epoch=$((current_epoch - 2 * 86400))
	old_epoch=$((current_epoch - 9 * 86400))
	creation_rows="backup/dst@young	00$young_epoch
backup/dst@old	$old_epoch
backup/dst@older	$((old_epoch - 86400))"

	young_output=$(
		(
			stub_creation_rows "$creation_rows"
			prepare_test_delete_creation_state "backup/dst@young"
			printf 'allowed\n'
		)
	)
	old_status=0
	old_output=$(
		(
			stub_creation_rows "$creation_rows"
			zxfer_throw_usage_error() {
				printf '%s\n' "$1"
				exit 2
			}
			prepare_test_delete_creation_state "backup/dst@young
backup/dst@old
backup/dst@older"
			printf 'unreachable\n'
		)
	) || old_status=$?

	assertEquals "Snapshots younger than -g days (including leading-zero epochs) should pass." \
		"allowed" "$young_output"
	assertEquals "A snapshot older than -g days should stop the calling shell with a usage error." \
		2 "$old_status"
	assertContains "The grandfather error should name the first protected snapshot in list order." \
		"$old_output" "Snapshot name: backup/dst@old"
	assertContains "The grandfather error should give that snapshot's age (@older is 10 days old)." \
		"$old_output" "Snapshot age : 9 days old"
	assertNotContains "Nothing may run after a grandfather violation." "$old_output" "unreachable"

	# A snapshot exactly -g days old is already protected.
	edge_output=$(
		(
			stub_creation_rows "backup/dst@edge	$((current_epoch - 5 * 86400 - 60))"
			zxfer_throw_usage_error() {
				printf '%s\n' "$1"
				exit 2
			}
			prepare_test_delete_creation_state "backup/dst@edge"
		)
	)
	assertContains "A snapshot exactly -g days old should be protected." \
		"$edge_output" "Snapshot age : 5 days old"

	# An unknown creation time (non-numeric, -, or missing row) fails closed.
	for unknown_rows in "backup/dst@snap1	unknown" "backup/dst@snap1	-" ""; do
		unknown_status=0
		unknown_output=$(
			(
				stub_creation_rows "$unknown_rows"
				zxfer_test_stub_throw_error_to_stdout
				prepare_test_delete_creation_state "backup/dst@snap1"
				printf 'unreachable\n'
			)
		) || unknown_status=$?
		assertEquals "-g must fail closed on an unknown creation time [$unknown_rows]." \
			"1|Couldn't determine creation time for destination snapshot backup/dst@snap1." \
			"$unknown_status|$unknown_output"
	done

	# Unreadable plan file fails closed.
	unreadable_status=0
	unreadable_output=$(
		(
			zxfer_test_stub_throw_error_to_stdout
			zxfer_prepare_snapshot_delete_creation_state "$TEST_TMPDIR/missing.plan"
		)
	) || unreadable_status=$?
	assertEquals "-g must fail closed when the plan file is unreadable." \
		"1|Failed to read the snapshot delete plan." \
		"$unreadable_status|$unreadable_output"

	# Without -g or a common snapshot, returns 0 with zero zfs get or plan read.
	g_option_g_grandfather_protection=""
	g_actual_dest=""
	stub_creation_rows ""
	zxfer_prepare_snapshot_delete_creation_state "$TEST_TMPDIR/missing.plan"
	assertEquals "Without -g or a common snapshot no query runs." 0 "$?"
	assertEquals "Zero zfs calls when neither -g nor common snapshot is active." \
		0 "$(wc -l <"$CREATION_LOG" | tr -d ' ')"
}

# Build a real delete plan with two protected snapshots after COUNT young ones.
stage_grandfather_candidates() {
	l_clock_rows=$("${g_cmd_awk:-awk}" -v count="$1" 'BEGIN {
		for (i = 1; i <= count; i++) print "backup/dst@young" i "\t" i
		print "backup/dst@edge\t1001"
		print "backup/dst@older\t1002"
	}') || return 1
	stage_plan_record_files "tank/src@keep	1003" "$l_clock_rows" || return 1
	zxfer_plan_dataset_snapshots tank/src backup/dst
}

# Simulate crossing the one-day limit while processing the delete records.
# Retire the private plan at the clock read. All candidate lookups, including
# those in later batches, must already be complete when the clock is sampled.
test_grandfather_finishes_candidate_lookups_before_the_destroy_clock() {
	g_option_g_grandfather_protection=1
	l_clock_log=$TEST_TMPDIR/clock.log
	# ksh93 needs the function overrides installed before command substitution.
	date() {
		if [ "${1:-}" = +%s ]; then
			: >"$g_zxfer_plan_file"
			printf '%s\n' 1700086400
		else
			printf '%s\n' 'mock date'
		fi
	}
	zxfer_throw_usage_error() {
		printf '%s\n' "$1"
		exit 2
	}
	zxfer_run_destination_zfs_cmd() {
		printf '%s\n' "$1" >>"$l_clock_log"
		[ "$1" = get ] || return 0
		shift 6
		# Deliberately return each batch in reverse request order.
		l_rows=""
		for l_path; do
			case $l_path in
			*@edge) l_epoch=1700000000 ;;
			*@older) l_epoch=1699913600 ;;
			*) l_epoch=1700000001 ;;
			esac
			l_rows=$l_path$ZXFER_TAB$l_epoch${l_rows:+$ZXFER_LF$l_rows}
		done
		printf '%s\n' "$l_rows"
	}
	for l_count in 1 254; do
		: >"$l_clock_log"
		stage_grandfather_candidates "$l_count" || return 1
		l_status=0
		l_output=$(zxfer_delete_snaps tank/src) || l_status=$?
		assertEquals "The cutoff must block deletion after $l_count young candidates." 2 "$l_status"
		assertContains "Report the first protected row in plan order." "$l_output" "Snapshot name: backup/dst@edge"
		l_expected="get"
		[ "$l_count" -eq 1 ] || l_expected=get${ZXFER_LF}get
		assertEquals "Query each batch without destroying anything." "$l_expected" "$(cat "$l_clock_log")"
	done
	unset -f date
}

test_grandfather_rejects_partial_creation_index_after_awk_failure() {
	g_option_g_grandfather_protection=1
	stage_grandfather_candidates 126 || return 1
	stub_creation_rows "backup/dst@young1	1700000001"
	zxfer_test_write_script "$TEST_TMPDIR/partial-awk" 'printf "backup/dst@young1\t1700000001\n"; exit 37' || return 1
	zxfer_test_stub_throw_error_to_stdout status
	l_index_status=0
	l_index_error=$(
		g_cmd_awk=$TEST_TMPDIR/partial-awk
		zxfer_delete_snaps tank/src
	) || l_index_status=$?
	assertEquals "Keep the failed indexer's status." 37 "$l_index_status"
	assertContains "Report the evaluation failure." "$l_index_error" "Failed to evaluate destination snapshot creation times"
	assertEquals "Only the creation query ran." "get" "$(cut -d ' ' -f 1 "$CREATION_LOG")"
}

test_grandfather_policy_fails_closed_when_the_current_time_is_unknown() {
	g_option_g_grandfather_protection=5

	status=0
	output=$(
		(
			stub_creation_rows "backup/dst@snap1	100"
			date() {
				printf '%s\n' "%s"
			}
			zxfer_test_stub_throw_error_to_stdout
			prepare_test_delete_creation_state "backup/dst@snap1"
			printf 'unreachable\n'
		)
	) || status=$?

	assertEquals "-g must fail closed when date +%s gives no epoch." 1 "$status"
	assertEquals "-g should say it could not read the current time." \
		"Failed to read the current time for grandfather protection (-g)." "$output"
}

# The -g error dates a snapshot with BSD date -r, else GNU date -d @EPOCH,
# else the raw epoch; a non-numeric epoch renders nothing.
test_creation_epoch_display_falls_back_from_bsd_to_gnu_date_to_the_raw_epoch() {
	for display_case in "r|123|date-r-rendered" "d|123|date-d-rendered" \
		"none|123|123 (unix epoch)" "none|not-a-number|status=1"; do
		display_rest=${display_case#*|}
		display_output=$(
			(
				DISPLAY_DATE=${display_case%%|*}
				# bash 3.2 misreads a case pattern's ")" inside $( ).
				date() {
					if [ "$DISPLAY_DATE:$*" = "r:-r 123" ]; then
						printf '%s\n' date-r-rendered
					elif [ "$DISPLAY_DATE:$*" = "d:-d @123" ]; then
						printf '%s\n' date-d-rendered
					else
						return 1
					fi
				}
				zxfer_format_snapshot_creation_epoch_for_display "${display_rest%%|*}" ||
					printf 'status=%s\n' "$?"
			)
		)
		assertEquals "Creation-epoch display [$display_case]." \
			"${display_rest#*|}" "$display_output"
	done

	display_output=$(
		(
			g_option_g_grandfather_protection=1
			zxfer_throw_usage_error() {
				printf '%s\n' "$1"
				exit 2
			}
			zxfer_format_snapshot_creation_epoch_for_display() {
				return 1
			}
			zxfer_throw_grandfather_protection_error "tank/fs@epoch-only" 1672531200 3
		)
	)
	assertContains "The -g error should fall back to the raw epoch when no date renders." \
		"$display_output" "Snapshot date: 1672531200 (unix epoch)."
}

test_snapshot_plan_caps_divergence_examples_at_three() {
	stage_plan_record_files "tank/src@snapD	4
tank/src@snapC	3
tank/src@snapB	2
tank/src@snapA	1" "backup/dst@snapA	9
backup/dst@snapB	8
backup/dst@snapC	7
backup/dst@snapD	6"
	zxfer_plan_dataset_snapshots tank/src backup/dst
	assertEquals "Every diverged snapshot should be counted." 4 "$g_zxfer_diverged_snapshot_count"
	assertEquals "Only the first three newest-first source examples should be retained." \
		"snapA	1	9
snapB	2	8
snapC	3	7" "$g_zxfer_diverged_snapshot_examples"
	stage_plan_record_files "" ""
	zxfer_plan_dataset_snapshots tank/src backup/dst
	assertEquals "An empty scan resets count and examples." "0|" \
		"$g_zxfer_diverged_snapshot_count|$g_zxfer_diverged_snapshot_examples"
}

test_diverged_converged_marker_find_and_unmark() {
	g_zxfer_diverged_converged_datasets="backup/a	tank/a
backup/a/nested	tank/a/nested	0.2"

	marker_lookup_status=0
	zxfer_find_diverged_converged_marker backup/a/nested || marker_lookup_status=$?
	assertEquals "Marker lookup should match the exact destination dataset." \
		0 "$marker_lookup_status"
	assertEquals "Marker lookup should publish the marker's source dataset." \
		"tank/a/nested" "$g_zxfer_diverged_converged_marker_source"
	assertEquals "Use a position from the current discovery." 2 "$g_zxfer_diverged_converged_marker_position"
	assertFalse "Marker lookup must not prefix-match destination datasets." \
		"zxfer_find_diverged_converged_marker backup/a/nest"
	marker_first_status=0
	zxfer_find_diverged_converged_marker backup/a || marker_first_status=$?
	assertEquals "Marker lookup should match the first destination dataset." \
		0 "$marker_first_status"
	assertEquals "Marker lookup should publish the first marker's source dataset." \
		"tank/a" "$g_zxfer_diverged_converged_marker_source"
	for bad_marker in "" "backup/a${ZXFER_TAB}tank/a" "backup/a${ZXFER_LF}backup/a/nested"; do
		bad_status=0
		zxfer_find_diverged_converged_marker "$bad_marker" || bad_status=$?
		assertEquals "Marker lookup must reject empty, tab, or newline keys." 1 "$bad_status"
		assertEquals "Rejected marker lookup must clear the published source." "" \
			"$g_zxfer_diverged_converged_marker_source"
	done

	zxfer_unmark_diverged_converged_dataset "backup/a"
	assertEquals "Unmarking should drop only the named destination dataset." \
		"backup/a/nested	tank/a/nested	0.2" "$g_zxfer_diverged_converged_datasets"
	g_zxfer_snapshot_discovery_generation=1
	zxfer_find_diverged_converged_marker backup/a/nested
	assertEquals "Never reuse a position across discoveries." "" "$g_zxfer_diverged_converged_marker_position"
	zxfer_unmark_diverged_converged_dataset "backup/a/nested"
	assertEquals "Unmarking the last dataset should empty the marker list." \
		"" "$g_zxfer_diverged_converged_datasets"
}

test_plan_dataset_snapshots_matches_exact_dataset_names_only() {
	stage_plan_record_files "tank/src1@s1	11
tank/src@s1	1
tank/src@s2	2
tank/src/c1@s2	31
tank/src1@s2	21" "backup/dst1@s9	19
backup/dst@s1	1
backup/dst/c1@s9	39"

	zxfer_plan_dataset_snapshots "tank/src" "backup/dst"

	assertEquals "Sibling (tank/src1) and child (tank/src/c1) rows must be ignored." \
		"tank/src@s1	1" "$g_zxfer_plan_common_snapshot"
	assertEquals "Only the dataset's own newer snapshots should be sent." \
		"tank/src@s2	2" "$g_zxfer_plan_transfer_first"
	assertEquals "Rows of other destination datasets must never be deleted." \
		"" "$(plan_delete_records)"
	assertEquals "The plan should report presence for the exact destination dataset." \
		1 "$g_zxfer_plan_dest_has_snapshots"
	assertEquals "Only the dataset's own source rows should be counted." 2 "$g_zxfer_plan_source_count"
}

test_plan_dataset_snapshots_destination_presence_resets_for_each_exact_dataset() {
	stage_plan_record_files "tank/src@s2	2" "backup/dst@s1	1
backup/dst@s0	0
backup/dst1@s1	11
backup/dst/child@s1	31"
	zxfer_plan_dataset_snapshots tank/src backup/dst >"$TEST_TMPDIR/plan.stdout"
	assertEquals "Validated destination records should remain in the input file, with no planner stdout copy." \
		"" "$(cat "$TEST_TMPDIR/plan.stdout")"
	assertEquals "Multiple validated snapshots still publish one presence value." \
		1 "$g_zxfer_plan_dest_has_snapshots"
	zxfer_plan_dataset_snapshots tank/src backup/missing
	assertEquals "A new plan without exact destination rows must discard the preceding presence." \
		0 "$g_zxfer_plan_dest_has_snapshots"
}

test_plan_dataset_snapshots_rejects_incomplete_or_invalid_summary_rows() {
	stage_plan_record_files "tank/src@s1	1" "backup/dst@s1	1"
	# Blank lines are real empty endpoints and an empty destroy target.
	plan_header="dataset	0	tank/src	backup/dst"
	valid_summary="__ZXFER_SNAPSHOT_SUMMARY__$ZXFER_LF$ZXFER_LF$ZXFER_LF${ZXFER_LF}1${ZXFER_LF}1${ZXFER_LF}0${ZXFER_LF}__ZXFER_SNAPSHOT_PLAN__"
	for count_rows in "" "sources	1" "destination_present	1" \
		"${valid_summary%__ZXFER_SNAPSHOT_PLAN__}" \
		"${valid_summary%__ZXFER_SNAPSHOT_PLAN__}wrong-marker" \
		"$valid_summary${ZXFER_LF}send	tank/src@s2	2" \
		"$valid_summary$ZXFER_LF$valid_summary" \
		"__ZXFER_SNAPSHOT_SUMMARY__$ZXFER_LF$ZXFER_LF$ZXFER_LF${ZXFER_LF}2${ZXFER_LF}1${ZXFER_LF}0${ZXFER_LF}__ZXFER_SNAPSHOT_PLAN__" \
		"__ZXFER_SNAPSHOT_SUMMARY__$ZXFER_LF$ZXFER_LF$ZXFER_LF${ZXFER_LF}1${ZXFER_LF}broken${ZXFER_LF}0${ZXFER_LF}__ZXFER_SNAPSHOT_PLAN__" \
		"__ZXFER_SNAPSHOT_SUMMARY__$ZXFER_LF$ZXFER_LF$ZXFER_LF${ZXFER_LF}1${ZXFER_LF}1${ZXFER_LF}bad${ZXFER_LF}__ZXFER_SNAPSHOT_PLAN__"; do
		output=$(
			(
				# Replace only the plan program; allocation, reporting and
				# owner-side validation remain in use.
				ZXFER_SNAPSHOT_PLAN_AWK='
BEGIN { print ENVIRON["ZXFER_TEST_PLAN_ROWS"] > ENVIRON["ZXFER_AWK_PLAN_FILE"]; exit }'
				ZXFER_TEST_PLAN_ROWS=$plan_header$ZXFER_LF$count_rows
				export ZXFER_TEST_PLAN_ROWS
				zxfer_plan_dataset_snapshots tank/src backup/dst
				printf 'planned\n'
			) 2>&1
		)
		assertEquals "Incomplete or invalid summary rows must fail closed [$count_rows]." 1 "$?"
		assertContains "$output" "Failed to determine the last common snapshot"
		assertNotContains "$output" planned
	done

	# Every truncated prefix fails, even one ending on an otherwise valid row.
	plan_file="$TEST_TMPDIR/truncated-summary"
	printf '%s\n' "$plan_header" "$valid_summary" >"$plan_file.complete"
	for prefix in 1 2 3 4 5 6 7 8; do
		head -n "$prefix" "$plan_file.complete" >"$plan_file"
		status=0
		zxfer_load_snapshot_plan_summary tank/src backup/dst <"$plan_file" || status=$?
		assertEquals "A summary truncated after line $prefix must fail." 1 "$status"
	done
	printf '%s\n%s' "$plan_header" "$valid_summary" >"$plan_file"
	status=0
	zxfer_load_snapshot_plan_summary tank/src backup/dst <"$plan_file" || status=$?
	assertEquals "An unterminated completion row must fail." 1 "$status"
	printf '%s\n%s\n%s' "$plan_header" "$valid_summary" trailing-partial-row >"$plan_file"
	status=0
	zxfer_load_snapshot_plan_summary tank/src backup/dst <"$plan_file" || status=$?
	assertEquals "An unterminated row after completion must fail." 1 "$status"
}

test_snapshot_plan_summary_preserves_empty_and_literal_records_without_evaluation() {
	plan_file="$TEST_TMPDIR/literal-summary"
	# shellcheck disable=SC2016 # Shell-looking record bytes must stay literal.
	literal_record='tank/space \path $(touch forbidden) `touch forbidden` '\''quote'\''@snap'
	literal_record="$literal_record${ZXFER_TAB}123"
	printf '%s\n' "dataset	0	tank/src	backup/dst" "common${ZXFER_TAB}$literal_record" \
		__ZXFER_SNAPSHOT_SUMMARY__ "" "$literal_record" "" 1 2 0 \
		__ZXFER_SNAPSHOT_PLAN__ >"$plan_file"
	g_last_common_snap=active
	g_zxfer_plan_transfer_first=stale
	g_zxfer_plan_destroy_target=stale
	zxfer_load_snapshot_plan_summary tank/src backup/dst <"$plan_file"
	assertEquals "The summary loader must retain literal common-record bytes." \
		"$literal_record" "$g_zxfer_plan_common_snapshot"
	assertEquals "The summary loader must retain record tabs and backslashes." \
		"$literal_record" "$g_zxfer_plan_transfer_final"
	assertEquals "Empty endpoints remain empty." "" "$g_zxfer_plan_transfer_first"
	assertEquals "An empty destroy target remains empty." "" "$g_zxfer_plan_destroy_target"
	assertEquals "Summary loading never publishes active transfer state." active "$g_last_common_snap"
}

test_plan_dataset_snapshots_deletes_destination_only_and_guid_mismatched_rows_in_destination_order() {
	stage_plan_record_files "tank/fs@snap1	111
tank/fs@older	321
tank/fs@snap3	333
tank/fs@daily-10	10" "backup/fs@snap1	999
backup/fs@alpha	222
backup/fs@daily-1	1
backup/fs@snap3	333
backup/fs@older	321
backup/fs@older	321
backup/fs@older	320
backup/fs@zeta	444"

	zxfer_plan_dataset_snapshots "tank/fs" "backup/fs"

	assertEquals "Destination-only rows and guid mismatches should be deleted in destination order; prefix names never match." \
		"backup/fs@snap1
backup/fs@alpha
backup/fs@daily-1
backup/fs@older
backup/fs@zeta" "$(plan_delete_records)"
	assertEquals "The newest guid-exact match is the common snapshot." \
		"tank/fs@snap3	333" "$g_zxfer_plan_common_snapshot"
}

test_plan_dataset_snapshots_reports_each_name_match_guid_mismatch() {
	stage_plan_record_files "tank/a/nested.b@hostile:colon-snap_%	3333000000000000001
tank/a/nested.b@zxfer_81150_20260612000001	1111000000000000001
tank/a/nested.b@autosnap_2026-06-12_06:00:02_frequently	2222000000000000001" "backup/a/nested.b@autosnap_2026-06-12_06:00:02_frequently	9999000000000000001
backup/a/nested.b@zxfer_81150_20260612000001	1111000000000000001
backup/a/nested.b@hostile:colon-snap_%	9999000000000000002"

	zxfer_plan_dataset_snapshots "tank/a/nested.b" "backup/a/nested.b"

	assertEquals "Every name-match/guid-mismatch pair should be reported with both guids, in source order; matching guids must not be." \
		"autosnap_2026-06-12_06:00:02_frequently	2222000000000000001	9999000000000000001
hostile:colon-snap_%	3333000000000000001	9999000000000000002" \
		"$g_zxfer_diverged_snapshot_examples"

	stage_plan_record_files "tank/src@only_on_source	111" "backup/dst@only_on_dest	222"
	zxfer_plan_dataset_snapshots "tank/src" "backup/dst"
	assertEquals "Disjoint snapshot names should report no divergence." "" "$g_zxfer_diverged_snapshot_examples"
}

test_plan_dataset_snapshots_fails_closed_on_unreadable_record_files() {
	for plan_side in source destination; do
		stage_plan_record_files "tank/src@snap1	111" "backup/dst@snap1	111"
		if [ "$plan_side" = source ]; then
			g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/vanished_source.records"
		else
			g_zxfer_destination_snapshot_record_cache_file=""
		fi
		status=0
		output=$(
			(
				zxfer_plan_dataset_snapshots "tank/src" "backup/dst"
				printf 'planned\n'
			) 2>&1
		) || status=$?

		assertEquals "A missing $plan_side record file must abort planning." 1 "$status"
		assertContains "The abort should name the missing $plan_side record file." \
			"$output" "Failed to read staged $plan_side snapshot record cache."
		assertNotContains "Planning must not continue without the $plan_side record file." \
			"$output" "planned"
	done
}

test_plan_dataset_snapshots_preserves_awk_failures() {
	failing_awk="$TEST_TMPDIR/failing_plan_awk.sh"
	# Losing the output must not replace the producer's meaningful status.
	# shellcheck disable=SC2016 # The fixture shell expands its output path.
	printf '#!/bin/sh\nrm -f "$ZXFER_AWK_PLAN_FILE"\nexit 61\n' >"$failing_awk"
	chmod +x "$failing_awk"
	stage_plan_record_files "tank/src@snap1	111" "backup/dst@snap1	111"

	status=0
	output=$(
		(
			g_cmd_awk=$failing_awk
			zxfer_test_stub_throw_error_to_stdout status
			zxfer_plan_dataset_snapshots "tank/src" "backup/dst"
			printf 'planned\n'
		)
	) || status=$?

	assertEquals "A failed plan pass must stop with the awk status." 61 "$status"
	assertContains "Plan failures should report both dataset sides." \
		"$output" "Failed to determine the last common snapshot for [tank/src] and [backup/dst]."
	assertNotContains "No plan may be used after a failed pass." "$output" "planned"
}

test_snapshot_planner_preserves_the_original_at_field_interpretation() {
	# The old -F@ planner rejects a second @ before the GUID field. Batch
	# preparation must defer that same status, rather than accept the row.
	stage_plan_record_files "tank/src@bad@name	1" "backup/src@s1	1"
	g_initial_source=tank/src
	g_initial_source_had_trailing_slash=0
	g_destination=backup
	for mode in direct prepared; do
		output=$(
			(
				if [ "$mode" = prepared ]; then
					zxfer_prepare_snapshot_plans "1	tank/src"
					zxfer_plan_dataset_snapshots tank/src backup/src "" 1
				else
					zxfer_plan_dataset_snapshots tank/src backup/src
				fi
			) 2>&1
		)
		assertEquals "[$mode] preserves the original malformed-record status." 3 "$?"
		assertContains "$output" 'Failed to determine the last common snapshot'
	done
}

# Stage record files for batch planning: source rows oldest first and
# interleaved across datasets (a guid-less row and an unlisted dataset
# included), destination rows under backup/src with a sibling root,
# backup/src2, and a line that is no record.
stage_batch_record_files() {
	stage_plan_record_files "tank/src@s1	21
tank/src@guidless
tank/src/a/bc@s1	61
tank/src/a/b@s1	51
tank/other@s2	92
tank/src@s2	22
tank/src/a/b@s2	52
tank/src/a/bc@s2	62" "backup/src@s1	21
backup/src2@s1	71
backup/src/a/b@s1	51
backup/src/a/bc@s1	61
backup/src/a/b@s0	50
no record here"
	g_initial_source="tank/src"
	g_initial_source_had_trailing_slash=0
	g_destination="backup"
}

test_prepare_snapshot_plans_keeps_source_order_and_isolates_each_dataset() {
	stage_batch_record_files
	zxfer_prepare_snapshot_plans "1	tank/src
2	tank/src/a/b
3	tank/src/a/bc
4	tank/src/empty"
	prepare_status=$?
	base=$g_zxfer_snapshot_plan_base

	assertEquals "Malformed identity is deferred to its dataset, not preparation." 0 "$prepare_status"
	assertTrue "Plans belong to this discovery." zxfer_snapshot_plans_are_current
	assertFalse "Without -d even a plan with delete candidates needs no source history." "[ -e '$base.2.s' ]"
	assertContains "The invalid root plan records the original status." "$(cat "$base.1.p")" "error	3"
	assertEquals "A later dataset still has a complete independent plan." \
		"dataset	0	tank/src/a/b	backup/src/a/b
send	tank/src/a/b@s2	52
common	tank/src/a/b@s1	51
delete	backup/src/a/b@s0
__ZXFER_SNAPSHOT_SUMMARY__
tank/src/a/b@s2	52
tank/src/a/b@s2	52
backup/src/a/b@s0
1
2
0
__ZXFER_SNAPSHOT_PLAN__" "$(cat "$base.2.p")"
	assertEquals "A dataset must never take a sibling whose name it prefixes." \
		"dataset	0	tank/src/a/bc	backup/src/a/bc
send	tank/src/a/bc@s2	62
common	tank/src/a/bc@s1	61
__ZXFER_SNAPSHOT_SUMMARY__
tank/src/a/bc@s2	62
tank/src/a/bc@s2	62

1
2
0
__ZXFER_SNAPSHOT_PLAN__" "$(cat "$base.3.p")"
	assertEquals "An empty dataset gets a complete plan, with no leaked state." \
		"dataset	0	tank/src/empty	backup/src/empty
__ZXFER_SNAPSHOT_SUMMARY__



0
0
0
__ZXFER_SNAPSHOT_PLAN__" "$(cat "$base.4.p")"
	assertFalse "No plan exists beyond the queue." "[ -e '$base.5.p' ]"
	assertEquals "Prepared plans are private." "$base.2.p" "$(find "$base.2.p" -perm 0600 2>/dev/null)"

	zxfer_prepare_snapshot_plans "1	tank/src/a/b"
	assertContains "Destination-only rows keep their own dataset's plan." \
		"$(cat "$base.1.p")" "delete	backup/src/a/b@s0"
}

test_prepare_snapshot_plans_maps_a_trailing_slash_destination_root() {
	stage_plan_record_files "tank/src@s1	21
tank/src/c@s1	31" "backup@s1	21
backup/c@s1	31
backup2/c@s1	41"
	g_initial_source="tank/src"
	g_initial_source_had_trailing_slash=1
	g_destination="backup"
	zxfer_prepare_snapshot_plans "1	tank/src
2	tank/src/c"
	zxfer_plan_dataset_snapshots tank/src backup "" 1
	assertEquals "The destination root itself maps to the source root." "tank/src@s1	21" "$g_zxfer_plan_common_snapshot"
	zxfer_plan_dataset_snapshots tank/src/c backup/c "" 2
	assertEquals "Children map under the root without sibling-root identity." "tank/src/c@s1	31" "$g_zxfer_plan_common_snapshot"
	assertEquals "An unrelated destination root is never a delete candidate." "" "$(plan_delete_records)"
}

test_prepare_snapshot_plans_publishes_nothing_without_input_or_when_a_stage_fails() {
	stage_batch_record_files
	failing_plan_awk="$TEST_TMPDIR/failing_plan_awk_stage.sh"
	printf '#!/bin/sh\nexit 44\n' >"$failing_plan_awk"
	chmod +x "$failing_plan_awk"

	# Without record files or listed datasets the planner succeeds quietly and
	# direct planning reads (and reports on) the whole record files.
	for split_stage in allocation awk no_record_file no_dataset; do
		output=$(
			g_zxfer_snapshot_plan_pass="stale"
			g_zxfer_snapshot_delete_plans="stale"
			split_list="1	tank/src"
			if [ "$split_stage" = allocation ]; then
				zxfer_ensure_runtime_artifact_file() { return 43; }
			elif [ "$split_stage" = awk ]; then
				g_cmd_awk=$failing_plan_awk
			elif [ "$split_stage" = no_record_file ]; then
				g_zxfer_destination_snapshot_record_cache_file=""
			else
				split_list=""
			fi
			split_status=0
			zxfer_prepare_snapshot_plans "$split_list" || split_status=$?
			printf 'status=%s pass=<%s> manifest=<%s>\n' "$split_status" \
				"$g_zxfer_snapshot_plan_pass" "$g_zxfer_snapshot_delete_plans"
		)
		case $split_stage in
		allocation) expected_status=43 ;;
		awk) expected_status=44 ;;
		*) expected_status=0 ;;
		esac
		assertEquals "Batch plan [$split_stage] should return $expected_status and publish no plans or manifest." \
			"status=$expected_status pass=<> manifest=<>" "$output"
	done
}

test_prepared_snapshot_plan_rejects_invalid_queue_positions_and_sources() {
	stage_batch_record_files
	for bad_row in "2	tank/src" "../2	tank/src" "1	tank/src2" "1	tank/src
2	tank/src"; do
		status=0
		zxfer_prepare_snapshot_plans "$bad_row" || status=$?
		assertEquals "Invalid queue [$bad_row] cannot prepare plans." 1 "$status"
		assertEquals "Invalid queue [$bad_row] published no pass." "" "$g_zxfer_snapshot_plan_pass"
	done
}

test_plan_dataset_snapshots_loads_prepared_plans_without_running_awk() {
	stage_batch_record_files
	zxfer_prepare_snapshot_plans "1	tank/src
2	tank/src/a/b"
	# The staged rows change after preparation. Only the prepared plan
	# retains the earlier data.
	printf '%s\n' "tank/src/a/b@s9	59" >"$g_zxfer_source_snapshot_record_cache_file"

	saved_awk=$g_cmd_awk
	g_cmd_awk=false
	zxfer_plan_dataset_snapshots "tank/src/a/b" "backup/src/a/b" "" 2
	g_cmd_awk=$saved_awk
	assertEquals "Use the numbered plan without running awk." \
		"tank/src/a/b@s1	51|tank/src/a/b@s2	52|backup/src/a/b@s0|2" \
		"$g_zxfer_plan_common_snapshot|$g_zxfer_plan_transfer_first|$(plan_delete_records)|$g_zxfer_plan_source_count"

	zxfer_plan_dataset_snapshots "tank/src" "backup/src"
	assertEquals "Another dataset should read the whole record files." \
		0 "$g_zxfer_plan_source_count"

	zxfer_plan_dataset_snapshots tank/src/a/b backup/src/a/b "" invalid
	assertEquals "A nonnumeric position falls back to direct planning." \
		"tank/src/a/b@s9	59" "$g_zxfer_plan_transfer_first"
	zxfer_plan_dataset_snapshots tank/src/a/b backup/src/a/b "$g_zxfer_destination_snapshot_record_cache_file" 2
	assertEquals "An explicit live file always takes precedence over a position." \
		"tank/src/a/b@s9	59" "$g_zxfer_plan_transfer_first"

	g_zxfer_snapshot_discovery_generation=$((${g_zxfer_snapshot_discovery_generation:-0} + 1))
	zxfer_plan_dataset_snapshots "tank/src/a/b" "backup/src/a/b" "" 2
	assertEquals "A bumped discovery generation invalidates prepared plans even on reused cache paths." \
		"tank/src/a/b@s9	59" "$g_zxfer_plan_transfer_first"

	g_zxfer_snapshot_discovery_generation=$((g_zxfer_snapshot_discovery_generation - 1))
	g_zxfer_source_snapshot_record_cache_file="$TEST_TMPDIR/rediscovered_source.records"
	printf '%s\n' "tank/src/a/b@s8	58" >"$g_zxfer_source_snapshot_record_cache_file"
	zxfer_plan_dataset_snapshots "tank/src/a/b" "backup/src/a/b" "" 2
	assertEquals "Plans built from earlier record files must never be used." \
		"tank/src/a/b@s8	58" "$g_zxfer_plan_transfer_first"
}

test_prepared_snapshot_plan_failures_never_publish_active_state() {
	for damage in missing incomplete malformed_error guidless wrong_source wrong_dest \
		wrong_position stale_position wrong_destroy_target; do
		stage_batch_record_files
		zxfer_prepare_snapshot_plans "1	tank/src
2	tank/src/a/b"
		plan_file=$g_zxfer_snapshot_plan_base.2.p
		source=tank/src/a/b
		dest=backup/src/a/b
		position=2
		case $damage in
		missing) rm "$plan_file" ;;
		incomplete) printf 'dataset\t0\t%s\t%s\ndestination_present\t1\n' "$source" "$dest" >"$plan_file" ;;
		malformed_error) printf 'dataset\t0\t%s\t%s\nerror\tbroken\n' "$source" "$dest" >"$plan_file" ;;
		guidless)
			source=tank/src
			dest=backup/src
			position=1
			;;
		wrong_source) source=tank/src/a/bc ;;
		wrong_dest) dest=backup/src/a/bc ;;
		wrong_position) position=1 ;;
		stale_position)
			# A shorter queue reuses the same base and leaves the old .2.p.
			g_zxfer_snapshot_discovery_generation=$((g_zxfer_snapshot_discovery_generation + 1))
			zxfer_prepare_snapshot_plans "1	tank/src"
			assertTrue "The old second plan still exists." "[ -s '$plan_file' ]"
			;;
		wrong_destroy_target)
			# The header identifies the correct pair, but the destroy argv
			# would target a sibling sharing this dataset's prefix.
			sed 's|^backup/src/a/b@s0$|backup/src/a/bc@s0|' "$plan_file" >"$plan_file.bad"
			mv "$plan_file.bad" "$plan_file"
			;;
		esac
		output=$(
			(
				g_last_common_snap=active
				g_actual_dest=$dest
				zxfer_inspect_delete_snap 0 "$source" "$position"
				printf 'published=%s\n' "$g_last_common_snap"
			) 2>&1
		)
		status=$?
		expected=1
		[ "$damage" != guidless ] || expected=3
		assertEquals "Prepared plan [$damage] preserves failure status." "$expected" "$status"
		assertContains "$output" 'Failed to determine the last common snapshot'
		assertNotContains "$output" 'published='
	done
}

# Replanning one pruned dataset must not scan every sibling again. Also
# verify a completed -j receive while a different dataset owns the active plan.
test_delete_rechecks_use_only_the_selected_source_history() {
	g_initial_source=tank/src
	g_destination=backup
	g_option_d_delete_destination_snapshots=1
	g_option_F_force_rollback=-F
	stage_plan_record_files "tank/src/a@old	1
tank/src/a@anchor	2
tank/src/a@next	3
tank/src/ab@anchor	4
tank/src/ab@next	5
tank/src/untouched@one	6" "backup/src/a@old	9
backup/src/a@anchor	2
backup/src/ab@anchor	4
backup/src/ab@extra	8
backup/src/untouched@one	6"
	zxfer_prepare_snapshot_plans "1	tank/src/a
2	tank/src/ab
3	tank/src/untouched" || return 1
	l_base=$g_zxfer_snapshot_plan_base
	assertEquals "Only the selected dataset's history should be staged, oldest first." \
		"dataset	0	tank/src/a	backup/src/a	3
tank/src/a@old	1
tank/src/a@anchor	2
tank/src/a@next	3" "$(cat "$l_base.1.s")"
	assertEquals "Source histories are private." "$l_base.1.s" "$(find "$l_base.1.s" -perm 0600 2>/dev/null)"
	assertFalse "A plan without deletions needs no extra source file." "[ -e '$l_base.3.s' ]"
	# Keep the whole source cache readable, but fail if a live planner
	# attempts to pass it back to awk.
	l_awk_guard=$TEST_TMPDIR/guard-source.sh
	cat >"$l_awk_guard" <<EOF
#!/bin/sh
for arg do
	[ "\$arg" != "$g_zxfer_source_snapshot_record_cache_file" ] || exit 71
done
exec "$g_cmd_awk" "\$@"
EOF
	chmod +x "$l_awk_guard" || return 1
	# ksh93 can retain the original function inside a subshell. Install
	# these stubs before capturing the dataset workflow.
	g_cmd_zfs=false
	stub_creation_rows "backup/src/a@old	100
backup/src/a@anchor	200
backup/src/ab@anchor	200
backup/src/ab@extra	100"
	zxfer_get_live_destination_record_file() {
		g_zxfer_live_destination_listing_file=$TEST_TMPDIR/recheck.records
		printf '%s\n' "$l_live" >"$g_zxfer_live_destination_listing_file"
	}
	zxfer_destination_exists() { return 0; }
	zxfer_zfs_send_receive() { :; }
	capture_case() {
		g_cmd_awk=$l_awk_guard
		l_live="backup/src/a@anchor	2"
		zxfer_process_source_dataset tank/src/a 0 1 2>/dev/null
		printf 'first=%s\n' "$g_src_snapshot_transfer_first"
		l_live="backup/src/ab@anchor	4
backup/src/ab@next	5"
		zxfer_process_source_dataset tank/src/ab 0 2
		printf 'anchor=%s\n' "$g_last_common_snap"
		l_live="backup/src/a@old	8
backup/src/a@anchor	2
backup/src/a@next	3"
		zxfer_verify_converged_destination_after_receive backup/src/a
	}
	zxfer_test_capture_subshell capture_case
	assertEquals "A conflict before the anchor still stops post-receive verification." 1 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "Both rechecks must use the right history." "$ZXFER_TEST_CAPTURE_OUTPUT" \
		"first=tank/src/a@next	3
anchor=tank/src/ab@next	5"
	assertContains "Reaping a must use its own older identities." "$ZXFER_TEST_CAPTURE_OUTPUT" \
		"backup/src/a@old: source guid 1 vs destination guid 8"
}

test_prepared_source_history_rejects_stale_or_incomplete_rows() {
	g_option_d_delete_destination_snapshots=1
	stage_batch_record_files
	l_live_file=$TEST_TMPDIR/live.records
	printf 'backup/src/a/b@s1\t51\n' >"$l_live_file"
	capture_case() {
		zxfer_test_stub_throw_error_to_stdout status
		zxfer_plan_dataset_snapshots tank/src/a/b backup/src/a/b "$l_live_file" 1
	}
	for damage in generation pair truncated; do
		zxfer_prepare_snapshot_plans "1	tank/src/a/b" || return 1
		l_slice=$g_zxfer_snapshot_plan_base.1.s
		case $damage in
		generation) sed '1s/^dataset	0	/dataset	9	/' "$l_slice" >"$l_slice.bad" ;;
		pair) sed '1s|backup/src/a/b|backup/src/a/bc|' "$l_slice" >"$l_slice.bad" ;;
		truncated) sed '$d' "$l_slice" >"$l_slice.bad" ;;
		esac
		mv "$l_slice.bad" "$l_slice" || return 1
		zxfer_test_capture_subshell capture_case
		assertNotEquals "Reject $damage source history." 0 "$ZXFER_TEST_CAPTURE_STATUS"
	done
}

# Both consumers must stop before planning from an owned file that now holds
# a partial capture. The retained path is storage, not a successful result.
test_live_destination_planning_stops_on_partial_listing_failures() {
	for operation in reconcile verify; do
		output=$(
			g_did_delete_dest_snapshots=1
			g_last_common_snap="tank/current@anchor	1"
			g_actual_dest=backup/current
			g_zxfer_diverged_converged_datasets="backup/current	tank/current"
			zxfer_run_destination_zfs_cmd() {
				printf 'backup/current@partial\t1\n'
				printf 'listing failed\n' >&2
				return 42
			}
			zxfer_plan_dataset_snapshots() { printf 'unexpected planning\n'; }
			zxfer_test_stub_throw_error_to_stdout status
			if [ "$operation" = reconcile ]; then
				zxfer_reconcile_live_destination_snapshot_state tank/current
			else
				zxfer_verify_converged_destination_after_receive backup/current
			fi
		)
		status=$?
		assertEquals "A failed live listing must stop $operation." 1 "$status"
		assertContains "The capture's diagnostic survives for $operation." "$output" "listing failed"
		assertNotContains "Partial rows cannot become a plan in $operation." "$output" "unexpected planning"
	done
}

test_verify_converged_destination_keeps_the_current_dataset_plan() {
	stage_plan_record_files "tank/current@anchor	1
tank/current@next	2
tank/done@s1	1" "backup/current@anchor	1
backup/done@s1	1"
	zxfer_plan_dataset_snapshots tank/current backup/current
	zxfer_publish_snapshot_transfer_plan "$g_zxfer_plan_common_snapshot" \
		"$g_zxfer_plan_transfer_first" "$g_zxfer_plan_transfer_final" \
		1 "$g_zxfer_plan_file"
	active_file=$g_zxfer_transfer_plan_file
	active_records=$(cat "$active_file")
	g_zxfer_diverged_converged_datasets="backup/done	tank/done"
	live_file="$TEST_TMPDIR/verify_keeps_plan.records"
	printf '%s\n' "backup/done@s1	1" >"$live_file"
	zxfer_get_live_destination_record_file() {
		g_zxfer_live_destination_listing_file=$live_file
	}
	zxfer_verify_converged_destination_after_receive backup/done
	assertEquals "Reaping another dataset keeps the current range and eligibility file." \
		"tank/current@anchor	1|tank/current@next	2|tank/current@next	2|$active_file" \
		"$g_last_common_snap|$g_src_snapshot_transfer_first|$g_src_snapshot_transfer_final|$g_zxfer_transfer_plan_file"
	assertEquals "Verification must not overwrite the active identities." "$active_records" "$(cat "$active_file")"
	assertEquals "The verified dataset should be unmarked." "" "$g_zxfer_diverged_converged_datasets"
	probe_file=$g_zxfer_plan_file
	zxfer_plan_dataset_snapshots tank/done backup/done
	assertEquals "Repeated probes reuse the inactive scratch plan." "$probe_file" "$g_zxfer_plan_file"
	# Once that probe is active, the other scratch path becomes reusable.
	zxfer_publish_snapshot_transfer_plan "$g_zxfer_plan_common_snapshot" "" "" 1 "$g_zxfer_plan_file"
	zxfer_plan_dataset_snapshots tank/current backup/current
	assertEquals "Alternating active plans need only two scratch files." "$active_file" "$g_zxfer_plan_file"
}

test_snapshot_recheck_allocation_failure_preserves_status_and_active_plan() {
	stage_plan_record_files "tank/src@s1	1
tank/src@s2	2" "backup/dst@s1	1"
	zxfer_plan_dataset_snapshots tank/src backup/dst
	zxfer_publish_snapshot_transfer_plan "$g_zxfer_plan_common_snapshot" "$g_zxfer_plan_transfer_first" "$g_zxfer_plan_transfer_final" 1 "$g_zxfer_plan_file"
	active_file=$g_zxfer_transfer_plan_file
	active_records=$(cat "$active_file")
	status=0
	output=$(
		zxfer_ensure_runtime_artifact_file() { return 43; }
		zxfer_throw_error() {
			printf '%s active=%s\n' "$1" "$g_zxfer_transfer_plan_file"
			exit "${2:-1}"
		}
		zxfer_plan_dataset_snapshots tank/src backup/dst
	) || status=$?
	assertEquals "Allocating an inactive plan preserves the allocator's status." 43 "$status"
	assertEquals "The failed probe retains the current plan handle." "Failed to allocate the snapshot plan file. active=$active_file" "$output"
	assertEquals "The failed probe cannot truncate current eligibility." "$active_records" "$(cat "$active_file")"
}

test_snapshot_transfer_skip_reporting_preserves_literal_records_and_active_state() {
	# No interpretation of backslashes, percent signs or maximum-width GUIDs;
	# one real planner result exercises the diagnostic rows, not a hand-built tag.
	l_skip_name='old\c%literal'
	stage_plan_record_files "tank/src@$l_skip_name	18446744073709551614
tank/src@common	18446744073709551615" "backup/dst@common	18446744073709551615"
	g_option_v_verbose=1
	zxfer_plan_dataset_snapshots tank/src backup/dst
	zxfer_publish_snapshot_transfer_plan "$g_zxfer_plan_common_snapshot" "" "" 1 "$g_zxfer_plan_file"
	l_active_plan=$(cat "$g_zxfer_transfer_plan_file")
	l_active_state=$g_last_common_snap$ZXFER_LF$g_src_snapshot_transfer_first$ZXFER_LF$g_src_snapshot_transfer_final
	zxfer_report_snapshot_transfer_skips tank/src backup/dst "$g_zxfer_transfer_plan_file" "$g_last_common_snap" \
		>"$TEST_TMPDIR/skip-report.stdout"
	l_skip_output=$(cat "$TEST_TMPDIR/skip-report.stdout")
	assertContains "The reason must retain literal snapshot and GUID bytes." "$l_skip_output" \
		"tank/src@$l_skip_name (GUID: 18446744073709551614): before newest common snapshot tank/src@common (GUID: 18446744073709551615)"
	assertEquals "Reporting must not rewrite the plan file." "$l_active_plan" "$(cat "$g_zxfer_transfer_plan_file")"
	assertEquals "Reporting must not republish active transfer state." "$l_active_state" \
		"$g_last_common_snap$ZXFER_LF$g_src_snapshot_transfer_first$ZXFER_LF$g_src_snapshot_transfer_final"

	g_option_v_verbose=0
	zxfer_plan_dataset_snapshots tank/src backup/dst
	assertFalse "Quiet plans must not retain diagnostic-only rows." "grep -q '^skip' '$g_zxfer_plan_file'"
	assertEquals "Quiet reporting must not open diagnostic files." "" \
		"$(zxfer_report_snapshot_transfer_skips tank/src backup/dst /nonexistent 'common')"
}

test_live_replan_never_adopts_a_skipped_older_snapshot_as_anchor() {
	stage_plan_record_files "tank/src@older	1
tank/src@anchor	2
tank/src@next	3" "backup/dst@anchor	2"
	g_option_v_verbose=1
	g_actual_dest=backup/dst
	zxfer_inspect_delete_snap 0 tank/src
	l_original_plan=$g_zxfer_transfer_plan_file
	assertTrue "The plan must retain the diagnostic identity for the older gap." \
		"grep -q '^skip' '$l_original_plan'"
	l_live_file="$TEST_TMPDIR/skip-anchor-live.records"
	printf 'backup/dst@older\t1\n' >"$l_live_file"
	zxfer_get_live_destination_record_file() {
		g_zxfer_live_destination_listing_file=$l_live_file
	}
	g_did_delete_dest_snapshots=1
	zxfer_reconcile_live_destination_snapshot_state tank/src
	assertEquals "An older skipped identity must not become an eligible live anchor." "" "$g_last_common_snap"
	assertEquals "The original anchor and pending range must remain the only eligible identities." \
		"tank/src@anchor	2|tank/src@next	3|$l_original_plan" \
		"$g_src_snapshot_transfer_first|$g_src_snapshot_transfer_final|$g_zxfer_transfer_plan_file"
}

test_snapshot_transfer_skip_reporting_fails_closed_on_unreadable_plan() {
	capture_case() {
		g_option_v_verbose=1
		zxfer_report_snapshot_transfer_skips tank/src backup/dst "$TEST_TMPDIR/nonexistent-skip.plan" "tank/src@common${ZXFER_TAB}123"
	}
	zxfer_test_capture_subshell_split "$TEST_TMPDIR/skip.stdout" "$TEST_TMPDIR/skip.stderr" capture_case
	assertEquals "Unreadable diagnostic plans must fail closed." 1 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "The failure must identify the affected source dataset." "$(cat "$TEST_TMPDIR/skip.stderr")" \
		"Failed to read snapshot transfer skip reasons for [tank/src]."
}

test_snapshot_plan_preserves_range_endpoints_and_reverse_destroy_order() {
	stage_plan_record_files "tank/src@s1	1
tank/src@s2	2
tank/src@s3	3
tank/src@s4	4" "backup/dst@extraB	8
backup/dst@s1	1
backup/dst@extraA	9"
	zxfer_plan_dataset_snapshots tank/src backup/dst
	assertEquals "The range spans the oldest and newest pending identities." \
		"tank/src@s2	2|tank/src@s4	4" \
		"$g_zxfer_plan_transfer_first|$g_zxfer_plan_transfer_final"
	assertEquals "One destroy target retains reverse listing order." \
		"backup/dst@extraA,extraB" "$g_zxfer_plan_destroy_target"
	assertEquals "Deletion policy still sees original listing order." \
		"backup/dst@extraB
backup/dst@extraA" "$(plan_delete_records)"
}

replan_rows() {
	# shellcheck disable=SC2086  # WORDS split into records on purpose.
	for l_replan_word in $2; do
		case $l_replan_word in
		-) ;;
		*:*) printf '%s@%s\t%s\n' "$1" "${l_replan_word%%:*}" "${l_replan_word#*:}" ;;
		*) printf '%s@%s\n' "$1" "$l_replan_word" ;;
		esac
	done
}

# Each row: the anchor and pending records that inspect published before the
# -d destroy, the live destination rows after it, and the anchor, pending
# records and destination presence the re-plan publishes. Only the anchor or
# a pending snapshot may become the anchor; otherwise the records stay
# queued without one, so the seed refuses a destination that still has
# snapshots and re-seeds an emptied one from the old anchor.
test_reconcile_live_destination_snapshot_state_republishes_the_plan_from_live_rows() {
	zxfer_test_stage_source_records "$(replan_rows tank/src "snap1:111 snap2:222 snap3:333 snap4:444")"
	zxfer_run_destination_zfs_cmd() {
		[ -z "$REPLAN_LIVE" ] || printf '%s\n' "$REPLAN_LIVE"
	}
	while IFS='|' read -r replan_anchor replan_pending replan_live \
		replan_want_anchor replan_want_pending replan_want_has; do
		g_did_delete_dest_snapshots=1
		g_actual_dest="backup/target/src"
		replan_pending_rows=$(replan_rows tank/src "$replan_pending")
		replan_plan=$TEST_TMPDIR/original-transfer.plan
		printf 'common\t%s\n' "$(replan_rows tank/src "$replan_anchor")" >"$replan_plan"
		printf '%s\n' "$replan_pending_rows" | awk 'NF { print "send\t" $0 }' >>"$replan_plan"
		zxfer_publish_snapshot_transfer_plan "$(replan_rows tank/src "$replan_anchor")" \
			"${replan_pending_rows%%"$ZXFER_LF"*}" "${replan_pending_rows##*"$ZXFER_LF"}" \
			1 "$replan_plan"
		REPLAN_LIVE=$(replan_rows backup/target/src "$replan_live")
		zxfer_reconcile_live_destination_snapshot_state tank/src </dev/null
		replan_want_rows=$(replan_rows tank/src "$replan_want_pending")
		assertEquals "Live rows [$replan_live] after anchor [$replan_anchor] and pending [$replan_pending]." \
			"$(replan_rows tank/src "$replan_want_anchor")|${replan_want_rows%%"$ZXFER_LF"*}|${replan_want_rows##*"$ZXFER_LF"}|$replan_want_has" \
			"$g_last_common_snap|$g_src_snapshot_transfer_first|$g_src_snapshot_transfer_final|$g_dest_has_snapshots"
	done <<'EOF'
snap2:222|-|-|-|snap2:222|0
snap2:222|-|snap1:111|-|snap2:222|1
snap2:222|snap3:333 snap4:444|snap1:111 snap2:222|snap2:222|snap3:333 snap4:444|1
snap1:111|snap2:222 snap3:333 snap4:444|snap4:444|snap4:444|-|1
-|snap1:111 snap2:222 snap3:333 snap4:444|snap1:111 snap3:333|snap3:333|snap4:444|1
snap2:222|snap3:333 snap4:444|snap1:111|-|snap2:222 snap3:333 snap4:444|1
snap1:111|snap2:222 snap4:444|snap3:333|-|snap1:111 snap2:222 snap4:444|1
snap1:111|snap2:222 snap3:333 snap4:444|unrelated:999|-|snap1:111 snap2:222 snap3:333 snap4:444|1
snap1:111|snap2:222 snap3:333 snap4:444|-|-|snap1:111 snap2:222 snap3:333 snap4:444|0
-|snap1 snap2 snap3 snap4|snap1:111 snap3:333|-|snap1 snap2 snap3 snap4|1
EOF
}

test_all_destination_snapshot_delete_is_safe_isolates_very_verbose_remote_command_traces() {
	l_fake_ssh="$TEST_TMPDIR/fake_ssh_delete_safe_v"
	cat >"$l_fake_ssh" <<'EOF'
#!/bin/sh
for l_arg in "$@"; do
	l_cmd=$l_arg
done
case $l_cmd in
*"'list' '-H' '-d' '1' '-o' 'name' '-t' 'snapshot' 'tank/empty'"*)
	exit 0
	;;
*"'list' '-H' '-d' '1' '-o' 'name' '-t' 'snapshot' 'tank/nonempty'"*)
	printf 'tank/nonempty@s1\n'
	exit 0
	;;
*"'list' '-H' '-d' '1' '-o' 'name' '-t' 'snapshot' 'tank/fail'"*)
	printf "cannot open 'tank/fail': dataset does not exist\n" >&2
	exit 7
	;;
*)
	printf 'unexpected remote cmd: %s\n' "$l_cmd" >&2
	exit 9
	;;
esac
EOF
	chmod 755 "$l_fake_ssh"

	(
		g_cmd_ssh=$l_fake_ssh
		g_cmd_zfs=/sbin/zfs
		g_origin_cmd_zfs=/sbin/zfs
		g_option_O_origin_host="origin.example"
		g_option_V_very_verbose=1
		g_option_v_verbose=1

		zxfer_all_destination_snapshot_delete_is_safe "tank/empty"
		printf 'empty=%s\n' "$?"
		l_nonempty_status=0
		zxfer_all_destination_snapshot_delete_is_safe "tank/nonempty" || l_nonempty_status=$?
		printf 'nonempty=%s\n' "$l_nonempty_status"
		zxfer_test_stub_throw_error_to_stdout status-prefix 'THROW:'
		zxfer_all_destination_snapshot_delete_is_safe "tank/fail"
	) >"$TEST_TMPDIR/delete_safe_v.stdout" 2>"$TEST_TMPDIR/delete_safe_v.stderr"
	l_run_status=$?
	assertEquals "Failure recheck must preserve the remote zfs exit status." 7 "$l_run_status"
	assertEquals "Recheck decisions and failure report text must exclude Running remote command traces." \
		"empty=0
nonempty=1
THROW:7:Failed to re-verify source snapshots for [tank/fail] before deleting all destination snapshots: cannot open 'tank/fail': dataset does not exist" \
		"$(cat "$TEST_TMPDIR/delete_safe_v.stdout")"
	assertContains "Recheck -V remote command trace must remain on stderr." \
		"$(cat "$TEST_TMPDIR/delete_safe_v.stderr")" "Running remote command [origin: origin.example]:"
	assertContains "Non-empty recheck warning must still print on stderr." \
		"$(cat "$TEST_TMPDIR/delete_safe_v.stderr")" "WARNING: skipping destination snapshot deletion for [tank/nonempty]"
}

test_prepare_snapshot_delete_creation_state_batches_pass_once_without_awk_and_resets_on_forget() {
	l_now=$(date +%s)
	l_old_epoch=$((l_now - 5 * 86400))
	l_common_epoch=$((l_now - 3 * 86400))
	l_newer_epoch=$((l_now - 1 * 86400))
	l_zfs_log="$TEST_TMPDIR/gf_reuse_zfs.log"
	l_date_log="$TEST_TMPDIR/gf_reuse_date.log"
	l_awk_log="$TEST_TMPDIR/gf_reuse_awk.log"
	l_awk_wrap="$TEST_TMPDIR/gf_reuse_awk.sh"
	l_real_awk=${g_cmd_awk:-awk}
	cat >"$l_awk_wrap" <<EOF
#!/bin/sh
printf 'awk\n' >>"$l_awk_log"
exec "$l_real_awk" "\$@"
EOF
	chmod 755 "$l_awk_wrap"

	l_out=$(
		(
			: >"$l_zfs_log"
			: >"$l_date_log"
			: >"$l_awk_log"
			g_initial_source="tank/root"
			g_initial_source_had_trailing_slash=0
			g_destination="backup"
			g_option_d_delete_destination_snapshots=1
			g_option_g_grandfather_protection=30
			stage_plan_record_files 'tank/root/my data@common	11
tank/root/a\tb@common	21' 'backup/root/my data@common	11
backup/root/my data@old	19
backup/root/a\tb@common	21
backup/root/a\tb@newer	29'
			zxfer_prepare_snapshot_plans '1	tank/root/my data
2	tank/root/a\tb'

			g_cmd_awk=$l_awk_wrap
			date() {
				printf '%s\n' "$*" >>"$l_date_log"
				printf '%s\n' "$l_now"
			}
			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$*" >>"$l_zfs_log"
				[ "$1" = get ] || return 0
				printf 'backup/root/my data@common\t%s\nbackup/root/my data@old\t%s\nbackup/root/a\\tb@common\t%s\nbackup/root/a\\tb@newer\t%s\n' \
					"$l_common_epoch" "$l_old_epoch" "$l_common_epoch" "$l_newer_epoch"
			}

			# Pre-pass: first delete batches every eligible pass plan once with zero awk forks.
			g_actual_dest="backup/root/my data"
			zxfer_inspect_delete_snap 0 "tank/root/my data" 1
			zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file"
			printf 'pre1=%s\n' "$g_deleted_dest_newer_snapshots"

			g_actual_dest='backup/root/a\tb'
			zxfer_inspect_delete_snap 0 'tank/root/a\tb' 2
			zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file"
			printf 'pre2=%s\n' "$g_deleted_dest_newer_snapshots"

			# Destructive execution must refresh each dataset's epochs and clock.
			g_actual_dest="backup/root/my data"
			zxfer_inspect_delete_snap 1 "tank/root/my data" 1
			printf 'del1=%s\n' "$g_deleted_dest_newer_snapshots"

			g_actual_dest='backup/root/a\tb'
			zxfer_inspect_delete_snap 1 'tank/root/a\tb' 2
			printf 'del2=%s\n' "$g_deleted_dest_newer_snapshots"

			printf 'counts_pass=%s|%s|%s\n' \
				"$(grep -c '^get ' "$l_zfs_log")" \
				"$(wc -l <"$l_date_log" | tr -d ' ')" \
				"$(wc -l <"$l_awk_log" | tr -d ' ')"

			# zxfer_forget_snapshot_plans clears pass caches so a later call re-queries.
			zxfer_forget_snapshot_plans
			printf 'forgotten=<%s:%s>\n' "$g_zxfer_grandfather_now_epoch" "$g_zxfer_snapshot_creation_cache"
			zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file"
			printf 'after_forget=%s|%s\n' \
				"$(grep -c '^get ' "$l_zfs_log")" \
				"$(wc -l <"$l_date_log" | tr -d ' ')"

			# zxfer_reset_snapshot_plan_session_state clears cached state too.
			g_zxfer_grandfather_now_epoch="stale"
			g_zxfer_snapshot_creation_cache="stale"
			zxfer_reset_snapshot_plan_session_state
			printf 'reset=<%s:%s>\n' "$g_zxfer_grandfather_now_epoch" "$g_zxfer_snapshot_creation_cache"
		)
	)
	l_run_status=$?
	assertEquals "Pass-level creation batch reuse and invalidation should succeed." 0 "$l_run_status"
	assertEquals "Batch preflight, refresh two destroys without AWK and clear on forget/reset." \
		"pre1=0
pre2=1
del1=0
del2=1
counts_pass=3|3|0
forgotten=<:>
after_forget=4|4
reset=<:>" "$l_out"
	assertTrue "Batched zfs get should carry literal spaces and backslashes across plans." \
		"grep -Fxq 'get -H -o name,value -p creation backup/root/my data@common backup/root/my data@old backup/root/a\tb@common backup/root/a\tb@newer' '$l_zfs_log'"
	assertEquals "Both datasets should be destroyed in the main pass." \
		2 "$(grep -c '^destroy ' "$l_zfs_log")"
}

test_plain_delete_queries_each_dataset_before_destroy_and_rechecks_empty_sources() {
	l_zfs_log="$TEST_TMPDIR/non_g_batch_zfs.log"
	l_recheck_log="$TEST_TMPDIR/non_g_batch_recheck.log"

	l_out=$(
		(
			: >"$l_zfs_log"
			: >"$l_recheck_log"
			g_initial_source="tank/src"
			g_initial_source_had_trailing_slash=0
			g_destination="backup"
			g_option_d_delete_destination_snapshots=1
			g_option_F_force_rollback="-F"
			g_option_g_grandfather_protection=""
			stage_plan_record_files "tank/src/a@snap1	11
tank/src/a@snap2	12
tank/src/b@snap1	21
tank/src/b@snap2	22" "backup/src/a@snap2	12
backup/src/a@extraA	19
backup/src/empty@orphan	39
backup/src/b@snap2	22
backup/src/b@extraB	29"
			zxfer_prepare_snapshot_plans "1	tank/src/a
2	tank/src/empty
3	tank/src/b"

			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$*" >>"$l_zfs_log"
				[ "$1" = get ] || return 0
				printf 'backup/src/a@snap2\t200\nbackup/src/a@extraA\t300\nbackup/src/b@snap2\t200\nbackup/src/b@extraB\t100\n'
			}
			zxfer_run_zfs_cmd_capturing_stderr() {
				printf '%s\n' "$*" >>"$l_recheck_log"
				printf 'tank/src/empty@live\n'
			}

			g_actual_dest="backup/src/a"
			zxfer_inspect_delete_snap 1 "tank/src/a" 1
			printf 'a=%s:%s\n' "$g_did_delete_dest_snapshots" "$g_deleted_dest_newer_snapshots"

			g_actual_dest="backup/src/empty"
			zxfer_inspect_delete_snap 1 "tank/src/empty" 2 2>"$TEST_TMPDIR/non_g_empty.stderr"
			printf 'empty=%s:%s\n' "$g_did_delete_dest_snapshots" "$g_deleted_dest_newer_snapshots"

			g_actual_dest="backup/src/b"
			zxfer_inspect_delete_snap 1 "tank/src/b" 3
			printf 'b=%s:%s\n' "$g_did_delete_dest_snapshots" "$g_deleted_dest_newer_snapshots"
		)
	)
	l_run_status=$?
	assertEquals "Multi-dataset deletion without -g should succeed." 0 "$l_run_status"
	assertEquals "Non-empty datasets should delete with exact newer flags while empty-source skips after live recheck." \
		"a=1:1
empty=0:0
b=1:0" "$l_out"
	assertEquals "Read each dataset just before its destroy. Never query the skipped dataset." \
		"get -H -o name,value -p creation backup/src/a@snap2 backup/src/a@extraA
destroy backup/src/a@extraA
get -H -o name,value -p creation backup/src/b@snap2 backup/src/b@extraB
destroy backup/src/b@extraB" "$(cat "$l_zfs_log")"
	assertEquals "The empty-source plan must run live source verification before any delete or creation query." \
		"source merge list -H -d 1 -o name -t snapshot tank/src/empty" \
		"$(cat "$l_recheck_log")"
	assertContains "Skipping the empty-source delete must emit the stale-cache warning." \
		"$(cat "$TEST_TMPDIR/non_g_empty.stderr")" \
		"WARNING: skipping destination snapshot deletion for [tank/src/empty]"
	assertFalse "The empty-source dataset's snapshot must not be destroyed when live recheck finds source snapshots." \
		"grep -Fq 'backup/src/empty@orphan' '$l_zfs_log'"
}

test_recursive_grandfather_preflight_visits_only_the_requested_plans_creation_rows() {
	# Exercise the scaling case without a wall-clock assertion. The batched
	# queries cross plan boundaries, and the last dataset is visited first.
	(
		g_initial_source="tank/src"
		g_initial_source_had_trailing_slash=0
		g_destination="backup"
		g_option_d_delete_destination_snapshots=1
		g_option_g_grandfather_protection=1
		date() { printf '400\n'; }
		stage_plan_record_files "" ""
		l_queue=$("${g_cmd_awk:-awk}" -v src="$g_zxfer_source_snapshot_record_cache_file" \
			-v dst="$g_zxfer_destination_snapshot_record_cache_file" 'BEGIN {
			for (i = 1; i <= 12; i++) {
				print i "\ttank/src/" i
				print "tank/src/" i "@common\t1" > src
				print "backup/src/" i "@common\t1" > dst
				for (j = 1; j <= 24; j++) print "backup/src/" i "@extra" j "\t" j + 100 > dst
			}
		}') || exit 10
		zxfer_prepare_snapshot_plans "$l_queue" || exit 11
		l_gets=0
		l_destroys=0
		zxfer_run_destination_zfs_cmd() {
			case $1 in
			destroy) l_destroys=$((l_destroys + 1)) ;;
			get)
				l_gets=$((l_gets + 1))
				shift 6
				for l_snap; do
					case $l_snap in
					*@common) l_time=200 ;;
					*[13579]@extra24) l_time=300 ;;
					*) l_time=100 ;;
					esac
					printf '%s\t%s\n' "$l_snap" "$l_time"
				done
				;;
			*) return 12 ;;
			esac
		}
		l_pos=12
		while [ "$l_pos" -gt 0 ]; do
			g_actual_dest="backup/src/$l_pos"
			zxfer_inspect_delete_snap 0 "tank/src/$l_pos" "$l_pos" || exit 13
			zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file" || exit 17
			[ "$g_deleted_dest_newer_snapshots" -eq "$((l_pos % 2))" ] || exit 14
			# Never materialize sibling histories for each policy evaluation.
			case ${g_zxfer_snapshot_creation_cache:-} in
			*"backup/src/1@common"*"backup/src/12@common"*) exit 15 ;;
			esac
			l_pos=$((l_pos - 1))
		done
		[ "$l_gets:$l_destroys" = 3:0 ] || exit 16
	)
	assertEquals "Preflight must use three shared gets for 300 paths and never destroy." 0 "$?"
}

test_grandfather_preflight_refuses_an_incomplete_cached_creation_table() {
	g_initial_source="tank/src"
	g_initial_source_had_trailing_slash=0
	g_destination="backup"
	g_option_d_delete_destination_snapshots=1
	g_option_g_grandfather_protection=1
	date() { printf '400\n'; }
	stage_plan_record_files "tank/src@common	1" "backup/src@common	1
backup/src@extra	2"
	zxfer_prepare_snapshot_plans "1	tank/src" || return 1
	stub_creation_rows "backup/src@extra	100
backup/src@common	200"
	g_actual_dest="backup/src"
	zxfer_inspect_delete_snap 0 tank/src 1
	zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file"
	# Keep the valid header and common row but drop the candidate.
	sed -n '1,2p' "$g_zxfer_plan_file.c" >"$TEST_TMPDIR/truncated" || return 1
	cat "$TEST_TMPDIR/truncated" >"$g_zxfer_plan_file.c" || return 1
	zxfer_test_stub_throw_error_to_stdout status
	l_status=0
	l_error=$(zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file") || l_status=$?
	unset -f date
	assertEquals "An incomplete table must abort preflight." 1 "$l_status"
	assertContains "Diagnose a missing candidate." "$l_error" "Missing delete candidate"
	assertEquals "No destroy after a truncated table." "get" "$(cut -d ' ' -f 1 "$CREATION_LOG")"
}

test_grandfather_preflight_flushes_at_128_paths_across_multiple_plans() {
	l_log="$TEST_TMPDIR/multi_plan_128.log"
	l_out=$(
		(
			: >"$l_log"
			g_initial_source="tank/src"
			g_initial_source_had_trailing_slash=0
			g_destination="backup"
			g_option_d_delete_destination_snapshots=1
			g_option_g_grandfather_protection=1
			date() { printf '400\n'; }
			l_dest_rows=$("${g_cmd_awk:-awk}" 'BEGIN {
				print "backup/src/p1@common\t1"
				for (i = 1; i <= 126; i++) printf "backup/src/p1@d%d\t%d\n", i, i + 100
				print "backup/src/p2@common\t2"
				print "backup/src/p2@d1\t500"
			}')
			stage_plan_record_files "tank/src/p1@common	1
tank/src/p2@common	2" "$l_dest_rows"
			zxfer_prepare_snapshot_plans "1	tank/src/p1
2	tank/src/p2"

			zxfer_run_destination_zfs_cmd() {
				printf '%s\n' "$#" >>"$l_log"
				shift 6
				# Avoid case inside $(...) for macOS bash 3.2 compatibility.
				for l_p in "$@"; do
					if [ "$l_p" = "backup/src/p2@d1" ]; then
						printf '%s\t300\n' "$l_p"
					elif [ "${l_p%"@common"}" != "$l_p" ]; then
						printf '%s\t200\n' "$l_p"
					else
						printf '%s\t100\n' "$l_p"
					fi
				done
			}

			g_actual_dest="backup/src/p1"
			zxfer_inspect_delete_snap 0 "tank/src/p1" 1
			zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file"
			printf 'p1=%s\n' "$g_deleted_dest_newer_snapshots"

			g_actual_dest="backup/src/p2"
			zxfer_inspect_delete_snap 0 "tank/src/p2" 2
			zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file"
			printf 'p2=%s\n' "$g_deleted_dest_newer_snapshots"
		)
	)
	l_run_status=$?
	assertEquals "Cross-plan 128-path batching should succeed." 0 "$l_run_status"
	# Plan 1 has 127 paths (common + 126 deletes); Plan 2's common completes 128,
	# leaving Plan 2's delete as a 1-path trailing batch.
	assertEquals "Batch sizes must cap at 128 paths (+ 6 zfs args) even when a second plan's common hits 128." \
		"134
7" "$(cat "$l_log")"
	assertEquals "Both plans should get exact rollback eligibility from the split batches." \
		"p1=0
p2=1" "$l_out"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
