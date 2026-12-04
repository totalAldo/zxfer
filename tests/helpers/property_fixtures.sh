#!/bin/sh
# The unit fixture shared by the property-state and property-transfer
# entries: reset owner state, a trimmed readonly list, the tank/src ->
# backup/dst roots and a run root, plus small property helpers.
# shellcheck disable=SC2034,SC2154,SC2317,SC2329

# Purpose: Store LIST as the newest row of one side's property table, as a
# live read does: a row file in the row store and an index line ahead of the
# older ones.
# Usage: zxfer_property_test_table_add source|destination DATASET LIST; the
# suite's setUp must have allocated a run root.
zxfer_property_test_table_add() {
	zxfer_prepare_property_read_files || return 1
	zxfer_store_property_row "$3" || return 1
	l_table_line=$ZXFER_LF$g_zxfer_property_row_result$ZXFER_TAB$2
	case $1 in
	source)
		g_zxfer_source_property_table=$l_table_line${g_zxfer_source_property_table:-$ZXFER_LF}
		;;
	destination)
		g_zxfer_destination_property_table=$l_table_line${g_zxfer_destination_property_table:-$ZXFER_LF}
		;;
	esac
}

# Purpose: Print one side's table as "dataset<TAB>list" lines, newest first,
# with "-" for a tombstone or a row that cannot be read.
# Usage: zxfer_property_test_table_dump source|destination
zxfer_property_test_table_dump() {
	case $1 in
	source) l_dump_index=${g_zxfer_source_property_table:-} ;;
	*) l_dump_index=${g_zxfer_destination_property_table:-} ;;
	esac
	printf '%s' "$l_dump_index" | while IFS=$ZXFER_TAB read -r l_dump_row l_dump_dataset; do
		[ -n "$l_dump_row" ] || continue
		if zxfer_read_property_row "$l_dump_row"; then
			printf '%s\t%s\n' "$l_dump_dataset" "$g_zxfer_property_row_payload_result"
		else
			printf '%s\t-\n' "$l_dump_dataset"
		fi
	done
}

# Purpose: Print how many control bytes other than LF (C0 or DEL) TEXT holds.
# Usage: zxfer_property_test_count_control_bytes TEXT
zxfer_property_test_count_control_bytes() {
	printf '%s' "$1" | LC_ALL=C tr -dc '\001-\011\013-\037\177' | wc -c | tr -d ' '
}

# Purpose: Print LABEL_globbing=enabled or =disabled for the current shell.
# Usage: zxfer_property_test_report_globbing_state LABEL
zxfer_property_test_report_globbing_state() {
	l_globbing_label=$1
	case $- in
	*f*) printf '%s_globbing=disabled\n' "$l_globbing_label" ;;
	*) printf '%s_globbing=enabled\n' "$l_globbing_label" ;;
	esac
}

# Purpose: Record the host ssh path once TEST_TMPDIR exists.
# Usage: zxfer_test_property_fixture_one_time_setup, from oneTimeSetUp.
zxfer_test_property_fixture_one_time_setup() {
	TEST_SSH_PATH=$(command -v ssh 2>/dev/null || printf '%s\n' ssh)
}

# Purpose: Reset owner state and the property roots before a case.
# Usage: zxfer_test_property_fixture_setup || return, from setUp.
zxfer_test_property_fixture_setup() {
	zxfer_test_reset_all_owner_state || return
	unset FAKE_REMOTE_PATH FAKE_SSH_LOG ZXFER_REMOTE_ZFS_LOG
	ZXFER_BASE_READONLY_PROPERTIES="readonly,mountpoint"
	ZXFER_FREEBSD_READONLY_PROPERTIES="aclmode"
	g_cmd_zfs="/sbin/zfs"
	g_cmd_ssh=$TEST_SSH_PATH
	g_initial_source="tank/src"
	g_destination="backup/dst"
	g_actual_dest="backup/dst"
	zxfer_test_allocate_runtime_root "$TEST_TMPDIR"
}

# Purpose: Prepare policy for a planner case, preserving the fixture's policy.
# Usage: zxfer_property_test_plan IS_INITIAL SOURCE OVERRIDE TRANSFER TYPE
# READONLY IGNORE UNSUPPORTED [DESTINATION]; an explicit empty destination exists.
zxfer_property_test_plan() {
	l_test_plan_override=$g_zxfer_property_override_policy
	l_test_plan_transfer=$g_option_P_transfer_property
	l_test_plan_readonly=$g_zxfer_property_readonly_policy
	l_test_plan_ignore=$g_option_I_ignore_properties
	l_test_plan_skip_u=${g_option_U_skip_unsupported_properties:-0}
	l_test_plan_unsup_fs=${g_zxfer_unsupported_filesystem_properties:-}
	l_test_plan_unsup_vol=${g_zxfer_unsupported_volume_properties:-}
	g_zxfer_property_override_policy=$3
	g_option_P_transfer_property=$4
	g_zxfer_property_readonly_policy=$6
	g_option_I_ignore_properties=$7
	if [ -n "$8" ]; then
		g_option_U_skip_unsupported_properties=1
		case $5 in
		volume) g_zxfer_unsupported_volume_properties=$8 ;;
		*) g_zxfer_unsupported_filesystem_properties=$8 ;;
		esac
	else
		g_option_U_skip_unsupported_properties=0
		g_zxfer_unsupported_filesystem_properties=""
		g_zxfer_unsupported_volume_properties=""
	fi
	l_test_plan_exists=0
	[ "$#" -lt 9 ] || l_test_plan_exists=1
	l_test_plan_status=0
	zxfer_plan_property_changes "$1" "$l_test_plan_exists" "$5" "$2" "${9:-}" || l_test_plan_status=$?
	g_zxfer_property_override_policy=$l_test_plan_override
	g_option_P_transfer_property=$l_test_plan_transfer
	g_zxfer_property_readonly_policy=$l_test_plan_readonly
	g_option_I_ignore_properties=$l_test_plan_ignore
	g_option_U_skip_unsupported_properties=$l_test_plan_skip_u
	g_zxfer_unsupported_filesystem_properties=$l_test_plan_unsup_fs
	g_zxfer_unsupported_volume_properties=$l_test_plan_unsup_vol
	return "$l_test_plan_status"
}

# Purpose: Stage and load a small action fixture independently of the planner.
# Usage: zxfer_property_test_write_actions VERB SET_OR_CREATE [INHERIT] [SOURCE_PVS].
# SOURCE_PVS supplies first-value provenance for parent reconciliation cases.
zxfer_property_test_write_actions() {
	zxfer_ensure_runtime_artifact_file "$g_zxfer_property_plan_file" property-test-plan || return
	g_zxfer_property_plan_file=$g_zxfer_runtime_artifact_path_result
	# shellcheck disable=SC2016  # Fixture AWK uses literal fields.
	ZXFER_TEST_ACTIONS=$2 ZXFER_TEST_INHERITS=${3:-} ZXFER_TEST_SOURCE=${4:-} awk -v verb="$1" \
		"$ZXFER_PROPERTY_AWK_LIB"'
function rows(list, action, count, items, i, fields, source, desired) {
	count = split(list, items, ",")
	for (i = 1; i <= count; i++) {
		if (items[i] == "") continue
		split(items[i], fields, "=")
		source = (fields[1] in sources) ? sources[fields[1]] : (fields[3] != "" ? fields[3] : "local")
		desired = (fields[1] in values) ? values[fields[1]] : fields[2]
		print action "\t" fields[1] "=" fields[2] "=" source "=" desired
	}
}
BEGIN {
	first_values(ENVIRON["ZXFER_TEST_SOURCE"], values, sources)
	rows(ENVIRON["ZXFER_TEST_ACTIONS"], verb)
	rows(ENVIRON["ZXFER_TEST_INHERITS"], "inherit")
	print "__ZXFER_PROPERTY_ACTIONS__"
}' >|"$g_zxfer_property_plan_file" || return
	zxfer_load_property_plan "$g_zxfer_property_plan_file"
}

# Purpose: Retain the existing policy-case expectations with the in-memory API.
# Usage: zxfer_property_test_filter_child_creation CREATION PARENT READONLY.
zxfer_property_test_filter_child_creation() {
	zxfer_property_test_write_actions create "$1" || return
	zxfer_resolve_parent_property_plan "$2" "$3" create || return
	l_filter_out=""
	if [ -n "$g_zxfer_property_plan_actions_result" ]; then
		while IFS="$ZXFER_TAB" read -r l_filter_verb l_filter_item; do
			[ "$l_filter_verb" = create ] || continue
			l_filter_name=${l_filter_item%%=*}
			l_filter_rest=${l_filter_item#*=}
			l_filter_val=${l_filter_rest%%=*}
			l_filter_rest=${l_filter_rest#*=}
			l_filter_src=${l_filter_rest%%=*}
			l_filter_out="${l_filter_out}${l_filter_out:+,}$l_filter_name=$l_filter_val=$l_filter_src"
		done <<EOF
$g_zxfer_property_plan_actions_result
EOF
	fi
	printf '%s\n' "$l_filter_out"
}

# Purpose: Preserve create fixtures while exercising the retained operation.
# Usage: zxfer_property_test_create INITIAL OVERRIDE CREATION TYPE SIZE DEST READONLY.
zxfer_property_test_create() {
	if [ "$1" -eq 1 ]; then
		zxfer_property_test_write_actions create "$2" || return
	else
		zxfer_property_test_write_actions create "$3" || return
	fi
	zxfer_create_destination_dataset "$g_zxfer_property_plan_actions_result" "$1" "$4" "$5" "$6" "$7"
}

# Purpose: Exercise direct command construction guards for dataset creation.
# Usage: zxfer_property_test_run_create yes|no TYPE SIZE LIST DEST.
zxfer_property_test_run_create() {
	zxfer_property_test_write_actions create "$4" || return
	zxfer_execute_property_plan create "$g_zxfer_property_plan_actions_result" "$2" "$3" "$5" "$1"
}
