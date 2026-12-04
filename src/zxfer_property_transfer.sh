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
# PROPERTY TRANSFER: POLICY, PLAN, CREATE, APPLY
################################################################################

# Module contract:
# owns globals: readonly/noninheritable/required-creation constants,
#   ZXFER_PROPERTY_PLAN_AWK, unsupported-property lists
#   (g_zxfer_unsupported_*_properties), prepared readonly/override policies,
#   reusable planner input/action/batch-plan files and state
#   (g_zxfer_property_batch_plan_*), and result globals for overrides, source
#   create metadata, batch context/file, in-memory plan actions/summary
#   (g_zxfer_property_plan_{actions,summary}_result), and parsed action fields
#   (g_zxfer_property_action_{verb,name,value,source,desired}_result). Also
#   writes g_zxfer_property_error_result in zxfer_property_state.sh.
# reads globals: property CLI options, destination platform/-m state,
#   g_initial_source, g_actual_dest, recursive source/dest lists, property
#   tables/row dir, restore metadata, and g_zxfer_shell_command_result.
# mutates caches: unsupported-property lists, batch-plan state, destination
#   property rows (invalidated after create/set/inherit), and destination
#   existence cache.
# returns via stdout: none; values stay percent-encoded until command build.
#
# Per dataset, zxfer_transfer_properties checks provenance-verified batch plans
# (including fileless no-ops) before reading destination rows (and before source
# rows when -k is inactive and no initial-source -o check is needed). On a miss
# or create, it reads source, checks -o on initial source, probes destination
# existence, and runs ZXFER_PROPERTY_PLAN_AWK. Validated action rows stay in
# memory across in-shell parent resolution and execution.

ZXFER_BASE_READONLY_PROPERTIES="type,creation,used,available,referenced,\
compressratio,mounted,version,primarycache,secondarycache,\
usedbysnapshots,usedbydataset,usedbychildren,usedbyrefreservation,\
volsize,mountpoint,mlslabel,keysource,keystatus,rekeydate,encryption,encryptionroot,keylocation,keyformat,pbkdf2iters,snapshots_changed,special_small_blocks,\
refcompressratio,written,logicalused,logicalreferenced,createtxg,guid,origin,\
filesystem_count,snapshot_count,clones,defer_destroy,receive_resume_token,\
userrefs,objsetid"
ZXFER_FREEBSD_READONLY_PROPERTIES="aclmode,aclinherit,devices,nbmand,shareiscsi,vscan,\
xattr,dnodesize"
ZXFER_NONINHERITABLE_PROPERTIES="quota,reservation,canmount,refquota,refreservation"
# Creation-time properties a filesystem must match; volumes have none.
ZXFER_REQUIRED_CREATION_PROPERTIES="casesensitivity,normalization,utf8only"

# Purpose: Reset run-wide property policy and forget inherited planner scratch.
# Usage: Called at session initialization; never acts on inherited file paths.
zxfer_reset_property_runtime_state() {
	g_zxfer_unsupported_filesystem_properties=""
	g_zxfer_unsupported_volume_properties=""
	g_zxfer_property_readonly_policy=""
	g_zxfer_property_override_policy=""
	g_zxfer_property_input_file=""
	g_zxfer_property_plan_file=""
	g_zxfer_property_plan_actions_result=""
	g_zxfer_property_plan_summary_result=""
	g_zxfer_property_batch_plan_base=""
	g_zxfer_property_batch_plan_state=0
	g_zxfer_property_batch_plan_index=""
	g_zxfer_property_batch_plan_context=""
	g_zxfer_property_batch_plan_context_result=""
	g_zxfer_property_batch_plan_file_result=""
	g_zxfer_property_action_verb_result=""
	g_zxfer_property_action_name_result=""
	g_zxfer_property_action_value_result=""
	g_zxfer_property_action_source_result=""
	g_zxfer_property_action_desired_result=""
}

# Purpose: Resolve the readonly property list for the destination platform,
# without mountpoint when -m migration must move mountpoints.
# Usage: zxfer_prepare_readonly_property_policy, once after endpoint startup;
# publishes g_zxfer_property_readonly_policy for every dataset and -Y pass.
zxfer_prepare_readonly_property_policy() {
	g_zxfer_property_readonly_policy=$ZXFER_BASE_READONLY_PROPERTIES
	if [ "${g_destination_operating_system:-}" = "FreeBSD" ] &&
		[ -n "$ZXFER_FREEBSD_READONLY_PROPERTIES" ]; then
		g_zxfer_property_readonly_policy=${g_zxfer_property_readonly_policy:+$g_zxfer_property_readonly_policy,}$ZXFER_FREEBSD_READONLY_PROPERTIES
	fi
	[ "${g_option_m_migrate:-0}" -eq 1 ] || return 0

	l_readonly_rest=$g_zxfer_property_readonly_policy,
	g_zxfer_property_readonly_policy=""
	while [ -n "$l_readonly_rest" ]; do
		l_readonly_name=${l_readonly_rest%%,*}
		l_readonly_rest=${l_readonly_rest#*,}
		case $l_readonly_name in "" | mountpoint) continue ;; esac
		g_zxfer_property_readonly_policy=${g_zxfer_property_readonly_policy:+$g_zxfer_property_readonly_policy,}$l_readonly_name
	done
}

################################################################################
# -o OVERRIDE LIST
################################################################################

# Purpose: Parse -o text into a serialized, percent-encoded override list
# ("property=value=override"), rejecting missing "NAME=" or duplicate names.
# Usage: zxfer_read_override_properties TEXT; publishes
# g_zxfer_override_properties_result (or throws a usage error). Commas separate
# items and "\," is a literal comma. CLI validation saves the result in
# g_zxfer_property_override_policy.
zxfer_read_override_properties() {
	g_zxfer_override_properties_result=""
	[ -n "$1" ] || return 0

	# Split on commas. A piece that ends in a backslash was cut at an escaped
	# comma, so it joins the next piece with a literal comma in place of that
	# backslash; the trailing comma added here only ends the last piece.
	l_override_rest=$1,
	l_override_item=""
	while [ -n "$l_override_rest" ]; do
		l_override_piece=${l_override_rest%%,*}
		l_override_rest=${l_override_rest#*,}
		case $l_override_piece in
		*\\)
			if [ -n "$l_override_rest" ]; then
				l_override_item=$l_override_item${l_override_piece%\\},
				continue
			fi
			;;
		esac
		l_override_item=$l_override_item$l_override_piece
		[ -n "$l_override_item" ] || continue

		l_override_name=${l_override_item%%=*}
		if [ -z "$l_override_name" ] || [ "$l_override_name" = "$l_override_item" ]; then
			zxfer_throw_usage_error "Invalid option property - check -o list for syntax errors."
		fi
		# The name is encoded too, so a comma or line feed in it cannot break
		# the list; such a name never matches a real property.
		zxfer_encode_property_value "$l_override_name"
		l_override_key=$g_zxfer_encoded_property_value
		case ",$g_zxfer_override_properties_result," in
		*",$l_override_key="*)
			zxfer_escape_report_value_into_result "$l_override_name" ||
				g_zxfer_escaped_report_value_result="[unprintable]"
			zxfer_throw_usage_error "Duplicate property for -o override: $g_zxfer_escaped_report_value_result."
			;;
		esac
		zxfer_encode_property_value "${l_override_item#*=}"
		g_zxfer_override_properties_result=${g_zxfer_override_properties_result:+$g_zxfer_override_properties_result,}$l_override_key=$g_zxfer_encoded_property_value=override
		l_override_item=""
	done
}

# Purpose: Require every -o property on the initial source, before the
# destination is read, probed or changed.
# Usage: zxfer_check_override_properties_on_source OVERRIDE_LIST SOURCE_PVS;
# throws a usage error naming the first -o property the source list lacks.
zxfer_check_override_properties_on_source() {
	l_override_check_rest=$1,
	while [ -n "$l_override_check_rest" ]; do
		l_override_check_item=${l_override_check_rest%%,*}
		l_override_check_rest=${l_override_check_rest#*,}
		[ -n "$l_override_check_item" ] || continue
		l_override_check_name=${l_override_check_item%%=*}
		case ",$2," in *",$l_override_check_name="*) continue ;; esac
		zxfer_decode_property_value "$l_override_check_name"
		zxfer_escape_report_value_into_result "$g_zxfer_decoded_property_value" ||
			g_zxfer_escaped_report_value_result="[unprintable]"
		zxfer_throw_usage_error "Missing source property for -o override: $g_zxfer_escaped_report_value_result."
	done
}

################################################################################
# UNSUPPORTED-PROPERTY SCAN (-U)
################################################################################

# Purpose: Record one property as unsupported on the destination for one
# source dataset type, without duplicates.
# Usage: zxfer_append_unsupported_property filesystem|volume PROPERTY.
zxfer_append_unsupported_property() {
	case $1 in
	volume) l_unsupported_existing=${g_zxfer_unsupported_volume_properties:-} ;;
	*) l_unsupported_existing=${g_zxfer_unsupported_filesystem_properties:-} ;;
	esac
	case ",$l_unsupported_existing," in *",$2,"*) return 0 ;; esac
	l_unsupported_existing=${l_unsupported_existing:+$l_unsupported_existing,}$2
	case $1 in
	volume) g_zxfer_unsupported_volume_properties=$l_unsupported_existing ;;
	*) g_zxfer_unsupported_filesystem_properties=$l_unsupported_existing ;;
	esac
}

# Purpose: Probe destination support for all non-user source properties of one
# dataset type, recording unsupported names via zxfer_append_unsupported_property.
# Usage: zxfer_probe_unsupported_properties_for_type SOURCE TYPE TYPES_TABLE;
# picks an existing destination dataset of TYPE (falling back to destination
# pool root). Remote calls inside loops read /dev/null.
zxfer_probe_unsupported_properties_for_type() {
	l_type_probe_type=$2

	l_type_probe_source_names=$(zxfer_run_zfs_cmd_capturing_stderr source merge \
		get -Hpo property all "$1" </dev/null) ||
		zxfer_throw_error "Failed to retrieve source property list for dataset [$1]: $l_type_probe_source_names" "$?"

	# The existence cache is seeded from the recursive destination
	# listing, so these probes normally answer without a zfs call.
	l_type_probe_dest=""
	while IFS=$ZXFER_TAB read -r l_type_probe_row_source l_type_probe_row_type; do
		[ "$l_type_probe_row_type" = "$l_type_probe_type" ] || continue
		zxfer_map_destination_dataset "$l_type_probe_row_source"
		[ -n "$l_type_probe_dest" ] || l_type_probe_dest=${g_zxfer_destination_dataset_result%%/*}
		if zxfer_destination_exists "$g_zxfer_destination_dataset_result" </dev/null; then
			l_type_probe_dest=$g_zxfer_destination_dataset_result
			break
		fi
	done <<EOF
$3
EOF
	[ -n "$l_type_probe_dest" ] ||
		zxfer_throw_error "Failed to determine the destination property-support probe dataset."

	l_type_probe_dest_type=$(zxfer_run_zfs_cmd_capturing_stderr destination merge \
		get -Hpo value type "$l_type_probe_dest" </dev/null) ||
		zxfer_throw_error "Failed to determine the destination property-support probe dataset type for [$l_type_probe_dest]: $l_type_probe_dest_type" "$?"
	l_type_probe_dest_names=$(zxfer_run_zfs_cmd_capturing_stderr destination merge \
		get -Hpo property all "$l_type_probe_dest" </dev/null) ||
		zxfer_throw_error "Failed to retrieve destination property list for dataset [$l_type_probe_dest]: $l_type_probe_dest_names" "$?"

	# Seed the seen names with the destination inventory. Probe each missing
	# built-in name at its first occurrence in the source inventory.
	l_type_probe_seen=$ZXFER_LF$l_type_probe_dest_names$ZXFER_LF
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited property names; noglob active.
	set -- $l_type_probe_source_names
	zxfer_split_end
	for l_type_probe_property in "$@"; do
		case $l_type_probe_property in "" | *:*) continue ;; esac
		case $l_type_probe_seen in *"$ZXFER_LF$l_type_probe_property$ZXFER_LF"*) continue ;; esac
		l_type_probe_seen=$l_type_probe_seen$l_type_probe_property$ZXFER_LF

		l_type_probe_status=0
		l_type_probe_output=$(zxfer_run_zfs_cmd_capturing_stderr destination merge \
			get -Hpo property,value,source \
			"$l_type_probe_property" "$l_type_probe_dest" </dev/null) || l_type_probe_status=$?
		[ "$l_type_probe_status" -ne 0 ] || continue
		case $l_type_probe_output in
		*"invalid property"* | *"no such property"* | *"not supported"*)
			zxfer_append_unsupported_property "$l_type_probe_type" "$l_type_probe_property"
			continue
			;;
		*"does not apply"*)
			# A probe on another dataset type is inconclusive.
			[ "$l_type_probe_dest_type" != "$l_type_probe_type" ] ||
				zxfer_append_unsupported_property "$l_type_probe_type" "$l_type_probe_property"
			continue
			;;
		esac
		if zxfer_destination_probe_is_ambiguous "$l_type_probe_output"; then
			l_type_probe_output="probe exited nonzero without stdout/stderr"
		fi
		zxfer_throw_error "Failed to probe destination support for property [$l_type_probe_property] on [$l_type_probe_dest]: $l_type_probe_output" "$l_type_probe_status"
	done
}

# Purpose: Record, per source dataset type, source properties the destination
# rejects so -U can drop them before create and set.
# Usage: Called once at startup when -U has property work; batches `zfs get
# type` in chunks of 128 and probes missing built-in names per type. Remote
# calls inside here-document loops read /dev/null so ssh never drains stdin.
zxfer_calculate_unsupported_properties() {
	g_zxfer_unsupported_filesystem_properties=""
	g_zxfer_unsupported_volume_properties=""
	l_scan_sources=${g_recursive_source_dataset_list:-${g_recursive_source_list:-${g_initial_source:-}}}
	if [ -n "${g_option_R_recursive:-}" ] &&
		[ "${g_option_d_delete_destination_snapshots:-0}" -eq 1 ] &&
		zxfer_property_pass_is_enabled &&
		[ -n "${g_recursive_destination_extra_dataset_list:-}" ]; then
		zxfer_split_begin "$ZXFER_LF"
		# shellcheck disable=SC2086 # Newline-delimited dataset names; noglob active.
		set -- $g_recursive_destination_extra_dataset_list
		zxfer_split_end
		for l_scan_extra; do
			case "$ZXFER_LF$l_scan_sources$ZXFER_LF" in
			*"$ZXFER_LF$l_scan_extra$ZXFER_LF"*) ;;
			*) l_scan_sources=${l_scan_sources:+$l_scan_sources$ZXFER_LF}$l_scan_extra ;;
			esac
		done
	fi
	[ -n "$l_scan_sources" ] || return 0

	l_scan_types=""
	set --
	l_scan_done=0
	while [ "$l_scan_done" -eq 0 ]; do
		if IFS= read -r l_scan_source; then
			[ -n "$l_scan_source" ] || continue
			set -- "$@" "$l_scan_source"
			[ "$#" -ge 128 ] || continue
		else
			l_scan_done=1
			[ "$#" -gt 0 ] || break
		fi
		l_scan_batch=$(zxfer_run_zfs_cmd_capturing_stderr source merge \
			get -Hpo name,value type "$@" </dev/null) ||
			zxfer_throw_error "Failed to retrieve source dataset types for unsupported-property scan: $l_scan_batch" "$?"
		l_scan_types=${l_scan_types:+$l_scan_types$ZXFER_LF}$l_scan_batch
		set --
	done <<EOF
$l_scan_sources
EOF

	l_scan_seen_types=""
	while IFS=$ZXFER_TAB read -r l_scan_source l_scan_type; do
		[ -n "$l_scan_source" ] && [ -n "$l_scan_type" ] || continue
		case ",$l_scan_seen_types," in *",$l_scan_type,"*) continue ;; esac
		l_scan_seen_types=${l_scan_seen_types:+$l_scan_seen_types,}$l_scan_type
		zxfer_probe_unsupported_properties_for_type "$l_scan_source" "$l_scan_type" "$l_scan_types" </dev/null
	done <<EOF
$l_scan_types
EOF
}

################################################################################
# SOURCE SIDE
################################################################################

# Purpose: Read a source property from a loaded list or fall back to a live
# `zfs get -Hpo value` query.
# Usage: zxfer_lookup_or_get_source_property SOURCE PVS PROPERTY LABEL;
# publishes g_zxfer_property_list_value_result, or returns the zfs status with
# g_zxfer_property_error_result set.
zxfer_lookup_or_get_source_property() {
	if zxfer_property_list_value "$2" "$3"; then
		g_zxfer_property_list_value_result=${g_zxfer_property_list_value_result%%=*}
		[ -z "$g_zxfer_property_list_value_result" ] || return 0
	fi
	l_lookup_status=0
	g_zxfer_property_list_value_result=$(zxfer_run_zfs_cmd_capturing_stderr source merge \
		get -Hpo value "$3" "$1") || l_lookup_status=$?
	if [ "$l_lookup_status" -ne 0 ]; then
		g_zxfer_property_error_result="Failed to retrieve source $4 for [$1]: $g_zxfer_property_list_value_result"
		g_zxfer_property_list_value_result=""
		return "$l_lookup_status"
	fi
}

# Purpose: Resolve and validate source dataset type and (for volumes) volsize.
# Usage: zxfer_get_validated_source_dataset_create_metadata SOURCE SOURCE_PVS;
# reads from SOURCE_PVS with live fallback, publishing
# g_zxfer_source_dataset_type_result and g_zxfer_source_volume_size_result (or
# g_zxfer_property_error_result on non-zero return).
zxfer_get_validated_source_dataset_create_metadata() {
	g_zxfer_source_dataset_type_result=""
	g_zxfer_source_volume_size_result=""
	g_zxfer_property_error_result=""

	zxfer_lookup_or_get_source_property "$1" "$2" type "dataset type" || return "$?"
	l_metadata_type=$g_zxfer_property_list_value_result
	case $l_metadata_type in
	filesystem) ;;
	volume)
		zxfer_lookup_or_get_source_property "$1" "$2" volsize "zvol size" || return "$?"
		l_metadata_volsize=$g_zxfer_property_list_value_result
		if [ -z "$l_metadata_volsize" ] || [ "$l_metadata_volsize" = "-" ]; then
			g_zxfer_property_error_result="Failed to retrieve source zvol size for [$1]: empty volsize"
			return 1
		fi
		g_zxfer_source_volume_size_result=$l_metadata_volsize
		;;
	*)
		g_zxfer_property_error_result="Invalid source dataset type for [$1]: $l_metadata_type"
		return 1
		;;
	esac
	g_zxfer_source_dataset_type_result=$l_metadata_type
}

################################################################################
# PLAN: DERIVE AND DIFF
################################################################################

# Purpose: Stage encoded property lists into one private run-owned file for a
# synchronous AWK call, ending with __ZXFER_PROPERTY_INPUT__.
# Usage: zxfer_stage_property_inputs KEY<TAB>LIST ...; call outside subshells so
# allocation persists in the parent shell (EXIT owns cleanup).
zxfer_stage_property_inputs() {
	zxfer_ensure_runtime_artifact_file "${g_zxfer_property_input_file:-}" property-input || return "$?"
	g_zxfer_property_input_file=$g_zxfer_runtime_artifact_path_result
	zxfer_write_runtime_artifact_lines "$g_zxfer_property_input_file" "$@" '__ZXFER_PROPERTY_INPUT__'
}

# Unified single/batch property planner (batch when ZXFER_AWK_PLAN_BASE is set).
# Reads ZXFER_PROPERTY_INPUT_FILE (KEY<TAB>LIST headers, plus batch sections
# __ZXFER_BATCH_SOURCE__, __ZXFER_BATCH_DEST__, __ZXFER_BATCH_DEST_LIST__) ending
# in __ZXFER_PROPERTY_INPUT__, avoiding awk -v escaping and exec-size limits.
# Writes create/set/inherit action rows (with encoded values and override
# provenance), optional -V views, -U warnings (warn<TAB>NAME=VAL), or creation
# mismatch (error<TAB>3<TAB>PROP), closed with __ZXFER_PROPERTY_ACTIONS__. Batch
# no-ops with no warnings/errors and very_verbose==0 emit "0:SROW:DROW\tSOURCE"
# without creating a file. Runs behind ZXFER_PROPERTY_AWK_LIB.
# shellcheck disable=SC2016  # AWK field references must remain literal.
ZXFER_PROPERTY_PLAN_AWK='
function is_unsupported_property(property) {
	if (skip_unsupported != 1) return 0
	return source_dstype == "volume" ? (property in unsupported_volume_property) : (property in unsupported_filesystem_property)
}
function is_required_create(property) {
	return (source_dstype != "volume" && (property in required_create))
}
function filter_desired_list(list,    count, items, i, fields, n, output) {
	count = split(list, items, ",")
	output = ""
	for (i = 1; i <= count; i++) {
		if (items[i] == "") continue
		n = split(items[i], fields, "=")
		if ((fields[1] in remove_property) && (n < 3 || fields[3] != "override")) continue
		if (is_unsupported_property(fields[1])) {
			if (verbose == 1) warning_items[++warning_count] = fields[1] "=" fields[2]
			continue
		}
		output = append_csv(output, items[i])
	}
	return output
}
function emit_action(verb, property, value, source, desired) {
	action_rows[++action_count] = verb "\t" property "=" value "=" source "=" (source == "override" ? desired : "")
}
function plan_action(verb, property, value) {
	if (verb == "") return
	if ((is_initial == 1 && verb == "root_set") || (is_initial == 0 && verb != "root_set"))
		emit_action(verb == "inherit" ? "inherit" : "set", property, value,
			desired_source[property], desired_value[property])
	if (very_verbose == 1) {
		if (verb == "root_set") initial_set_list = append_csv(initial_set_list, property "=" value)
		else if (verb == "set") child_set_list = append_csv(child_set_list, property "=" value)
		else inherit_list = append_csv(inherit_list, property "=" value)
	}
}
function root_action(property, value, source,    root_sets) {
	root_sets = (source == "local" || source == "override")
	if (!(property in dest_value)) return root_sets ? "root_set" : ""
	return (dest_value[property] != value || (root_sets && dest_source[property] != "local")) ? "root_set" : ""
}
function child_action(property, value, source,    local_set) {
	local_set = (source == "local" || (property in noninheritable))
	if (!(property in dest_value) || dest_value[property] != value)
		return local_set ? "set" : "inherit"
	if (source == "local" && dest_source[property] != "local") return "set"
	if (!local_set && dest_source[property] == "local") return "inherit"
	return ""
}
function append_creation(property, value, source) {
	if (!(property in creation_seen)) {
		creation_output = append_csv(creation_output, property "=" value "=" source)
		creation_seen[property] = 1
	}
}
function reset_dataset_plan(    k) {
	# POSIX awk deletes entries individually to keep batch memory bounded.
	for (k in creation_seen) delete creation_seen[k]
	for (k in dest_value) delete dest_value[k]
	for (k in dest_source) delete dest_source[k]
	for (k in desired_value) delete desired_value[k]
	for (k in desired_source) delete desired_source[k]
	for (k in warning_items) delete warning_items[k]
	for (k in action_rows) delete action_rows[k]
	warning_count = action_count = 0
	override_output = creation_output = dest_output = ""
	initial_set_list = child_set_list = inherit_list = ""
}
function derive_desired_properties(source_items, source_count,    i, fields, property, is_creation) {
	# Without -P, -o items lead both lists; with -P they replace matching source values.
	if (transfer_all_flag == 0) {
		for (i = 1; i <= override_count; i++) {
			if (override_items[i] == "") continue
			split(override_items[i], fields, "=")
			override_output = append_csv(override_output, override_items[i])
			append_creation(fields[1], fields[2], "override")
		}
	}
	for (i = 1; i <= source_count; i++) {
		if (source_items[i] == "") continue
		split(source_items[i], fields, "=")
		property = fields[1]
		# Drop volume-only properties some OpenZFS variants list on filesystems.
		if (source_dstype != "volume" && (property == "volblocksize" || property == "volthreading"))
			continue
		if (transfer_all_flag == 0 && ((property in override_value) || !is_required_create(property)))
			continue
		is_creation = (fields[3] == "local" ||
			(source_dstype == "volume" && property == "refreservation") || is_required_create(property))
		if (property in override_value) {
			fields[2] = override_value[property]
			fields[3] = "override"
		}
		override_output = append_csv(override_output, property "=" fields[2] "=" fields[3])
		if (is_creation) append_creation(property, fields[2], fields[3])
	}
	override_output = filter_desired_list(override_output)
	creation_output = filter_desired_list(creation_output)
}
function first_creation_mismatch(items, count,    i, fields, property) {
	for (i = 1; i <= count; i++) {
		split(items[i], fields, "=")
		property = fields[1]
		if (is_required_create(property) && (property in dest_value) && fields[2] != dest_value[property])
			return property
	}
	return ""
}
function emit_existing_actions(items, count,    i, fields, property) {
	for (i = 1; i <= count; i++) {
		split(items[i], fields, "=")
		property = fields[1]
		if (property == "" || is_required_create(property)) continue
		# Repeated restored rows keep their order and first-row provenance.
		if (!(property in desired_value)) {
			desired_value[property] = fields[2]
			desired_source[property] = fields[3]
		}
		if (is_initial == 1 || very_verbose == 1)
			plan_action(root_action(property, fields[2], fields[3]), property, fields[2])
		if (is_initial == 0 || very_verbose == 1)
			plan_action(child_action(property, fields[2], fields[3]), property, fields[2])
		# Only the first row compares against the observed destination.
		delete dest_value[property]
	}
}
function finish_dataset_plan(mismatch, ds_batch_mode, ds_output_path,    i) {
	if (ds_batch_mode == 1 && action_count == 0 && warning_count == 0 && mismatch == "" && very_verbose == 0)
		return 0
	printf "" > ds_output_path
	for (i = 1; i <= action_count; i++) print action_rows[i] > ds_output_path
	if (mismatch == "" && very_verbose == 1) {
		print "view\toverride_pvs=" override_output > ds_output_path
		print "view\tcreation_pvs=" creation_output > ds_output_path
		if (has_destination == 1) {
			print "view\tdest_pvs=" dest_output > ds_output_path
			print "view\tinit_set=" initial_set_list > ds_output_path
			print "view\tchild_set=" child_set_list > ds_output_path
			print "view\tinherit=" inherit_list > ds_output_path
		}
	}
	for (i = 1; i <= warning_count; i++) print "warn\t" warning_items[i] > ds_output_path
	if (mismatch != "") print "error\t3\t" mismatch > ds_output_path
	print "__ZXFER_PROPERTY_ACTIONS__" > ds_output_path
	if (close(ds_output_path) != 0) exit 1
	return 1
}
function plan_one_dataset(ds_is_initial, ds_has_dest, ds_type, ds_source_pvs, ds_dest_pvs, ds_output_path, ds_batch_mode,    source_items, source_count, dst_items, dst_count, items, count, i, item, prop, n, fields, src_type_seen, src_volsize, src_volsize_seen, src_req_found, dst_req_found, src_req, dst_req, mismatch) {
	is_initial = ds_is_initial; has_destination = ds_has_dest; source_dstype = ds_type
	reset_dataset_plan()
	source_count = split(ds_source_pvs, source_items, ",")
	if (ds_batch_mode == 1) {
		src_type_seen = src_volsize_seen = src_req_found = 0; src_volsize = ""
		for (i = 1; i <= source_count; i++) {
			if (source_items[i] == "") continue
			n = split(source_items[i], fields, "="); prop = fields[1]
			if (prop == "type" && !src_type_seen) {
				src_type_seen = 1; source_dstype = (n >= 3) ? fields[2] : ""
			} else if (prop == "volsize" && !src_volsize_seen) {
				src_volsize_seen = 1; src_volsize = (n >= 3) ? fields[2] : ""
			} else if (n >= 2 && (prop in required_create) && !(prop in src_req)) {
				src_req[prop] = 1; src_req_found++
			}
		}
		if ((source_dstype != "filesystem" && source_dstype != "volume") ||
			(source_dstype == "volume" && (src_volsize == "" || src_volsize == "-")) ||
			(source_dstype == "filesystem" && src_req_found != required_create_count))
			return -1
	}
	if (has_destination == 1) {
		dst_count = split(ds_dest_pvs, dst_items, ","); dst_req_found = 0
		for (i = 1; i <= dst_count; i++) {
			item = dst_items[i]
			if (item == "") continue
			n = split(item, fields, "="); prop = fields[1]
			if (ds_batch_mode == 1 && source_dstype == "filesystem" && n >= 2 &&
				(prop in required_create) && !(prop in dst_req)) {
				dst_req[prop] = 1; dst_req_found++
			}
			if ((prop in remove_property) && (n < 3 || fields[3] != "override")) continue
			if (very_verbose == 1) dest_output = append_csv(dest_output, item)
			if (!(prop in dest_value)) {
				dest_value[prop] = fields[2]; dest_source[prop] = fields[3]
			}
		}
		if (ds_batch_mode == 1 && source_dstype == "filesystem" && dst_req_found != required_create_count)
			return -1
	}
	derive_desired_properties(source_items, source_count)
	mismatch = ""
	if (has_destination == 1) {
		count = split(override_output, items, ",")
		mismatch = first_creation_mismatch(items, count)
		if (mismatch == "") emit_existing_actions(items, count)
	} else {
		count = split(is_initial == 1 ? override_output : creation_output, items, ",")
		for (i = 1; i <= count; i++) {
			if (items[i] == "") continue
			split(items[i], fields, "=")
			emit_action("create", fields[1], fields[2], fields[3], fields[2])
		}
	}
	return finish_dataset_plan(mismatch, ds_batch_mode, ds_output_path)
}
function valid_row_name(name) {
	return name ~ /^[abcdefghijklmnopqrstuvwxyz][0123456789]+$/
}
function read_row_file(file,    line, extra_line) {
	if ((getline line < file) <= 0 || (getline extra_line < file) != 0)
		line = ""
	close(file)
	return line
}
function map_destination(src,    prefix) {
	if (src == initial_source) return dest_root
	prefix = initial_source "/"
	return (substr(src, 1, length(prefix)) == prefix) ? dest_root substr(src, length(initial_source) + 1) : ""
}
BEGIN {
	csv_to_set(ENVIRON["ZXFER_AWK_REMOVE_LIST"], remove_property)
	csv_to_set(noninheritable_properties, noninheritable)
	if (skip_unsupported == 1) {
		csv_to_set(ENVIRON["ZXFER_AWK_UNSUPPORTED_FILESYSTEM_LIST"], unsupported_filesystem_property)
		csv_to_set(ENVIRON["ZXFER_AWK_UNSUPPORTED_VOLUME_LIST"], unsupported_volume_property)
	}
	csv_to_set(required_creation_properties, required_create)
	required_create_count = 0
	for (req_k in required_create) required_create_count++

	plan_base = ENVIRON["ZXFER_AWK_PLAN_BASE"]
	is_batch = (plan_base != "")
	input_path = ENVIRON["ZXFER_PROPERTY_INPUT_FILE"]
	if (input_path == "") exit 1
	section = input_complete = 0
	while ((getline input_line < input_path) > 0) {
		if (input_line == "__ZXFER_PROPERTY_INPUT__") {
			if (!is_batch || section == 3) input_complete = 1
			break
		}
		if (is_batch) {
			if (input_line == "__ZXFER_BATCH_SOURCE__" && section == 0) { section = 1; continue }
			if (input_line == "__ZXFER_BATCH_DEST__" && section == 1) { section = 2; continue }
			if (input_line == "__ZXFER_BATCH_DEST_LIST__" && section == 2) { section = 3; continue }
		}
		if (section == 0) {
			input_separator = index(input_line, "\t")
			if (input_separator < 2) { close(input_path); exit 1 }
			input_key = substr(input_line, 1, input_separator - 1)
			if (input_key in property_input) { close(input_path); exit 1 }
			property_input[input_key] = substr(input_line, input_separator + 1)
		} else if (input_line != "") {
			if (section == 3) {
				dest_exists[input_line] = 1
			} else if ((m_tab = index(input_line, "\t")) >= 2) {
				m_row = substr(input_line, 1, m_tab - 1)
				m_ds = substr(input_line, m_tab + 1)
				if (section == 1 && !(m_ds in src_row)) {
					src_order[++src_count] = m_ds
					src_row[m_ds] = m_row
				} else if (section == 2 && !(m_ds in dst_row)) {
					dst_row[m_ds] = m_row
				}
			}
		}
	}
	if (!input_complete || (getline input_line < input_path) != 0) {
		close(input_path)
		exit 1
	}
	if (close(input_path) != 0) exit 1

	first_values(property_input["override"], override_value, override_source)
	if (transfer_all_flag == 0)
		override_count = split(property_input["override"], override_items, ",")
	if (!is_batch) {
		plan_one_dataset(is_initial, has_destination, source_dstype,
			property_input["source"], property_input["destination"],
			ENVIRON["ZXFER_PROPERTY_PLAN_FILE"], 0)
		exit 0
	}

	row_dir = ENVIRON["ZXFER_AWK_ROW_DIR"]
	initial_source = ENVIRON["ZXFER_AWK_INITIAL_SOURCE"]
	dest_root = ENVIRON["ZXFER_AWK_DESTINATION_ROOT"]
	if (row_dir == "" || initial_source == "" || dest_root == "") exit 1

	cand_count = 0
	for (bi = 1; bi <= src_count; bi++) {
		ds = src_order[bi]
		dst = map_destination(ds)
		if (dst != "" && (dst in dest_exists) && (dst in dst_row) &&
			valid_row_name(src_row[ds]) && valid_row_name(dst_row[dst])) {
			cand_src[++cand_count] = ds
			cand_drow[cand_count] = dst_row[dst]
		}
	}
	pos = 0
	for (bi = 1; cand_count >= 2 && bi <= cand_count; bi++) {
		ds = cand_src[bi]; srow = src_row[ds]; drow = cand_drow[bi]
		src_pvs = read_row_file(row_dir "/" srow)
		dst_pvs = (src_pvs != "") ? read_row_file(row_dir "/" drow) : ""
		if (dst_pvs == "") continue
		plan_rc = plan_one_dataset(ds == initial_source, 1, "",
			src_pvs, dst_pvs, plan_base "." (pos + 1) ".p", 1)
		if (plan_rc < 0) continue
		printf "%d:%s:%s\t%s\n", (plan_rc ? ++pos : 0), srow, drow, ds
	}
	print "__ZXFER_PROPERTY_BATCH_PLAN__"
}'

# Purpose: Run ZXFER_PROPERTY_PLAN_AWK with shared policy environment variables
# and AWK flags in either batch or single-dataset mode.
# Usage: zxfer_run_property_plan_awk batch DEST_ROOT (under umask 077 in a
# subshell) or single IS_INITIAL HAS_DESTINATION TYPE.
zxfer_run_property_plan_awk() {
	l_run_awk_mode=$1
	shift
	if [ "$l_run_awk_mode" = batch ]; then
		l_run_awk_plan_base=$g_zxfer_property_batch_plan_base
		l_run_awk_dest_root=$1
		set --
	else
		l_run_awk_plan_base=""
		l_run_awk_dest_root=""
		set -- -v is_initial="$1" -v has_destination="$2" -v source_dstype="$3"
	fi
	ZXFER_PROPERTY_INPUT_FILE=$g_zxfer_property_input_file \
		ZXFER_PROPERTY_PLAN_FILE=${g_zxfer_property_plan_file:-} \
		ZXFER_AWK_ROW_DIR=${g_zxfer_property_row_dir:-} \
		ZXFER_AWK_PLAN_BASE=$l_run_awk_plan_base \
		ZXFER_AWK_INITIAL_SOURCE=${g_initial_source:-} \
		ZXFER_AWK_DESTINATION_ROOT=$l_run_awk_dest_root \
		ZXFER_AWK_REMOVE_LIST="$g_zxfer_property_readonly_policy,$g_option_I_ignore_properties" \
		ZXFER_AWK_UNSUPPORTED_FILESYSTEM_LIST=${g_zxfer_unsupported_filesystem_properties:-} \
		ZXFER_AWK_UNSUPPORTED_VOLUME_LIST=${g_zxfer_unsupported_volume_properties:-} \
		"${g_cmd_awk:-awk}" "$@" \
		-v transfer_all_flag="$g_option_P_transfer_property" \
		-v skip_unsupported="${g_option_U_skip_unsupported_properties:-0}" \
		-v required_creation_properties="$ZXFER_REQUIRED_CREATION_PROPERTIES" \
		-v noninheritable_properties="$ZXFER_NONINHERITABLE_PROPERTIES" \
		-v verbose="${g_option_v_verbose:-0}" \
		-v very_verbose="${g_option_V_very_verbose:-0}" \
		"$ZXFER_PROPERTY_AWK_LIB$ZXFER_PROPERTY_PLAN_AWK"
}

# Purpose: Validate and split one property-plan action row in the current shell.
# Usage: zxfer_parse_property_action_row ROW; publishes
# g_zxfer_property_action_{verb,name,value,source,desired}_result on success,
# or clears them and returns 1 on malformed fields.
zxfer_parse_property_action_row() {
	g_zxfer_property_action_verb_result=""
	g_zxfer_property_action_name_result=""
	g_zxfer_property_action_value_result=""
	g_zxfer_property_action_source_result=""
	g_zxfer_property_action_desired_result=""
	case ${1:-} in
	create"$ZXFER_TAB"?*=*=*=* | set"$ZXFER_TAB"?*=*=*=* | inherit"$ZXFER_TAB"?*=*=*=*) ;;
	*) return 1 ;;
	esac
	l_action_row_item=${1#*"$ZXFER_TAB"}
	case $l_action_row_item in *"$ZXFER_TAB"* | *=*=*=*=*) return 1 ;; esac
	l_action_row_rest=${l_action_row_item#*=}
	g_zxfer_property_action_verb_result=${1%%"$ZXFER_TAB"*}
	g_zxfer_property_action_name_result=${l_action_row_item%%=*}
	g_zxfer_property_action_value_result=${l_action_row_rest%%=*}
	l_action_row_rest=${l_action_row_rest#*=}
	g_zxfer_property_action_source_result=${l_action_row_rest%%=*}
	g_zxfer_property_action_desired_result=${l_action_row_rest#*=}
}

# Purpose: Validate and load a complete action file in one pass before mutation.
# Usage: zxfer_load_property_plan FILE [batch]; rejects read failures, unknown
# or trailing records, missing end marker, and (in batch mode) create rows.
# After full validation, replays -U warnings, throws on error<TAB>3<TAB>PROP,
# publishes g_zxfer_property_plan_{actions,summary}_result, and emits -V views.
zxfer_load_property_plan() {
	g_zxfer_property_plan_actions_result=""
	g_zxfer_property_plan_summary_result=""
	l_load_plan_mode=${2:-}
	l_load_plan_complete=0
	l_load_plan_actions=0
	l_load_plan_views=0
	l_load_plan_overrides=0
	l_load_plan_action_rows=""
	l_load_plan_view_rows=""
	l_load_plan_warnings=""
	l_load_plan_error_prop=""
	{
		while IFS= read -r l_load_plan_row; do
			[ "$l_load_plan_complete" -eq 0 ] || return 1
			case $l_load_plan_row in
			"__ZXFER_PROPERTY_ACTIONS__") l_load_plan_complete=1 ;;
			create"$ZXFER_TAB"?*=*=*=* | set"$ZXFER_TAB"?*=*=*=* | inherit"$ZXFER_TAB"?*=*=*=*)
				[ -z "$l_load_plan_error_prop" ] || return 1
				zxfer_parse_property_action_row "$l_load_plan_row" || return 1
				[ "$l_load_plan_mode" != batch ] ||
					[ "$g_zxfer_property_action_verb_result" != create ] || return 1
				l_load_plan_actions=$((l_load_plan_actions + 1))
				[ "$g_zxfer_property_action_source_result" != override ] ||
					l_load_plan_overrides=$((l_load_plan_overrides + 1))
				l_load_plan_action_rows=${l_load_plan_action_rows:+$l_load_plan_action_rows$ZXFER_LF}$l_load_plan_row
				;;
			view"$ZXFER_TAB"?*=*)
				[ -z "$l_load_plan_error_prop" ] || return 1
				l_load_plan_views=1
				[ "${g_option_V_very_verbose:-0}" -ne 1 ] ||
					l_load_plan_view_rows=${l_load_plan_view_rows:+$l_load_plan_view_rows$ZXFER_LF}${l_load_plan_row#"view$ZXFER_TAB"}
				;;
			warn"$ZXFER_TAB"?*=*)
				l_load_plan_warn_item=${l_load_plan_row#"warn$ZXFER_TAB"}
				case $l_load_plan_warn_item in *"$ZXFER_TAB"* | *=*=*) return 1 ;; esac
				l_load_plan_warnings=${l_load_plan_warnings:+$l_load_plan_warnings$ZXFER_LF}$l_load_plan_warn_item
				;;
			"error${ZXFER_TAB}3${ZXFER_TAB}"?*)
				[ "$l_load_plan_actions" -eq 0 ] && [ "$l_load_plan_views" -eq 0 ] &&
					[ -z "$l_load_plan_error_prop" ] || return 1
				l_load_plan_error_prop=${l_load_plan_row#"error${ZXFER_TAB}3${ZXFER_TAB}"}
				case $l_load_plan_error_prop in *"$ZXFER_TAB"*) return 1 ;; esac
				;;
			*) return 1 ;;
			esac
		done
		[ -z "$l_load_plan_row" ] && [ "$l_load_plan_complete" -eq 1 ]
	} 2>/dev/null <"$1" || return 1

	if [ -n "$l_load_plan_warnings" ]; then
		zxfer_split_begin "$ZXFER_LF"
		# shellcheck disable=SC2086 # Newline-delimited encoded NAME=VAL warnings; noglob active.
		set -- $l_load_plan_warnings
		zxfer_split_end
		for l_load_plan_warn_item; do
			zxfer_decode_property_value "${l_load_plan_warn_item#*=}"
			zxfer_escape_report_value_into_result "$g_zxfer_decoded_property_value" || return 1
			zxfer_warn_stderr "Destination does not support property ${l_load_plan_warn_item%%=*}=$g_zxfer_escaped_report_value_result"
		done
	fi
	if [ -n "$l_load_plan_error_prop" ]; then
		zxfer_throw_error_with_usage "The property \"$l_load_plan_error_prop\" may only be set
at filesystem creation time. To modify this property
you will need to first destroy target filesystem."
		return 1
	fi
	g_zxfer_property_plan_actions_result=$l_load_plan_action_rows
	g_zxfer_property_plan_summary_result="$l_load_plan_actions $l_load_plan_overrides"
	if [ -n "$l_load_plan_view_rows" ]; then
		zxfer_split_begin "$ZXFER_LF"
		# shellcheck disable=SC2086 # Newline-delimited view rows; noglob active.
		set -- $l_load_plan_view_rows
		zxfer_split_end
		for l_load_plan_view_item; do
			zxfer_echoV_escaped "zxfer_transfer_properties ${l_load_plan_view_item%%=*}" "${l_load_plan_view_item#*=}"
		done
	fi
}

# Purpose: Build the current policy and endpoint fingerprint for batch property
# planning so any policy, verbosity, row-store, or root change invalidates
# previously prepared plans.
# Usage: zxfer_build_property_batch_plan_context; publishes
# g_zxfer_property_batch_plan_context_result and leaves the mapped destination
# root in g_zxfer_destination_dataset_result, or returns 1 without roots.
zxfer_build_property_batch_plan_context() {
	g_zxfer_property_batch_plan_context_result=""
	[ -n "${g_initial_source:-}" ] && [ -n "${g_destination:-}" ] || return 1
	zxfer_map_destination_dataset
	l_batch_ctx_unsup_fs=""
	l_batch_ctx_unsup_vol=""
	if [ "${g_option_U_skip_unsupported_properties:-0}" -eq 1 ]; then
		l_batch_ctx_unsup_fs=${g_zxfer_unsupported_filesystem_properties:-}
		l_batch_ctx_unsup_vol=${g_zxfer_unsupported_volume_properties:-}
	fi
	g_zxfer_property_batch_plan_context_result="${g_zxfer_property_row_dir:-}$ZXFER_LF$g_initial_source$ZXFER_LF$g_zxfer_destination_dataset_result$ZXFER_LF${g_option_P_transfer_property:-0}:${g_option_U_skip_unsupported_properties:-0}:${g_option_v_verbose:-0}:${g_option_V_very_verbose:-0}$ZXFER_LF${g_zxfer_property_readonly_policy:-}$ZXFER_LF${g_option_I_ignore_properties:-}$ZXFER_LF${g_zxfer_property_override_policy:-}$ZXFER_LF$l_batch_ctx_unsup_fs$ZXFER_LF$l_batch_ctx_unsup_vol"
}

# Purpose: Batch-plan existing prefetched (source_row, dest_row) pairs in one
# AWK invocation under umask 077, writing 0600 per-dataset plan files.
# Usage: zxfer_prepare_batch_property_plans; runs lazily once per destination
# cache iteration when >= 2 pairs exist. Sets state=1 and publishes
# g_zxfer_property_batch_plan_index on success, or state=2 for single fallback.
zxfer_prepare_batch_property_plans() {
	g_zxfer_property_batch_plan_state=2
	g_zxfer_property_batch_plan_index=""
	g_zxfer_property_batch_plan_context=""
	g_zxfer_property_batch_plan_file_result=""

	[ "${g_option_e_restore_property_mode:-0}" -eq 0 ] &&
		[ "${g_zxfer_source_property_tree_prefetch_state:-0}" -ne 2 ] &&
		[ "${g_zxfer_destination_property_tree_prefetch_state:-0}" -ne 2 ] || return 1
	case ${g_recursive_dest_list:-} in *"$ZXFER_LF"?*) ;; *) return 1 ;; esac
	if [ "${g_zxfer_source_property_tree_prefetch_state:-0}" -eq 0 ] &&
		[ -n "${g_zxfer_source_property_tree_prefetch_root:-}" ]; then
		zxfer_prefetch_recursive_normalized_properties source || return 1
	fi
	if [ "${g_zxfer_destination_property_tree_prefetch_state:-0}" -eq 0 ] &&
		[ -n "${g_zxfer_destination_property_tree_prefetch_root:-}" ]; then
		zxfer_prefetch_recursive_normalized_properties destination || return 1
	fi
	[ -n "${g_zxfer_property_row_dir:-}" ] || return 1
	case ${g_zxfer_source_property_table:-} in *"$ZXFER_TAB"*"$ZXFER_TAB"*) ;; *) return 1 ;; esac
	case ${g_zxfer_destination_property_table:-} in *"$ZXFER_TAB"*"$ZXFER_TAB"*) ;; *) return 1 ;; esac
	zxfer_build_property_batch_plan_context || return 1
	l_batch_prep_ctx=$g_zxfer_property_batch_plan_context_result
	l_batch_prep_dest_root=$g_zxfer_destination_dataset_result

	zxfer_stage_property_inputs \
		"override$ZXFER_TAB$g_zxfer_property_override_policy" \
		'__ZXFER_BATCH_SOURCE__' "$g_zxfer_source_property_table" \
		'__ZXFER_BATCH_DEST__' "$g_zxfer_destination_property_table" \
		'__ZXFER_BATCH_DEST_LIST__' "$g_recursive_dest_list" || return "$?"
	zxfer_ensure_runtime_artifact_file "${g_zxfer_property_batch_plan_base:-}" property-batch-plan || return "$?"
	g_zxfer_property_batch_plan_base=$g_zxfer_runtime_artifact_path_result

	# Create batch plan files 0600 inside the subshell without mutating parent umask.
	l_batch_prep_status=0
	l_batch_prep_output=$(umask 077 && zxfer_run_property_plan_awk batch "$l_batch_prep_dest_root") ||
		l_batch_prep_status=$?
	[ "$l_batch_prep_status" -eq 0 ] || return "$l_batch_prep_status"

	case $l_batch_prep_output in "" | "$ZXFER_LF"* | *"$ZXFER_LF$ZXFER_LF"*) return 1 ;; esac
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited batch index lines; noglob active.
	set -- $l_batch_prep_output
	zxfer_split_end
	l_batch_prep_complete=0
	l_batch_prep_index=""
	for l_batch_prep_line; do
		[ "$l_batch_prep_complete" -eq 0 ] || return 1
		case $l_batch_prep_line in
		"__ZXFER_PROPERTY_BATCH_PLAN__") l_batch_prep_complete=1 ;;
		*"$ZXFER_TAB"?*)
			case ${l_batch_prep_line%%"$ZXFER_TAB"*} in
			[0123456789]*:[abcdefghijklmnopqrstuvwxyz]*:[abcdefghijklmnopqrstuvwxyz]*) ;;
			*) return 1 ;;
			esac
			l_batch_prep_index=${l_batch_prep_index:+$l_batch_prep_index$ZXFER_LF}$l_batch_prep_line
			;;
		*) return 1 ;;
		esac
	done
	[ "$l_batch_prep_complete" -eq 1 ] || return 1
	[ -z "$l_batch_prep_index" ] ||
		g_zxfer_property_batch_plan_index=$ZXFER_LF$l_batch_prep_index$ZXFER_LF
	g_zxfer_property_batch_plan_context=$l_batch_prep_ctx
	g_zxfer_property_batch_plan_state=1
}

# Purpose: Consume a provenance- and policy-verified batch plan for SOURCE/DEST.
# Usage: zxfer_try_use_prepared_property_plan SOURCE DEST; lazily prepares the
# batch once per pass. Position 0 is a fileless no-op hit (summary "0 0").
# Publishes g_zxfer_property_plan_{actions,summary}_result and (when loaded)
# g_zxfer_property_batch_plan_file_result; throws on creation mismatch or
# corrupt matched file, or returns 1 to fall back to single-dataset planning.
zxfer_try_use_prepared_property_plan() {
	g_zxfer_property_batch_plan_file_result=""
	g_zxfer_property_plan_actions_result=""
	g_zxfer_property_plan_summary_result=""

	[ "${g_option_e_restore_property_mode:-0}" -eq 0 ] || return 1
	if [ "${g_zxfer_property_batch_plan_state:-0}" -eq 0 ]; then
		zxfer_prepare_batch_property_plans || return 1
	fi
	[ "${g_zxfer_property_batch_plan_state:-0}" -eq 1 ] &&
		[ -n "${g_zxfer_property_batch_plan_index:-}" ] &&
		[ -n "${g_zxfer_property_batch_plan_base:-}" ] || return 1

	zxfer_build_property_batch_plan_context || return 1
	[ "$g_zxfer_property_batch_plan_context_result" = "$g_zxfer_property_batch_plan_context" ] ||
		return 1
	zxfer_map_destination_dataset "$1"
	[ "$g_zxfer_destination_dataset_result" = "$2" ] || return 1

	zxfer_find_property_row "$g_zxfer_property_batch_plan_index" "$1" || return 1
	l_batch_use_pos=${g_zxfer_property_row_result%%:*}
	l_batch_use_rest=${g_zxfer_property_row_result#*:}
	zxfer_is_uint "$l_batch_use_pos" || return 1
	zxfer_find_property_row "${g_zxfer_source_property_table:-}" "$1" || return 1
	[ "$g_zxfer_property_row_result" = "${l_batch_use_rest%%:*}" ] || return 1
	zxfer_find_property_row "${g_zxfer_destination_property_table:-}" "$2" || return 1
	[ "$g_zxfer_property_row_result" = "${l_batch_use_rest#*:}" ] || return 1

	if [ "$l_batch_use_pos" = 0 ]; then
		[ "${g_option_V_very_verbose:-0}" -eq 0 ] || return 1
		g_zxfer_property_plan_summary_result="0 0"
		return 0
	fi
	l_batch_use_file=$g_zxfer_property_batch_plan_base.$l_batch_use_pos.p
	zxfer_load_property_plan "$l_batch_use_file" batch ||
		zxfer_throw_error "Failed to plan dataset properties."
	g_zxfer_property_batch_plan_file_result=$l_batch_use_file
}

# Purpose: Plan, validate, and load one dataset's property actions in memory.
# Usage: zxfer_plan_property_changes IS_INITIAL HAS_DESTINATION TYPE
# SOURCE_PVS DEST_PVS; reads run-wide -P/-o/-U/readonly/-I policy and publishes
# g_zxfer_property_plan_{actions,summary}_result (clearing both on failure).
zxfer_plan_property_changes() {
	g_zxfer_property_plan_actions_result=""
	g_zxfer_property_plan_summary_result=""
	[ "$#" -eq 5 ] || zxfer_throw_error "Failed to plan dataset properties."
	case $1:$2 in 0:0 | 0:1 | 1:0 | 1:1) ;; *) zxfer_throw_error "Failed to plan dataset properties." ;; esac
	zxfer_stage_property_inputs "source$ZXFER_TAB$4" \
		"override$ZXFER_TAB$g_zxfer_property_override_policy" "destination$ZXFER_TAB$5" ||
		zxfer_throw_error "Failed to stage property planner input." "$?"
	zxfer_ensure_runtime_artifact_file "${g_zxfer_property_plan_file:-}" property-plan ||
		zxfer_throw_error "Failed to plan dataset properties." "$?"
	g_zxfer_property_plan_file=$g_zxfer_runtime_artifact_path_result
	zxfer_write_runtime_artifact_file "$g_zxfer_property_plan_file" "" ||
		zxfer_throw_error "Failed to plan dataset properties." "$?"
	zxfer_run_property_plan_awk single "$1" "$2" "$3" ||
		zxfer_throw_error "Failed to plan dataset properties."
	zxfer_load_property_plan "$g_zxfer_property_plan_file" ||
		zxfer_throw_error "Failed to plan dataset properties."
}

################################################################################
# DESTINATION CREATE
################################################################################

# Purpose: Tell whether the current dataset's destination exists before its
# properties are planned.
# Usage: zxfer_property_destination_exists DESTINATION; returns 0 when the
# recursive destination list holds it or a live probe finds it (then noted in
# the existence cache and the list), and 1 when it is missing. Throws when
# the probe fails.
zxfer_property_destination_exists() {
	case "$ZXFER_LF${g_recursive_dest_list:-}$ZXFER_LF" in
	*"$ZXFER_LF$1$ZXFER_LF"*) return 0 ;;
	esac
	zxfer_destination_exists "$1" live || return 1
	zxfer_note_destination_dataset_exists "$1"
	return 0
}

# Purpose: Create a missing destination using its validated action rows.
# Usage: zxfer_create_destination_dataset ACTIONS IS_INITIAL TYPE VOLSIZE
# DESTINATION READONLY_CSV. Probe parents before creation; filter only child
# overrides actually supplied by that parent. -p must never carry properties.
zxfer_create_destination_dataset() {
	l_missing_actions=$1
	l_missing_initial=$2
	l_missing_type=$3
	l_missing_volsize=$4
	l_missing_dataset=$5
	l_missing_readonly=$6
	zxfer_echov "Creating destination filesystem \"$l_missing_dataset\" with specified properties."
	l_missing_parent_exists=""
	l_missing_parent=${l_missing_dataset%/*}
	if [ "$l_missing_parent" != "$l_missing_dataset" ]; then
		l_missing_parent_exists=0
		! zxfer_destination_exists "$l_missing_parent" || l_missing_parent_exists=1
	fi
	l_missing_action_count=${g_zxfer_property_plan_summary_result%% *}
	l_missing_override_count=${g_zxfer_property_plan_summary_result#* }
	if [ "$l_missing_initial" -eq 0 ] && [ "$l_missing_parent_exists" = 1 ] &&
		[ "$l_missing_override_count" -ne 0 ]; then
		zxfer_load_normalized_dataset_properties "$l_missing_parent" destination ||
			zxfer_throw_error "Failed to retrieve parent destination properties for [$l_missing_parent]${g_zxfer_property_error_result:+: }${g_zxfer_property_error_result:-.}" "$?"
		g_zxfer_property_plan_actions_result=$l_missing_actions
		zxfer_resolve_parent_property_plan "$g_zxfer_normalized_dataset_properties" "$l_missing_readonly" create ||
			zxfer_throw_error "Failed to filter child creation override properties." "$?"
		l_missing_actions=$g_zxfer_property_plan_actions_result
		l_missing_action_count=${g_zxfer_property_plan_summary_result%% *}
	fi
	zxfer_warn_missing_recursive_destination "$l_missing_dataset"
	l_missing_with_parents=no
	if [ "$l_missing_parent_exists" = 0 ]; then
		if [ "$l_missing_action_count" -ne 0 ]; then
			zxfer_execute_property_plan create "" filesystem "" "$l_missing_parent" yes ||
				zxfer_throw_error "Error when creating destination filesystem." "$?"
			zxfer_note_destination_dataset_exists "$l_missing_parent"
			zxfer_invalidate_destination_property_mutation_cache "$l_missing_parent"
		else
			l_missing_with_parents=yes
		fi
	fi
	zxfer_execute_property_plan create "$l_missing_actions" "$l_missing_type" "$l_missing_volsize" "$l_missing_dataset" "$l_missing_with_parents" ||
		zxfer_throw_error "Error when creating destination filesystem." "$?"
	zxfer_note_destination_dataset_exists "$l_missing_dataset"
	zxfer_invalidate_destination_property_mutation_cache "$l_missing_dataset"
}

################################################################################
# DESTINATION SET / INHERIT COMMANDS
################################################################################

# Purpose: Run one destination property verb (set or inherit) live.
# Usage: zxfer_run_destination_property_verb VERB ERROR_MESSAGE DESTINATION
# [ARG...]. Shows the rendered command under -v (keeping -T single-quote
# escapes intact unless a control byte requires report escaping), runs it, then
# invalidates cached destination rows. A failed run throws ERROR_MESSAGE with
# the failing status.
zxfer_run_destination_property_verb() {
	l_verb=$1
	l_verb_error_message=$2
	l_verb_destination=$3
	shift 3

	if [ "${g_option_v_verbose:-0}" -eq 1 ]; then
		l_verb_display=""
		if [ -z "${g_option_T_target_host:-}" ]; then
			if zxfer_render_command_for_report_into_result "" "$g_cmd_zfs" "$l_verb" "$@" "$l_verb_destination"; then
				l_verb_display=$g_zxfer_rendered_report_command_result
			fi
		elif zxfer_render_zfs_command_for_role destination "$l_verb" "$@" "$l_verb_destination"; then
			l_verb_display=$g_zxfer_shell_command_result
			# Skip escaping when no control byte is present so '\'' inside
			# rendered -T commands is not double-escaped.
			l_verb_needs_escape=0
			zxfer_lc_all_c_begin
			case $l_verb_display in *[![:print:]]*) l_verb_needs_escape=1 ;; esac
			zxfer_lc_all_c_end
			if [ "$l_verb_needs_escape" -eq 1 ]; then
				if zxfer_escape_report_value_into_result "$l_verb_display"; then
					l_verb_display=$g_zxfer_escaped_report_value_result
				else
					l_verb_display=""
				fi
			fi
		fi
		zxfer_echov "$l_verb_display"
	fi
	zxfer_run_destination_zfs_cmd "$l_verb" "$@" "$l_verb_destination" ||
		zxfer_throw_error "$l_verb_error_message" "$?"
	zxfer_invalidate_destination_property_mutation_cache "$l_verb_destination"
}

################################################################################
# CHILD INHERITANCE / APPLY
################################################################################

# Purpose: Resolve loaded action rows against PARENT_PVS in-shell (no awk fork
# or temp files).
# Usage: zxfer_resolve_parent_property_plan PARENT_PVS READONLY_CSV
# create|apply; filters PARENT_PVS against READONLY_CSV/-I, preserves sets
# before inherits, updates g_zxfer_property_plan_{actions,summary}_result, and
# prints -V adjusted lists inline for apply mode.
zxfer_resolve_parent_property_plan() {
	l_resolve_parent_pvs=$1
	l_resolve_readonly=$2
	l_resolve_mode=$3
	l_resolve_actions=${g_zxfer_property_plan_actions_result:-}
	g_zxfer_property_plan_actions_result=""
	g_zxfer_property_plan_summary_result=""

	case $l_resolve_mode in
	create) l_resolve_fixed=create ;;
	apply) l_resolve_fixed='set' ;;
	*) return 1 ;;
	esac

	# Pass 1: validate rows once, separate sets before inherits, pre-classify
	# fixed vs parent-dependent (?) rows, and collect needed parent names.
	l_resolve_sets=""
	l_resolve_inherits=""
	l_resolve_needed=","
	l_resolve_bad=0
	case $l_resolve_actions in
	"$ZXFER_LF"* | *"$ZXFER_LF" | *"$ZXFER_LF$ZXFER_LF"*) l_resolve_bad=1 ;;
	?*)
		zxfer_split_begin "$ZXFER_LF"
		# shellcheck disable=SC2086 # Newline-delimited action rows; noglob active.
		set -- $l_resolve_actions
		zxfer_split_end
		for l_resolve_row; do
			if ! zxfer_parse_property_action_row "$l_resolve_row"; then
				l_resolve_bad=1
				break
			fi
			case $l_resolve_mode:$g_zxfer_property_action_verb_result in
			create:create | apply:set | apply:inherit) ;;
			*)
				l_resolve_bad=1
				break
				;;
			esac
			l_resolve_tag='?'
			case ",$ZXFER_NONINHERITABLE_PROPERTIES," in
			*",$g_zxfer_property_action_name_result,"*) l_resolve_tag=$l_resolve_fixed ;;
			*)
				case $l_resolve_mode:$g_zxfer_property_action_verb_result:$g_zxfer_property_action_source_result in
				create:*:override) ;;
				create:*) l_resolve_tag=create ;;
				apply:set:local) l_resolve_tag='set' ;;
				apply:*:override)
					[ "$g_zxfer_property_action_desired_result" != "$g_zxfer_property_action_value_result" ] ||
						l_resolve_tag=inherit
					;;
				esac
				;;
			esac
			l_resolve_tagged=$l_resolve_tag$ZXFER_TAB${l_resolve_row#*"$ZXFER_TAB"}
			case $g_zxfer_property_action_verb_result in
			inherit) l_resolve_inherits=${l_resolve_inherits:+$l_resolve_inherits$ZXFER_LF}$l_resolve_tagged ;;
			*) l_resolve_sets=${l_resolve_sets:+$l_resolve_sets$ZXFER_LF}$l_resolve_tagged ;;
			esac
			case $l_resolve_tag:$l_resolve_needed in
			'?':*",$g_zxfer_property_action_name_result,"*) ;;
			'?'*) l_resolve_needed=$l_resolve_needed$g_zxfer_property_action_name_result, ;;
			esac
		done
		;;
	esac
	if [ "$l_resolve_bad" -ne 0 ]; then
		[ "$l_resolve_mode" != apply ] ||
			zxfer_throw_error "Failed to reconcile child property inheritance."
		return 1
	fi

	# Pass 2: one linear scan of parent_pvs for the first non-removed value of
	# each needed property name.
	l_resolve_parent_pairs=$ZXFER_LF
	if [ "$l_resolve_needed" != "," ] && [ -n "$l_resolve_parent_pvs" ]; then
		l_resolve_remove=",$l_resolve_readonly,${g_option_I_ignore_properties:-},"
		zxfer_split_begin ,
		# shellcheck disable=SC2086 # Comma-separated encoded property list; noglob active.
		set -- $l_resolve_parent_pvs
		zxfer_split_end
		for l_resolve_p_item; do
			l_resolve_p_name=${l_resolve_p_item%%=*}
			case $l_resolve_needed in *",$l_resolve_p_name,"*) ;; *) continue ;; esac
			case $l_resolve_remove in
			*",$l_resolve_p_name,"*)
				case $l_resolve_p_item in *=*=*) ;; *) continue ;; esac
				case ${l_resolve_p_item#*=*=} in override | override=*) ;; *) continue ;; esac
				;;
			esac
			l_resolve_p_val=""
			case $l_resolve_p_item in
			*=*)
				l_resolve_p_val=${l_resolve_p_item#*=}
				l_resolve_p_val=${l_resolve_p_val%%=*}
				;;
			esac
			case $l_resolve_p_val in *"$ZXFER_LF"*) ;; *)
				l_resolve_parent_pairs=$l_resolve_parent_pairs$l_resolve_p_name=$l_resolve_p_val$ZXFER_LF
				;;
			esac
			l_resolve_needed=${l_resolve_needed%%",$l_resolve_p_name,"*},${l_resolve_needed#*",$l_resolve_p_name,"}
			[ "$l_resolve_needed" != "," ] || break
		done
	fi

	# Pass 3: finalize pre-classified rows (sets before inherits) and collect
	# -V adjusted lists inline.
	l_resolve_ordered=$l_resolve_sets
	[ -z "$l_resolve_inherits" ] ||
		l_resolve_ordered=${l_resolve_ordered:+$l_resolve_ordered$ZXFER_LF}$l_resolve_inherits
	l_resolve_out_rows=""
	l_resolve_out_actions=0
	l_resolve_out_overrides=0
	l_resolve_adj_set=""
	l_resolve_adj_inherit=""
	if [ -n "$l_resolve_ordered" ]; then
		zxfer_split_begin "$ZXFER_LF"
		# shellcheck disable=SC2086 # Newline-delimited tagged rows; noglob active.
		set -- $l_resolve_ordered
		zxfer_split_end
		for l_resolve_row; do
			l_resolve_out_verb=${l_resolve_row%%"$ZXFER_TAB"*}
			l_resolve_item=${l_resolve_row#*"$ZXFER_TAB"}
			l_resolve_nv=${l_resolve_item%=*=*}
			if [ "$l_resolve_out_verb" = '?' ]; then
				case $l_resolve_parent_pairs in
				*"$ZXFER_LF$l_resolve_nv$ZXFER_LF"*)
					[ "$l_resolve_mode" != create ] || continue
					l_resolve_out_verb=inherit
					;;
				*) l_resolve_out_verb=$l_resolve_fixed ;;
				esac
			fi
			case $l_resolve_mode:${g_option_V_very_verbose:-0}:$l_resolve_out_verb in
			apply:1:set) l_resolve_adj_set=${l_resolve_adj_set:+$l_resolve_adj_set,}$l_resolve_nv ;;
			apply:1:*) l_resolve_adj_inherit=${l_resolve_adj_inherit:+$l_resolve_adj_inherit,}$l_resolve_nv ;;
			esac
			l_resolve_out_rows=${l_resolve_out_rows:+$l_resolve_out_rows$ZXFER_LF}$l_resolve_out_verb$ZXFER_TAB$l_resolve_item
			l_resolve_out_actions=$((l_resolve_out_actions + 1))
			case ${l_resolve_item#*=*=} in override=*) l_resolve_out_overrides=$((l_resolve_out_overrides + 1)) ;; esac
		done
	fi

	g_zxfer_property_plan_actions_result=$l_resolve_out_rows
	g_zxfer_property_plan_summary_result="$l_resolve_out_actions $l_resolve_out_overrides"
	if [ "$l_resolve_mode" = apply ] && [ "${g_option_V_very_verbose:-0}" -eq 1 ]; then
		zxfer_echoV_escaped "zxfer_transfer_properties adjusted child_set" "$l_resolve_adj_set"
		zxfer_echoV_escaped "zxfer_transfer_properties adjusted inherit" "$l_resolve_adj_inherit"
	fi
}

# Purpose: Execute validated action rows in one pass (decode each value once,
# build -v display lines, run batched set then ordered inherits, never eval).
# Usage: zxfer_execute_property_plan create|apply ACTIONS TYPE VOLSIZE DEST
# [yes|no]; empty ACTIONS allows property-free create or no-op apply.
zxfer_execute_property_plan() {
	case $1 in create | apply) ;; *) return 1 ;; esac
	l_exec_plan_mode=$1
	l_exec_plan_actions=$2
	l_exec_plan_type=$3
	l_exec_plan_size=$4
	l_exec_plan_dest=$5
	l_exec_plan_parents=${6:-no}
	l_exec_plan_inherits=""
	l_exec_plan_set_display=""
	l_exec_plan_inherit_display=""

	if [ "$l_exec_plan_mode" = create ]; then
		[ "$l_exec_plan_type" != volume ] || [ -n "$l_exec_plan_size" ] || return 1
		set -- create
		[ "$l_exec_plan_parents" != yes ] || set -- "$@" -p
		[ "$l_exec_plan_type" != volume ] || set -- "$@" -V "$l_exec_plan_size"
	else
		[ -n "$l_exec_plan_actions" ] || return 0
		set --
	fi

	if [ -n "$l_exec_plan_actions" ]; then
		while IFS= read -r l_exec_plan_row; do
			zxfer_parse_property_action_row "$l_exec_plan_row" || return 1
			l_exec_plan_name=$g_zxfer_property_action_name_result
			l_exec_plan_value=$g_zxfer_property_action_value_result
			case $l_exec_plan_mode,$g_zxfer_property_action_verb_result in
			create,create)
				[ "$l_exec_plan_parents" != yes ] || return 1
				zxfer_decode_property_value "$l_exec_plan_value"
				set -- "$@" -o "$l_exec_plan_name=$g_zxfer_decoded_property_value"
				;;
			apply,set)
				zxfer_decode_property_value "$l_exec_plan_value"
				set -- "$@" "$l_exec_plan_name=$g_zxfer_decoded_property_value"
				[ "${g_option_v_verbose:-0}" -ne 1 ] ||
					l_exec_plan_set_display=${l_exec_plan_set_display:+$l_exec_plan_set_display,}$l_exec_plan_name=$g_zxfer_decoded_property_value
				;;
			apply,inherit)
				l_exec_plan_inherits=${l_exec_plan_inherits:+$l_exec_plan_inherits$ZXFER_LF}$l_exec_plan_name
				if [ "${g_option_v_verbose:-0}" -eq 1 ]; then
					zxfer_decode_property_value "$l_exec_plan_value"
					l_exec_plan_inherit_display=${l_exec_plan_inherit_display:+$l_exec_plan_inherit_display,}$l_exec_plan_name=$g_zxfer_decoded_property_value
				fi
				;;
			*) return 1 ;;
			esac
		done <<EOF
$l_exec_plan_actions
EOF
	fi

	if [ "$l_exec_plan_mode" = create ]; then
		zxfer_run_destination_zfs_cmd "$@" "$l_exec_plan_dest"
		return "$?"
	fi
	[ "$#" -gt 0 ] || [ -n "$l_exec_plan_inherits" ] || return 0
	if [ "${g_option_v_verbose:-0}" -eq 1 ]; then
		zxfer_echov "Setting properties/sources on destination filesystem \"$l_exec_plan_dest\"."
		if [ -n "$l_exec_plan_set_display" ]; then
			zxfer_escape_report_value_into_result "$l_exec_plan_set_display"
			zxfer_echov "Property set list: $g_zxfer_escaped_report_value_result"
		fi
		if [ -n "$l_exec_plan_inherit_display" ]; then
			zxfer_escape_report_value_into_result "$l_exec_plan_inherit_display"
			zxfer_echov "Property inherit list: $g_zxfer_escaped_report_value_result"
		fi
	fi
	[ "$#" -eq 0 ] || zxfer_run_destination_property_verb set \
		"Error when setting properties on destination filesystem." "$l_exec_plan_dest" "$@"
	[ -n "$l_exec_plan_inherits" ] || return 0
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited property names; noglob active.
	set -- $l_exec_plan_inherits
	zxfer_split_end
	for l_exec_plan_inherit_name; do
		case $l_exec_plan_inherit_name in
		-*) set -- -- "$l_exec_plan_inherit_name" ;;
		*) set -- "$l_exec_plan_inherit_name" ;;
		esac
		zxfer_run_destination_property_verb inherit \
			"Error when inheriting properties on destination filesystem." \
			"$l_exec_plan_dest" "$@" </dev/null
	done
}

################################################################################
# TOP-LEVEL PROPERTY TRANSFER
################################################################################

# Purpose: Reconcile one dataset's properties (checking batch plans first for
# existing non-(-e) destinations while preserving initial-source -o checks),
# create or apply sets/inherits with in-shell child resolution, and buffer -k.
# Usage: zxfer_transfer_properties SOURCE, after policy preparation; reads
# g_initial_source, g_actual_dest, and g_recursive_dest_list. Owns l_transfer_*
# views: raw is reserved for -k, effective is the restored/backfilled input.
zxfer_transfer_properties() {
	zxfer_set_failure_stage "property transfer"
	zxfer_echoV "zxfer_transfer_properties: $1"
	zxfer_echoV "initial_source: $g_initial_source"

	l_transfer_source=$1
	l_transfer_is_initial_source=0
	[ "$g_initial_source" != "$l_transfer_source" ] || l_transfer_is_initial_source=1
	l_transfer_raw_pvs=""
	l_transfer_destination_exists=0
	l_transfer_batch_eligible=0
	if [ "$g_option_e_restore_property_mode" -eq 0 ]; then
		case "$ZXFER_LF${g_recursive_dest_list:-}$ZXFER_LF" in
		*"$ZXFER_LF$g_actual_dest$ZXFER_LF"*) l_transfer_batch_eligible=1 ;;
		esac
	fi

	# Pre-read batch fast path for existing non-(-e) destinations when -k is
	# inactive and no initial-source -o check must precede destination reads.
	if [ "$l_transfer_batch_eligible" -eq 1 ] &&
		[ "${g_option_k_backup_property_mode:-0}" -eq 0 ] &&
		{ [ "$l_transfer_is_initial_source" -eq 0 ] ||
			[ -z "${g_zxfer_property_override_policy:-}" ]; }; then
		l_transfer_batch_eligible=0
		! zxfer_try_use_prepared_property_plan "$l_transfer_source" "$g_actual_dest" ||
			l_transfer_destination_exists=1
	fi

	if [ "$l_transfer_destination_exists" -eq 0 ]; then
		# Source properties, create-time metadata, and required-property
		# backfill for both the raw (-k) and effective (apply) views.
		zxfer_load_normalized_dataset_properties "$l_transfer_source" source ||
			zxfer_throw_error "${g_zxfer_property_error_result:-Failed to retrieve source properties for [$l_transfer_source].}" "$?"
		l_transfer_raw_pvs=$g_zxfer_normalized_dataset_properties
		if [ "$g_option_e_restore_property_mode" -eq 1 ]; then
			zxfer_require_restored_backup_properties "$l_transfer_source" "$g_actual_dest"
			l_transfer_restored_pvs=$g_zxfer_property_row_payload_result
		fi
		zxfer_get_validated_source_dataset_create_metadata "$l_transfer_source" "$l_transfer_raw_pvs" ||
			zxfer_throw_error "$g_zxfer_property_error_result" "$?"
		l_transfer_source_dstype=$g_zxfer_source_dataset_type_result
		l_transfer_source_volsize=$g_zxfer_source_volume_size_result
		l_transfer_must_create_properties=$ZXFER_REQUIRED_CREATION_PROPERTIES
		[ "$l_transfer_source_dstype" != volume ] || l_transfer_must_create_properties=""
		l_transfer_src_backfilled=0
		zxfer_backfill_required_properties "$l_transfer_source" "$l_transfer_raw_pvs" \
			"$l_transfer_must_create_properties" source ||
			zxfer_throw_error "$g_zxfer_property_error_result" "$?"
		[ "$g_zxfer_required_properties_result" = "$l_transfer_raw_pvs" ] ||
			l_transfer_src_backfilled=1
		l_transfer_raw_pvs=$g_zxfer_required_properties_result
		l_transfer_effective_pvs=$l_transfer_raw_pvs
		if [ "$g_option_e_restore_property_mode" -eq 1 ]; then
			zxfer_backfill_required_properties "$l_transfer_source" "$l_transfer_restored_pvs" \
				"$l_transfer_must_create_properties" source "$l_transfer_raw_pvs" ||
				zxfer_throw_error "$g_zxfer_property_error_result" "$?"
			l_transfer_effective_pvs=$g_zxfer_required_properties_result
		fi

		# The initial source must hold every -o property before any destination
		# property changes (-d may already have destroyed destination-only snaps).
		[ "$l_transfer_is_initial_source" -ne 1 ] ||
			zxfer_check_override_properties_on_source "$g_zxfer_property_override_policy" \
				"$l_transfer_effective_pvs"

		# For -k or initial-source -o runs, check the batch plan before
		# reading dest_pvs once source validation has passed.
		if [ "$l_transfer_batch_eligible" -eq 1 ] && [ "$l_transfer_src_backfilled" -eq 0 ] &&
			zxfer_try_use_prepared_property_plan "$l_transfer_source" "$g_actual_dest"; then
			l_transfer_destination_exists=1
		else
			l_transfer_destination_pvs=""
			if zxfer_property_destination_exists "$g_actual_dest"; then
				l_transfer_destination_exists=1
				zxfer_load_normalized_dataset_properties "$g_actual_dest" destination ||
					zxfer_throw_error "Failed to retrieve destination properties for [$g_actual_dest]${g_zxfer_property_error_result:+: }${g_zxfer_property_error_result:-.}" "$?"
				zxfer_backfill_required_properties "$g_actual_dest" "$g_zxfer_normalized_dataset_properties" \
					"$l_transfer_must_create_properties" destination ||
					zxfer_throw_error "$g_zxfer_property_error_result" "$?"
				l_transfer_destination_pvs=$g_zxfer_required_properties_result
			fi
			zxfer_plan_property_changes "$l_transfer_is_initial_source" "$l_transfer_destination_exists" \
				"$l_transfer_source_dstype" "$l_transfer_effective_pvs" "$l_transfer_destination_pvs"
		fi
	fi

	l_transfer_action_count=${g_zxfer_property_plan_summary_result%% *}
	if [ "$l_transfer_destination_exists" -eq 0 ]; then
		zxfer_create_destination_dataset "$g_zxfer_property_plan_actions_result" "$l_transfer_is_initial_source" \
			"$l_transfer_source_dstype" "$l_transfer_source_volsize" "$g_actual_dest" "$g_zxfer_property_readonly_policy"
	else
		if [ "$l_transfer_is_initial_source" -eq 0 ] && [ "$l_transfer_action_count" -ne 0 ]; then
			l_transfer_parent=${g_actual_dest%/*}
			if [ "$l_transfer_parent" != "$g_actual_dest" ] &&
				zxfer_destination_exists "$l_transfer_parent"; then
				zxfer_load_normalized_dataset_properties "$l_transfer_parent" destination ||
					zxfer_throw_error "Failed to reconcile inherited child properties for destination [$g_actual_dest]." "$?"
				[ "$g_zxfer_normalized_dataset_properties_cache_hit" -ne 0 ] ||
					g_zxfer_profile_parent_destination_property_reads=$((g_zxfer_profile_parent_destination_property_reads + 1))
				zxfer_resolve_parent_property_plan "$g_zxfer_normalized_dataset_properties" "$g_zxfer_property_readonly_policy" apply ||
					zxfer_throw_error "Failed to reconcile inherited child properties for destination [$g_actual_dest]." "$?"
				l_transfer_action_count=${g_zxfer_property_plan_summary_result%% *}
			fi
		fi
		[ "$l_transfer_action_count" -eq 0 ] ||
			zxfer_execute_property_plan apply "$g_zxfer_property_plan_actions_result" "" "" "$g_actual_dest" ||
			zxfer_throw_error "Failed to read dataset property plan." "$?"
	fi
	zxfer_capture_backup_metadata_for_completed_transfer "$l_transfer_source" "$l_transfer_raw_pvs"
}
