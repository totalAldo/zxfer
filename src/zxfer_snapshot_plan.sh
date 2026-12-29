#!/bin/sh
# BSD HEADER START
# This file is part of zxfer project.

# Copyright (c) 2024-2027 Aldo Gonzalez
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
# SNAPSHOT PLAN: PASS PLANS / DELETES / DIVERGENCE / LIVE RE-PLAN
################################################################################

# Module contract:
# owns globals: the per-dataset plan published for replication
#   (g_last_common_snap, g_src_snapshot_transfer_first,
#   g_src_snapshot_transfer_final, g_dest_has_snapshots, g_zxfer_transfer_plan_file),
#   written only by zxfer_publish_snapshot_transfer_plan, the delete/rollback
#   markers (g_did_delete_dest_snapshots, g_deleted_dest_newer_snapshots), the
#   g_zxfer_plan_* results of zxfer_plan_dataset_snapshots, the run-scoped
#   scratch files g_zxfer_snapshot_plan_file, g_zxfer_snapshot_recheck_file,
#   g_zxfer_snapshot_creation_file and g_zxfer_snapshot_plan_base, immutable
#   pass plan provenance (g_zxfer_snapshot_plan_pass), the delete-plan manifest
#   and lazy creation-time cache (g_zxfer_snapshot_delete_plans,
#   g_zxfer_snapshot_creation_cache, g_zxfer_snapshot_creation_cache_key,
#   g_zxfer_snapshot_creation_epoch_result, g_zxfer_grandfather_now_epoch), and
#   the divergence contract (g_zxfer_diverged_snapshot_count,
#   g_zxfer_diverged_snapshot_examples,
#   g_zxfer_diverged_snapshot_examples_result,
#   g_zxfer_diverged_converged_datasets,
#   g_zxfer_diverged_converged_marker_source and
#   g_zxfer_diverged_converged_marker_position).
# reads globals: g_actual_dest (the dataset being planned), g_cmd_awk,
#   g_initial_source, g_option_d_delete_destination_snapshots,
#   g_option_F_force_rollback, g_option_g_grandfather_protection, verbosity,
#   g_zxfer_snapshot_discovery_generation, and discovery's snapshot record files.
# mutates caches: per-plan .p.c creation rows and pass-scoped -g clock
#   (cleared with pass plans and on session reset; only for preflight).
#   After a destroy
#   g_did_delete_dest_snapshots tells replication to mark the pass as having
#   done work.
# returns via stdout: creation-date display text, divergence examples and
#   verbose transfer skip reasons; plans and destroy targets use owned state.
#
# Replication prepares the pass plans once in a single awk pass, loads each
# with zxfer_inspect_delete_snap, lazily batches `zfs get -H -o name,value -p
# creation` only for plans with deletions, refreshes the current dataset's
# creation times before destroy (and the clock under -g), re-plans a dataset whose -d
# destroy ran with zxfer_reconcile_live_destination_snapshot_state before its
# send, and records a seed receive as the new anchor through
# zxfer_publish_snapshot_transfer_plan.

# Purpose: Forget the prepared plans and their creation-time and -g caches.
# Usage: zxfer_forget_snapshot_plans; the planner then reads the whole
# record files directly until the next preparation.
zxfer_forget_snapshot_plans() {
	g_zxfer_snapshot_plan_pass=""
	g_zxfer_snapshot_delete_plans=""
	g_zxfer_snapshot_creation_cache=""
	g_zxfer_snapshot_creation_cache_key=""
	g_zxfer_snapshot_creation_epoch_result=""
	g_zxfer_grandfather_now_epoch=""
}

# Purpose: Reset all snapshot plan, pass, delete, divergence, and scratch
# state for a new session.
# Usage: zxfer_reset_snapshot_plan_session_state, from session initialization
# and test resets.
zxfer_reset_snapshot_plan_session_state() {
	g_zxfer_snapshot_plan_file=""
	g_zxfer_snapshot_recheck_file=""
	g_zxfer_snapshot_creation_file=""
	g_zxfer_snapshot_plan_base=""
	zxfer_forget_snapshot_plans
	zxfer_publish_snapshot_transfer_plan "" "" "" 0 ""
	g_did_delete_dest_snapshots=0
	g_deleted_dest_newer_snapshots=0
	g_zxfer_plan_common_snapshot=""
	g_zxfer_plan_transfer_first=""
	g_zxfer_plan_transfer_final=""
	g_zxfer_plan_dest_has_snapshots=0
	g_zxfer_plan_file=""
	g_zxfer_plan_destroy_target=""
	g_zxfer_plan_source_count=0
	# Per-dataset divergence scratch and the run-level "diverged and
	# converged this run" markers read by post-receive verification.
	g_zxfer_diverged_snapshot_count=0
	g_zxfer_diverged_snapshot_examples=""
	g_zxfer_diverged_snapshot_examples_result=""
	g_zxfer_diverged_converged_datasets=""
	g_zxfer_diverged_converged_marker_source=""
	g_zxfer_diverged_converged_marker_position=""
}

# Purpose: Publish the current dataset's transfer range and exact eligibility.
# Usage: zxfer_publish_snapshot_transfer_plan COMMON FIRST FINAL 0|1 PLAN_FILE.
# Records include the GUID. PLAN_FILE retains the original common/send records
# for exact live-anchor membership checks; it must survive other datasets'
# receive verification. Only this function writes the active transfer state.
zxfer_publish_snapshot_transfer_plan() {
	case ${4:-0} in
	0 | 1) ;;
	*) return 2 ;;
	esac
	g_last_common_snap=${1:-}
	g_src_snapshot_transfer_first=${2:-}
	g_src_snapshot_transfer_final=${3:-}
	g_dest_has_snapshots=$4
	g_zxfer_transfer_plan_file=${5:-}
}

# Single-pass planner for both pass-level batch preparation and single-dataset /
# live-recheck planning. Operands: "side=list - side=destination DEST_FILE
# side=source SOURCE_FILE". Stdin carries "POSITION<TAB>SOURCE" rows; inputs
# arrive through ENVIRON so awk -v never interprets backslash escapes.
# Destination records are "dataset@snapshot<TAB>guid" (arrival order); source
# records are "dataset@snapshot<TAB>guid" (oldest first in creation order). In
# END, each queued dataset is planned iterating destination rows in arrival
# order and source rows in reverse (newest first), keeping <=1 output file open
# at a time with checked close(). Even empty plans and deferred identity
# failures carry the discovery generation and the source/destination pair.
# A shorter queue can leave a numbered file from an earlier pass on disk.
# Identity requires name AND guid. Exact common/send records stay file-backed
# (newest-first), deletes stay in destination order ("delete<TAB>PATH"). The
# fixed-order summary block ends with __ZXFER_SNAPSHOT_PLAN__ so truncated
# output fails closed. For -g preflight, stdout emits one delete-manifest
# row ("PLAN_FILE<TAB>HAS_DIVERGED<TAB>COMMON_DEST") per dataset with
# planned deletes so creation times are queried lazily only when needed.
# Under -d, only datasets with planned deletes and source snapshots need a
# BASE.POSITION.s file. Its first row identifies the generation, pair and
# count. Live comparisons read it as side=slice, preserving the older rows
# needed to detect divergence even before the common snapshot.
# Invalid identity emits "error<TAB>3" without a summary: batch preparation
# continues to later datasets; single-dataset planning exits 3 immediately.
# shellcheck disable=SC2016 # awk reads literal fields and ENVIRON.
ZXFER_SNAPSHOT_PLAN_AWK='
BEGIN {
	initial_source = ENVIRON["ZXFER_AWK_INITIAL_SOURCE"]
	destination_root = ENVIRON["ZXFER_AWK_DESTINATION_ROOT"]
	root_length = length(destination_root)
	base = ENVIRON["ZXFER_AWK_PLAN_BASE"]
	single_plan_file = ENVIRON["ZXFER_AWK_PLAN_FILE"]
	plan_verbose = (ENVIRON["ZXFER_AWK_PLAN_VERBOSE"] == "1")
}
side == "list" {
	tab = index($0, "\t")
	src = substr($0, tab + 1)
	# Only the sequential number generated here can enter a plan filename.
	if ($0 != (queue_count + 1) "\t" src || src == "" || index(src, "\t") || (src in key) ||
	    (src != initial_source && index(src, initial_source "/") != 1))
		exit 1
	key[src] = ++queue_count
	queue_source[queue_count] = src
	next
}
side == "slice" && FNR == 1 {
	slice_header = $0
	next
}
{
	at = index($0, "@")
	if (at < 2)
		next
	dataset = substr($0, 1, at - 1)
}
side == "destination" {
	if (dataset == destination_root)
		dataset = initial_source
	else if (substr(dataset, 1, root_length + 1) == destination_root "/")
		dataset = initial_source substr(dataset, root_length + 1)
	else
		next
	if (dataset in key) {
		pos = key[dataset]
		dst_rec[pos, ++dst_n[pos]] = $0
	}
	next
}
dataset in key {
	pos = key[dataset]
	src_rec[pos, ++src_n[pos]] = $0
}
function plan_reset(    i) {
	for (i in destination_path) delete destination_path[i]
	for (i in destination_id) delete destination_id[i]
	for (i in seen_on_source) delete seen_on_source[i]
	for (i in destination_guid) delete destination_guid[i]
	destination_count = source_count = missing_guid = diverged_count = 0
	first = final = common_dest = plan_target = ""
}
function plan_record(record, role,    at, tail, tab, name, guid, next_at, identity, shared, snap_path) {
	if (missing_guid) return
	at = index(record, "@")
	if (at < 2) {
		missing_guid = 1
		return
	}
	tail = substr(record, at + 1)
	# Keep the original -F@ field interpretation for malformed input too.
	next_at = index(tail, "@")
	if (next_at) tail = substr(tail, 1, next_at - 1)
	tab = index(tail, "\t")
	if (tab < 2 || tab == length(tail)) {
		missing_guid = 1
		return
	}
	name = substr(tail, 1, tab - 1)
	guid = substr(tail, tab + 1)
	identity = name "\t" guid
	# Destination rows arrive first. Mark exact matches even past the anchor,
	# so older shared snapshots are retained when computing deletions.
	if (role == "destination") {
		snap_path = substr(record, 1, at) name
		destination_count++
		destination_path[destination_count] = snap_path
		destination_id[destination_count] = identity
		seen_on_source[identity] = 0
		destination_guid[name] = guid
		return
	}
	source_count++
	shared = (identity in seen_on_source)
	if (shared) seen_on_source[identity] = 1
	if ((name in destination_guid) && destination_guid[name] != guid) {
		diverged_count++
		if (diverged_count <= 3)
			print "diverged\t" name "\t" guid "\t" destination_guid[name] > plan_file
	}
	if (common_dest != "") {
		# Missing identities before the anchor are discovery differences, but
		# outside the incremental send range. Retain reasons only under -v.
		if (plan_verbose && !shared)
			print "skip\tbefore_common\t" record > plan_file
		return
	}
	if (shared) {
		common_dest = plan_dest "@" name
		print "common\t" record > plan_file
		return
	}
	# Source records are walked newest first. Keep endpoints in memory and exact
	# pending identities on disk, without an array or a shell payload copy.
	if (final == "") final = record
	first = record
	print "send\t" record > plan_file
}
function plan_finish(    i, at) {
	if (missing_guid) {
		print "error\t3" > plan_file
		return 3
	}
	for (i = 1; i <= destination_count; i++)
		if (!seen_on_source[destination_id[i]])
			print "delete\t" destination_path[i] > plan_file
	# Preserve the old reverse delete-list order in the single destroy argv.
	for (i = destination_count; i >= 1; i--)
		if (!seen_on_source[destination_id[i]]) {
			at = index(destination_path[i], "@")
			if (plan_target == "") plan_target = substr(destination_path[i], 1, at)
			else plan_target = plan_target ","
			plan_target = plan_target substr(destination_path[i], at + 1)
		}
	print "__ZXFER_SNAPSHOT_SUMMARY__" > plan_file
	print first ORS final ORS plan_target > plan_file
	print (destination_count > 0 ? 1 : 0) ORS (source_count + 0) ORS (diverged_count + 0) > plan_file
	print "__ZXFER_SNAPSHOT_PLAN__" > plan_file
	return 0
}
function plan_dataset(pos, target_file,    i, k, dn, sn, status, slice_file) {
	plan_reset()
	plan_file = target_file
	plan_dest = destination_root substr(queue_source[pos], length(initial_source) + 1)
	print "dataset\t" generation "\t" queue_source[pos] "\t" plan_dest > plan_file
	dn = dst_n[pos] + 0
	for (i = 1; i <= dn; i++) {
		plan_record(dst_rec[pos, i], "destination")
		delete dst_rec[pos, i]
	}
	sn = src_n[pos] + 0
	for (k = sn; k >= 1; k--)
		plan_record(src_rec[pos, k], "source")
	status = plan_finish()
	if (close(plan_file) != 0)
		return 2
	if (deleting && status == 0 && sn && plan_target != "") {
		slice_file = base "." pos ".s"
		print "dataset\t" generation "\t" queue_source[pos] "\t" plan_dest "\t" sn > slice_file
		for (i = 1; i <= sn; i++)
			print src_rec[pos, i] > slice_file
		if (close(slice_file) != 0)
			return 2
	}
	for (i = 1; i <= sn; i++) delete src_rec[pos, i]
	return status
}
END {
	if (side == "slice" && (!src_n[1] || FNR != src_n[1] + 1 ||
	    slice_header != "dataset\t" generation "\t" initial_source "\t" destination_root "\t" src_n[1]))
		exit 1
	for (pos = 1; pos <= queue_count; pos++) {
		target_file = (single_plan_file != "") ? single_plan_file : (base "." pos ".p")
		rc = plan_dataset(pos, target_file)
		if (rc == 2 || (single_plan_file != "" && rc != 0))
			exit rc
		if (preflight && single_plan_file == "" && rc == 0 && plan_target != "") {
			# Reserve a private creation table and discard any prior pass.
			creation_file = target_file ".c"
			printf "%s", "" > creation_file
			if (close(creation_file) != 0) exit 2
			print target_file "\t" (diverged_count > 0 ? 1 : 0) "\t" common_dest
		}
	}
}'

# Purpose: Prepare all pass snapshot plans in one single-pass awk traversal.
# Usage: zxfer_prepare_snapshot_plans LIST, with "POSITION<TAB>SOURCE" rows.
# Writes 0600 BASE.POSITION.p plans directly from discovery's record files
# (source oldest first, destination in listing order), retains the source
# histories needed by live -d rechecks in BASE.POSITION.s, and for -g reserves
# empty BASE.POSITION.p.c tables and captures the delete-plan manifest in
# g_zxfer_snapshot_delete_plans. A malformed identity is
# stored as error 3, reported only when that dataset is inspected. File/stage
# failures return their original status and publish no prepared plans.
# Without readable input or listed datasets, publish nothing; direct planning
# then reads and diagnoses the original record files as before.
zxfer_prepare_snapshot_plans() {
	zxfer_forget_snapshot_plans
	[ -n "$1" ] && [ -r "${g_zxfer_source_snapshot_record_cache_file:-}" ] &&
		[ -r "${g_zxfer_destination_snapshot_record_cache_file:-}" ] || return 0
	zxfer_ensure_runtime_artifact_file "${g_zxfer_snapshot_plan_base:-}" \
		zxfer-snapshot-plans || return "$?"
	g_zxfer_snapshot_plan_base=$g_zxfer_runtime_artifact_path_result

	# Names travel through the environment: awk -v would reinterpret
	# backslash escapes. Export in the umask subshell so stubs on FreeBSD sh
	# and ksh93 also observe them.
	zxfer_map_destination_dataset
	l_pass_delete_plans=$(
		umask 077 || exit "$?"
		ZXFER_AWK_INITIAL_SOURCE=$g_initial_source
		ZXFER_AWK_DESTINATION_ROOT=$g_zxfer_destination_dataset_result
		ZXFER_AWK_PLAN_BASE=$g_zxfer_snapshot_plan_base
		ZXFER_AWK_PLAN_FILE=""
		ZXFER_AWK_PLAN_VERBOSE=${g_option_v_verbose:-0}
		export ZXFER_AWK_INITIAL_SOURCE ZXFER_AWK_DESTINATION_ROOT \
			ZXFER_AWK_PLAN_BASE ZXFER_AWK_PLAN_FILE ZXFER_AWK_PLAN_VERBOSE
		"${g_cmd_awk:-awk}" "$ZXFER_SNAPSHOT_PLAN_AWK" \
			deleting="${g_option_d_delete_destination_snapshots:-0}" \
			preflight="${g_option_g_grandfather_protection:+1}" \
			generation="${g_zxfer_snapshot_discovery_generation:-0}" side=list - \
			side=destination "$g_zxfer_destination_snapshot_record_cache_file" \
			side=source "$g_zxfer_source_snapshot_record_cache_file" <<EOF
$1
EOF
	) || return "$?"
	g_zxfer_snapshot_plan_pass="$g_zxfer_source_snapshot_record_cache_file
$g_zxfer_destination_snapshot_record_cache_file
${g_zxfer_snapshot_discovery_generation:-0}"
	g_zxfer_snapshot_delete_plans=$l_pass_delete_plans
}

# Purpose: Reject plans and creation times from a previous discovery, even
# when the next pass rewrites the same record files.
# Usage: zxfer_snapshot_plans_are_current
zxfer_snapshot_plans_are_current() {
	[ "${g_zxfer_snapshot_plan_pass:-}" = "${g_zxfer_source_snapshot_record_cache_file:-}
${g_zxfer_destination_snapshot_record_cache_file:-}
${g_zxfer_snapshot_discovery_generation:-0}" ]
}

# Purpose: Verify the generation and dataset pair before reading the summary.
# Usage: zxfer_load_snapshot_plan_summary SOURCE DEST <PLAN_FILE
# Returns: 0 for a complete summary, 3 for missing GUIDs, 1 for unreadable or
# incomplete output. Reads whole lines so empty endpoints and literal tabs
# survive; no awk or shell evaluation is needed. Active state is never written.
zxfer_load_snapshot_plan_summary() {
	IFS= read -r l_plan_summary_row &&
		[ "$l_plan_summary_row" = "dataset$ZXFER_TAB${g_zxfer_snapshot_discovery_generation:-0}$ZXFER_TAB$1$ZXFER_TAB$2" ] || return 1
	while IFS= read -r l_plan_summary_row; do
		case $l_plan_summary_row in
		"common$ZXFER_TAB"*) g_zxfer_plan_common_snapshot=${l_plan_summary_row#"common$ZXFER_TAB"} ;;
		"diverged$ZXFER_TAB"*)
			g_zxfer_diverged_snapshot_examples=${g_zxfer_diverged_snapshot_examples:+$g_zxfer_diverged_snapshot_examples$ZXFER_LF}${l_plan_summary_row#"diverged$ZXFER_TAB"}
			;;
		"error${ZXFER_TAB}3") return 3 ;;
		"error$ZXFER_TAB"*) return 1 ;;
		__ZXFER_SNAPSHOT_SUMMARY__)
			IFS= read -r g_zxfer_plan_transfer_first &&
				IFS= read -r g_zxfer_plan_transfer_final &&
				IFS= read -r g_zxfer_plan_destroy_target &&
				IFS= read -r g_zxfer_plan_dest_has_snapshots &&
				IFS= read -r g_zxfer_plan_source_count &&
				IFS= read -r g_zxfer_diverged_snapshot_count &&
				IFS= read -r l_plan_summary_row &&
				[ "$l_plan_summary_row" = __ZXFER_SNAPSHOT_PLAN__ ] &&
				zxfer_is_uint "$g_zxfer_plan_source_count" &&
				zxfer_is_uint "$g_zxfer_diverged_snapshot_count" || return 1
			case $g_zxfer_plan_dest_has_snapshots in 0 | 1) ;; *) return 1 ;; esac
			case $g_zxfer_plan_destroy_target in
			"" | "$2@"?*) ;;
			*) return 1 ;;
			esac
			# The completion marker must end the file, including any partial row.
			l_plan_summary_row=""
			if IFS= read -r l_plan_summary_row || [ -n "$l_plan_summary_row" ]; then
				return 1
			fi
			return 0
			;;
		esac
	done
	return 1
}

# Purpose: Load one prepared plan, or plan a live/direct dataset with the same
# single-pass awk planner.
# Usage: zxfer_plan_dataset_snapshots SOURCE DEST [DEST_RECORD_FILE [POSITION]].
# A position selects a prepared plan only for the current discovery. An
# explicit destination file always triggers a live re-plan. Supply its -d
# position to read just that source history. Without a position read the
# whole record files. Publishes common/first/final records, destination
# presence, source count, destroy target, checked plan path, and capped
# divergence summary. Active transfer state is separate. Two reusable scratch
# files keep even a direct caller's active plan intact during another receive's
# verification. Aborts with the original status on invalid identity or
# incomplete output.
zxfer_plan_dataset_snapshots() {
	l_plan_source=$1
	l_plan_dest=$2
	l_plan_source_file=${g_zxfer_source_snapshot_record_cache_file:-}
	l_plan_dest_file=${3:-${g_zxfer_destination_snapshot_record_cache_file:-}}
	l_plan_source_side=source
	l_plan_prepared=""
	if zxfer_is_uint "${4:-}" && zxfer_snapshot_plans_are_current; then
		if [ -z "${3:-}" ]; then
			l_plan_prepared=$g_zxfer_snapshot_plan_base.$4.p
		elif [ "${g_option_d_delete_destination_snapshots:-0}" -eq 1 ]; then
			l_plan_source_file=$g_zxfer_snapshot_plan_base.$4.s
			l_plan_source_side=slice
		fi
	fi

	[ -r "$l_plan_source_file" ] ||
		zxfer_throw_error "Failed to read staged source snapshot record cache."
	[ -r "$l_plan_dest_file" ] ||
		zxfer_throw_error "Failed to read staged destination snapshot record cache."
	l_plan_status=0
	if [ -n "$l_plan_prepared" ]; then
		l_plan_file=$l_plan_prepared
	else
		# Live rechecks and direct callers use the same planner. Their result
		# stays separate from the immutable pass plans and active transfer state.
		l_plan_use_recheck=0
		l_plan_candidate=${g_zxfer_snapshot_plan_file:-}
		if [ -n "$l_plan_candidate" ] &&
			[ "$l_plan_candidate" = "${g_zxfer_transfer_plan_file:-}" ]; then
			l_plan_use_recheck=1
			l_plan_candidate=${g_zxfer_snapshot_recheck_file:-}
		fi
		zxfer_ensure_runtime_artifact_file "$l_plan_candidate" zxfer-snapshot-plan ||
			zxfer_throw_error "Failed to allocate the snapshot plan file." "$?"
		l_plan_file=$g_zxfer_runtime_artifact_path_result
		if [ "$l_plan_use_recheck" -eq 1 ]; then
			g_zxfer_snapshot_recheck_file=$l_plan_file
		else
			g_zxfer_snapshot_plan_file=$l_plan_file
		fi
		ZXFER_AWK_INITIAL_SOURCE=$l_plan_source \
			ZXFER_AWK_DESTINATION_ROOT=$l_plan_dest \
			ZXFER_AWK_PLAN_BASE="" \
			ZXFER_AWK_PLAN_FILE=$l_plan_file \
			ZXFER_AWK_PLAN_VERBOSE=${g_option_v_verbose:-0} \
			"${g_cmd_awk:-awk}" "$ZXFER_SNAPSHOT_PLAN_AWK" \
			generation="${g_zxfer_snapshot_discovery_generation:-0}" side=list - \
			side=destination "$l_plan_dest_file" \
			side="$l_plan_source_side" "$l_plan_source_file" <<EOF || l_plan_status=$?
1${ZXFER_TAB}$l_plan_source
EOF
	fi

	g_zxfer_plan_common_snapshot=""
	g_zxfer_plan_transfer_first=""
	g_zxfer_plan_transfer_final=""
	g_zxfer_plan_file=""
	g_zxfer_plan_destroy_target=""
	g_zxfer_plan_source_count=""
	g_zxfer_plan_dest_has_snapshots=""
	g_zxfer_diverged_snapshot_count=""
	g_zxfer_diverged_snapshot_examples=""
	if [ "$l_plan_status" -eq 0 ]; then
		[ -r "$l_plan_file" ] &&
			zxfer_load_snapshot_plan_summary "$l_plan_source" "$l_plan_dest" <"$l_plan_file" || l_plan_status=$?
	fi
	if [ "$l_plan_status" -ne 0 ]; then
		zxfer_throw_error "Failed to determine the last common snapshot for [$l_plan_source] and [$l_plan_dest]." "$l_plan_status"
	fi
	g_zxfer_plan_file=$l_plan_file
}

# Purpose: Explain missing identities outside a checked plan's send range.
# Usage: zxfer_report_snapshot_transfer_skips SOURCE DEST PLAN_FILE COMMON;
# verbose only, after divergence enforcement. Reads diagnostic rows without
# changing the active plan or performing ZFS queries; unreadable plans abort.
zxfer_report_snapshot_transfer_skips() {
	[ "${g_option_v_verbose:-0}" -eq 1 ] && [ -n "$4" ] || return 0
	l_report_skips_error="Failed to read snapshot transfer skip reasons for [$1]."
	[ -r "$3" ] || zxfer_throw_error "$l_report_skips_error"
	l_report_skips_common_path=${4%%"$ZXFER_TAB"*}
	l_report_skips_common_guid=${4#*"$ZXFER_TAB"}
	l_report_skips_header=0
	while IFS= read -r l_report_skips_row; do
		case $l_report_skips_row in
		"skip${ZXFER_TAB}before_common$ZXFER_TAB"*)
			if [ "$l_report_skips_header" -eq 0 ]; then
				zxfer_echov "Source snapshots not scheduled for transfer to [$2]:"
				l_report_skips_header=1
			fi
			l_report_skips_record=${l_report_skips_row#"skip${ZXFER_TAB}before_common$ZXFER_TAB"}
			zxfer_echov "  ${l_report_skips_record%%"$ZXFER_TAB"*} (GUID: ${l_report_skips_record#*"$ZXFER_TAB"}): before newest common snapshot $l_report_skips_common_path (GUID: $l_report_skips_common_guid) in source creation order; older gaps are not backfilled."
			;;
		__ZXFER_SNAPSHOT_SUMMARY__) break ;;
		esac
	done <"$3" || zxfer_throw_error "$l_report_skips_error" "$?"
}

# Purpose: Recheck the source live before deleting every destination
# snapshot.
# Usage: zxfer_all_destination_snapshot_delete_is_safe SOURCE_DATASET, only
# when the plan found no source snapshots. Returns 0 when the deletion stays
# safe (or no dataset is given), 1 after a skip warning; aborts when the
# recheck fails.
zxfer_all_destination_snapshot_delete_is_safe() {
	l_delete_safety_source_dataset=$1

	[ -n "$l_delete_safety_source_dataset" ] || return 0

	l_delete_safety_live_status=0
	l_delete_safety_live_snapshots=$(zxfer_run_zfs_cmd_capturing_stderr source merge \
		list -H -d 1 -o name -t snapshot \
		"$l_delete_safety_source_dataset") ||
		l_delete_safety_live_status=$?
	if [ "$l_delete_safety_live_status" -ne 0 ]; then
		zxfer_throw_error "Failed to re-verify source snapshots for [$l_delete_safety_source_dataset] before deleting all destination snapshots: $l_delete_safety_live_snapshots" \
			"$l_delete_safety_live_status"
	fi

	# Remote stderr can share the capture with stdout. Count only real source
	# snapshot rows so benign transport diagnostics cannot change the decision.
	while IFS= read -r l_delete_safety_live_line; do
		case $l_delete_safety_live_line in
		"$l_delete_safety_source_dataset@"*)
			zxfer_warn_stderr "WARNING: skipping destination snapshot deletion for [$l_delete_safety_source_dataset]: the plan would delete every destination snapshot, but a live source re-check still shows snapshots. The cached source listing was likely incomplete."
			return 1
			;;
		esac
	done <<-EOF
		$l_delete_safety_live_snapshots
	EOF

	return 0
}

# Purpose: Print a creation epoch as a local date for operator messages.
# Usage: zxfer_format_snapshot_creation_epoch_for_display EPOCH; tries BSD
# date -r, then GNU date -d, then prints "EPOCH (unix epoch)". Returns 1 for
# a non-numeric EPOCH.
zxfer_format_snapshot_creation_epoch_for_display() {
	zxfer_is_uint "$1" || return 1

	date -r "$1" 2>/dev/null ||
		date -d "@$1" 2>/dev/null ||
		printf '%s\n' "$1 (unix epoch)"
}

# Purpose: Refuse to delete a destination snapshot that -g protects.
# Usage: zxfer_throw_grandfather_protection_error SNAPSHOT EPOCH AGE_DAYS;
# exits through zxfer_throw_usage_error.
zxfer_throw_grandfather_protection_error() {
	l_grandfather_date=$(zxfer_format_snapshot_creation_epoch_for_display "$2") ||
		l_grandfather_date=""
	[ -n "$l_grandfather_date" ] || l_grandfather_date="$2 (unix epoch)"
	l_grandfather_now=$(date)
	zxfer_throw_usage_error "On the destination there is a snapshot marked for destruction
            by zxfer that is protected by the use of the \"grandfather
            protection\" option, -g.

            You have set grandfather protection at $g_option_g_grandfather_protection days.
            Snapshot name: $1
            Snapshot age : $3 days old
            Snapshot date: $l_grandfather_date.
            Your current system date: $l_grandfather_now.

            Either amend/remove option g, fix your system date, or manually
            destroy the offending snapshot. Also double check that your
            snapshot management tool isn't erroneously deleting source snapshots.
            Note that for option g to work correctly, you should set it just
            above a number of days that will preclude \"father\" snapshots from
            being encountered."
}

# Purpose: Validate a decimal timestamp before shell comparison or arithmetic.
# Usage: zxfer_parse_snapshot_epoch EPOCH; publish the normalized integer in
# g_zxfer_snapshot_creation_epoch_result, or clear it and return 1 on failure.
zxfer_parse_snapshot_epoch() {
	g_zxfer_snapshot_creation_epoch_result=""
	zxfer_is_uint "$1" || return 1
	# Strip octal prefixes. Reject values outside this shell's integer range
	# even if its test builtin silently accepts a wrapped or rounded number.
	l_epoch_digits=${1#"${1%%[!0]*}"}
	l_epoch_digits=${l_epoch_digits:-0}
	[ "$l_epoch_digits" -ge 0 ] 2>/dev/null && [ "$((l_epoch_digits))" = "$l_epoch_digits" ] || return 1
	g_zxfer_snapshot_creation_epoch_result=$l_epoch_digits
}

# Purpose: Fetch one batch of up to 128 creation times in request order.
# Usage: zxfer_query_snapshot_creation_batch GROUPS ACTIVE_FILE PATH...
# GROUPS lists completed plans as LAST_ROW<TAB>FILE within this batch.
# ACTIVE_FILE takes the remaining rows if the batch ends mid-plan.
# With both empty, accumulate just one fresh plan in the shell.
# Keep zfs in the calling shell for profiling and diagnostics, and never
# expose caller stdin to zfs or ssh. The response can be in any order.
zxfer_query_snapshot_creation_batch() {
	l_cquery_groups=$1
	l_cquery_active=$2
	shift 2
	[ "$#" -gt 0 ] || return 0
	zxfer_run_destination_zfs_cmd get -H -o name,value -p creation "$@" \
		</dev/null >|"$g_zxfer_snapshot_creation_file" ||
		zxfer_throw_error "Failed to query destination snapshot creation times while planning snapshot deletions. Review prior stderr for the transport or query error." "$?"

	# Keep small batches in the shell. Index larger responses once per
	# batch so lookup costs stay independent of the size of the pass.
	if [ "$#" -le 8 ]; then
		l_cquery_rows=$ZXFER_LF
		while IFS= read -r l_cquery_line || [ -n "$l_cquery_line" ]; do
			l_cquery_rows=$l_cquery_rows$l_cquery_line$ZXFER_LF
		done <"$g_zxfer_snapshot_creation_file" ||
			zxfer_throw_error "Failed to read destination snapshot creation times." "$?"
		l_cquery_batch=""
		for l_cquery_path; do
			l_cquery_epoch=-
			case $l_cquery_rows in
			*"$ZXFER_LF$l_cquery_path$ZXFER_TAB"*)
				l_cquery_tail=${l_cquery_rows#*"$ZXFER_LF$l_cquery_path$ZXFER_TAB"}
				l_cquery_epoch=${l_cquery_tail%%"$ZXFER_LF"*}
				;;
			esac
			l_cquery_batch=${l_cquery_batch:+$l_cquery_batch$ZXFER_LF}$l_cquery_path$ZXFER_TAB$l_cquery_epoch
		done
	else
		# Newline-delimited stdin preserves spaces and backslashes literally.
		l_cquery_batch=$(
			IFS=$ZXFER_LF
			l_cquery_requests="$*"
			# shellcheck disable=SC2016 # awk uses the literal input record $0.
			"${g_cmd_awk:-awk}" '
				side == "creation" {
					tab = index($0, "\t")
					if (tab > 1) {
						path = substr($0, 1, tab - 1)
						if (!(path in epoch)) epoch[path] = substr($0, tab + 1)
					}
					next
				}
				{ print $0 "\t" (($0 in epoch) ? epoch[$0] : "-") }
			' side=creation "$g_zxfer_snapshot_creation_file" side=request - <<EOF
$l_cquery_requests
EOF
		) || zxfer_throw_error "Failed to evaluate destination snapshot creation times while planning snapshot deletions." "$?"
	fi
	if [ -z "$l_cquery_groups$l_cquery_active" ]; then
		g_zxfer_snapshot_creation_cache=${g_zxfer_snapshot_creation_cache:+$g_zxfer_snapshot_creation_cache$ZXFER_LF}$l_cquery_batch
		return 0
	fi

	# Split only this bounded batch. A plan spanning batches keeps the same
	# file, so policy can read any one dataset without walking its siblings.
	if [ -n "$l_cquery_active" ]; then
		l_cquery_groups=${l_cquery_groups:+$l_cquery_groups$ZXFER_LF}$#$ZXFER_TAB$l_cquery_active
	fi
	l_cquery_expected=$#
	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Newline-delimited rows with globbing off.
	set -- $l_cquery_batch
	zxfer_split_end
	[ "$#" -eq "$l_cquery_expected" ] ||
		zxfer_throw_error "Incomplete destination snapshot creation batch."
	l_cquery_pos=0
	while IFS="$ZXFER_TAB" read -r l_cquery_end l_cquery_file; do
		l_cquery_slice=""
		while [ "$l_cquery_pos" -lt "$l_cquery_end" ]; do
			l_cquery_slice=$l_cquery_slice$1$ZXFER_LF
			shift
			l_cquery_pos=$((l_cquery_pos + 1))
		done
		if ! printf '%s' "$l_cquery_slice" >>"$l_cquery_file"; then
			zxfer_throw_error "Failed to append snapshot creation times."
		fi
	done <<EOF
$l_cquery_groups
EOF
	[ "$#" -eq 0 ] || zxfer_throw_error "Unassigned destination snapshot creation times."
}

# Purpose: Query delete-plan creation times, record rollback eligibility, and
# enforce -g.
# Usage: zxfer_prepare_snapshot_delete_creation_state PLAN_FILE [destroy], with
# g_actual_dest and g_last_common_snap set. No-op (g_deleted_dest_newer_snapshots=0)
# when neither a common snapshot nor -g is active. Only -g preflight batches
# across eligible datasets. A destroy always queries just its own plan.
zxfer_prepare_snapshot_delete_creation_state() {
	l_creation_plan=$1
	l_creation_purpose=${2:-fresh}
	l_creation_days=${g_option_g_grandfather_protection:-}
	g_deleted_dest_newer_snapshots=0

	# Rollback compares against the destination copy of the last common snapshot.
	l_creation_common=""
	if [ -n "${g_actual_dest:-}" ]; then
		l_creation_common_source=${g_last_common_snap%%"$ZXFER_TAB"*}
		case $l_creation_common_source in
		*@?*) l_creation_common=$g_actual_dest@${l_creation_common_source#*@} ;;
		esac
	fi
	[ -n "$l_creation_common$l_creation_days" ] || return 0
	case $l_creation_plan$l_creation_common in
	*"$ZXFER_TAB"* | *"$ZXFER_LF"*)
		g_deleted_dest_newer_snapshots=1
		zxfer_throw_error "Failed to evaluate destination snapshot creation times while planning snapshot deletions." 1
		;;
	esac
	[ -r "$l_creation_plan" ] ||
		zxfer_throw_error "Failed to read the snapshot delete plan."

	l_creation_pass_key=""
	# A sibling's transfer can take hours. The common snapshot may disappear
	# or a delete candidate be replaced before this dataset reaches destroy.
	if [ -n "$l_creation_days" ] && [ "$l_creation_purpose" != destroy ] && zxfer_snapshot_plans_are_current; then
		l_creation_pass_key=$g_zxfer_snapshot_plan_pass$ZXFER_LF$l_creation_days$ZXFER_LF${g_option_F_force_rollback:+1}
	fi

	l_creation_cache_mode=fresh
	if [ -n "$l_creation_pass_key" ] &&
		[ "$l_creation_pass_key" = "${g_zxfer_snapshot_creation_cache_key:-}" ] &&
		zxfer_runtime_artifact_file_is_reusable "$l_creation_plan.c" &&
		IFS= read -r l_creation_header <"$l_creation_plan.c" &&
		[ "$l_creation_header" = "$l_creation_plan$ZXFER_TAB$l_creation_common" ]; then
		l_creation_cache_mode=reuse
	fi

	if [ "$l_creation_cache_mode" != reuse ]; then
		l_creation_manifest=""
		if [ -n "$l_creation_pass_key" ] && [ -n "${g_zxfer_snapshot_delete_plans:-}" ]; then
			while IFS="$ZXFER_TAB" read -r l_creation_row_plan l_creation_diverged l_creation_row_common; do
				[ -n "$l_creation_row_plan" ] || continue
				[ "$l_creation_diverged" != 1 ] || [ -n "${g_option_F_force_rollback:-}" ] || continue
				l_creation_manifest=${l_creation_manifest:+$l_creation_manifest$ZXFER_LF}$l_creation_row_plan$ZXFER_TAB$l_creation_row_common
				[ "$l_creation_row_plan$ZXFER_TAB$l_creation_row_common" != "$l_creation_plan$ZXFER_TAB$l_creation_common" ] ||
					l_creation_cache_mode=fill
			done <<EOF
$g_zxfer_snapshot_delete_plans
EOF
		fi
		[ "$l_creation_cache_mode" = fill ] ||
			l_creation_manifest=$l_creation_plan$ZXFER_TAB$l_creation_common

		zxfer_ensure_runtime_artifact_file "${g_zxfer_snapshot_creation_file:-}" \
			zxfer-snapshot-creation ||
			zxfer_throw_error "Failed to allocate the snapshot creation-time file." "$?"
		g_zxfer_snapshot_creation_file=$g_zxfer_runtime_artifact_path_result
		zxfer_write_runtime_artifact_file "$g_zxfer_snapshot_creation_file" "" ||
			zxfer_throw_error "Failed to reset the snapshot creation-time file." "$?"

		g_zxfer_snapshot_creation_cache=""
		g_zxfer_snapshot_creation_cache_key=""
		l_creation_groups=""
		l_creation_output=""

		# One zfs get per 128 paths: each plan's common snapshot then its deletes.
		set --
		while IFS="$ZXFER_TAB" read -r l_creation_row_plan l_creation_row_common; do
			[ -r "$l_creation_row_plan" ] ||
				zxfer_throw_error "Failed to read the snapshot delete plan."
			if [ "$l_creation_cache_mode" = fill ]; then
				l_creation_output=$l_creation_row_plan.c
				zxfer_runtime_artifact_file_is_reusable "$l_creation_output" ||
					zxfer_throw_error "Missing snapshot creation table."
				zxfer_write_runtime_artifact_file "$l_creation_output" "$l_creation_row_plan$ZXFER_TAB$l_creation_row_common$ZXFER_LF" ||
					zxfer_throw_error "Failed to initialize the snapshot creation table." "$?"
			fi
			[ -z "$l_creation_row_common" ] || set -- "$@" "$l_creation_row_common"
			if [ "$#" -ge 128 ]; then
				zxfer_query_snapshot_creation_batch "$l_creation_groups" "$l_creation_output" "$@"
				l_creation_groups=""
				set --
			fi
			while IFS= read -r l_creation_record || [ -n "$l_creation_record" ]; do
				case $l_creation_record in
				"delete$ZXFER_TAB"*) set -- "$@" "${l_creation_record#"delete$ZXFER_TAB"}" ;;
				__ZXFER_SNAPSHOT_SUMMARY__) break ;;
				*) continue ;;
				esac
				[ "$#" -ge 128 ] || continue
				zxfer_query_snapshot_creation_batch "$l_creation_groups" "$l_creation_output" "$@"
				l_creation_groups=""
				set --
			done <"$l_creation_row_plan"
			if [ -n "$l_creation_output" ] && [ "$#" -gt 0 ]; then
				l_creation_groups=${l_creation_groups:+$l_creation_groups$ZXFER_LF}$#$ZXFER_TAB$l_creation_output
			fi
		done <<EOF
$l_creation_manifest
EOF
		zxfer_query_snapshot_creation_batch "$l_creation_groups" "" "$@"

		if [ "$l_creation_cache_mode" = fill ]; then
			g_zxfer_snapshot_creation_cache_key=$l_creation_pass_key
		fi
	fi

	# Redirect a group so an open failure reaches our diagnostic even on
	# FreeBSD sh, which can exit on a failed function redirection.
	if [ "$l_creation_cache_mode" = fresh ]; then
		{
			zxfer_evaluate_snapshot_delete_epochs "$l_creation_plan" "$l_creation_common" "$l_creation_purpose"
		} 5<<EOF ||
$g_zxfer_snapshot_creation_cache
EOF
			zxfer_throw_error "Failed to read fresh snapshot creation times." "$?"
	else
		{
			zxfer_evaluate_snapshot_delete_epochs "$l_creation_plan" "$l_creation_common" "$l_creation_cache_mode"
		} 5<"$l_creation_plan.c" ||
			zxfer_throw_error "Failed to read the snapshot creation table." "$?"
	fi
}

# Purpose: Record rollback eligibility and enforce -g on a checked delete plan.
# Usage: zxfer_evaluate_snapshot_delete_epochs PLAN COMMON fresh|destroy|fill|reuse 5<TABLE
# Only preflight may fill or reuse the shared clock. Every destroy has a
# fresh, single-dataset creation table.
zxfer_evaluate_snapshot_delete_epochs() {
	l_policy_plan=$1
	l_policy_common=$2
	l_policy_cache_mode=$3
	l_policy_days=${g_option_g_grandfather_protection:-}
	if [ "$l_policy_cache_mode" = fill ] || [ "$l_policy_cache_mode" = reuse ]; then
		IFS= read -r l_policy_header <&5 && [ "$l_policy_header" = "$l_policy_plan$ZXFER_TAB$l_policy_common" ] ||
			zxfer_throw_error "Mismatched snapshot creation table."
	fi
	l_policy_oldest=""
	l_policy_minima=""
	l_policy_unknown=""
	l_policy_common_epoch=""
	if [ -n "$l_policy_common" ]; then
		IFS= read -r l_policy_row <&5 && [ "${l_policy_row%%"$ZXFER_TAB"*}" = "$l_policy_common" ] ||
			zxfer_throw_error "Missing common snapshot in the creation table."
		if zxfer_parse_snapshot_epoch "${l_policy_row#*"$ZXFER_TAB"}"; then
			l_policy_common_epoch=$g_zxfer_snapshot_creation_epoch_result
		elif [ "$l_policy_cache_mode" = destroy ]; then
			zxfer_throw_error "Couldn't determine creation time for common destination snapshot $l_policy_common."
		fi
	fi
	while IFS= read -r l_policy_record || [ -n "$l_policy_record" ]; do
		case $l_policy_record in
		"delete$ZXFER_TAB"*) l_policy_del_path=${l_policy_record#"delete$ZXFER_TAB"} ;;
		__ZXFER_SNAPSHOT_SUMMARY__) break ;;
		*) continue ;;
		esac
		[ -n "$l_policy_del_path" ] || continue
		IFS= read -r l_policy_row <&5 && [ "${l_policy_row%%"$ZXFER_TAB"*}" = "$l_policy_del_path" ] ||
			zxfer_throw_error "Missing delete candidate in the snapshot creation table."
		l_policy_del_epoch=${l_policy_row#*"$ZXFER_TAB"}
		if ! zxfer_parse_snapshot_epoch "$l_policy_del_epoch"; then
			if [ "$l_policy_cache_mode" = destroy ] && [ -z "$l_policy_days" ]; then
				zxfer_throw_error "Couldn't determine creation time for destination snapshot $l_policy_del_path."
			fi
			[ -z "$l_policy_common" ] || g_deleted_dest_newer_snapshots=1
			[ -n "$l_policy_days" ] || continue
			l_policy_unknown=$l_policy_del_path
			break
		fi
		l_policy_del_epoch=$g_zxfer_snapshot_creation_epoch_result
		if [ -n "$l_policy_common" ] && { [ -z "$l_policy_common_epoch" ] ||
			[ "$l_policy_del_epoch" -gt "$l_policy_common_epoch" ]; }; then
			g_deleted_dest_newer_snapshots=1
		fi
		[ -n "$l_policy_days" ] || continue
		# Only a new minimum can be the first protected row in plan order.
		if [ -z "$l_policy_oldest" ] || [ "$l_policy_del_epoch" -lt "$l_policy_oldest" ]; then
			l_policy_oldest=$l_policy_del_epoch
			l_policy_minima=${l_policy_minima:+$l_policy_minima$ZXFER_LF}$l_policy_del_epoch$ZXFER_TAB$l_policy_del_path
		fi
	done <"$l_policy_plan" ||
		zxfer_throw_error "Failed to read the snapshot delete plan." "$?"
	[ -n "$l_policy_days" ] || return 0
	[ -n "$l_policy_oldest$l_policy_unknown" ] ||
		zxfer_throw_error "Failed to read the snapshot delete plan."

	# Only preflight can share a clock. Finish all queries and lookups before
	# sampling it, leaving a constant-time check on the way to destroy.
	if [ "$l_policy_cache_mode" = reuse ]; then
		l_policy_now=$g_zxfer_grandfather_now_epoch
	else
		l_policy_now=$(date +%s) ||
			zxfer_throw_error "Failed to read the current time for grandfather protection (-g)." "$?"
		zxfer_parse_snapshot_epoch "$l_policy_now" ||
			zxfer_throw_error "Failed to read the current time for grandfather protection (-g)."
		l_policy_now=$g_zxfer_snapshot_creation_epoch_result
		[ "$l_policy_cache_mode" != fill ] || g_zxfer_grandfather_now_epoch=$l_policy_now
	fi
	if [ -n "$l_policy_oldest" ] && ! [ "$(((l_policy_now - l_policy_oldest) / 86400))" -lt "$l_policy_days" ]; then
		# Only the refusal path needs the first protected snapshot's name.
		while IFS="$ZXFER_TAB" read -r l_policy_del_epoch l_policy_del_path; do
			l_policy_age_days=$(((l_policy_now - l_policy_del_epoch) / 86400))
			[ "$l_policy_age_days" -lt "$l_policy_days" ] ||
				zxfer_throw_grandfather_protection_error "$l_policy_del_path" "$l_policy_del_epoch" "$l_policy_age_days"
		done <<EOF
$l_policy_minima
EOF
		zxfer_throw_error "Failed to evaluate destination snapshot creation times while planning snapshot deletions."
	fi
	[ -z "$l_policy_unknown" ] ||
		zxfer_throw_error "Couldn't determine creation time for destination snapshot $l_policy_unknown."
}

# Purpose: Destroy one dataset's planned destination-only snapshots.
# Usage: zxfer_delete_snaps SOURCE_DATASET, right after
# zxfer_plan_dataset_snapshots checked the plan and published its destroy
# target. When that plan found no source snapshots the source is rechecked live
# first. Refresh the dataset's creation times for rollback eligibility and
# check the clock under -g.
zxfer_delete_snaps() {
	l_delete_source=$1

	zxfer_echoV "Begin zxfer_delete_snaps()"
	if [ -z "$g_zxfer_plan_destroy_target" ]; then
		zxfer_echoV "No snapshots to delete."
		return 0
	fi

	# An empty source plan deletes every destination snapshot: recheck the
	# source live in that suspicious case and skip when the cache was stale.
	if [ "${g_zxfer_plan_source_count:-0}" -eq 0 ] &&
		! zxfer_all_destination_snapshot_delete_is_safe "$l_delete_source"; then
		return 0
	fi

	zxfer_prepare_snapshot_delete_creation_state "$g_zxfer_plan_file" destroy

	# The destroy changes this dataset's snapshots: the markers make the
	# pre-send recheck re-plan it from a live listing, allow the -F rollback
	# when a deleted snapshot was newer than the anchor, and tell replication
	# that the pass did work (-Y).
	g_did_delete_dest_snapshots=1
	zxfer_run_destination_zfs_cmd destroy "$g_zxfer_plan_destroy_target" ||
		zxfer_throw_error "Error when executing command." "$?"

	zxfer_echoV "End zxfer_delete_snaps()"
}

# Purpose: Find the "diverged and converged this run" marker for a destination
# dataset.
# Usage: Called by the divergence contract gate (to deduplicate warnings when
# planning inspects a dataset more than once per run) and by the post-receive
# verification. Publishes the marker's source dataset in
# g_zxfer_diverged_converged_marker_source and its position only for the
# current discovery. Returns 0 on a hit, 1 on a miss.
zxfer_find_diverged_converged_marker() {
	l_marker_dest=$1

	g_zxfer_diverged_converged_marker_source=""
	g_zxfer_diverged_converged_marker_position=""
	case $l_marker_dest in
	'' | *"$ZXFER_TAB"* | *"$ZXFER_LF"*) return 1 ;;
	esac
	l_marker_table=$ZXFER_LF${g_zxfer_diverged_converged_datasets:-}$ZXFER_LF
	case $l_marker_table in
	*"$ZXFER_LF$l_marker_dest$ZXFER_TAB"*) ;;
	*) return 1 ;;
	esac
	l_marker_tail=${l_marker_table#*"$ZXFER_LF$l_marker_dest$ZXFER_TAB"}
	l_marker_row=${l_marker_tail%%"$ZXFER_LF"*}
	g_zxfer_diverged_converged_marker_source=${l_marker_row%%"$ZXFER_TAB"*}
	case $l_marker_row in
	*"$ZXFER_TAB${g_zxfer_snapshot_discovery_generation:-0}."*)
		g_zxfer_diverged_converged_marker_position=${l_marker_row##*.}
		;;
	esac
	return 0
}

# Purpose: Drop one destination dataset from the "diverged and converged this
# run" marker list.
# Usage: Called by the post-receive verification after a live listing
# confirms the dataset no longer carries name-match/guid-mismatch snapshots.
zxfer_unmark_diverged_converged_dataset() {
	l_unmark_dest=$1
	l_remaining_markers=""

	while IFS="$ZXFER_TAB" read -r l_marker_record_dest l_marker_record_source; do
		[ -n "$l_marker_record_dest" ] || continue
		[ "$l_marker_record_dest" = "$l_unmark_dest" ] && continue
		l_remaining_markers=${l_remaining_markers:+$l_remaining_markers$ZXFER_LF}$l_marker_record_dest$ZXFER_TAB$l_marker_record_source
	done <<-EOF
		${g_zxfer_diverged_converged_datasets:-}
	EOF

	g_zxfer_diverged_converged_datasets=$l_remaining_markers
	return 0
}

# Purpose: Publish recorded divergence examples as formatted lines in
# g_zxfer_diverged_snapshot_examples_result without spawning a subshell.
# Usage: zxfer_render_diverged_snapshot_example_lines DEST_DATASET
zxfer_render_diverged_snapshot_example_lines() {
	l_example_dest_dataset=$1
	g_zxfer_diverged_snapshot_examples_result=""
	[ -n "${g_zxfer_diverged_snapshot_examples:-}" ] || return 0

	zxfer_split_begin "$ZXFER_LF"
	# shellcheck disable=SC2086 # Tab-delimited example rows; noglob active.
	set -- $g_zxfer_diverged_snapshot_examples
	zxfer_split_end
	for l_example_row in "$@"; do
		[ -n "$l_example_row" ] || continue
		l_example_name=${l_example_row%%"$ZXFER_TAB"*}
		[ -n "$l_example_name" ] || continue
		l_example_guids=${l_example_row#*"$ZXFER_TAB"}
		l_example_src_guid=${l_example_guids%%"$ZXFER_TAB"*}
		l_example_dst_guid=${l_example_guids#*"$ZXFER_TAB"}
		l_example_line="  $l_example_dest_dataset@$l_example_name: source guid $l_example_src_guid vs destination guid $l_example_dst_guid"
		g_zxfer_diverged_snapshot_examples_result=${g_zxfer_diverged_snapshot_examples_result:+$g_zxfer_diverged_snapshot_examples_result$ZXFER_LF}$l_example_line
	done
}

# Purpose: Enforce the destination divergence contract for the current dataset
# before any delete, rollback, or send is planned for it.
# Usage: zxfer_enforce_destination_divergence_contract SOURCE [POSITION],
# called by zxfer_inspect_delete_snap after the last common snapshot is
# known and before zxfer_delete_snaps can mutate the destination. Emits the
# per-dataset -V transparency line for every dataset. When name-match/guid-
# mismatch snapshots were recorded: with BOTH -d and -F active it prints the
# always-on convergence warning (stderr, not gated on -v/-V) and marks the
# dataset for post-receive verification; otherwise it fails closed via
# zxfer_throw_error so zero actions are taken for the diverged dataset.
zxfer_enforce_destination_divergence_contract() {
	l_divergence_source=$1

	zxfer_echoV "Last common snapshot: ${g_last_common_snap:-none}; diverged destination snapshots: ${g_zxfer_diverged_snapshot_count:-0}."

	[ "${g_zxfer_diverged_snapshot_count:-0}" -gt 0 ] || return 0
	# Planning can inspect the same dataset more than once per run (the -g
	# grandfather pre-pass runs zxfer_inspect_delete_snap before the main
	# pass); warn and count each diverged dataset only once.
	if zxfer_find_diverged_converged_marker "$g_actual_dest"; then
		return 0
	fi

	g_zxfer_profile_diverged_snapshot_warnings=$((g_zxfer_profile_diverged_snapshot_warnings + 1))
	zxfer_render_diverged_snapshot_example_lines "$g_actual_dest"

	if [ "${g_option_d_delete_destination_snapshots:-0}" -eq 1 ] &&
		[ "${g_option_F_force_rollback:-}" != "" ]; then
		zxfer_warn_stderr "WARNING: destination dataset [$g_actual_dest] has ${g_zxfer_diverged_snapshot_count} snapshot(s) whose names match source dataset [$l_divergence_source] but whose guids differ (the destination diverged under identical snapshot names), e.g.:
$g_zxfer_diverged_snapshot_examples_result
-d and -F are active; converging: destroy + rollback + resend (destroy the diverged destination snapshots, roll back to the last guid-matching common snapshot, and resend the source range over them)."
		# A -j completion may be reaped while a sibling owns the active plan.
		l_divergence_marker=$g_actual_dest$ZXFER_TAB$l_divergence_source
		if zxfer_is_uint "${2:-}" && zxfer_snapshot_plans_are_current; then
			l_divergence_marker=$l_divergence_marker$ZXFER_TAB${g_zxfer_snapshot_discovery_generation:-0}.$2
		fi
		g_zxfer_diverged_converged_datasets=${g_zxfer_diverged_converged_datasets:+$g_zxfer_diverged_converged_datasets$ZXFER_LF}$l_divergence_marker
		return 0
	fi

	zxfer_set_failure_stage "divergence reconciliation"
	zxfer_throw_error "Destination dataset [$g_actual_dest] has diverged from source dataset [$l_divergence_source]: ${g_zxfer_diverged_snapshot_count} destination snapshot(s) share a source snapshot name but carry different guids, e.g.:
$g_zxfer_diverged_snapshot_examples_result
No deletes or sends were planned for this dataset. Re-run with BOTH -d and -F to converge destructively (destroy the diverged destination snapshots, roll back to the last guid-matching common snapshot, and resend), or reconcile the destination manually."
}

# Purpose: Verify that a dataset converged this run no longer carries
# name-match/guid-mismatch snapshots after its receive.
# Usage: zxfer_verify_converged_destination_after_receive DEST, from the
# receive finalize choke points (foreground and -j reap time). No-op unless
# DEST carries a convergence marker. Plans DEST against a live depth-1 listing
# without touching the current dataset's published plan, and fails when
# divergence remains.
zxfer_verify_converged_destination_after_receive() {
	l_verify_dest=$1

	[ -n "${g_zxfer_diverged_converged_datasets:-}" ] || return 0
	if ! zxfer_find_diverged_converged_marker "$l_verify_dest"; then
		return 0
	fi
	l_verify_source=$g_zxfer_diverged_converged_marker_source

	zxfer_get_live_destination_record_file "$l_verify_dest" ||
		zxfer_throw_error "Failed to retrieve live destination snapshots for [$l_verify_dest] during post-receive divergence verification: ${g_zxfer_live_destination_record_file_error:-}"
	zxfer_plan_dataset_snapshots "$l_verify_source" "$l_verify_dest" \
		"$g_zxfer_live_destination_listing_file" "$g_zxfer_diverged_converged_marker_position"

	if [ "$g_zxfer_diverged_snapshot_count" -gt 0 ]; then
		zxfer_render_diverged_snapshot_example_lines "$l_verify_dest"
		zxfer_set_failure_stage "post-receive divergence verification"
		zxfer_throw_error "Destination dataset [$l_verify_dest] re-diverged after convergence: ${g_zxfer_diverged_snapshot_count} destination snapshot(s) still share a source snapshot name from [$l_verify_source] with a different guid, e.g.:
$g_zxfer_diverged_snapshot_examples_result
An external writer is modifying the destination while zxfer converges it; stop that writer (or exclude this dataset) and re-run zxfer."
	fi

	zxfer_unmark_diverged_converged_dataset "$l_verify_dest"
	return 0
}

# Purpose: Plan the current dataset, enforce the divergence contract, and run
# -d deletions before any send.
# Usage: zxfer_inspect_delete_snap DELETE(0|1) SOURCE_DATASET [POSITION], with
# g_actual_dest set. Publishes the active range and its eligibility file,
# and leaves the checked plan's summary results for deletion/preflight.
zxfer_inspect_delete_snap() {
	g_did_delete_dest_snapshots=0
	g_deleted_dest_newer_snapshots=0

	zxfer_plan_dataset_snapshots "$2" "$g_actual_dest" "" "${3:-}"
	zxfer_publish_snapshot_transfer_plan "$g_zxfer_plan_common_snapshot" \
		"$g_zxfer_plan_transfer_first" "$g_zxfer_plan_transfer_final" \
		"$g_zxfer_plan_dest_has_snapshots" "$g_zxfer_plan_file"
	if [ -n "$g_last_common_snap" ]; then
		zxfer_echoV "Found last common snapshot: $g_last_common_snap."
	else
		zxfer_echoV "No common snapshot found."
	fi

	# Enforce the divergence contract before any destructive step: with both
	# -d and -F it warns and converges; otherwise it fails closed.
	zxfer_enforce_destination_divergence_contract "$2" "${3:-}"

	if [ "$1" -eq 1 ]; then
		zxfer_delete_snaps "$2"
	fi
}

# Purpose: Re-plan the current dataset from its live destination snapshots
# when this run destroyed some of them.
# Usage: zxfer_reconcile_live_destination_snapshot_state SOURCE [POSITION], from
# zxfer_copy_snapshots before SOURCE is sent, with the plan that
# zxfer_inspect_delete_snap published for SOURCE. Only a dataset whose -d
# destroy ran (g_did_delete_dest_snapshots) is listed again; every other
# dataset keeps the plan made from discovery, and zfs receive refuses an
# incremental whose base is gone. Republishes the plan from the live rows,
# keeping the anchor unless the anchor or a pending snapshot is common.
zxfer_reconcile_live_destination_snapshot_state() {
	[ "${g_did_delete_dest_snapshots:-0}" -eq 1 ] || return 0
	# Without an anchor or pending snapshots there is nothing to re-plan.
	[ -n "${g_last_common_snap:-}${g_src_snapshot_transfer_first:-}" ] || return 0

	# The planner fails closed on guid-less rows and finds the newest
	# snapshot whose name and guid both exist on the destination.
	zxfer_get_live_destination_record_file "$g_actual_dest" ||
		zxfer_throw_error "Failed to retrieve live destination snapshots for [$g_actual_dest]: ${g_zxfer_live_destination_record_file_error:-}"
	zxfer_plan_dataset_snapshots "$1" "$g_actual_dest" \
		"$g_zxfer_live_destination_listing_file" "${2:-}"
	zxfer_echoV "Refreshed destination snapshot cache for $g_actual_dest using live snapshot state."

	# Only the anchor or a pending snapshot may become the new anchor.
	# Otherwise publish the same records with no anchor: the seed then
	# refuses a destination whose snapshots share no guid with them, or
	# re-seeds an emptied destination from the old anchor.
	[ -r "$g_zxfer_transfer_plan_file" ] ||
		zxfer_throw_error "Failed to read the active snapshot transfer plan."
	if [ -n "$g_zxfer_plan_common_snapshot" ]; then
		while IFS= read -r l_recheck_row; do
			case $l_recheck_row in
			"common$ZXFER_TAB"* | "send$ZXFER_TAB"*) ;;
			*) continue ;;
			esac
			[ "${l_recheck_row#*"$ZXFER_TAB"}" = "$g_zxfer_plan_common_snapshot" ] || continue
			zxfer_publish_snapshot_transfer_plan "$g_zxfer_plan_common_snapshot" \
				"$g_zxfer_plan_transfer_first" "$g_zxfer_plan_transfer_final" \
				1 "$g_zxfer_plan_file"
			return
		done <"$g_zxfer_transfer_plan_file"
	fi
	# No eligible live anchor: prepend the old anchor to the same range, so an
	# emptied destination can be seeded from it. Keep the original identities.
	zxfer_publish_snapshot_transfer_plan "" \
		"${g_last_common_snap:-$g_src_snapshot_transfer_first}" \
		"${g_src_snapshot_transfer_final:-$g_last_common_snap}" \
		"$g_zxfer_plan_dest_has_snapshots" "$g_zxfer_transfer_plan_file"
}
