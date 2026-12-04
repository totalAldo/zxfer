#!/bin/sh
#
# shunit2 tests for src/zxfer_runtime.sh: the per-run temp root, runtime
# artifacts, and the effective TMPDIR.
#
# shellcheck disable=SC1090,SC2030,SC2031,SC2034,SC2154,SC2317,SC2329,SC2016

TESTS_DIR=$(dirname "$0")
TEST_ORIGINAL_PATH=$PATH

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"
# shellcheck source=tests/helpers/runtime_fixtures.sh
. "$TESTS_DIR/helpers/runtime_fixtures.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_runtime"
}

oneTimeTearDown() {
	chmod -R u+rwx "$TEST_TMPDIR" >/dev/null 2>&1 || true
	zxfer_test_cleanup_tmpdir
}

setUp() {
	if [ ! -d "$TEST_TMPDIR" ]; then
		fail "The suite directory $TEST_TMPDIR vanished before this case; recreating it."
		mkdir -m 700 "$TEST_TMPDIR"
	fi
	zxfer_test_runtime_fixture_setup
}

tearDown() {
	chmod -R u+rwx "$TEST_TMPDIR" >/dev/null 2>&1 || true
	zxfer_test_runtime_fixture_teardown
}

test_runtime_artifact_allocators_use_the_per_run_temp_root_for_files_and_dirs() {
	zxfer_create_runtime_artifact_file "runtime-file" >/dev/null
	file_status=$?
	file_path=$g_zxfer_runtime_artifact_path_result
	zxfer_create_private_temp_dir "runtime-dir" >/dev/null
	dir_status=$?
	dir_path=$g_zxfer_runtime_artifact_path_result

	assertEquals "Runtime artifact file allocation should succeed under the per-run temp root." \
		0 "$file_status"
	assertEquals "Runtime artifact directory allocation should succeed under the per-run temp root." \
		0 "$dir_status"
	assertNotEquals "Runtime artifact allocation should publish the per-run temp root." \
		"" "$g_zxfer_run_tmp_root"
	assertEquals "Runtime artifact allocation should retain the exact owner identity used by cleanup." \
		"$g_zxfer_run_tmp_root" "$g_zxfer_owned_run_tmp_root"
	assertContains "The per-run temp root should live under the validated temp root." \
		"$g_zxfer_run_tmp_root" "$TEST_TMPDIR/"
	assertEquals "The per-run temp root should be private to the current user (0700)." \
		"700" "$(zxfer_get_path_mode_octal "$g_zxfer_run_tmp_root")"
	assertContains "Runtime artifact files should be allocated under the per-run temp root." \
		"$file_path" "$g_zxfer_run_tmp_root/"
	assertContains "Runtime artifact directories should be allocated under the per-run temp root." \
		"$dir_path" "$g_zxfer_run_tmp_root/"
	assertTrue "Runtime artifact file allocation should create the requested file." \
		"[ -f \"$file_path\" ]"
	assertEquals "Runtime artifact files should be created owner-only (0600)." \
		"600" "$(zxfer_get_path_mode_octal "$file_path")"
	assertTrue "Runtime artifact directory allocation should create the requested directory." \
		"[ -d \"$dir_path\" ]"
	assertEquals "Runtime artifact directories should be created owner-only (0700)." \
		"700" "$(zxfer_get_path_mode_octal "$dir_path")"
}

test_zxfer_discard_runtime_cleanup_state_drops_inherited_handles_without_acting_on_them() {
	external_root="$TEST_TMPDIR/operator-owned-data"
	mkdir -p "$external_root"
	printf '%s\n' sentinel >"$external_root/sentinel"

	# Simulate an exported caller environment, including forged copies of the
	# internal provenance fields. Startup must discard all of it before any
	# cleanup-capable reset runs.
	g_zxfer_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root_parent=$TEST_TMPDIR
	g_zxfer_owned_run_tmp_root_identity="2	0	700"
	g_zxfer_cleanup_pid_records="424242	operator helper"
	g_zxfer_effective_tmpdir=$external_root
	g_zxfer_effective_tmpdir_requested=$external_root
	g_zxfer_runtime_artifact_path_result="$external_root/inherited-temp-result"

	zxfer_discard_runtime_cleanup_state

	assertTrue "Runtime initialization must not recursively remove an inherited run-root path." \
		"[ -f '$external_root/sentinel' ]"
	assertEquals "Runtime initialization should discard the inherited run-root handle." \
		"" "$g_zxfer_run_tmp_root"
	assertEquals "Runtime initialization should discard inherited run-root object identity." \
		"" "$g_zxfer_owned_run_tmp_root_identity"
	assertEquals "Runtime initialization should discard inherited cleanup PIDs without signalling them." \
		"" "$g_zxfer_cleanup_pid_records"
	assertEquals "Runtime initialization should discard an inherited effective-temp-directory memo." \
		"" "$g_zxfer_effective_tmpdir"
	assertEquals "Runtime initialization should discard inherited temp-file result state." \
		"" "$g_zxfer_runtime_artifact_path_result"
}

test_zxfer_remove_run_tmp_root_rejects_a_forged_or_unsafe_owner_shape() {
	external_root="$TEST_TMPDIR/operator-root"
	mkdir -p "$external_root"
	printf '%s\n' sentinel >"$external_root/sentinel"
	g_zxfer_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root=$external_root
	g_zxfer_owned_run_tmp_root_parent=$TEST_TMPDIR

	zxfer_remove_run_tmp_root
	remove_status=$?

	assertEquals "Whole-root cleanup must reject paths outside the private mktemp naming contract." \
		1 "$remove_status"
	assertTrue "Rejected whole-root cleanup must leave external sentinel data untouched." \
		"[ -f '$external_root/sentinel' ]"
	# Do not carry the deliberately inconsistent fixture into the next setUp.
	g_zxfer_run_tmp_root=""
	g_zxfer_owned_run_tmp_root=""
	g_zxfer_owned_run_tmp_root_parent=""
}

test_zxfer_run_tmp_root_provenance_handles_a_root_temp_parent_without_double_slashes() {
	template_record="$TEST_TMPDIR/root-parent-mktemp-template"
	output=$(
		(
			g_zxfer_run_tmp_root=""
			g_zxfer_owned_run_tmp_root=""
			g_zxfer_owned_run_tmp_root_parent=""
			g_zxfer_effective_tmpdir=""
			g_zxfer_effective_tmpdir_requested=""
			zxfer_try_get_effective_tmpdir() {
				g_zxfer_effective_tmpdir=/
				return 0
			}
			mktemp() {
				printf '%s\n' "$2" >"$template_record"
				printf '/zxfer.%s.ABC123\n' "$$"
			}
			zxfer_get_private_directory_security_record() {
				g_zxfer_private_directory_record_result="2${ZXFER_TAB}501${ZXFER_TAB}700"
			}

			zxfer_ensure_run_tmp_root
			printf 'status=%s\n' "$?"
			printf 'template=%s\n' "$(cat "$template_record")"
			printf 'root=%s\n' "$g_zxfer_run_tmp_root"
			zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_run_tmp_root"
			printf 'shape=%s\n' "$?"
		)
	)

	assertContains "A root temp parent should produce a single-slash mktemp template." \
		"$output" "template=/zxfer.$$.XXXXXX"
	assertContains "A normalized root-parent mktemp result should retain valid owner provenance." \
		"$output" "status=0"
	assertContains "Root-parent provenance validation should accept the direct-child result." \
		"$output" "shape=0"
	assertNotContains "Root-parent template construction must not introduce a double slash." \
		"$output" "template=//"
}

test_zxfer_ensure_run_tmp_root_validates_a_fresh_parent_once() {
	validation_log="$TEST_TMPDIR/fresh-parent-validation.log"
	: >"$validation_log"
	(
		zxfer_validate_temp_root_candidate() {
			printf '%s\n' "$1" >>"$validation_log"
			g_zxfer_temp_root_candidate_result=$1
		}
		g_zxfer_effective_tmpdir=""
		g_zxfer_effective_tmpdir_requested=""
		zxfer_ensure_run_tmp_root || exit 1
		zxfer_remove_run_tmp_root
	)
	assertEquals "A fresh parent is validated once before the first allocation." "$TEST_TMPDIR" "$(cat "$validation_log")"
}

test_zxfer_ensure_run_tmp_root_revalidates_memoized_tmpdir_before_mktemp() {
	effective_parent="$TEST_TMPDIR/effective-parent.$$"
	saved_parent="$TEST_TMPDIR/saved-effective-parent.$$"
	replacement_parent="$TEST_TMPDIR/replacement-parent.$$"
	mkdir -m 700 "$effective_parent" "$replacement_parent"
	TMPDIR=$effective_parent
	zxfer_try_get_effective_tmpdir >/dev/null ||
		fail "Unable to memoize the safe TMPDIR fixture."
	mv "$effective_parent" "$saved_parent"
	ln -s "$replacement_parent" "$effective_parent"

	zxfer_ensure_run_tmp_root >/dev/null 2>&1
	ensure_status=$?

	set -- "$replacement_parent"/zxfer.*
	assertEquals "Run-root allocation must reject a memoized TMPDIR pathname that was replaced before mktemp." \
		1 "$ensure_status"
	assertFalse "Rejected TMPDIR replacement must not allocate a run root in the symlink target." \
		"[ -e '$1' ]"
	rm -f "$effective_parent"
	mv "$saved_parent" "$effective_parent"
	TMPDIR=$TEST_TMPDIR
}

test_zxfer_find_default_tmpdir_skips_missing_and_unsafe_candidates() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	unsafe_tmp="$physical_tmpdir/default_candidate_unsafe"
	safe_tmp="$physical_tmpdir/default_candidate_safe"
	mkdir -p "$unsafe_tmp" "$safe_tmp"
	chmod 0777 "$unsafe_tmp"
	chmod 0700 "$safe_tmp"

	output=$(
		(
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$physical_tmpdir/default_candidate_missing" "$unsafe_tmp" "$safe_tmp"
			}
			zxfer_find_default_tmpdir
			printf 'status=%s result=%s\n' "$?" "$g_zxfer_temp_root_candidate_result"
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$unsafe_tmp"
			}
			zxfer_find_default_tmpdir
			printf 'none=%s result=<%s>\n' "$?" "$g_zxfer_temp_root_candidate_result"
			g_zxfer_temp_root_candidate_result=stale
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$physical_tmpdir/default_candidate_missing"
			}
			zxfer_find_default_tmpdir
			printf 'missing_only=%s result=<%s>\n' "$?" "$g_zxfer_temp_root_candidate_result"
		)
	)
	chmod 0700 "$unsafe_tmp"

	assertContains "The first safe default candidate should win over missing and unsafe ones." \
		"$output" "status=0 result=$safe_tmp"
	assertContains "No safe default candidate should fail with an empty result." \
		"$output" "none=1 result=<>"
	assertContains "Missing candidates must not leave a stale validated path." \
		"$output" "missing_only=1 result=<>"
}

test_zxfer_run_tmp_root_safe_shape_rejects_untrusted_parent_relationships() {
	capture_case() {
		g_zxfer_owned_run_tmp_root="/tmp/zxfer.$$.owned"
		g_zxfer_owned_run_tmp_root_parent="relative-parent"
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_owned_run_tmp_root"
		printf "relative_parent=%s\n" "$?"

		g_zxfer_owned_run_tmp_root="zxfer.$$.owned"
		g_zxfer_owned_run_tmp_root_parent="/"
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_owned_run_tmp_root"
		printf "relative_root=%s\n" "$?"

		g_zxfer_owned_run_tmp_root="/other/zxfer.$$.owned"
		g_zxfer_owned_run_tmp_root_parent="/tmp"
		zxfer_run_tmp_root_has_safe_owned_shape "$g_zxfer_owned_run_tmp_root"
		printf "wrong_parent=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Whole-root cleanup should reject a relative recorded parent." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "relative_parent=1"
	assertContains "A root-parent allocation record should still require an absolute child path." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "relative_root=1"
	assertContains "Whole-root cleanup should reject a child outside its exact recorded parent." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "wrong_parent=1"
}

test_zxfer_ensure_run_tmp_root_removes_an_allocation_whose_identity_cannot_be_recorded() {
	candidate_root="$TEST_TMPDIR/zxfer.$$.identity-failure"
	capture_case() {
		g_zxfer_run_tmp_root=""
		g_zxfer_owned_run_tmp_root=""
		g_zxfer_owned_run_tmp_root_parent=""
		g_zxfer_owned_run_tmp_root_identity=""
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		zxfer_validate_temp_root_candidate() {
			g_zxfer_temp_root_candidate_result="$TEST_TMPDIR"
		}
		mktemp() {
			mkdir "$candidate_root" || return 1
			printf "%s\n" "$candidate_root"
		}
		zxfer_get_private_directory_security_record() {
			return 1
		}

		zxfer_ensure_run_tmp_root
		printf "status=%s\n" "$?"
		if [ -e "$candidate_root" ]; then
			printf "candidate_exists=yes\n"
		else
			printf "candidate_exists=no\n"
		fi
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Run-root allocation should fail closed when its object identity cannot be recorded." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=1"
	assertContains "An unidentified run-root allocation should be removed before failure returns." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "candidate_exists=no"
}

test_runtime_artifact_file_helpers_restore_run_umask_and_work_under_noclobber() {
	(
		# Use 027 so the result never depends on the developer's umask.
		umask 027
		zxfer_ensure_run_tmp_root || exit 1
		printf 'recorded=%s\n' "$g_zxfer_run_umask"
		zxfer_create_runtime_artifact_file "mode-probe" >/dev/null || exit 1
		printf 'mode=%s umask=%s\n' \
			"$(zxfer_get_path_mode_octal "$g_zxfer_runtime_artifact_path_result")" "$(umask)"
		case $- in *C*) echo "noclobber=on" ;; *) echo "noclobber=off" ;; esac

		# A caller that already set noclobber keeps it. A signal trap can also
		# run with the allocator's set -C, so the overwriting helpers must work.
		set -C
		zxfer_create_runtime_artifact_file "mode-probe" >/dev/null || exit 1
		case $- in *C*) echo "noclobber=on" ;; *) echo "noclobber=off" ;; esac
		zxfer_write_runtime_artifact_file "$g_zxfer_runtime_artifact_path_result" "payload" &&
			printf 'write=%s\n' "$(cat "$g_zxfer_runtime_artifact_path_result")"
	) >"$TEST_TMPDIR/runtime_alloc_modes.out" 2>&1

	assertEquals "The file allocator should create 0600 files, restore the recorded run umask and the caller's noclobber state, and the overwriting writer should work under noclobber." \
		"recorded=0027
mode=600 umask=0027
noclobber=off
noclobber=on
write=payload" "$(cat "$TEST_TMPDIR/runtime_alloc_modes.out")"
}

test_runtime_artifact_allocators_skip_pre_seeded_counter_names_in_current_shell() {
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	g_zxfer_run_tmp_counter=0
	: >"$g_zxfer_run_tmp_root/skip-file.1"
	zxfer_create_runtime_artifact_file "skip-file" >/dev/null
	file_status=$?
	file_path=$g_zxfer_runtime_artifact_path_result
	mkdir -m 700 "$g_zxfer_run_tmp_root/skip-dir.3"
	zxfer_create_private_temp_dir "skip-dir" >/dev/null
	dir_status=$?
	dir_path=$g_zxfer_runtime_artifact_path_result

	assertEquals "File allocation should succeed after skipping a taken counter name." \
		0 "$file_status"
	assertEquals "File allocation should advance past the taken counter name." \
		"$g_zxfer_run_tmp_root/skip-file.2" "$file_path"
	assertEquals "Directory allocation should succeed after skipping a taken counter name." \
		0 "$dir_status"
	assertEquals "Directory allocation should advance past the taken counter name." \
		"$g_zxfer_run_tmp_root/skip-dir.4" "$dir_path"
}

test_runtime_artifact_allocators_fail_closed_when_the_target_path_rejects_writes() {
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	# A valid prefix longer than NAME_MAX (255 bytes on every supported file
	# system) cannot be created, even by root in the FreeBSD shunit2 guest,
	# where chmod-only fixtures are bypassable. A prefix holding a slash
	# would stop at the prefix check instead.
	long_prefix=z
	while [ "${#long_prefix}" -lt 300 ]; do
		long_prefix=$long_prefix$long_prefix
	done
	zxfer_create_runtime_artifact_file "$long_prefix" >/dev/null 2>&1
	file_status=$?
	file_result=$g_zxfer_runtime_artifact_path_result
	zxfer_create_private_temp_dir "$long_prefix" >/dev/null 2>&1
	dir_status=$?
	dir_result=$g_zxfer_runtime_artifact_path_result

	assertEquals "File allocation should fail closed when the target path rejects writes." \
		1 "$file_status"
	assertEquals "A failed file allocation should publish no path." "" "$file_result"
	assertEquals "Directory allocation should fail closed when the target path rejects writes." \
		1 "$dir_status"
	assertEquals "A failed directory allocation should publish no path." "" "$dir_result"
}

test_runtime_artifact_allocators_skip_taken_names_after_subshell_allocations() {
	# Allocate through command substitutions so the counter bumps never reach
	# this shell; the allocator must still hand out unique, existing paths.
	# The root exists first, as the eager session root does, so both
	# substitutions allocate in it rather than each in a root of its own.
	zxfer_ensure_run_tmp_root || fail "Unable to create the per-run temp root."
	# shellcheck disable=SC2119 # Use the default unnamed allocation in a subshell.
	first_path=$(zxfer_get_temp_file && printf '%s' "$g_zxfer_runtime_artifact_path_result")
	printf 'first payload\n' >"$first_path"
	# shellcheck disable=SC2119 # Use the default unnamed allocation in a subshell.
	second_path=$(zxfer_get_temp_file && printf '%s' "$g_zxfer_runtime_artifact_path_result")

	assertEquals "Both subshell allocations should use the shared run root." \
		"$g_zxfer_run_tmp_root $g_zxfer_run_tmp_root" "${first_path%/*} ${second_path%/*}"
	assertNotEquals "Subshell allocations should never reuse a taken temp path." \
		"$first_path" "$second_path"
	assertEquals "Subshell allocations should never truncate earlier allocations." \
		"first payload" "$(cat "$first_path")"
	assertTrue "Subshell allocations should create the later temp file." \
		"[ -f \"$second_path\" ]"
}

test_trap_cleanup_steps_keep_what_rm_could_not_remove() {
	output=$(
		(
			zxfer_ensure_run_tmp_root || exit 90
			rm() {
				return 1
			}
			zxfer_remove_run_tmp_root
			printf 'root_status=%s\n' "$?"
			printf 'root_retained=<%s>\n' "$([ -n "$g_zxfer_run_tmp_root" ] && printf yes || printf no)"
			unset -f rm
			zxfer_remove_run_tmp_root
			printf 'retry_root=<%s>\n' "$g_zxfer_run_tmp_root"
		)
	)

	assertContains "Run-root removal should report a root rm could not remove." \
		"$output" "root_status=1"
	assertContains "A run root rm could not remove should stay tracked for a later sweep." \
		"$output" "root_retained=<yes>"
	assertContains "A later sweep should remove what the failed one kept." \
		"$output" "retry_root=<>"
}

test_zxfer_cleanup_runtime_artifact_path_preserves_failure_when_delete_fails() {
	zxfer_create_runtime_artifact_file "cleanup-failure" >/dev/null ||
		fail "Unable to allocate the cleanup-failure fixture."
	artifact_path=$g_zxfer_runtime_artifact_path_result

	output=$(
		(
			rm() {
				return 1
			}
			zxfer_cleanup_runtime_artifact_path "$artifact_path"
			printf 'status=%s\n' "$?"
		)
	)

	assertContains "Runtime artifact cleanup should preserve failure when an artifact cannot be deleted." \
		"$output" "status=1"
	assertTrue "Runtime artifact cleanup failures should leave the undeleted artifact for whole-root cleanup." \
		"[ -e \"$artifact_path\" ]"
}

test_zxfer_cleanup_runtime_artifact_path_rejects_unowned_outside_paths() {
	outside_path="$TEST_TMPDIR/operator-data"
	mkdir -p "$outside_path"
	: >"$outside_path/must-survive"

	zxfer_cleanup_runtime_artifact_path "$outside_path" >/dev/null 2>&1
	cleanup_status=$?

	assertEquals "Generic runtime cleanup should reject paths outside the private root and exact registry." \
		1 "$cleanup_status"
	assertTrue "Rejected outside paths and their contents must remain untouched." \
		"[ -f '$outside_path/must-survive' ]"
}

test_zxfer_cleanup_runtime_artifact_path_rejects_replaced_run_root_parent() {
	zxfer_create_private_temp_dir "owned-child" >/dev/null
	owned_child=$g_zxfer_runtime_artifact_path_result
	run_root=$g_zxfer_run_tmp_root
	saved_root="$TEST_TMPDIR/saved-run-root.$$"
	external_root="$TEST_TMPDIR/external-run-root.$$"
	mkdir -p "$external_root/owned-child"
	: >"$external_root/owned-child/must-survive"
	mv "$run_root" "$saved_root"
	ln -s "$external_root" "$run_root"

	zxfer_cleanup_runtime_artifact_path "$owned_child" >/dev/null 2>&1
	cleanup_status=$?

	rm -f "$run_root"
	mv "$saved_root" "$run_root"
	zxfer_remove_run_tmp_root >/dev/null
	assertEquals "Child cleanup must reject a run-root pathname replaced by a symlink." \
		1 "$cleanup_status"
	assertTrue "Rejected run-root substitution must not traverse into and delete an external child." \
		"[ -f '$external_root/owned-child/must-survive' ]"
}

test_zxfer_remove_run_tmp_root_rejects_same_mode_owner_directory_replacement() {
	zxfer_create_private_temp_dir "original-child" >/dev/null
	run_root=$g_zxfer_run_tmp_root
	saved_root="$TEST_TMPDIR/saved-owned-run-root.$$"
	mv "$run_root" "$saved_root"
	mkdir -m 700 "$run_root"
	: >"$run_root/must-survive"

	zxfer_remove_run_tmp_root >/dev/null 2>&1
	remove_status=$?

	assertEquals "Whole-root cleanup must reject a same-owner mode-0700 directory that replaced the allocated object." \
		1 "$remove_status"
	assertTrue "Rejected run-root object replacement must not delete its contents." \
		"[ -f '$run_root/must-survive' ]"
	rm -f "$run_root/must-survive"
	rmdir "$run_root"
	mv "$saved_root" "$run_root"
	zxfer_remove_run_tmp_root >/dev/null
}

test_zxfer_run_tmp_root_lifecycle_compares_the_creation_record_without_id() {
	id_log="$TEST_TMPDIR/run-root-id.log"
	fake_id_dir="$TEST_TMPDIR/run-root-fake-id"
	rm -f "$id_log"
	mkdir -p "$fake_id_dir"
	# The effective-UID lookup runs `exec id`, so only a command on PATH can
	# stand in for it.
	printf '#!/bin/sh\nprintf "%%s\\n" "$*" >>"%s"\nexit 1\n' "$id_log" >"$fake_id_dir/id"
	chmod 755 "$fake_id_dir/id"
	output=$(
		(
			zxfer_discard_runtime_cleanup_state
			zxfer_ensure_run_tmp_root || exit 90
			run_root=$g_zxfer_run_tmp_root
			g_zxfer_effective_uid=""
			PATH="$fake_id_dir:$PATH"
			printf 'record_mode=%s\n' "${g_zxfer_owned_run_tmp_root_identity##*"$ZXFER_TAB"}"
			chmod 755 "$run_root"
			zxfer_remove_run_tmp_root
			printf 'widened_status=%s\n' "$?"
			chmod 700 "$run_root"
			zxfer_remove_run_tmp_root
			printf 'restored_status=%s\n' "$?"
			[ -e "$run_root" ] && printf '%s\n' 'root=present'
		)
	)

	assertContains "Root creation should record the private mode with its identity." \
		"$output" "record_mode=700"
	assertContains "Whole-root removal must refuse a root whose mode is no longer 0700." \
		"$output" "widened_status=1"
	assertContains "Whole-root removal should succeed once the recorded state is back." \
		"$output" "restored_status=0"
	assertNotContains "The removed root must not remain." "$output" "root=present"
	assertFalse "Whole-root removal must not run id." "[ -s '$id_log' ]"
}

test_zxfer_ensure_run_tmp_root_refuses_a_mktemp_answer_outside_its_template() {
	foreign_dir="$TEST_TMPDIR/operator-owned-dir.$$"
	mkdir -m 700 "$foreign_dir"
	: >"$foreign_dir/must-survive"
	capture_case() {
		zxfer_discard_runtime_cleanup_state
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		mktemp() {
			printf "%s\n" "$foreign_dir"
		}
		zxfer_ensure_run_tmp_root
		printf "status=%s root=<%s> owned=<%s> parent=<%s>\n" "$?" \
			"$g_zxfer_run_tmp_root" "$g_zxfer_owned_run_tmp_root" \
			"$g_zxfer_owned_run_tmp_root_parent"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Run-root creation should refuse a path outside the zxfer.<pid>.* template and record nothing." \
		"status=1 root=<> owned=<> parent=<>" "$ZXFER_TEST_CAPTURE_OUTPUT"
	assertTrue "A refused mktemp answer must not be removed." \
		"[ -f '$foreign_dir/must-survive' ]"
}

test_zxfer_ensure_run_tmp_root_rejects_a_root_that_is_not_mode_0700() {
	candidate_root="$TEST_TMPDIR/zxfer.$$.wide-mode"
	capture_case() {
		zxfer_discard_runtime_cleanup_state
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		mktemp() {
			mkdir -m 755 "$candidate_root" || return 1
			printf "%s\n" "$candidate_root"
		}
		zxfer_ensure_run_tmp_root
		printf "status=%s root=<%s>\n" "$?" "$g_zxfer_run_tmp_root"
		[ -e "$candidate_root" ] && printf "%s\n" "candidate=present"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Run-root allocation should fail closed when the new root is not private." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=1 root=<>"
	assertNotContains "A rejected run root should be removed before failure returns." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "candidate=present"
}

test_zxfer_ensure_run_tmp_root_accepts_special_bits_in_front_of_mode_0700() {
	candidate_root="$TEST_TMPDIR/zxfer.$$.setgid-mode"
	capture_case() {
		zxfer_discard_runtime_cleanup_state
		zxfer_try_get_effective_tmpdir() {
			g_zxfer_effective_tmpdir="$TEST_TMPDIR"
		}
		mktemp() {
			mkdir -m 700 "$candidate_root" || return 1
			printf "%s\n" "$candidate_root"
		}
		zxfer_get_private_directory_security_record() {
			g_zxfer_private_directory_record_result="2${ZXFER_TAB}0${ZXFER_TAB}2700"
		}
		zxfer_ensure_run_tmp_root
		printf "status=%s root=<%s>\n" "$?" "$g_zxfer_run_tmp_root"
		zxfer_run_tmp_root_is_current_private_dir "$g_zxfer_run_tmp_root"
		printf "current=%s\n" "$?"
		rmdir "$candidate_root"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "A 0700 root with a GNU-reported setgid bit (2700) should be accepted." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=0 root=<$candidate_root>"
	assertContains "Removal should accept the unchanged 2700 creation record." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "current=0"
}

test_runtime_artifact_allocators_reject_path_components_in_prefixes() {
	escape_path="$TEST_TMPDIR/escape.1"

	for invalid_prefix in . .. ../escape 'two words' "bad$ZXFER_TAB"; do
		g_zxfer_runtime_artifact_path_result=stale
		zxfer_create_runtime_artifact_file "$invalid_prefix" >/dev/null 2>&1
		file_status=$?
		assertEquals "Runtime artifact file prefixes should reject unsafe token ($invalid_prefix)." \
			1 "$file_status"
		assertEquals "Rejected file prefixes publish no path." \
			"" "$g_zxfer_runtime_artifact_path_result"

		g_zxfer_runtime_artifact_path_result=stale
		zxfer_create_private_temp_dir "$invalid_prefix" >/dev/null 2>&1
		dir_status=$?
		assertEquals "Runtime artifact directory prefixes should reject unsafe token ($invalid_prefix)." \
			1 "$dir_status"
		assertEquals "Rejected directory prefixes publish no path." \
			"" "$g_zxfer_runtime_artifact_path_result"
	done
	assertFalse "Rejected prefixes must not allocate outside the private run root." \
		"[ -e '$escape_path' ]"
}

test_zxfer_write_and_read_runtime_artifact_file_preserve_multiline_payloads() {
	read_output_file="$TEST_TMPDIR/runtime-readback.out"
	zxfer_create_runtime_artifact_file "runtime-readback" >/dev/null
	artifact_path=$g_zxfer_runtime_artifact_path_result
	payload=$(printf '%s\n' \
		"line one" \
		"line two")

	zxfer_write_runtime_artifact_file "$artifact_path" "$payload"
	write_status=$?
	zxfer_read_runtime_artifact_file "$artifact_path" >"$read_output_file"
	read_status=$?
	read_output=$(cat "$read_output_file")

	assertEquals "Runtime artifact writes should succeed for multiline payloads." \
		0 "$write_status"
	assertEquals "Runtime artifact reads should succeed for multiline payloads." \
		0 "$read_status"
	assertEquals "Runtime artifact reads should print nothing." \
		"" "$read_output"
	assertEquals "Runtime artifact reads should publish the exact multiline payload in shared scratch state." \
		"$payload" "$g_zxfer_runtime_artifact_read_result"
}

test_zxfer_read_runtime_artifact_file_preserves_trailing_blank_lines_exactly() {
	read_output_file="$TEST_TMPDIR/runtime-readback-trailing.out"
	scratch_output_file="$TEST_TMPDIR/runtime-readback-trailing.scratch"
	expected_hex="6c696e65206f6e650a0a0a"
	zxfer_create_runtime_artifact_file "runtime-readback-trailing" >/dev/null
	artifact_path=$g_zxfer_runtime_artifact_path_result
	printf 'line one\n\n\n' >"$artifact_path"

	zxfer_read_runtime_artifact_file "$artifact_path" >"$read_output_file"
	read_status=$?
	printf '%s' "$g_zxfer_runtime_artifact_read_result" >"$scratch_output_file"
	scratch_output_hex=$(od -An -tx1 -v "$scratch_output_file" | tr -d ' \n')

	assertEquals "Runtime artifact reads with trailing blank lines should succeed." \
		0 "$read_status"
	assertFalse "Runtime artifact reads should print nothing." \
		"[ -s '$read_output_file' ]"
	assertEquals "Runtime artifact reads should preserve trailing blank lines in shared scratch state." \
		"$expected_hex" "$scratch_output_hex"
}

test_zxfer_read_runtime_artifact_file_preserves_nonzero_status_and_clears_scratch() {
	artifact_path="$TEST_TMPDIR/runtime-readback-failure"
	: >"$artifact_path"

	output=$(
		(
			g_zxfer_runtime_artifact_read_result="stale-runtime-readback"
			cat() {
				return 26
			}
			zxfer_read_runtime_artifact_file "$artifact_path" >/dev/null
			status=$?
			printf 'status=%s\n' "$status"
			printf 'scratch=<%s>\n' "$g_zxfer_runtime_artifact_read_result"
		)
	)

	assertContains "Runtime artifact readback failures should preserve the original nonzero status." \
		"$output" "status=26"
	assertContains "Runtime artifact readback failures should clear the shared readback scratch state." \
		"$output" "scratch=<>"
}

test_zxfer_read_runtime_artifact_file_trimmed_strips_one_trailing_newline_from_scratch() {
	read_output_file="$TEST_TMPDIR/runtime-readback-trimmed.out"
	scratch_output_file="$TEST_TMPDIR/runtime-readback-trimmed.scratch"
	expected_scratch_hex="6c696e65206f6e650a0a"
	zxfer_create_runtime_artifact_file "runtime-readback-trimmed" >/dev/null
	artifact_path=$g_zxfer_runtime_artifact_path_result
	printf 'line one\n\n\n' >"$artifact_path"

	zxfer_read_runtime_artifact_file_trimmed "$artifact_path" >"$read_output_file"
	read_status=$?
	printf '%s' "$g_zxfer_runtime_artifact_read_result" >"$scratch_output_file"
	scratch_output_hex=$(od -An -tx1 -v "$scratch_output_file" | tr -d ' \n')

	assertEquals "Trimmed runtime artifact reads should preserve a successful status." \
		0 "$read_status"
	assertFalse "Trimmed runtime artifact reads should print nothing." \
		"[ -s '$read_output_file' ]"
	assertEquals "Trimmed runtime artifact reads should strip exactly one trailing newline in shared scratch state." \
		"$expected_scratch_hex" "$scratch_output_hex"
}

test_zxfer_read_runtime_artifact_file_trimmed_preserves_read_failures() {
	artifact_path="$TEST_TMPDIR/runtime-readback-trimmed-failure"
	: >"$artifact_path"

	output=$(
		(
			g_zxfer_runtime_artifact_read_result="stale-runtime-readback"
			zxfer_read_runtime_artifact_file() {
				g_zxfer_runtime_artifact_read_result=""
				return 29
			}
			zxfer_read_runtime_artifact_file_trimmed "$artifact_path" >/dev/null
			status=$?
			printf 'status=%s\n' "$status"
			printf 'scratch=<%s>\n' "$g_zxfer_runtime_artifact_read_result"
		)
	)

	assertContains "Trimmed runtime artifact reads should preserve lower-level read failures." \
		"$output" "status=29"
	assertContains "Trimmed runtime artifact reads should leave the lower-level failure scratch state intact." \
		"$output" "scratch=<>"
}

test_zxfer_write_runtime_artifact_file_creates_empty_files_without_caller_truncation() {
	artifact_path="$TEST_TMPDIR/runtime-empty-payload"

	zxfer_write_runtime_artifact_file "$artifact_path" ""
	write_status=$?

	assertEquals "Runtime artifact writes should succeed when asked to create an empty file." \
		0 "$write_status"
	assertTrue "Runtime artifact writes should create the destination file for empty payloads." \
		"[ -f \"$artifact_path\" ]"
	assertTrue "Runtime artifact writes should leave empty payload files at zero bytes." \
		"[ ! -s \"$artifact_path\" ]"
}

test_zxfer_write_runtime_artifact_file_suppresses_shell_redirection_stderr() {
	artifact_path="$TEST_TMPDIR/runtime-missing-parent/payload"

	output=$(
		(
			zxfer_write_runtime_artifact_file "$artifact_path" "payload"
			printf 'status=%s\n' "$?"
		) 2>&1
	)

	assertEquals "Runtime artifact write failures should stay silent so callers control the operator-facing error." \
		"status=1" "$output"
}

test_zxfer_write_runtime_artifact_file_preserves_non_redirection_failure_status() {
	artifact_path="$TEST_TMPDIR/runtime-nonredirection-failure"

	output=$(
		(
			printf() {
				return 7
			}
			set +e
			zxfer_write_runtime_artifact_file "$artifact_path" "payload"
			status=$?
			set -e
			command printf 'status=%s\n' "$status"
		)
	)

	assertContains "Runtime artifact writes should preserve non-redirection shell failures from the payload writer." \
		"$output" "status=7"
}

test_zxfer_write_runtime_artifact_lines_writes_truncates_and_normalizes_under_noclobber() {
	artifact_path="$TEST_TMPDIR/runtime-lines-noclobber"

	out=$(
		(
			set -C
			zxfer_write_runtime_artifact_lines "$artifact_path" "alpha" "beta" || exit 10
			first=$(cat "$artifact_path")
			zxfer_write_runtime_artifact_lines "$artifact_path" || exit 11
			empty_size=0
			[ ! -s "$artifact_path" ] || empty_size=1
			zxfer_write_runtime_artifact_lines "$TEST_TMPDIR/missing-dir/lines" "gamma" 2>"$TEST_TMPDIR/lines.err"
			missing_status=$?
			zxfer_write_runtime_artifact_lines "$TEST_TMPDIR/missing-dir/empty" 2>"$TEST_TMPDIR/empty.err"
			missing_empty_status=$?
			printf 'first=<%s> empty=%s missing=%s missing_empty=%s err=<%s>\n' \
				"$first" "$empty_size" "$missing_status" "$missing_empty_status" \
				"$(cat "$TEST_TMPDIR/lines.err")$(cat "$TEST_TMPDIR/empty.err")"
		)
	)
	run_status=$?

	assertEquals "Line writer should overwrite and truncate under set -C." 0 "$run_status"
	assertEquals "Line writer output and silent missing-dir normalization should match." \
		"first=<alpha
beta> empty=0 missing=1 missing_empty=1 err=<>" "$out"
}

test_runtime_artifact_cleanup_takes_only_direct_run_root_children() {
	child_statuses=$(
		(
			zxfer_ensure_run_tmp_root || exit 90
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_run_tmp_root/child"
			printf 'direct=%s ' "$?"
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_run_tmp_root/nested/child"
			printf 'nested=%s ' "$?"
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_run_tmp_root/.."
			printf 'dotdot=%s\n' "$?"
			zxfer_remove_run_tmp_root
		)
	)

	assertEquals "A contained runtime artifact must be one direct run-root child, never a nested or parent path." \
		"direct=0 nested=1 dotdot=1" "$child_statuses"
}

test_try_get_effective_tmpdir_fails_cleanly_when_no_safe_default_exists() {
	output=$(
		(
			unset TMPDIR
			g_zxfer_effective_tmpdir=""
			g_zxfer_effective_tmpdir_requested=""
			# A candidate list with no safe entry exhausts the fallback walk.
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$TEST_TMPDIR/no-such-default-candidate"
			}
			set +e
			zxfer_try_get_effective_tmpdir >/dev/null
			status=$?
			printf 'status=%s\n' "$status"
			printf 'requested=%s\n' "${g_zxfer_effective_tmpdir_requested:-}"
			printf 'effective=<%s>\n' "${g_zxfer_effective_tmpdir:-}"
		)
	)

	assertEquals "Temp-root resolution should fail cleanly when both TMPDIR and the built-in defaults are unavailable." \
		"status=1
requested=__ZXFER_DEFAULT_TMPDIR__
effective=<>" "$output"
}

# Reuse retains owned bytes and allocation counters; inherited outside paths
# are never adopted, even when they point to an existing operator file.
test_runtime_artifact_reuse_keeps_owned_files_and_replaces_outside_paths() {
	zxfer_ensure_runtime_artifact_file "" reusable || return
	reusable_file=$g_zxfer_runtime_artifact_path_result
	printf 'owned bytes\n' >"$reusable_file"
	allocation_count=$g_zxfer_run_tmp_counter
	zxfer_ensure_runtime_artifact_file "$reusable_file" reusable || return
	assertEquals "Reuse should return the owned path without allocating." \
		"$reusable_file|$allocation_count" "$g_zxfer_runtime_artifact_path_result|$g_zxfer_run_tmp_counter"
	assertEquals "Reuse must preserve the file's contents." "owned bytes" "$(cat "$reusable_file")"

	outside_file="$TEST_TMPDIR/reusable-operator-file"
	printf 'operator bytes\n' >"$outside_file"
	ln -s "$outside_file" "$TEST_TMPDIR/reusable-outside-link"
	zxfer_ensure_runtime_artifact_file "$TEST_TMPDIR/reusable-outside-link" reusable || return
	assertNotEquals "An outside path is replaced with a fresh owned file." \
		"$TEST_TMPDIR/reusable-outside-link" "$g_zxfer_runtime_artifact_path_result"
	assertContains "The replacement belongs to this run's root." \
		"$g_zxfer_runtime_artifact_path_result" "$g_zxfer_run_tmp_root/"
	assertEquals "Replacement files remain owner-only." \
		600 "$(zxfer_get_path_mode_octal "$g_zxfer_runtime_artifact_path_result")"
	assertEquals "The outside file is untouched." "operator bytes" "$(cat "$outside_file")"

	# Strict containment: .. escapes, nested paths, deleted children, symlinks,
	# and directories under the run root must never be reused.
	escape_target="$TEST_TMPDIR/reusable-dotdot-escape"
	printf 'escape bytes\n' >"$escape_target"
	nested_dir="$g_zxfer_run_tmp_root/nested-dir"
	mkdir -m 700 "$nested_dir"
	nested_file="$nested_dir/child"
	printf 'nested bytes\n' >"$nested_file"
	child_link="$g_zxfer_run_tmp_root/reusable-child-link"
	ln -s "$outside_file" "$child_link"
	rm -f "$reusable_file"

	for bad_candidate in \
		"$g_zxfer_run_tmp_root/../reusable-dotdot-escape" \
		"$nested_file" \
		"$reusable_file" \
		"$child_link" \
		"$nested_dir"; do
		zxfer_ensure_runtime_artifact_file "$bad_candidate" reusable || return
		replacement=$g_zxfer_runtime_artifact_path_result
		assertNotEquals "Unsafe candidate [$bad_candidate] must never be reused." \
			"$bad_candidate" "$replacement"
		assertTrue "Replacement for [$bad_candidate] must be a fresh regular non-symlink direct child." \
			"zxfer_runtime_artifact_path_is_run_root_child '$replacement' && [ -f '$replacement' ] && [ ! -L '$replacement' ]"
		assertEquals "Replacement for [$bad_candidate] must remain 0600." \
			600 "$(zxfer_get_path_mode_octal "$replacement")"
	done
	assertEquals "Escaped target must stay untouched." "escape bytes" "$(cat "$escape_target")"
	assertEquals "Symlink target must stay untouched." "operator bytes" "$(cat "$outside_file")"
}

test_runtime_artifact_reuse_preserves_allocation_failure_status_and_clears_result() {
	output=$(
		g_zxfer_runtime_artifact_path_result=stale
		zxfer_create_runtime_artifact_file() { return 47; }
		status=0
		zxfer_ensure_runtime_artifact_file "" reusable || status=$?
		printf 'status=%s path=<%s>\n' "$status" "$g_zxfer_runtime_artifact_path_result"
	)
	assertEquals "A failed allocation has no reusable path and retains its status." \
		"status=47 path=<>" "$output"
}

test_get_temp_file_uses_physical_tmpdir_for_symlinked_tmpdir_paths() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	real_tmp="$physical_tmpdir/tmp_real"
	link_tmp="$physical_tmpdir/tmp_link"
	mkdir -p "$real_tmp"
	ln -s "$real_tmp" "$link_tmp"
	TMPDIR="$link_tmp"
	g_zxfer_effective_tmpdir=""
	g_zxfer_effective_tmpdir_requested=""

	file=$(zxfer_get_temp_file && printf '%s' "$g_zxfer_runtime_artifact_path_result")

	case "$file" in
	"$real_tmp"/*) inside_real=0 ;;
	*) inside_real=1 ;;
	esac
	case "$file" in
	"$link_tmp"/*) inside_link=0 ;;
	*) inside_link=1 ;;
	esac

	assertEquals "Temp files should use the physical TMPDIR target instead of the symlinked path." 0 "$inside_real"
	assertEquals "Temp files should not be created through the symlinked TMPDIR path itself." 1 "$inside_link"
	assertTrue "Temp file should exist under the physical TMPDIR path." "[ -f \"$file\" ]"

	rm -f "$file"
	TMPDIR="$TEST_TMPDIR"
}

test_get_temp_file_throws_when_mktemp_fails() {
	set +e
	output=$(
		(
			mktemp() {
				return 1
			}
			zxfer_throw_error() {
				printf '%s\n' "$1"
				exit 1
			}
			zxfer_get_temp_file
		)
	)
	status=$?

	assertEquals "Temporary-file allocation failures should abort." 1 "$status"
	assertContains "Temporary-file allocation failures should use the documented error." \
		"$output" "Error creating temporary file."
}

test_runtime_artifact_helpers_do_not_clobber_generic_caller_locals() {
	output=$(
		(
			l_prefix="caller-prefix"
			l_artifact_name="caller-name"
			l_artifact_path="caller-path"
			l_run_tmp_root="caller-root"
			zxfer_create_private_temp_dir "helper-dir" || exit 11
			zxfer_create_runtime_artifact_file "helper-file" || exit 12
			zxfer_runtime_artifact_path_is_run_root_child \
				"$g_zxfer_runtime_artifact_path_result" || exit 13
			printf '%s|%s|%s|%s\n' "$l_prefix" "$l_artifact_name" \
				"$l_artifact_path" "$l_run_tmp_root"
		)
	)
	status=$?

	assertEquals "Runtime artifact helpers should preserve generic caller local names." \
		"0|caller-prefix|caller-name|caller-path|caller-root" "$status|$output"
}

# The candidates stand in for a memory-backed default listed first and a
# disk-backed one.
test_zxfer_try_get_effective_tmpdir_prefers_a_safe_tmpdir_then_the_first_safe_default() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	explicit_tmp="$physical_tmpdir/effective_tmp_explicit"
	insecure_tmp="$physical_tmpdir/effective_tmp_insecure"
	ram_tmp="$physical_tmpdir/effective_tmp_ram"
	disk_tmp="$physical_tmpdir/effective_tmp_disk"
	mkdir -p "$explicit_tmp" "$insecure_tmp" "$ram_tmp" "$disk_tmp"
	chmod 0777 "$insecure_tmp"
	output=$(
		(
			zxfer_list_default_tmpdir_candidates() {
				printf '%s\n' "$ram_tmp" "$disk_tmp"
			}
			# Each row is LABEL:TMPDIR; an empty TMPDIR means unset.
			for tmpdir_row in "unset:" "explicit:$explicit_tmp" \
				"unsafe:$insecure_tmp"; do
				if [ -n "${tmpdir_row#*:}" ]; then
					TMPDIR=${tmpdir_row#*:}
				else
					unset TMPDIR
				fi
				g_zxfer_effective_tmpdir=""
				g_zxfer_effective_tmpdir_requested=""
				zxfer_try_get_effective_tmpdir
				printf '%s=%s <%s> key=<%s>\n' "${tmpdir_row%%:*}" "$?" \
					"$g_zxfer_effective_tmpdir" "$g_zxfer_effective_tmpdir_requested"
			done
		)
	)
	chmod 0700 "$insecure_tmp"

	assertEquals "An unset TMPDIR takes the first safe default under the default key, a safe TMPDIR wins over the defaults, and an unsafe one falls back to the first safe default." \
		"unset=0 <$ram_tmp> key=<__ZXFER_DEFAULT_TMPDIR__>
explicit=0 <$explicit_tmp> key=<$explicit_tmp>
unsafe=0 <$ram_tmp> key=<$insecure_tmp>" "$output"
}

test_zxfer_unsafe_tmpdir_fallback_note_is_held_until_option_parsing_emits_it() {
	# The eager run temp root decides TMPDIR safety in session startup,
	# BEFORE -V parsing; the advisory must be held and replayed once option
	# parsing knows the verbosity state instead of being silently dropped.
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	insecure_tmp="$physical_tmpdir/effective_tmp_note_insecure"
	safe_tmp="$physical_tmpdir/effective_tmp_note_safe"
	mkdir -p "$insecure_tmp" "$safe_tmp"
	chmod 0777 "$insecure_tmp"
	pre_parse_stderr="$TEST_TMPDIR/tmpdir_note_pre_parse.stderr"
	post_parse_stderr="$TEST_TMPDIR/tmpdir_note_post_parse.stderr"
	immediate_stderr="$TEST_TMPDIR/tmpdir_note_immediate.stderr"
	(
		TMPDIR="$insecure_tmp"
		g_option_V_very_verbose=0
		g_zxfer_effective_tmpdir=""
		g_zxfer_effective_tmpdir_requested=""
		g_zxfer_tmpdir_fallback_note=""
		zxfer_list_default_tmpdir_candidates() {
			printf '%s\n' "$safe_tmp"
		}
		zxfer_try_get_effective_tmpdir >/dev/null 2>"$pre_parse_stderr" || exit $?
		g_option_V_very_verbose=1
		zxfer_emit_pending_tmpdir_fallback_note 2>"$post_parse_stderr"
		# A second replay must stay silent: the note is consumed on emission.
		zxfer_emit_pending_tmpdir_fallback_note 2>>"$post_parse_stderr"
	)
	held_status=$?
	(
		TMPDIR="$insecure_tmp"
		g_option_V_very_verbose=1
		g_zxfer_effective_tmpdir=""
		g_zxfer_effective_tmpdir_requested=""
		g_zxfer_tmpdir_fallback_note=""
		zxfer_list_default_tmpdir_candidates() {
			printf '%s\n' "$safe_tmp"
		}
		zxfer_try_get_effective_tmpdir >/dev/null 2>"$immediate_stderr" || exit $?
	)
	immediate_status=$?
	chmod 0700 "$insecure_tmp"

	assertEquals "The held-advisory fallback path should still resolve the temp root cleanly." \
		0 "$held_status"
	assertEquals "No advisory should print while -V state is still unknown." \
		"" "$(cat "$pre_parse_stderr")"
	assertEquals "The held advisory should replay exactly once under -V after option parsing." \
		"Ignoring unsafe TMPDIR $insecure_tmp; using $safe_tmp instead." \
		"$(cat "$post_parse_stderr")"
	assertEquals "The immediate-advisory fallback path should still resolve the temp root cleanly." \
		0 "$immediate_status"
	assertEquals "The advisory should print at decision time when -V is already live." \
		"Ignoring unsafe TMPDIR $insecure_tmp; using $safe_tmp instead." \
		"$(cat "$immediate_stderr")"
}

test_zxfer_try_get_effective_tmpdir_reuses_cached_value_in_current_shell() {
	physical_tmpdir=$(cd -P "$TEST_TMPDIR" && pwd)
	cached_tmp="$physical_tmpdir/effective_tmp_cached"
	mkdir -p "$cached_tmp"
	TMPDIR="$cached_tmp"
	g_zxfer_effective_tmpdir=""
	g_zxfer_effective_tmpdir_requested=""

	first_out="$TEST_TMPDIR/effective_tmp_first.out"
	second_out="$TEST_TMPDIR/effective_tmp_second.out"
	zxfer_try_get_effective_tmpdir && printf '%s\n' "$g_zxfer_effective_tmpdir" >"$first_out"
	first_status=$?
	zxfer_try_get_effective_tmpdir && printf '%s\n' "$g_zxfer_effective_tmpdir" >"$second_out"
	second_status=$?

	assertEquals "The first effective TMPDIR lookup should succeed for a trusted directory." \
		0 "$first_status"
	assertEquals "Repeated effective TMPDIR lookups should reuse the cached value." \
		0 "$second_status"
	assertEquals "The first lookup should return the trusted TMPDIR path." \
		"$cached_tmp" "$(cat "$first_out")"
	assertEquals "The cached lookup should return the same TMPDIR path." \
		"$cached_tmp" "$(cat "$second_out")"
	assertEquals "The cached TMPDIR path should remain stored in the current shell." \
		"$cached_tmp" "$g_zxfer_effective_tmpdir"
	assertEquals "The cached TMPDIR request key should remain stored in the current shell." \
		"$cached_tmp" "$g_zxfer_effective_tmpdir_requested"

	TMPDIR="$TEST_TMPDIR"
}

test_zxfer_create_private_temp_dir_returns_failure_when_effective_tmpdir_lookup_fails_in_current_shell() {
	zxfer_try_get_effective_tmpdir() {
		return 1
	}

	zxfer_create_private_temp_dir "zxfer_private_tmp" >"$TEST_TMPDIR/private_temp_dir.out" 2>/dev/null
	status=$?

	zxfer_source_modules_for_tests "$ZXFER_ROOT"

	assertEquals "Private temp directory creation should fail when the effective temp root cannot be determined." \
		1 "$status"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
