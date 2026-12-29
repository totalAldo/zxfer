#!/bin/sh
#
# shunit2 tests for zxfer_cleanup_child_wrapper.sh.
#
# shellcheck disable=SC1090,SC2016,SC2034,SC2154,SC2317,SC2329

TESTS_DIR=$(dirname "$0")

# shellcheck source=tests/test_helper.sh
. "$TESTS_DIR/test_helper.sh"

oneTimeSetUp() {
	zxfer_test_create_tmpdir "zxfer_cleanup_child_wrapper"
}

setUp() {
	ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY=1 \
		. "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh"
	unset ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY
}

test_cleanup_child_wrapper_start_token_validates_inputs_and_preserves_shell_state() {
	token_file="$TEST_TMPDIR/cleanup_child_wrapper.start_token"
	glob_token_file="$TEST_TMPDIR/cleanup_child_wrapper.glob_token"
	capture_case() {
		ps() {
			printf "%s\n" "STARTED" "  Wed * Jul 15   12:34:56 2026 "
		}

		zxfer_cleanup_child_wrapper_get_process_start_token "" lstart >/dev/null
		printf "invalid_pid_status=%s\n" "$?"
		zxfer_cleanup_child_wrapper_get_process_start_token 701 invalid >/dev/null
		printf "invalid_selector_status=%s\n" "$?"

		unset IFS
		set -f
		zxfer_cleanup_child_wrapper_get_process_start_token 701 lstart >"$token_file"
		printf "token_status=%s\n" "$?"
		printf "token=<%s>\n" "$(cat "$token_file")"
		case $- in
		*f*) printf "globbing=disabled\n" ;;
		*) printf "globbing=enabled\n" ;;
		esac
		if [ "${IFS+set}" = set ]; then
			printf "ifs=set\n"
		else
			printf "ifs=unset\n"
		fi

		IFS="|"
		set +f
		zxfer_cleanup_child_wrapper_get_process_start_token 701 >"$glob_token_file"
		printf "custom_ifs=<%s>\n" "$IFS"
		case $- in
		*f*) printf "custom_globbing=disabled\n" ;;
		*) printf "custom_globbing=enabled\n" ;;
		esac
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Start-token lookup should reject an empty PID." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "invalid_pid_status=1"
	assertContains "Start-token lookup should reject an unsupported ps selector." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "invalid_selector_status=1"
	assertContains "Start-token lookup should squeeze whitespace and keep globs literal." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "token=<lstart:Wed * Jul 15 12:34:56 2026>"
	assertContains "Start-token lookup should preserve caller-disabled globbing." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "globbing=disabled"
	assertContains "Start-token lookup should restore an originally unset IFS." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "ifs=unset"
	assertEquals "The default selector should be lstart, with globs literal under enabled globbing." \
		"lstart:Wed * Jul 15 12:34:56 2026" "$(cat "$glob_token_file")"
	assertContains "Start-token lookup should restore a caller-defined IFS exactly." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "custom_ifs=<|>"
	assertContains "Start-token lookup should leave caller-enabled globbing enabled." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "custom_globbing=enabled"
}

test_cleanup_child_wrapper_start_token_reads_the_line_after_a_header() {
	capture_case() {
		ps() {
			[ "$2" = "stime" ] || return 1
			printf "%s\n" "STIME" "  Jul 18   12:34  " "ignored"
		}

		zxfer_cleanup_child_wrapper_get_process_start_token 701 stime
		printf "status=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Header-form ps output should yield the squeezed second line." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "stime:Jul 18 12:34
status=0"
}

test_cleanup_child_wrapper_start_token_fails_closed_when_ps_has_no_record() {
	capture_case() {
		ps() {
			return 37
		}

		zxfer_cleanup_child_wrapper_get_process_start_token 701 stime
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Start-token lookup should fail closed after both ps forms return no record." \
		1 "$ZXFER_TEST_CAPTURE_STATUS"
	assertEquals "Failed start-token lookup should not publish a partial identity." \
		"" "$ZXFER_TEST_CAPTURE_OUTPUT"
}

test_cleanup_child_wrapper_helpers_cover_current_shell_paths() {
	capture_case() {
		set +e
		ps() {
			case "$*" in
			-A* | *" -A "*)
				printf "%s\n" "$$ 1 wrapper-token"
				printf "%s\n" "701 $$ child-token"
				printf "%s\n" "702 701 grandchild-token"
				;;
			*" -p 701") printf "STARTED\n%s\n" "child-token" ;;
			*" -p 702") printf "STARTED\n%s\n" "grandchild-token" ;;
			esac
		}
		kill() {
			printf "kill:%s\n" "${3:-$2}"
			return 0
		}

		descendants=$(zxfer_cleanup_child_wrapper_list_descendants)
		printf "descendants=<%s>\n" "$(printf "%s\n" "$descendants" | cut -f1 | tr "\n" " " | sed "s/[[:space:]]*$//")"
		zxfer_cleanup_child_wrapper_signal_descendant_records "$descendants" TERM
		printf "signal=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Cleanup child wrapper should enumerate descendant pids in descending order." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "descendants=<702 701>"
	assertContains "Cleanup child wrapper should signal each enumerated descendant." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "kill:702"
	assertContains "Cleanup child wrapper should signal later descendants too." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "kill:701"
	assertContains "Signalling should return success when every descendant signal succeeds." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "signal=0"
}

test_cleanup_child_wrapper_snapshot_and_getter_share_stime_header_fallback() {
	ps_log="$TEST_TMPDIR/cleanup_child_wrapper.stime_ps"
	signal_log="$TEST_TMPDIR/cleanup_child_wrapper.stime_signal"
	capture_case() {
		LC_ALL=fr_FR
		ps() {
			printf "LC_ALL=%s args=%s\n" "$LC_ALL" "$*" >>"$ps_log"
			if [ "$1" = "-A" ]; then
				[ "${7:-}" = "stime" ] || return 1
				printf "PID PPID STIME\n%s 1 root-stime\n701 %s child-stime\n" "$$" "$$"
				return 0
			fi
			[ "${2:-}" = "stime" ] || return 1
			printf "STIME\nchild-stime\n"
		}
		kill() {
			printf "signal:%s\n" "$*" >>"$signal_log"
			return 0
		}
		records=$(zxfer_cleanup_child_wrapper_list_descendants)
		printf "records=<%s>\n" "$records"
		zxfer_cleanup_child_wrapper_signal_descendant_records "$records" TERM
		printf "status=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Header-form stime fallback should retain the same selector in the snapshot record." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "701	stime:child-stime"
	assertContains "The matching getter fallback should validate and signal the descendant." \
		"$(cat "$signal_log")" "signal:-s TERM 701"
	assertNotContains "Every snapshot and getter ps call must force the C locale." \
		"$(cat "$ps_log")" "LC_ALL=fr_FR"
}

test_cleanup_child_wrapper_snapshot_uses_headered_lstart_directly() {
	ps_log="$TEST_TMPDIR/cleanup_child_wrapper.lstart_ps"
	: >"$ps_log"
	capture_case() {
		ps() {
			printf "%s\n" "$*" >>"$ps_log"
			case "$*" in
			*" lstart")
				printf "PID PPID STARTED\n%s 1 wrapper-token\n701 %s child-token\n" "$$" "$$"
				return 0
				;;
			esac
			return 37
		}

		zxfer_cleanup_child_wrapper_list_descendants
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Header-form lstart discovery should succeed on the first ps invocation." \
		0 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "Header-form lstart discovery should retain the selected identity format." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "701	lstart:child-token"
	assertEquals "Discovery should invoke ps once with headered lstart." \
		"-A -o pid -o ppid -o lstart" "$(cat "$ps_log")"
}

test_cleanup_child_wrapper_rejects_partial_output_when_both_ps_probes_fail() {
	capture_case() {
		ps() {
			[ "${7:-}" = stime ] || return 1
			printf '%s\n' "PID PPID STIME" "700 1 wrapper-token" "701 700 child-token"
			return 23
		}

		zxfer_cleanup_child_wrapper_list_descendants 700
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Discovery should propagate the failed fallback probe's status." \
		23 "$ZXFER_TEST_CAPTURE_STATUS"
	assertEquals "A failed ps must not publish partial descendant records." \
		"" "$ZXFER_TEST_CAPTURE_OUTPUT"
}

test_cleanup_child_wrapper_validated_roots_retain_matches_and_fail_closed_on_live_unknowns() {
	roots_file="$TEST_TMPDIR/cleanup_child_wrapper.validated_roots"
	: >"$roots_file"
	capture_case() {
		zxfer_cleanup_child_wrapper_get_process_start_token() {
			case "$1" in
			701) printf "%s\n" "lstart:matching-token" ;;
			*) return 1 ;;
			esac
		}
		kill() {
			[ "$2" = "0" ] && [ "$3" = "702" ]
		}
		ps() { printf "%s\n" " S"; }
		zxfer_cleanup_child_wrapper_list_descendants() {
			printf "%s\n" "$1" >"$roots_file"
			return 0
		}

		zxfer_cleanup_child_wrapper_extend_stopped_descendant_records \
			"701	lstart:matching-token
702	lstart:unavailable-token"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "A live descendant with an unreadable identity should make root refresh fail closed." \
		1 "$ZXFER_TEST_CAPTURE_STATUS"
	# Compare the whole line: the shell's own PID leads it and may contain 702.
	assertEquals "Only the wrapper and the matching identity may be refresh roots; the unreadable one must not." \
		"$$ 701" "$(cat "$roots_file")"
}

test_cleanup_child_wrapper_signal_treats_exited_signal_race_as_success() {
	capture_case() {
		zxfer_cleanup_child_wrapper_get_process_start_token() {
			printf "%s\n" "lstart:matching-token"
		}
		kill() {
			return 1
		}
		zxfer_cleanup_child_wrapper_signal_descendant_records \
			"701	lstart:matching-token" TERM
		printf "status=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "A descendant that exits between identity validation and signal delivery should be treated as gone." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=0"
}

test_cleanup_child_wrapper_signal_fails_closed_for_live_unverifiable_or_unsignallable_descendants() {
	signal_log="$TEST_TMPDIR/cleanup_child_wrapper.signal_failures"
	capture_case() {
		zxfer_cleanup_child_wrapper_get_process_start_token() {
			case "$1" in
			702) printf "%s\n" "lstart:matching-token" ;;
			704) printf "%s\n" "lstart:replacement-token" ;;
			*) return 1 ;;
			esac
		}
		kill() {
			if [ "$2" = "0" ]; then
				return 0
			fi
			printf "%s\n" "$*" >>"$signal_log"
			return 1
		}
		ps() { printf "%s\n" " S"; }
		# An unreadable token must not match a record whose token is empty.
		empty_token_record=$(printf "%s\t" 703)

		# Each live record alone must fail teardown: 701 has an unreadable
		# token, 702 cannot be signalled, 703 recorded no token, and 704 is a
		# recycled PID whose token changed.
		for record in "701	lstart:unavailable-token" \
			"702	lstart:matching-token" "$empty_token_record" \
			"704	lstart:original-token"; do
			zxfer_cleanup_child_wrapper_signal_descendant_records "$record" TERM
			printf "%s=%s\n" "${record%%	*}" "$?"
		done
		roots_capture="$TEST_TMPDIR/cleanup_child_wrapper.empty_token_roots"
		zxfer_cleanup_child_wrapper_list_descendants() {
			printf "%s\n" "$1" >"$roots_capture"
			return 0
		}
		zxfer_cleanup_child_wrapper_extend_stopped_descendant_records \
			"$empty_token_record"
		roots_status=$?
		printf "roots=<%s> roots_status=%s\n" "$(cat "$roots_capture")" "$roots_status"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Live descendants that cannot be verified or signalled should each fail teardown closed." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "701=1
702=1
703=1
704=1"
	assertContains "A live PID with an unreadable token never becomes a validated root." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "roots=<$$> roots_status=1"
	assertNotContains "An unverifiable live PID must never receive the requested signal." \
		"$(cat "$signal_log")" "TERM 701"
	assertNotContains "A live PID with an empty recorded token must never be signalled." \
		"$(cat "$signal_log")" "TERM 703"
	assertNotContains "A recycled PID must never receive the requested signal." \
		"$(cat "$signal_log")" "TERM 704"
	assertContains "A verified live PID should still receive the requested signal attempt." \
		"$(cat "$signal_log")" "TERM 702"
}

test_cleanup_child_wrapper_extend_stopped_records_publishes_validated_work_after_failures() {
	capture_case() {
		zxfer_cleanup_child_wrapper_verify_record() {
			case "$1" in
			700) return 0 ;;
			*) return 2 ;;
			esac
		}
		zxfer_cleanup_child_wrapper_list_descendants() {
			printf "%s\n" "701	lstart:fresh-token"
		}
		zxfer_cleanup_child_wrapper_signal_descendant_records() {
			return 41
		}

		zxfer_cleanup_child_wrapper_extend_stopped_descendant_records \
			"799	lstart:unverifiable-token"
		printf "first_status=%s\n" "$?"
		printf "first_records=<%s>\n" "$g_zxfer_cleanup_wrapper_extended_records"

		zxfer_cleanup_child_wrapper_extend_stopped_descendant_records \
			"700	lstart:retained-token
700	lstart:retained-token"
		printf "second_status=%s\n" "$?"
		printf "second_records=<%s>\n" "$g_zxfer_cleanup_wrapper_extended_records"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Refresh should preserve the first identity-validation failure." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "first_status=1"
	assertContains "Refresh should publish independently discovered records after an earlier validation failure." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "first_records=<799	lstart:unverifiable-token
701	lstart:fresh-token>"
	assertContains "Refresh should surface a STOP failure when prior validation succeeded." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "second_status=41"
	assertContains "Refresh should retain deduplicated old and newly discovered records for later KILL attempts." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "second_records=<700	lstart:retained-token
701	lstart:fresh-token>"
}

test_cleanup_child_wrapper_on_signal_deduplicates_descendants_across_refresh_passes() {
	signal_log="$TEST_TMPDIR/cleanup_child_wrapper.dedup_signals"
	pass_file="$TEST_TMPDIR/cleanup_child_wrapper.dedup_pass"
	: >"$signal_log"
	printf '0\n' >"$pass_file"
	capture_case() {
		zxfer_cleanup_child_wrapper_list_descendants() {
			l_test_pass=$(($(cat "$pass_file") + 1))
			printf '%s\n' "$l_test_pass" >"$pass_file"
			if [ "$l_test_pass" -eq 1 ]; then
				printf "701\tlstart:tok1\n"
			else
				printf "702\tlstart:tok2\n701\tlstart:tok1\n"
			fi
		}
		zxfer_cleanup_child_wrapper_get_process_start_token() {
			case "$1" in
			701) printf "lstart:tok1\n" ;;
			702) printf "lstart:tok2\n" ;;
			*) return 1 ;;
			esac
		}
		zxfer_cleanup_child_wrapper_abort_grace_wait() { :; }
		kill() {
			printf "%s:%s\n" "$2" "$3" >>"$signal_log"
			return 0
		}
		zxfer_cleanup_child_wrapper_on_signal
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Deduplicated teardown should exit with status 143." \
		143 "$ZXFER_TEST_CAPTURE_STATUS"
	assertEquals "Each unique surviving descendant should be KILLed exactly once." \
		"1|1" "$(grep -c '^KILL:701$' "$signal_log")|$(grep -c '^KILL:702$' "$signal_log")"
}

test_cleanup_child_wrapper_on_signal_terms_kills_and_reaps_before_exiting_143() {
	marker_file="$TEST_TMPDIR/cleanup_child_wrapper.on_signal"
	capture_case() {
		zxfer_cleanup_child_wrapper_list_descendants() {
			return 0
		}
		# Record TERM and KILL; the STOP refreshes between them have their
		# own test.
		zxfer_cleanup_child_wrapper_signal_descendant_records() {
			[ "$2" = STOP ] ||
				printf "%s\n" "signalled:$2" >>"$marker_file"
		}
		zxfer_cleanup_child_wrapper_abort_grace_wait() { :; }
		# The stand-in direct child 4242 must never be a real process.
		kill() { :; }
		wait() {
			printf "%s\n" "waited:$1" >>"$marker_file"
			return 0
		}
		l_cleanup_wrapper_child_pid=4242
		zxfer_cleanup_child_wrapper_on_signal
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Cleanup child wrapper signal handling should use the documented 143 exit status." \
		143 "$ZXFER_TEST_CAPTURE_STATUS"
	assertEquals "Cleanup child wrapper signal handling should TERM descendants, KILL survivors, then reap the direct wrapped child." \
		"signalled:TERM
signalled:KILL
waited:4242" "$(cat "$marker_file")"
}

test_cleanup_child_wrapper_list_descendants_preserves_awk_failures() {
	capture_case() {
		g_cmd_awk=""
		ps() {
			printf "%s\n" "$$ 1 wrapper-token" "701 $$ child-token"
		}
		awk() {
			return 41
		}

		zxfer_cleanup_child_wrapper_list_descendants >/dev/null
		printf "status=%s\n" "$?"
	}
	zxfer_test_capture_subshell capture_case

	assertContains "Cleanup child wrapper descendant discovery must not let sort mask an awk failure." \
		"$ZXFER_TEST_CAPTURE_OUTPUT" "status=41"
}

test_cleanup_child_wrapper_list_descendants_uses_c_locale_g_cmd_awk_and_skips_sort_when_empty() {
	l_awk_log="$TEST_TMPDIR/cleanup_child_wrapper.awk_env"
	l_fake_awk="$TEST_TMPDIR/cleanup_child_wrapper_fake_awk"
	l_real_awk=$(command -v awk)
	: >"$l_awk_log"
	cat >"$l_fake_awk" <<EOF
#!/bin/sh
printf 'LC_ALL=%s\n' "\${LC_ALL:-unset}" >>"$l_awk_log"
exec "$l_real_awk" "\$@"
EOF
	chmod +x "$l_fake_awk"

	capture_case() {
		LC_ALL=POSIX
		export LC_ALL
		g_cmd_awk=$l_fake_awk
		ps() {
			printf '%s\n' "$$ 1 wrapper-token"
		}
		sort() {
			printf 'unexpected sort\n' >&2
			return 99
		}

		l_empty_out=$(zxfer_cleanup_child_wrapper_list_descendants)
		printf 'status=%s out=<%s>\n' "$?" "$l_empty_out"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Empty descendant sets should return 0 with no output and skip sort." \
		"status=0 out=<>" "$ZXFER_TEST_CAPTURE_OUTPUT"
	assertEquals "Descendant discovery should invoke g_cmd_awk under LC_ALL=C." \
		"LC_ALL=C" "$(cat "$l_awk_log")"
}

# A descendant that exited while its parent was stopped is a zombie. illumos
# may report no start time for one, which changes its token; it is gone, not
# recycled, and teardown succeeds without signalling it.
test_cleanup_child_wrapper_treats_an_exited_descendant_with_a_changed_token_as_stopped() {
	signal_log="$TEST_TMPDIR/cleanup_child_wrapper.zombie-signals"
	for exit_state in reaped zombie; do
		: >"$signal_log"
		capture_case() {
			zxfer_cleanup_child_wrapper_get_process_start_token() {
				printf "%s\n" "stime:Jan_01"
			}
			kill() {
				printf "kill:%s\n" "$*" >>"$signal_log"
				[ "$exit_state" = zombie ] && [ "$2" = "0" ]
			}
			# illumos ps has no stat column; its s column says Z.
			ps() {
				[ "$2" = "s=" ] || return 1
				printf "%s\n" "Z"
			}
			roots_file="$TEST_TMPDIR/cleanup_child_wrapper.zombie_roots"
			zxfer_cleanup_child_wrapper_list_descendants() {
				printf "%s\n" "$1" >"$roots_file"
				return 0
			}
			zxfer_cleanup_child_wrapper_signal_descendant_records \
				"701	stime:17:19:22" KILL
			printf "signal_status=%s\n" "$?"
			zxfer_cleanup_child_wrapper_extend_stopped_descendant_records \
				"701	stime:17:19:22"
			roots_status=$?
			printf "roots=<%s> roots_status=%s\n" "$(cat "$roots_file")" "$roots_status"
		}
		zxfer_test_capture_subshell capture_case

		assertContains "A $exit_state descendant with a changed token should not fail teardown." \
			"$ZXFER_TEST_CAPTURE_OUTPUT" "signal_status=0"
		assertContains "A $exit_state descendant should not fail root refresh or become a root." \
			"$ZXFER_TEST_CAPTURE_OUTPUT" "roots=<$$> roots_status=0"
		assertEquals "A $exit_state descendant is only probed, never signalled." \
			"kill:-s 0 701
kill:-s 0 701" "$(cat "$signal_log")"
	done
}

test_cleanup_child_wrapper_pid_is_running_tells_a_real_zombie_from_a_live_process() {
	# The parent execs sleep, which never reaps, so its child stays a zombie.
	# The child must outlive that exec: ksh93 (illumos sh) reaps a finished
	# background job before exec, so `sleep 0` there never becomes a zombie.
	# Bounded polls wait for the pid file and the Z state on slow guests.
	zombie_file="$TEST_TMPDIR/cleanup_child_wrapper.zombie"
	# shellcheck disable=SC2016 # The fixture shell expands its own $!.
	sh -c 'sleep 1 & printf "%s\n" "$!" >"$1"; exec sleep 30' zxfer-test \
		"$zombie_file" &
	parent_pid=$!
	zombie_pid=""
	zombie_state=""
	poll_count=0
	while [ "$poll_count" -lt 100 ]; do
		[ -n "$zombie_pid" ] || zombie_pid=$(cat "$zombie_file" 2>/dev/null)
		if [ -n "$zombie_pid" ]; then
			zombie_state=$(ps -o stat= -p "$zombie_pid" 2>/dev/null) ||
				zombie_state=$(ps -o s= -p "$zombie_pid" 2>/dev/null) ||
				zombie_state=""
			case $zombie_state in *Z*) break ;; esac
		fi
		sleep 0.1 2>/dev/null || sleep 1
		poll_count=$((poll_count + 1))
	done

	assertNotNull "The fixture should record its child's pid." "$zombie_pid"
	assertContains "The fixture child should become a zombie." "$zombie_state" "Z"
	assertFalse "A zombie child does not count as running." \
		"zxfer_cleanup_child_wrapper_pid_is_running '$zombie_pid'"
	assertTrue "A live process counts as running." \
		"zxfer_cleanup_child_wrapper_pid_is_running '$parent_pid'"
	kill -s KILL "$parent_pid" 2>/dev/null
	wait "$parent_pid" 2>/dev/null
	assertFalse "A reaped process does not count as running." \
		"zxfer_cleanup_child_wrapper_pid_is_running '$zombie_pid'"
}

test_cleanup_child_wrapper_on_signal_aborts_known_child_when_discovery_fails() {
	marker_file="$TEST_TMPDIR/cleanup_child_wrapper.discovery_failure"
	capture_case() {
		ps() {
			# A truncated listing can include the wrapper but omit its child.
			printf '%s\n' "$$ 1 wrapper-token"
			return 37
		}
		zxfer_cleanup_child_wrapper_abort_grace_wait() { :; }
		kill() {
			printf "kill:%s:%s:%s\n" "$1" "$2" "$3" >>"$marker_file"
			return 0
		}
		wait() {
			printf "wait:%s\n" "$1" >>"$marker_file"
			return 0
		}
		l_cleanup_wrapper_child_pid=4242
		zxfer_cleanup_child_wrapper_on_signal
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Cleanup child wrapper signal handling should fail closed when descendant discovery remains unproven." \
		125 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "Cleanup child wrapper signal handling should TERM its known direct child when descendant discovery fails." \
		"$(cat "$marker_file")" "kill:-s:TERM:4242"
	assertContains "Cleanup child wrapper signal handling should reap the known direct child after signalling it." \
		"$(cat "$marker_file")" "wait:4242"
}

test_cleanup_child_wrapper_on_signal_fails_closed_on_recycled_descendant() {
	marker_file="$TEST_TMPDIR/cleanup_child_wrapper.recycled-signal"
	capture_case() {
		zxfer_cleanup_child_wrapper_list_descendants() {
			printf "701\tlstart:original-token\n"
		}
		zxfer_cleanup_child_wrapper_get_process_start_token() {
			printf "%s\n" "lstart:replacement-token"
		}
		zxfer_cleanup_child_wrapper_abort_grace_wait() { :; }
		kill() {
			[ "$2" = "0" ] && return 0
			printf "signal:%s\n" "$*" >"$marker_file"
			return 0
		}
		ps() { printf "%s\n" " S"; }
		zxfer_cleanup_child_wrapper_on_signal
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Unproven descendant identity during KILL escalation should fail wrapper teardown closed." \
		125 "$ZXFER_TEST_CAPTURE_STATUS"
	assertFalse "A recycled descendant must not receive TERM or KILL." \
		"[ -e '$marker_file' ]"
}

test_cleanup_child_wrapper_on_signal_fails_when_known_child_cannot_be_signalled() {
	marker_file="$TEST_TMPDIR/cleanup_child_wrapper.signal-failure"
	capture_case() {
		zxfer_cleanup_child_wrapper_list_descendants() {
			return 37
		}
		zxfer_cleanup_child_wrapper_abort_grace_wait() { :; }
		kill() {
			printf "kill:%s\n" "$*" >>"$marker_file"
			[ "$2" = "0" ]
		}
		wait() {
			printf "wait:%s\n" "$1" >>"$marker_file"
			return 0
		}
		l_cleanup_wrapper_child_pid=4242
		zxfer_cleanup_child_wrapper_on_signal
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Discovery failure should report teardown failure when the owned direct child remains live after a failed TERM." \
		125 "$ZXFER_TEST_CAPTURE_STATUS"
	assertContains "The wrapper should attempt TERM on its owned direct child." \
		"$(cat "$marker_file")" "kill:-s TERM 4242"
	assertNotContains "A still-live child whose TERM failed must not be waited indefinitely." \
		"$(cat "$marker_file")" "wait:4242"
}

test_cleanup_child_wrapper_main_requires_command() {
	zxfer_test_capture_subshell sh "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh"

	assertEquals "Cleanup child wrapper should fail closed when no command is supplied." \
		1 "$ZXFER_TEST_CAPTURE_STATUS"
}

test_cleanup_child_wrapper_main_reports_stdin_duplication_failures() {
	sh -c 'exec 3<&0' <&- >/dev/null 2>&1
	expected_status=$?
	assertNotEquals "Closed-stdin duplication should fail in the active test shell." \
		0 "$expected_status"

	capture_case() {
		sh "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" 'exit 0' <&-
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Cleanup child wrapper should preserve stdin-duplication failures before launching the worker." \
		"$expected_status" "$ZXFER_TEST_CAPTURE_STATUS"
}

# The script-run tests pin the same entry, but coverage cannot trace a
# separate script, so this one sources the wrapper.
test_cleanup_child_wrapper_source_executes_main_when_not_source_only() {
	capture_case() {
		unset ZXFER_CLEANUP_CHILD_WRAPPER_SOURCE_ONLY
		set -- "exit 7"
		. "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Sourcing the cleanup child wrapper without the source-only guard should run main and exit with the command's status." \
		7 "$ZXFER_TEST_CAPTURE_STATUS"
}

test_cleanup_child_wrapper_main_preserves_worker_exit_status() {
	zxfer_test_capture_subshell sh "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" 'exit 7'

	assertEquals "Cleanup child wrapper should preserve the wrapped command's exit status." \
		7 "$ZXFER_TEST_CAPTURE_STATUS"
}

test_cleanup_child_wrapper_main_success_does_not_inspect_process_table() {
	marker_file="$TEST_TMPDIR/cleanup_child_wrapper.normal_ps"
	capture_case() {
		ps() {
			: >"$marker_file"
			return 1
		}
		zxfer_cleanup_child_wrapper_main "exit 0"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "A clean wrapped command should complete successfully." \
		0 "$ZXFER_TEST_CAPTURE_STATUS"
	assertFalse "Normal wrapper execution must not inspect the process table." \
		"[ -e '$marker_file' ]"
}

test_cleanup_child_wrapper_main_uses_absolute_shell_with_restricted_path() {
	no_sh_path="$TEST_TMPDIR/no-sh-path"
	mkdir -p "$no_sh_path"

	zxfer_test_capture_subshell env PATH="$no_sh_path" /bin/sh \
		"$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" 'printf "%s\n" wrapped'

	assertEquals "Cleanup child wrapper should not depend on PATH to launch the command shell." \
		0 "$ZXFER_TEST_CAPTURE_STATUS"
	assertEquals "Cleanup child wrapper should still run shell builtins through /bin/sh." \
		"wrapped" "$ZXFER_TEST_CAPTURE_OUTPUT"
}

test_cleanup_child_wrapper_main_preserves_worker_stdin_for_background_children() {
	stdin_capture="$TEST_TMPDIR/cleanup_child_wrapper.stdin"
	stdin_worker="$TEST_TMPDIR/cleanup_child_wrapper_stdin_worker.sh"

	cat >"$stdin_worker" <<EOF
#!/bin/sh
wc -c | tr -d '[:space:]' >"$stdin_capture"
EOF
	chmod +x "$stdin_worker"

	printf '%s' "wrapped stdin payload" |
		sh "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" \
			"sh \"$stdin_worker\""
	status=$?

	assertEquals "Cleanup child wrapper should preserve success when the wrapped stdin reader exits cleanly." \
		0 "$status"
	assertEquals "Cleanup child wrapper should keep the caller's stdin attached to the background child." \
		"21" "$(tr -d '[:space:]' <"$stdin_capture")"
}

test_cleanup_child_wrapper_main_aborts_descendants_on_signal() {
	child_pid_file="$TEST_TMPDIR/cleanup_child_wrapper.child"
	child_script="$TEST_TMPDIR/cleanup_child_wrapper_child.sh"
	fake_bin="$TEST_TMPDIR/cleanup_child_wrapper_fake_bin"
	mkdir -p "$fake_bin"
	cat >"$fake_bin/ps" <<'EOF'
#!/bin/sh
case "$*" in
*lstart*)
	printf '%s\n' 'wrapper-test-start-token'
	;;
*)
	exit 37
	;;
esac
EOF
	chmod +x "$fake_bin/ps"

	cat >"$child_script" <<EOF
#!/bin/sh
printf '%s\n' "\$\$" >"$child_pid_file"
while :; do
	sleep 1
done
EOF
	chmod +x "$child_script"

	PATH="$fake_bin:$PATH" sh "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" \
		"sh \"$child_script\"" &
	wrapper_pid=$!

	wait_tries=0
	while [ ! -s "$child_pid_file" ] && [ "$wait_tries" -lt 50 ]; do
		sleep 1
		wait_tries=$((wait_tries + 1))
	done

	assertTrue "Cleanup child wrapper should publish the wrapped child pid before the test sends a termination signal." \
		"[ -s \"$child_pid_file\" ]"
	child_pid=$(tr -d '[:space:]' <"$child_pid_file")

	kill -s TERM "$wrapper_pid"
	wait "$wrapper_pid"
	status=$?

	assertEquals "A deliberately incomplete process snapshot should make wrapper teardown fail closed." \
		125 "$status"

	kill -s TERM "$child_pid" >/dev/null 2>&1 || :
	wait "$child_pid" >/dev/null 2>&1 || :
}

test_cleanup_child_wrapper_signal_kills_term_resistant_direct_child() {
	child_pid_file="$TEST_TMPDIR/cleanup_child_wrapper.term_resistant"

	sh "$ZXFER_ROOT/src/zxfer_cleanup_child_wrapper.sh" \
		"trap '' TERM; printf '%s\n' \"\$\$\" > '$child_pid_file'; while :; do sleep 1; done" &
	wrapper_pid=$!
	wait_tries=0
	while [ ! -s "$child_pid_file" ] && [ "$wait_tries" -lt 50 ]; do
		sleep 0.1 2>/dev/null || sleep 1
		wait_tries=$((wait_tries + 1))
	done
	assertTrue "The TERM-resistant child should start before wrapper teardown." \
		"[ -s '$child_pid_file' ]"
	child_pid=$(tr -d '[:space:]' <"$child_pid_file")

	kill -s TERM "$wrapper_pid"
	wait "$wrapper_pid"
	wrapper_status=$?

	assertEquals "Wrapper teardown should retain its documented signal status after KILL escalation." \
		143 "$wrapper_status"
	assertFalse "Wrapper teardown must not leak a TERM-resistant direct child." \
		"kill -s 0 '$child_pid' 2>/dev/null"
}

test_cleanup_child_wrapper_record_loops_survive_set_e_after_exited_descendant() {
	signal_log="$TEST_TMPDIR/cleanup_child_wrapper.sete_signals"
	: >"$signal_log"
	capture_case() {
		set -e
		zxfer_cleanup_child_wrapper_get_process_start_token() {
			case "$1" in
			702) printf '%s\n' "lstart:live-token" ;;
			*) return 1 ;;
			esac
		}
		kill() {
			if [ "$2" = "0" ]; then
				[ "$3" = "702" ]
				return "$?"
			fi
			printf 'signal:%s:%s\n' "$2" "$3" >>"$signal_log"
			return 0
		}
		ps() { printf '%s\n' " S"; }

		roots_file="$TEST_TMPDIR/cleanup_child_wrapper.sete_roots"
		zxfer_cleanup_child_wrapper_list_descendants() {
			printf "%s\n" "$1" >"$roots_file"
			return 0
		}
		records="701	lstart:exited-token
702	lstart:live-token"
		zxfer_cleanup_child_wrapper_signal_descendant_records "$records" TERM
		zxfer_cleanup_child_wrapper_extend_stopped_descendant_records "$records"
		printf 'roots=<%s>\n' "$(cat "$roots_file")"
	}
	zxfer_test_capture_subshell capture_case

	assertEquals "Descendant record loops must not abort under set -e when an earlier PID already exited." \
		0 "$ZXFER_TEST_CAPTURE_STATUS"
	assertEquals "Live descendants after an exited record must still be signalled under set -e." \
		"signal:TERM:702" "$(cat "$signal_log")"
	assertEquals "Validated roots after an exited record must still include live matches under set -e." \
		"roots=<$$ 702>" "$ZXFER_TEST_CAPTURE_OUTPUT"
}

# shellcheck source=tests/shunit2/shunit2
. "$SHUNIT2_BIN"
