# Testing

This is the reference for zxfer's test tooling. [CONTRIBUTING.md](../CONTRIBUTING.md)
is the how-to: which commands to run for a change and in what order.
`KNOWN_ISSUES.md` tracks open bugs; host-safety notes and CI entry points
belong here.

## Test Layers

- Contract suites (`tests/test_contract_*.sh`) run the real `./zxfer`
  launcher against the canned zfs of `tests/mock_toolchain_helper.sh` and pin
  what an operator sees: argv, output, exit codes and failure reports.
- Module suites (`tests/test_zxfer_*.sh`) unit-test `src/` functions directly
  with one self-contained suite per owning module.
- Tool self-tests (`tests/test_run_*.sh`, `tests/test_validate.sh`,
  `tests/test_ci_*.sh`, `tests/test_generate_solaris_manpage.sh`) test the
  runners, `validate.sh`, the CI workflow contracts and the man-page
  generator.
- The seeded argv fuzz (`tests/run_argv_fuzz.sh`) runs host-safe against its
  own model-backed fake zfs.
- Coverage is a report-only bash-xtrace or kcov run of the suites;
  bash-xtrace also traces the zxfer runs the contract suites start, so
  `tests/run_coverage.sh tests/test_contract_*.sh` reports black-box
  coverage.
- Integration runs real file-backed pools, inside a disposable VM
  (`tests/run_vm_matrix.sh`) or, manually, on a disposable ZFS host.
- Performance has three tools: `tests/run_microbench.sh` counts helper
  spawns on the canned zfs (its budgets gate every unit run), and the
  advisory timers `tests/run_perf_ab.sh` (canned zfs) and
  `tests/run_perf_tests.sh` (real pools).

### Where a new test goes

Pin what an operator can observe in a contract suite: zfs and ssh argv and
their order, exit status, the failure report, and files written. Use the
canned zfs, the mock ssh and `MOCK_FAIL_*` fault injection
(`tests/helpers/blackbox.sh`). Unit-test only what that harness cannot
reach:

- pure helpers (quoting, parsers, path checks), table-driven where possible;
- security guards;
- failure branches the fault injector cannot trigger (mktemp, a redirection,
  awk, sort, date, a partial write);
- platform quirks;
- process edge cases (PID reuse, zombies, TERM-ignoring children).

Do not stub a module's collaborators to pin the order of its calls: such
tests break on every refactor and catch little the contract suites miss. In
2026-09 the unit layer was cut from 1,346 tests to 499 this way, with
coverage and planted-bug checks guarding every deletion.

```mermaid
flowchart TD
    A["Change to check"] --> B{"Shell logic, helper or CLI behavior?"}
    B -->|yes| C["tests/validate.sh quick, then full"]
    B -->|no| D{"Needs real ZFS?"}
    D -->|yes| E["tests/run_vm_matrix.sh --profile smoke or local"]
    D -->|no| F{"Performance-sensitive?"}
    F -->|yes| G["tests/run_microbench.sh and tests/run_perf_ab.sh"]
    F -->|real pools| H["tests/run_vm_matrix.sh --test-layer perf or perf-compare"]
    F -->|no| I["git diff --check and tests/validate.sh docs"]
    E --> J["Direct tests/run_integration_zxfer.sh: manual, disposable host only"]
```

## Validation Profiles

`tests/validate.sh` is the front door. Profiles live in
`tests/validation_profiles.tsv` and dispatch a closed set of step names;
neither it nor `tests/validation_map.tsv` is evaluated as shell.

- `quick [PATH...]` (default: the staged, unstaged and untracked Git paths)
  runs the offline budget check and the selected unit suites, and prints but
  never runs integration, performance and documentation follow-ups. A change
  to `src/zxfer_NAME.sh` selects `tests/test_zxfer_NAME.sh` and every
  contract suite by name. Every path must also match
  a row of `tests/validation_map.tsv` (first match wins; an unmatched path
  stops `quick`), which adds exception suites (`@contract` means every
  contract suite, `@self` the changed suite), integration groups, perf cases
  and doc surfaces.
- `full` runs the pinned lint stack, every unit suite and report-only
  bash-xtrace coverage. Shell lint includes tracked and non-ignored untracked
  files that still exist in the worktree, so module moves can be checked before
  staging their additions and deletions.
- `portable` runs the static POSIX portability lint targets.
- `docs` runs actionlint, codespell, the budget gate and the man-page
  rendering check; it may populate the pinned lint-tool cache.
- `vm [smoke|local]` forwards to `tests/run_vm_matrix.sh` and rejects broader
  profiles.
- `bootstrap` installs the pinned lint tools; `doctor` reports shells, QEMU,
  ZFS commands and cached tools without downloading or running them.

`quick` and the unit step of `full` run four suites at a time by default.
Set `ZXFER_VALIDATE_JOBS` to a positive integer to change that limit.
The shared test helper clears this setting inside each suite so nested
validation uses the default unless a test supplies its own value.
The coverage step of `full` reruns every suite at the unit runner's default
(the CPU count, at most 4). No profile runs
`tests/run_integration_zxfer.sh` on the host.

## Unit Runner

`tests/run_shunit_tests.sh [options] [--] [suite ...]` runs every
`tests/test_*.sh` suite, or the named ones.

- `--jobs N` bounds concurrent suites (default: the CPU count, at most 4,
  never more than the runnable suites; a larger explicit value is announced
  and clamped). With more than one job each suite's output is buffered and
  replayed in suite order, the known-slow suites (`RUNNER_SLOW_SUITES` in
  the runner, longest first) start before the rest so a long suite never
  starts last and stretches the run, and process-heavy suites
  (`RUNNER_SERIAL_SUITES`) run one at a time after all parallel suites drain;
  `--jobs 1` runs and streams in suite order.
- `--suite-timeout SECONDS` (or `ZXFER_TEST_SUITE_TIMEOUT`; default 900,
  0 disables) stops a suite that runs longer: the runner prints the suite
  and its processes, sends TERM, then KILL, replays the partial output and
  reports `timed out after Ns`. A timeout makes the run exit 124.
- `--skip-tool-suites` leaves out the tool self-tests. The portable-shell,
  FreeBSD and OmniOS jobs use it. The tool suites run on `ubuntu-26.04`
  and `xcode-27` (macOS 27).
- `--list-suites` (alias `--list`) and `--list-tests SUITE` print without
  running anything.
- `--suite SUITE --test NAME ...` runs named tests. Names are validated
  before any suite starts, a repeated `--suite` merges into its first
  position, and `--test NAME SUITE` still works for one positional suite.
- `ZXFER_TEST_SHELL=PATH` runs each suite through that interpreter. For a
  mode such as `bash --posix`, point it at a wrapper script that `exec`s the
  command.

Exit status: 0 when every suite passes, otherwise the last failed suite's
status in suite order (124 for a timeout, 1 for a missing suite); 129, 130
or 143 after HUP, INT or TERM.

Each suite runs under a worker subshell that reports `done ID STATUS` on a
FIFO the runner reads, so a finished suite is noticed at once. A ticker
writes `tick` to the same FIFO once a second; the watchdog and signal
teardown count ticks. A signal trap only records the signal, and the main
loop stops the suites after the next event: TERM, a three-tick grace, KILL,
then KILL for any worker that still has not reported. Stopping is best
effort: the runner signals the suite and every descendant of its worker
found in one `ps -A -o pid= -o ppid= -o args=` snapshot. A process that left
the tree or started its own session is missed, and a PID reused between the
snapshot and the signal could be hit; that window is open only on a timeout
or a signal. Suites start as async lists, so on some shells (bash 3.2, the
macOS `/bin/sh`) they inherit INT and QUIT ignored; the runner therefore
stops them with TERM.

## Unit-Test Layout

Use the [behavior and test map](./developer-walkthrough.md#find-the-owner-and-its-tests)
to locate a module and its contract suite. In suites using
`tests/helpers/blackbox.sh`, pass a captured exit status to
`blackbox_assert_status LABEL EXPECTED ACTUAL`. It reads the run's stderr only
on failure. `planning_setup_socket_ssh` installs the socket-aware mock and
initializes a case-local log. `planning_assert_no_changes` checks for both
mutations and transfers. Keep separate assertions when one is expected.

| Suite | Pins |
| --- | --- |
| `test_contract_backup.sh` | `-k`/`-e` property backup metadata: the file layout, modes and renames `-k` writes (locally and through the `-O`/`-T` ssh programs), alias forwarding, hostile values recorded literally, unsafe backup roots refused at startup, and the files `-e` accepts and restores from. |
| `test_contract_cli_golden.sh` | Help, usage-error, dependency-failure and failure-report output byte for byte (`tests/golden/cli_*.golden`; rewrite with `ZXFER_UPDATE_GOLDEN=1` and review the diff), with fail-loud zfs, zstd and ssh stand-ins; the reported version matches `packaging/zxfer.spec`. |
| `test_contract_failures.sh` | Fail-closed behavior when any zfs or ssh call fails (see Fail-Closed Sweep), plus single runs for the EXIT trap's status and report when its own cleanup fails, dry runs with remote hosts, `-m`/`-c` service handling through a mock `svcadm`, and the unsafe-`TMPDIR` fallback. |
| `test_contract_planning.sh` | The zfs argv of whole runs: GUID-aware planning, discovery's no-op proof and listings (`-x`, `-j`, `-O -Z`), fail-closed listings and the failure stage they report, `-d` deletes and their source recheck, the `-F` rollback and divergence, `-g`, the SunOS existence probes, `-Y` passes, `-j` order and cleanup, and the property pass. |
| `test_contract_properties.sh` | `-P` property argument boundaries, the recursive prefetch and its read races, the set/inherit plan, creates with their creation-time properties, `-U`, per-dataset fallback reads, read and change failures, and the `-o` rules: a repeated item is a usage error before any zfs call (the CLI goldens also pin a malformed one), and a property the source lacks stops the run before any send or destination property change. |
| `test_contract_remote.sh` | `-O`/`-T` transport: discovery and property reads over the target master, wrapper host specs, the ssh policy environment, one master per host spec and its close at exit, capability probes, their retries and the dependency errors they report. |
| `test_contract_send_receive.sh` | Seeding, the re-plan after a `-d` destroy, `-n`/`-s`/`-m`/`-Y` passes, the post-seed property pass, `-j` scheduling and job failures, `-D` progress templates, probes and failures, and `-z` across every ssh hop. |
| `test_contract_verbose.sh` | `-v`/`-V` output for hostile property values, and `-V` counters that start at zero whatever the environment holds. |

Start with `tests/test_zxfer_NAME.sh` for `src/zxfer_NAME.sh`. The
[validation map](../tests/validation_map.tsv) records extra suites and
exceptions. In particular, `test_zxfer_launcher.sh` covers both `./zxfer`
and `src/zxfer_modules.sh`. SSH transport has two entry suites,
`test_zxfer_ssh_transport.sh` and `test_zxfer_remote_hosts.sh`.
`test_zxfer_cleanup_child_wrapper.sh` covers the standalone wrapper,
`test_zxfer_mock_toolchain.sh` tests the canned zfs, and
`test_zxfer_microbench_budgets.sh` checks the spawn budgets.

`tests/helpers/test_catalog.sh` discovers `test_*` functions directly from each
suite file without evaluating it.

`tests/test_helper.sh` loads every module in `src/zxfer_modules.sh` order, so
every suite sees the whole function set, and provides the lifecycle and
capture helpers. Call `zxfer_test_create_tmpdir` from `oneTimeSetUp` for a
suite-owned directory. The default `oneTimeTearDown` removes it. A suite
with a custom teardown calls `zxfer_test_cleanup_tmpdir` after its other cleanup.
A suite that needs clean module state calls
`zxfer_test_reset_all_owner_state` (`tests/helpers/lifecycle.sh`) from
`setUp`, directly or through its domain fixture; it runs the production owner
resets without creating a run root or narrowing PATH. Stub `src/` functions
inside a subshell. Domain fixtures are opt-in files in
`tests/helpers/*_fixtures.sh` (`exec`, `remote_host`, `runtime`, `send_job`,
`property`, `replication`, `fake_tool`), and
validation/runner scripts share `tests/helpers/runner_common.sh`;
contract suites share `tests/helpers/blackbox.sh` (the fixture tree, canned
zfs wrappers, and mock ssh, parallel, zstd and `svcadm`). Use
`planning_run_recursive STATE_DIR [OPTION...]` to replicate between the
fixture roots. Use `planning_run_zxfer` for explicit source and destination arguments.
`zxfer_test_capture_subshell COMMAND [ARG...]` and
`zxfer_test_capture_subshell_split OUT ERR COMMAND [ARG...]` run ordinary commands
or scenario functions inside a subshell and preserve their status. Scenario
functions keep stubs and temporary shell options isolated without quoted shell
programs; shared helpers contain no `eval`. An intentional reload after stubbing
uses `zxfer_source_modules_for_tests "$ZXFER_ROOT"`; partial-load test aliases
have been removed.

The vendored `tests/shunit2/shunit2` (2.1.8) carries local changes to keep when
updating shunit2: `_shunit_escapeCharInStr` escapes with `awk` (BSD `sed`
rejects upstream's expression), `assertContains`/`assertNotContains` match the
expected text as one literal substring (`_shunit_containsLiteral`, pinned by
`test_vendored_shunit2_contains_matches_literal_text`), hot counter arithmetic
uses POSIX `$((...))` instead of `expr`, `assertTrue`/`assertFalse` use POSIX
`case` integer checks, and `assertNull`/`assertNotNull` use direct `[ -z ]` /
`[ -n ]` checks (while keeping `_shunit_escapeCharactersInString` defined).

The FreeBSD and OmniOS unit guests run the suites as root, so owner and
permission tests must fake the other identity rather than assume a non-root
uid. FreeBSD `sh` (unless the name is already exported) and ksh93, the
illumos `/bin/sh`, do not export a `VAR=value` prefix on a shell-function
call, so a case that must hand `TMPDIR` or a mock variable to the launcher
through a helper function exports it in a subshell instead; the
[coding style](./coding-style.md) lists this and the other portability
traps.

## Fail-Closed Sweep

The canned zfs, the socket-aware mock ssh and every counting wrapper in
`tests/mock_toolchain_helper.sh` share one fault injector: with
`MOCK_FAIL_CALL=N` the Nth call of `MOCK_FAIL_TOOL` (`zfs` by default)
prints `MOCK_FAIL_STDERR` and exits `MOCK_FAIL_STATUS` (defaults: zfs
`cannot open '<operand>': I/O error` and 1, ssh a closed connection and 255).
`MOCK_FAIL_MATCH` counts only calls whose argv matches a glob,
`MOCK_FAIL_CALL=0` only counts, calls claim numbers by noclobber files in
`MOCK_FAIL_DIR`, and the failing call logs `FAIL <n> <tool> <argv>` to
`MOCK_ZFS_LOG`. `MOCK_ZFS_STRICT_RECEIVE=1` makes a receive refuse an empty
stream.

`tests/test_contract_failures.sh` runs nine scenarios (local incremental,
`-d`, `-d -F` with a diverged child, `-d -g`, `-P`, `-k` then `-e`, `-j 2`,
`-O localhost`, `-T localhost`), numbers every zfs call of a clean run and
fails each in turn (and each ssh call of the remote scenarios). Every run must
either exit 0 with the clean run's mutating calls, or exit non-zero with one
structured failure report and no mutating zfs call starting after the
failure; the receive sharing a failed send's pipeline, and under `-j` the
sibling started with the failing one, are the exact exceptions. Every run
must leave `TMPDIR` empty, `-k` must publish nothing when it stops, and `-e`
must not change its backup files. The default run is about 160 zxfer runs;
`ZXFER_FAILURE_SWEEP=full` adds a second failure shape (about 330), and
`ZXFER_FAILURE_SWEEP_TRACE=FILE` appends one TSV line per failing run.

## Argv Fuzz

`tests/run_argv_fuzz.sh [--seed N] [--iterations N] [--case K] [--jobs N] [--keep]`
generates small trees (a root and one to four children, prefix-sharing
sibling names, some volumes) with names of alnum, space, `-`, `_`, `.` and
`:`, and user property values that mix bytes 0x01-0x7f with tabs, newlines,
CR, `\001`, quotes, backslashes, `$(`, backticks, `%`, commas and `=`,
including values shaped like another `zfs get -H` record. It runs the real
launcher against a model-backed fake zfs (`tests/helpers/argv_fuzz_zfs.awk`,
shared with the generator/checker in `tests/helpers/argv_fuzz.awk`) in
seven modes (`-R`, `-P -R`, `-P -R` with recursive gets refused, `-j 2 -P -R`,
`-O localhost`, `-T localhost`, and a control-byte operand that must fail
closed), and requires every value to arrive as one byte-identical argument
and the destination to converge. `--jobs N` bounds parallel workers (default:
the CPU count, at most 4) while replaying output and exit status in
deterministic case and mode order. A worker that exits without reporting,
a missing or malformed status, or an incomplete run count stops the runner
with exit status 2. On cancellation the runner prevents workers from
starting another mode. It uses a fresh process listing for TERM and KILL,
checks that each worker still belongs to the runner and rechecks process
start times before signalling. Cleanup is best effort when a worker exits
and its children are reparented or process information is unavailable.
The generator has its own Park-Miller
stream, so a seed reproduces with any awk; a failure prints
`./tests/run_argv_fuzz.sh --seed N --case K --iterations 1 --keep`.
`tests/test_run_argv_fuzz.sh` runs one fixed seed, proves that injected
bugs (`ZXFER_ARGV_FUZZ_FAULT=split`, `truncate`, `inject`, `prefetch`) are
reported, and checks that each expected `-P` change agrees with the
generated values; the `argv-fuzz` CI job runs 200 iterations with the run
number as the seed on every push.

## Micro-Bench and Budgets

`tests/run_microbench.sh` counts helper spawns (22 tools), `-V` profile
counters and ssh use on the canned zfs for `noop`, `dryrun_incr`, `incr`,
`remote_noop`, `remote_incr` (`-O localhost -T localhost` through the
socket-aware mock ssh, which logs each call as `version`, `master`,
`control`, `mux` or `direct`) and `props` (`-P` with 68 matching
properties per dataset; any mutating zfs command besides the receives fails
it). The work directory sits
under `/tmp` whatever `TMPDIR` is. `tests/test_zxfer_microbench_budgets.sh`
runs the 8 x 2 fixture and enforces the 37 rows of `tests/perf_budgets.tsv`:
the helper TOTAL, `ssh_connections` and `ssh_master_opens` (exact, both
directions) and the zfs call counters of each scenario. Budgets only go
down; the file header gives the rule.

## Coverage

`tests/run_coverage.sh [--] [suite ...]` prefers kcov and falls back to a
bash-xtrace report (`ZXFER_COVERAGE_MODE=auto|kcov|bash-xtrace`). The
bash-xtrace mode runs the suites through `tests/run_shunit_tests.sh` with a
`ZXFER_TEST_SHELL` wrapper that traces each suite into its own file. It also
traces every zxfer run a black-box suite starts: `tests/test_helper.sh` sets
the launcher those suites run (`ZXFER_TEST_ZXFER_BIN`) to a wrapper that runs
`./zxfer` under the same xtrace, so `tests/run_coverage.sh
tests/test_contract_*.sh` reports black-box coverage. It writes
`coverage/bash-xtrace/summary.tsv` (with a `TOTAL` row) and `missing.txt`,
discounts syntax xtrace cannot attribute (case labels, heredoc bodies,
grouping delimiters, multi-line strings), and counts the `./zxfer` entry point
unless `ZXFER_COVERAGE_INCLUDE_ENTRYPOINT=0`. An unreadable coverage input
fails report generation and names the path. An empty trace records zero hits.
Coverage percentages are informational. The runner returns nonzero for a
failed suite or report generation error and accepts `--report-only` for
compatibility.

## Lint

`tests/run_lint.sh [target ...]` runs the pinned actionlint, checkbashisms,
shfmt, codespell and ShellCheck toolchain that CI uses, plus `budget` (the
sensitive-caller ratchets in `tests/budget_policy.tsv`, checked by
`tests/run_budget_check.sh`; `--list` prints measured values) and `manpages`
(`man/zxfer.1m` must be the generated rendering of `man/zxfer.8`). Shell
targets lint every tracked or non-ignored untracked `*.sh` file and
`zxfer`. The devcontainer (Ubuntu 24.04) carries the same toolchain plus
dash, bash, busybox ash, kcov and `zfsutils-linux` userland; it is not a ZFS
host.

## VM Matrix

`tests/run_vm_matrix.sh` boots or reuses disposable guests and runs one test
layer inside them.

```mermaid
sequenceDiagram
    participant Host as host shell
    participant Matrix as tests/run_vm_matrix.sh
    participant Guest as selected guest
    Host->>Matrix: --profile smoke or local
    Matrix->>Guest: boot or reuse, wait for pinned-key SSH, prepare
    alt integration (default)
        Matrix->>Guest: tests/run_integration_zxfer.sh --yes --keep-going
    else shunit2
        Matrix->>Guest: tests/run_shunit_tests.sh --jobs N
    else perf
        Matrix->>Guest: tests/run_perf_tests.sh --yes --profile P
    else perf-compare
        Matrix->>Guest: copy git archive of the baseline ref beside the checkout
        Matrix->>Guest: tests/run_perf_tests.sh --yes --baseline-bin BASELINE/zxfer
    end
    Guest-->>Matrix: logs, artifacts and status
    Matrix-->>Host: summary and cleanup
```

- The `smoke` profile runs Ubuntu 26.10. The `local` profile adds FreeBSD
  15.2, and `full` and `ci` also include OmniOS r151060. The
  [platform table](./platforms.md#integration-test-hosts) compares these
  QEMU guests with GitHub Actions. Automated local runs use `smoke` or
  `local` only.
  `--list-profiles` and `--list-guests` print the choices;
  `tests/vm/guest_manifest.tsv` holds the guest metadata, validated before
  use and pinned by `tests/test_run_vm_matrix.sh`. Each profile named in a
  guest’s comma-separated `strict_qemu_profiles` field requires hardware
  virtualization for that guest.
- Options: `--guest NAME`, `--jobs N` (guests in parallel), `--test-layer`,
  `--backend auto|qemu|ci-managed`, `--artifacts-dir`, `--cache-dir`,
  `--only-test NAME[,NAME]` and `--failed-tests-only` (integration layer
  only), `--stream-guest-output`, `--preserve-failed-guests`.
- Environment: `ZXFER_VM_ARTIFACT_ROOT`, `ZXFER_VM_CACHE_DIR`,
  `ZXFER_VM_JOBS`, `ZXFER_VM_TEST_LAYER`, `ZXFER_VM_STREAM_GUEST_OUTPUT`,
  `ZXFER_VM_ONLY_TESTS`, `ZXFER_VM_FAILED_TESTS_ONLY`,
  `ZXFER_VM_PERF_PROFILE` (`smoke` or `standard`),
  `ZXFER_VM_PERF_BASELINE_REF` (default `upstream-compat-final`),
  `ZXFER_VM_PERF_CASES`, `ZXFER_VM_QEMU_AARCH64_EFI`, and
  `ZXFER_VM_CI_MANAGED_GUEST=NAME` (makes `--backend auto` pick `ci-managed`,
  which runs that one guest's layer on the current machine, for a runner
  already inside the guest; no workflow sets it, and `perf-compare` needs
  `qemu`).
- Hosts: Linux and macOS with QEMU, and Windows through WSL2. On Linux
  `amd64` hosts with KVM, and Intel Macs, guests run hardware-virtualized
  `amd64`; on Apple Silicon and other `arm64` hosts Ubuntu and FreeBSD use
  `arm64` images and OmniOS stays a best-effort TCG lane. WSL2 always runs
  guests under TCG, and the `ci` profile refuses TCG for its Ubuntu guest.
  Host tools: `qemu-system-x86_64`, `qemu-system-aarch64` with aarch64 UEFI
  firmware, `qemu-img`, `curl`, `python3`, `ssh`, `ssh-keygen`, `ssh-keyscan`,
  `tar`, `xz`, and `sha256sum` or `shasum`; FreeBSD guests also need a
  `cidata` image builder (`hdiutil` on macOS; `xorriso`, `genisoimage` or
  `mkisofs` on Linux and WSL2), and `perf-compare` needs `git`.
- Boot: Ubuntu gets a 16G overlay; FreeBSD uses a `cidata` config drive; the
  runner pins the guest's ed25519 key and connects only with
  `StrictHostKeyChecking=yes`, requires three consecutive SSH probes on
  FreeBSD and OmniOS, backs off 5, 10, 20 s after failed probes, allows 1800 s
  to first readiness, and fails at once (pointing at `serial.log`) if QEMU
  exits. The OmniOS shunit2 layer runs the suites through a `bash --posix`
  wrapper, as the CI job does. Ctrl+C stops guest workers and cleans up.

## Performance Harness

`tests/run_perf_tests.sh` measures real file-backed pools. Run it only in a
disposable guest (`--test-layer perf` or `perf-compare`) or on a throwaway
ZFS host; without `--yes` it asks once before creating pools.

- Options: `--profile smoke|standard` (1 sample, 6 chain snapshots, 8
  siblings, 512 MB pools; or 1 warmup, 3 samples, 32, 48 and 2048 MB),
  `--case LIST`, `--samples N`, `--warmups N`, `--label L`,
  `--output-dir DIR`, `--baseline summary.tsv`, and `--baseline-bin PATH`
  with `--baseline-label L`, which first runs the same cases with that
  executable into `OUTPUT_DIR/baseline/` and then compares `ZXFER_BIN`
  (default `./zxfer`) against it.
- Cases: `chain_local`, `chain_local_noop`, `chain_local_incr`,
  `fanout_local_j1_props`, `fanout_local_j1_incr`, `fanout_local_j4_props`,
  `fanout_local_j4_props_noop`, `chain_remote_mock`,
  `chain_remote_mock_noop`, `chain_remote_mock_pull_noop` (`-O` only) and
  `chain_remote_mock_compressed`. No-op cases seed the destination and time
  the second run; incremental cases time sending one new snapshot. Before
  timing starts, the progress line reports the estimated bytes for that
  transfer. A no-op reports zero without a send-size probe. Elapsed time uses
  Perl's monotonic clock when available. The fallback uses the system clock
  and rejects a sample if the clock moves backward during measurement.
- Artifacts: `run-info.tsv`, `samples.tsv` (every warmup and sample, with the
  `-V` counters; counters an older binary lacks stay empty), `summary.tsv`
  and `summary.md` (measured samples only), `raw/`, and with a baseline
  `compare.tsv` and `compare.md`. A regression (any averaged metric, `-V`
  counters included, up by more than `ZXFER_PERF_REGRESSION_THRESHOLD_PCT`,
  default 10%, or throughput down by as much) is a warning; only setup, zxfer
  or correctness failures fail the run.
- `upstream-compat-final` needs a BSD-userland guest (GNU `mktemp` rejects
  its template) and fails the property fanout cases on current OpenZFS; limit
  a comparison with `ZXFER_VM_PERF_CASES`.

`tests/run_perf_ab.sh --baseline-ref REF` is the host-safe wall-clock A/B:
the baseline comes from `git archive` of any commit-ish, a canned zfs answers
every zfs command, and a mock ssh sleeps `--latency-ms` (default 80) per new
connection. For each `--sizes` value (children, `--snapshots N` deep,
default 4) it times `noop`, `incr`, `remote_noop` and `remote_incr`, or the
`--scenarios` list with the opt-in `props`, `restore`, `remote_restore`,
`forward` and `remote_forward`. The metadata scenarios use populated v2 files
with 68 properties per dataset: restore exercises `-e`, forwarding exercises
`-k -P`, and their remote variants use `-O localhost -T localhost` through the
mock SSH. Each scenario gets one warm-up per tree and
`--reps` alternating runs under `--shell PATH` (default `/bin/sh`). It prints
median, min, max and the ratio as TSV, appends Markdown with `--summary`,
and exits 0 whatever the ratios, 1 for a harness error, 2 for a usage error.
Its work directory sits directly under `/tmp` so control-socket paths stay
short.

## Integration Harness

`tests/run_integration_zxfer.sh` is the engine the VM matrix runs inside a
guest. Run it directly only on a disposable ZFS host: by default it asks
before every data-modifying wrapped command; `--yes` skips that,
`--keep-going` continues after failures, `--failed-tests-only` replays only
failing output, `--only-test` and `--skip-test` (or `ZXFER_ONLY_TESTS`,
`ZXFER_SKIP_TESTS`) filter tests, and `ZXFER_BIN`, `SPARSE_SIZE_MB` and
`TMPDIR` configure it.

Test bodies live in `tests/integration/NAME_tests.sh` fragments, loaded in C
sort order; `tests/integration_test_registry.tsv` holds the execution order,
the test/group kind and the pre-pool flag. Before consulting `zpool`, the
harness rejects a fragment with another name shape, a symbolic-link fragment
or directory, an empty directory, and any fragment that is not
definition-only: outside a function only comments and `name() {` headers may
appear, a function ends at a lone `}` in column 0 (the shfmt layout lint
enforces), and a `name()` pattern inside a body fails as a nested
definition. Startup reads the registry once for both ordered test lists. It
checks every fragment and collects its function names in the same scan.
Each registered name must have exactly one definition, and every definition
must be registered. The harness then sources the files it checked and verifies
that each registered function is callable. `tests/integration/hostile_names_tests.sh`
holds the hostile dataset-name and property-value cases.

The harness uses file-backed pools only, sparse vdevs under its work tree,
marker-gated cleanup of pools the current run created, and no raw devices.
It still performs real kernel ZFS operations and mounts, so it is not a
sandbox: use a disposable VM for zero host risk. On macOS and Linux it needs
OpenZFS permission for file-backed `zpool create` and `destroy`; FreeBSD may
need root.

## GitHub Actions

| Workflow | Jobs |
| --- | --- |
| `tests.yml` | Full shunit2 suite including tool self-tests on `ubuntu-26.04` (`--jobs 4`) and `xcode-27` (macOS 27, `--jobs 3`). The portable shell jobs run dash, `bash --posix` and busybox ash (`--jobs 4`). The `vmactions` guests run FreeBSD 15.2 (ZFS root) and OmniOS r151060 (`--jobs 2`, OmniOS through `bash --posix`). The seeded `argv-fuzz` job gates CI. |
| `lint.yml` | Every `tests/run_lint.sh` target as a matrix; `tests/test_ci_workflow_contracts.sh` keeps the matrix equal to `run_lint.sh --list`. |
| `coverage.yml` | Report-only bash-xtrace coverage (summary in the job summary, report as an artifact) and a non-blocking kcov pass over the contract and module suites in the digest-pinned `kcov/kcov` image with `procps` and `openssh-client` added (zxfer requires `ps`; the remote backup cases resolve `ssh`). |
| `perf.yml` | The advisory `perf-advisory` job: `run_perf_ab.sh` against `origin/upstream-compat-final`, then against the code the push replaces (the merge base with `origin/main`, or the pre-push tip on `main`) with `props`, plus the micro-bench TOTAL and ssh rows; never gates. |
| `integration.yml` | The direct-host harness on ubuntu-26.04 (`sudo`, preserved workdir), and FreeBSD and OmniOS `vmactions` guests that run the harness in-guest (OmniOS under `/usr/xpg4/bin/sh`), copy failure artifacts back and restore the guest status in a host-side step. |
| `packaging.yml` | The `rpm` job on ubuntu-26.04: `rpmbuild -bb` of `packaging/zxfer.spec` from a `git archive` tarball named as the spec's `Source0`, a check that the package holds the wrapper, the launcher, every `src/` module and the man page, and a run of the packaged launcher from its libexec tree (`-h`, then a failure report that must name the spec's version). Nothing is installed on the runner. |

Every workflow cancels superseded runs for the same ref. The macOS job
checks `/bin/sh` and BSD userland portability without installing ZFS. The
OmniOS unit job uses `bash --posix` because `/usr/xpg4/bin/sh` follows
ksh-style subshell function binding and ignores the suites' subshell stubs;
the integration job keeps `/usr/xpg4/bin/sh` for live illumos coverage.

There is no posh lane: posh is not a supported shell (see
[platforms](./platforms.md)).
