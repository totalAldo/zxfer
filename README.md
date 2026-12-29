zxfer
=====

`zxfer` is a POSIX shell tool for high-reliability ZFS snapshot replication
across local and remote hosts. This maintained fork focuses on safer
replication behavior, better portability, stronger failure reporting, and
faster handling of large dataset trees.

It targets current OpenZFS 2.0+ workflows on maintained FreeBSD branches,
Linux/OpenZFS, OmniOS/illumos, and OpenZFS-on-macOS. The command is meant for
production administrators, so CLI behavior, operator-visible output, and
replication semantics are treated as public interfaces.

Before using it against production data, validate the exact command line on
throwaway datasets, sparse-file pools, or a disposable VM. Options such as
`-d`, `-F`, migration modes, and property restore flows can be destructive if
pointed at the wrong destination.

See the [command examples](./docs/cli-examples.md) or run `man zxfer` after
installation. The repository includes the [section 8 manual](./man/zxfer.8)
and its [Solaris/illumos rendering](./man/zxfer.1m). For older installations,
start with the [upgrade guide from v1.1.7](./docs/whats-new-since-v1.1.7.md).

## Quick Start

Use ZFS dataset names for both arguments. The following example copies `tank/data`
and its descendants to `backup/replicas/data`. The example assumes the
parent `backup/replicas` already exists. Discovery runs before snapshot
creation, so the initial source listing must contain at least one snapshot,
even with `-s` or `-m`.

### Check the destination first

The trailing slash on the **source** changes the destination for both `-R`
and `-N`. A trailing slash on the destination is ignored.

| Source | Destination argument | Resulting dataset |
| --- | --- | --- |
| `tank/data` | `backup/replicas` | `backup/replicas/data` |
| `tank/data/` | `backup/replicas` | `backup/replicas` |

**Protect existing data.** When seeding an existing dataset with no
snapshots, zxfer uses `zfs receive -F` for the first receive even if you
omit `-F`. That dataset can still contain files. Choose a new target or
preserve anything you need before starting.

If the mapped root is missing during snapshot discovery and a later check
finds an unexpected dataset there, zxfer stops. Check the destination and
its snapshots before retrying. Avoid concurrent changes to the target tree.

### Preview, then replicate

From a checkout, preview the options without opening SSH connections or
inspecting live datasets.

```sh
./zxfer -n -v -R tank/data backup/replicas
```

The preview cannot confirm the destination state or show the eventual sends,
deletes or property updates. Once you have checked the mapping and both
datasets, run the live command on a disposable setup.

```sh
./zxfer -v -R tank/data backup/replicas
```

A live recursive run announces creation of confirmed missing destination
datasets on stderr, even without `-v`. Failed existence checks, missing pools
and creation or receive errors stop the run.

With `-R -d`, zxfer checks the source dataset inventory before deleting
snapshots. It leaves datasets found only at the destination untouched.
When a dataset has a common snapshot, zxfer reads its creation time and
those of the deletion candidates just before deleting them. A failed or
incomplete lookup stops the run. Earlier deletions remain in effect.

**Avoid `-N -d` when descendants must stay untouched.** Destination-only
snapshots can add descendants to the work queue even with `-N`.

With `-d -g DAYS`, zxfer checks the planned deletions before transfers.
For each dataset it fetches fresh creation times, finds the oldest deletion
candidate and checks the clock immediately before issuing the destroy.
If a snapshot reaches the age limit during the run, zxfer stops with exit
status 2. Changes already made to other datasets remain in place.

With `-N -U`, zxfer checks the named dataset's property support even if
only its children have snapshots. Before a recursive source snapshot
with `-R -U` and `-s` or `-m`, it lists the source filesystems and volumes
so the checks also cover selected datasets with no snapshots yet.
A failed initial check stops the run before zxfer stops services, unmounts
the source or takes a snapshot.

### Remote replication

Pull from an origin or push a compressed stream to a target. Both examples
map `tank/data` to `backup/replicas/data` on the receiving host.

```sh
./zxfer -v -O user@example.com -R tank/data backup/replicas
./zxfer -v -z -T backup@example.com -R tank/data backup/replicas
```

## Highlights

- POSIX `/bin/sh` implementation with no Bash dependency
- Recursive and non-recursive snapshot replication
- Local and remote replication with `-O` and `-T`
- Wrapper-style remote host specs such as `user@host pfexec` or `user@host doas`
- Concurrent send/receive jobs with explicit per-dataset source discovery and
  per-job status files and bounded process cleanup via `-j`
- Property replication, overrides, and unsupported-property skipping for the
  current OpenZFS 2.0+ support floor
- Property backup and restore with `-k` and `-e`, using hardened metadata
  storage outside dataset mountpoints and the current `#format_version:2`
  schema
- Optional raw sends with `-w`
- Optional `zstd` compression with `-z` or a custom `zstd` compressor command
  with `-Z`
- Structured stderr failure reports with default command-field redaction,
  optional `ZXFER_ERROR_LOG` mirroring, and an explicit
  `ZXFER_UNSAFE_FAILURE_REPORT_COMMANDS=1` local-debug override
- Per-run ssh control sockets and one in-memory remote capability probe per
  host and requested tool set per run (equal `-O` and `-T` specs share it);
  all run-private temp state lives under one 0700
  per-run temp root removed in one pass at exit (only the control sockets
  move to a short private directory of their own when a long `TMPDIR` would
  push their path past the socket path limit), and zxfer takes no
  cross-process locks (each `ZXFER_ERROR_LOG` report is one validated
  append-mode write)
- Identity-aware recursive snapshot discovery with `name,guid` records, plus a
  fast clean-no-op proof for eligible recursive runs — local sources and
  remote-origin pulls alike
- One destination discovery path for local and `-T` destinations: plain
  `zfs list` calls, multiplexed over the target's ssh control master under
  `-T`

## Useful Options

- `-j jobs`: run concurrent send/receive jobs; when `jobs > 1`, zxfer uses
  explicit per-dataset source discovery instead of the serial recursive
  listing (the clean no-op proof still runs one serial recursive stream
  first). Source discovery runs as a tracked background helper with staged
  stderr and PID cleanup. Send/receive jobs write their own status files;
  abort uses a verified process group or a descendant-tracking wrapper.
  zxfer also serializes conflicting ancestor/descendant
  destination receives on the same target so parent and child datasets do not
  receive concurrently, and its ready queue skips blocked descendants to start
  later independent datasets while job slots remain. Local-origin and
  remote-origin runs require a resolved `parallel` helper on the executing
  origin host (without `-O`, the local helper is checked at startup, even for
  a run with nothing to send); zxfer intentionally checks only that the helper
  exists through the secure-PATH model, so operators and packages must provide
  an implementation compatible with the GNU Parallel-style options used by the
  rendered source-discovery pipeline
- `-v`: show progress and recursive delta details, including the full snapshot
  names and GUIDs behind missing/extra counts. The
  `snapshots_missing_on_destination` count measures source snapshot identities
  absent from the destination; `snapshots_missing_on_source` counts destination
  snapshot identities absent from the source. Destination-only snapshots use
  their actual destination paths; a same-name GUID mismatch appears on both
  sides. Per-dataset reasons name the shared snapshot that leaves an older
  missing snapshot outside the incremental send range, and distinguish a
  shared newest listed snapshot from a dataset absent from the source snapshot
  listing. Discovery no-send messages name the source pool or primary dataset
  in one line. Nonrecursive runs
  explain which listed descendants are outside the dataset queue. These are
  discovery differences; normal planning and safety checks govern transfers
- `-V`: enable very verbose debug output and end-of-run profiling counters,
  including startup latency, trap-cleanup timing, per-phase listing times,
  ssh/zfs invocation counts, runtime temp-file counts, and live destination
  snapshot recheck counts. Parse by key. Version `2.0.20261204` removed
  eight counters that had always reported zero.
- `-x pattern` filters snapshot comparisons by source dataset name using an
  AWK extended regular expression. It does not limit the recursive snapshot
  created by `-R` with `-s` or `-m`.
- `-Y`: repeat replication until no sends or destroys are performed, or until
  eight passes have run. Each pass lists the destination
  afresh, so a destination that another tool changed after one pass's
  discovery is seen by the next pass. Only the first pass takes the `-s` or
  `-m` snapshot (and runs the `-m` service stops and unmounts)
- `-z`: compress ssh send/receive streams with `zstd`
- `-Z "command"`: replace the default `zstd` compressor command with a custom
  variant such as `zstd -T0 -3`

For `-O`, `-T`, and `-Z`, zxfer treats the option value as literal
whitespace-delimited argv tokens. Outer shell quoting is fine, but embedded
quote characters or backslash escapes inside the value are rejected instead of
being silently re-tokenized. Every occurrence of `-O` and `-T` must pass
validation, even when a later value overrides it.

See the man pages and [docs/cli-examples.md](./docs/cli-examples.md) for the
full option set and additional workflows.

## Supported Platforms

zxfer is intended to work with current OpenZFS 2.0+ environments:

- FreeBSD releases that meet the project baseline and receive upstream support
- Linux with OpenZFS
- currently supported OmniOS / illumos systems
- current OpenZFS on macOS workflows

The minimum FreeBSD versions are 14.4 on stable/14 and 15.0 on stable/15.
Check [platform support](./docs/platforms.md) for maintained releases.
Pre-OpenZFS 2.0 behavior, Solaris Express-era property profiles, and older
backup metadata layouts are unsupported.

It also supports VM-backed validation from Linux, macOS, and WSL2 hosts through
[tests/run_vm_matrix.sh](./tests/run_vm_matrix.sh).

Platform caveats, host layouts, and compatibility notes live in
[docs/platforms.md](./docs/platforms.md).

## Operational Notes

### SSH policy and helper discovery

Remote backup dry-run previews show an argv-quoted initialization followed by
the literal helper program. With `-n -v`, the preview remains one SSH command
line and performs no remote operation or metadata write.

zxfer rebuilds `PATH` from a trusted allowlist and resolves required helpers to
absolute paths. Remote helpers are resolved per host instead of assuming the
same binary path exists everywhere: `zfs` on every remote host, `parallel` on
the origin for `-j > 1`, `cat` on the origin for `-e` and on the target for
`-k`, and the compression helpers for `-z`. Destination discovery on a `-T`
target needs nothing but `zfs`.
Local-only runs do not resolve `ssh`; it is required when `-O` or `-T` needs a
remote transport.

zxfer-managed ssh connections default to `BatchMode=yes` and
`StrictHostKeyChecking=yes`; `ZXFER_SSH_BATCH_MODE` and
`ZXFER_SSH_STRICT_HOST_KEY_CHECKING` replace either value. Use `ZXFER_SSH_USER_KNOWN_HOSTS_FILE` to pin an
absolute known-hosts file, or `ZXFER_SSH_USE_AMBIENT_CONFIG=1` if you need to
fall back to the ambient local ssh policy.

SSH control sockets and remote capability state are per-run only. Each
invocation opens at most one control master per remote role under its private
per-run temp directory, opens it before its first remote command (a `-T` host
spec equal to the `-O` spec shares the origin master), multiplexes every
remote command of the run over it, and closes it on exit. When a long
`TMPDIR` would push a socket path past the `sun_path` limit (about 104
bytes), the sockets go to a private `zxfer.ssh.XXXXXX` directory under the
first safe default temp directory (`/dev/shm`, `/run/shm`, then `/tmp`)
instead, which zxfer removes at exit. Remote
helper discovery costs one capability probe round trip per host and
requested tool set per run (a `-T` spec equal to the `-O` spec shares the
origin's probe), held in memory and keyed by the host spec and requested
helper set (the secure PATH and ssh policy are fixed for the run).
A recursive `-O -j` pull that the fast no-op proof finds work for probes the
origin a second time, for `parallel`. Nothing is shared between
concurrent or consecutive zxfer invocations, matching upstream zxfer behavior.
`ZXFER_ERROR_LOG` needs no lock either: each failure report is one append-mode
write to a validated 0600 log.

### Parallel jobs and cleanup

Each parallel send/receive job records its exit status in a private per-run
file. The scheduler checks all active jobs and reports missing or invalid
completion data as a failure. Where the host supports verified process-group
isolation, abort signals the complete job group; otherwise a cleanup wrapper
tracks the command's descendants. Both paths use a bounded grace period and
KILL escalation. A job that has recorded its exit status is signalled only
through its process group, never by a bare PID that may have been recycled.
Failed job or SSH control-socket cleanup makes the run fail.
If both process listing commands fail, the wrapper discards any partial
output and reports a cleanup failure.
The fallback wrapper cannot guarantee containment of descendants that fork
and escape its ancestry snapshots; see [architecture](./docs/architecture.md).

For `-j` send/receive work, the scheduler also treats ancestor/descendant
destination datasets on the same target as mutually exclusive. zxfer skips
blocked descendants and starts later independent datasets while job slots
remain, waiting for a conflicting receive only when no pending dataset is ready
to run. Recursive parent/child destination trees therefore no longer race each
other and degrade later into truncated-stream collateral failures.

### How discovery skips identical trees

Recursive snapshot discovery remains identity-aware: initial source and
destination snapshot records carry `name,guid` so a same-name snapshot with a
different GUID cannot be treated as a clean match. For eligible `-R` runs —
local sources and `-O` pulls alike — with a local destination and no snapshot
creation, property, migration, restore, backup, or target-host work, zxfer
first tries a fast no-op proof. That proof compares one recursive source
`name,guid` stream with one normalized destination `name,guid` stream staged
under the per-run temp root and falls back to full discovery when the streams
differ or the destination is missing; a proven clean no-op skips the
creation-order source listing entirely, and full discovery reuses the proof's
destination listing. A local destination listing checks destination existence
only when the listing itself fails.
`-U` and `-g` can remain enabled on this proof path because exact no-op
discovery leaves no source transfer queue, destination delete queue, or
property/create work to consume those checks.

### When snapshot names match but GUIDs differ

zxfer reports the conflict on stderr even without `-v`. It names the dataset,
counts the conflicting snapshots and shows up to three examples with both
GUIDs. **Without both `-d` and `-F`**, zxfer stops with a structured error
before deleting or sending snapshots for that dataset.

With both flags, zxfer warns before proceeding. It can delete conflicting
destination snapshots, roll back to the last common snapshot if newer
snapshots were deleted and a transfer is pending, and send the remaining
range. Older gaps before the common snapshot stay unfilled. After a receive,
zxfer checks the live destination again and reports any remaining conflict.
See [how to investigate divergence](./docs/troubleshooting.md#destination-divergence-warnings-and-failures)
before authorizing destructive recovery.

With `-V`, planning prints the last common snapshot and the number of
conflicts per dataset. The profile includes `diverged_snapshot_warnings`.

### Remote destination checks and progress commands

When `-T` is used, destination discovery issues the same `zfs list` commands
as a local run, each over the target's ssh control master: the `name,guid`
snapshot listing, the recursive dataset inventory only when later work needs
it, the exact existence probe only after a failed listing (never after an ssh
failure, which stops the run with ssh's status 255), and the pool probe only
for a missing destination root. Each listing's own exit status decides
whether its output is used.

A `-D` progress dialog runs under the cleanup child wrapper as part of the
send pipeline: zxfer tees the stream into a private FIFO that the dialog
reads, so `-D` works with `-j`. Under `-j` the dialog lives in the job's
process group, or in its wrapper when process groups are unavailable. The
remaining local wrapper-style helpers use verified process groups where
available and a TERM-aware child wrapper otherwise.

Current runtime caveats are tracked in [KNOWN_ISSUES.md](./KNOWN_ISSUES.md).

## Testing

Run the main local validation steps:

```sh
./tests/validate.sh full
```

For a faster edit loop, `./tests/validate.sh quick` maps staged, unstaged, and
untracked paths to focused offline checks. Pass paths explicitly when needed:

```sh
./tests/validate.sh quick src/zxfer_replication.sh
./tests/run_shunit_tests.sh \
  --suite tests/test_zxfer_replication.sh --test test_newsnap_names_the_snapshot_lazily_once_per_run
```

Repeat `--suite ... --test ...` to select named tests across several suites;
the runner validates the complete selection before starting any of them.

Use `./tests/validate.sh --list` to see the host-risk label and purpose of each
profile. Quick mode explains its path mappings and prints relevant integration,
performance, and documentation follow-ups without running them. The dispatcher
never runs the direct host integration harness.

For unattended integration coverage on a disposable guest boundary, prefer:

```sh
./tests/run_vm_matrix.sh --profile smoke
```

For manual, non-gating throughput checks inside a disposable guest, use:

```sh
./tests/run_vm_matrix.sh --profile smoke --test-layer perf
```

To compare the current checkout against `upstream-compat-final` before
performance work, keep the run VM-backed:

```sh
ZXFER_VM_PERF_BASELINE_REF=upstream-compat-final ./tests/run_vm_matrix.sh --profile smoke --test-layer perf-compare
```

Use [tests/run_integration_zxfer.sh](./tests/run_integration_zxfer.sh)
directly only when you explicitly want the manual host-side harness on a
disposable ZFS-capable system.

Full test-layer guidance, performance-harness usage, safety notes, coverage
details, and CI workflows live in [docs/testing.md](./docs/testing.md).

## Documentation

- [docs/README.md](./docs/README.md): documentation index
- [docs/whats-new-since-v1.1.7.md](./docs/whats-new-since-v1.1.7.md): operator-focused upgrade guide from the legacy 2019 release
- [docs/platforms.md](./docs/platforms.md): platform support and compatibility notes
- [docs/testing.md](./docs/testing.md): unit, coverage, integration, and manual performance workflows
- [docs/troubleshooting.md](./docs/troubleshooting.md): common failures and debugging hints
- [docs/architecture.md](./docs/architecture.md): module layout and replication flow
- [examples/README.md](./examples/README.md): runnable command templates
- [CHANGELOG.txt](./CHANGELOG.txt): release history
- [KNOWN_ISSUES.md](./KNOWN_ISSUES.md): open issues
- [SECURITY.md](./SECURITY.md): security model and reporting guidance
- [CONTRIBUTING.md](./CONTRIBUTING.md): contributor workflow

## Branch Guide

- `main` is the active development branch. Legacy rsync mode (`-S`) has
  been removed. Issues and pull requests are welcome.
- `upstream-compat-final` preserves this fork before rsync removal.
- `upstream-archive` mirrors the last imported
  [upstream zxfer](https://github.com/allanjude/zxfer) history.

See the [upstream history](./docs/upstream-history.md) before using either
historical branch.

## Acknowledgements

Thanks to the original authors, contributors, and operators who have continued
to use and validate zxfer across multiple ZFS platforms.
