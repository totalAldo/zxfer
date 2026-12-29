# Troubleshooting

Start with the first diagnostic on stderr, then match the report's
`failure_stage`, `message` and `exit_status` to the sections below. When
present, `current_source` and `current_destination` identify the dataset pair.
`invocation` and `last_command` are redacted by default. Keep verbose output
private because it can include commands and property values.

| Symptom | Check first |
| --- | --- |
| A tool or host cannot be reached | [Local helpers](#missing-dependency-errors) and [SSH probes](#remote-dependency-probe-failures) |
| A listing fails | [Source snapshots](#snapshot-discovery-failures) and [mapped destination](#destination-discovery-failures) |
| A snapshot appears in the output but is never sent | [Delta counts and older gaps](#recursive-snapshot-delta-counts) |
| A deletion is skipped or refused | [Source rechecks and retention](#snapshot-deletion-checks) |
| A transfer stops at a GUID mismatch or a missing base | [Divergence](#destination-divergence-warnings-and-failures) and [external pruning](#incremental-receive-refused-after-an-external-prune) |
| A receive fails or a worker disappears | [Pipeline and job diagnostics](#background-completion-failures) |
| A property cannot be applied or restored | [Overrides](#property-override--o-errors) and [backup metadata](#backup-metadata-restore-failures) |
| A migration stops | [Source mounts and services](#migration-failures) |
| A report is missing from a log or alert | [Failure reporting](#failure-report-logging-and-email-alerts) |

Before retrying, check what already changed. Earlier datasets may have
completed, and a deletion can precede a later property or receive failure.
`-n -v` previews setup only. It skips live SSH connections, snapshot
discovery, restore validation and transfer planning, so it cannot tell you
what would be deleted or overwritten.

## Missing Dependency Errors

```text
Required dependency "zfs" not found in secure PATH ...
```

Check for an executable regular file in a trusted directory. A shell
function, alias or builtin cannot satisfy a local binary lookup. zxfer
requires local `zfs` at startup even with both endpoints remote.

`ZXFER_SECURE_PATH` replaces the default allowlist. To keep the defaults
and add trusted absolute directories, use `ZXFER_SECURE_PATH_APPEND`. Neither
value may contain a tab, carriage return or newline. The resulting runtime
`PATH` must include directories for later helper calls on each host.
Check local `ssh` for live remote runs and remote `zfs`, `cat`, `parallel` or
`zstd` as applicable. See the [tool inventory](./external-tools.md).

## Property Override (`-o`) Errors

```text
Error: Duplicate property for -o override: compression.
Error: Invalid option property - check -o list for syntax errors.
Error: Missing source property for -o override: user:note.
```

1. Name each property once. zxfer rejects `-o compression=lz4,compression=gzip`
   and also rejects duplicates with identical values.
2. Include `NAME=` in each item. Quote the full argument and escape literal
   commas as `\,` to keep a value from splitting into separate items.
3. Check the spelling and confirm the property exists on the source root.
   A user property set only on a child does not qualify.

All three print usage text and exit 2 with `failure_class: usage`. The first
two fail during `cli validation` before any `zfs` command, including in a
dry run. A missing property fails during `property transfer` when zxfer
reads the source root. At that point it has listed the destination and
`-d` may already have destroyed the root's destination-only snapshots, even
though no transfer or property change has started for that root.

`Failed to plan dataset properties.` means the property planner itself
failed. Check the preceding stderr lines.

## Remote Dependency Probe Failures

```text
Failed to query dependency "zfs" on host ...
```

Start with the preceding SSH diagnostic. Verify direct SSH connectivity,
the host specification and any wrapper such as `pfexec` or `doas`. Check
whether the remote shell can run the probe under the secure PATH.

zxfer defaults to `BatchMode=yes` and `StrictHostKeyChecking=yes`. Check
that each host key is already trusted in the active known-hosts files.
`ZXFER_SSH_USER_KNOWN_HOSTS_FILE` can select an absolute known-hosts path.

Under `-V`, the `Running remote probe [...]` line identifies the command
before capture redirection begins. If the initial capability probe failed,
zxfer may need a direct helper lookup. Inspect the profile counters
`remote_capability_bootstrap_live`, `remote_capability_bootstrap_memory`
and `remote_cli_tool_direct_probes` for live probes, reused answers and
direct lookups.

When the local SSH client supports control sockets, an unreachable or
refusing host can fail at startup with `Error creating ssh control socket
for origin host.` or the corresponding target message. A run uses its own
`ssh-<role>.sock` sockets. Identical `-O` and `-T` specifications share one
master. If a long `TMPDIR` would exceed the socket path limit, look for a
private `zxfer.ssh.XXXXXX` directory under the first safe location among
`/dev/shm`, `/run/shm` and `/tmp`. zxfer removes it on exit. Remote capability
answers live in memory. Shared SSH lease directories, PID-only socket locks
and capability-cache locks belong to older versions.

## Snapshot Discovery Failures

```text
Failed to retrieve snapshots from the source
```

First check whether the initial listing returned **any snapshots**. Run
this read-only check on the source host (the origin for `-O`), substituting
the actual source root.

```sh
zfs list -Hr -o name,guid -s creation -t snapshot tank/src
```

An entirely empty source listing stops the run, even when the listing
command succeeds. This protects the destination from an apparent loss of
every source snapshot. Initial discovery runs **before** `-s` or `-m` can
take a fresh snapshot. On a new source, arrange the first snapshot through
your normal snapshot procedure before retrying. A single dataset with no
snapshots in a nonempty listing is a [different case](#recursive-snapshot-delta-counts).

If snapshots exist, check the original diagnostic for a failed `zfs list`,
dataset naming or quoting errors, or an incompatible `parallel` or `zstd`.
When the background producer fails, zxfer includes up to ten lines of its
captured stderr in the diagnostic. Save stderr from the run because cleanup
removes its private files. Check the temp directory permissions if launching
the helper or registering its PID failed.

For remote discovery, look for `Running remote probe [...]`,
`Running remote command [...]` and background command traces under `-V`.
With `-j` above 1, full discovery needs a GNU Parallel-compatible `parallel`
on the origin. An eligible recursive run first compares a serial listing.
With `-O`, a clean comparison can avoid the `parallel` lookup. A local
origin checks for it at startup whenever the job count exceeds 1.

## Destination Discovery Failures

```text
Failed to retrieve snapshot list from the destination.
Failed to determine whether destination dataset [backup/dst] exists: ...
Failed to retrieve list of datasets from the destination: ...
Destination dataset [backup/dst] appeared after snapshot discovery reported it missing.
Destination dataset [backup/dst] is missing and destination pool [backup] could not be listed: ...
```

Check which dataset zxfer actually listed. For both `-N` and `-R`, a
source of `tank/src` and destination argument of `backup/dst` select
`backup/dst/src`. A source of `tank/src/` selects `backup/dst` itself.
Verify the destination pool and parent datasets on the receiving host.

- **Exit 255 during a `-T` listing** means SSH could not deliver the command.
  zxfer stops without probing over the failed connection. Check the preceding
  SSH diagnostic and connectivity. Discovery uses plain `zfs list` commands
  over the target's control master where supported. Verify the target's
  `zfs` is available under the secure PATH.
- **Other snapshot listing failures** trigger an exact `zfs list -H`
  probe. If the dataset exists, zxfer prints the listing's stderr before
  reporting failure. If the root is missing, zxfer checks the pool before
  attempting creation. An inconclusive existence check or a failed pool
  listing stops the run. Look for the probe diagnostic in the message.
- **A destination appeared after discovery** means zxfer could not check
  its snapshots when it listed the tree. Check for another replication
  job or an administrator creating datasets. Inspect the mapped destination
  and its snapshots before retrying with a stable target tree.

**Check for data even when the destination has no snapshots.** To seed
an existing dataset with no snapshots, zxfer uses `zfs receive -F` for
the first full stream even if you omitted `-F`. Verify that the mapped
dataset can be overwritten. A dataset that still has snapshots but no
eligible common snapshot is refused for a full receive.

## Recursive Snapshot Delta Counts

With `-v` (also enabled by `-V`), each nonempty recursive delta summary
lists the full snapshot names and GUIDs behind its counts. This excerpt
shows one missing source snapshot.

```text
Recursive snapshot delta summary: snapshots_missing_on_destination=1 snapshots_missing_on_source=0 source_datasets=1 destination_extra_datasets=0
Recursive source snapshots absent from destination (name/GUID):
  tank/iocage/jails/sftp@daily-2026-10-12 (GUID: 123456789)
```

`snapshots_missing_on_destination` counts source snapshot identities absent
from the destination. `snapshots_missing_on_source` counts destination
identities absent from the source and shows actual destination paths.
Identity includes both name and GUID, so a same-name GUID mismatch appears in
both lists.

Log parsers must replace `source_missing_snapshots` with
`snapshots_missing_on_destination`, and `destination_extra_snapshots` with
`snapshots_missing_on_source`. The counts and other summary fields are
unchanged.

Excluded datasets are omitted. The lists describe discovery differences.
The planner still decides the send range and applies deletion and
divergence safety checks. `No new snapshots to transfer during discovery for
[zroot].` names the source pool or primary dataset and means no included source
snapshot identities were missing from the destination in that discovery pass.
It may precede the `-s`/`-m` snapshot or belong to a `-Y` iteration, so a later
pass can still find work. Dataset planning messages give their own no-send
reasons separately.

A missing snapshot may precede a newer snapshot shared by name and GUID.
zxfer sends the range **after the newest common snapshot** in source creation
order. It does not backfill older gaps. With `-v` or `-V`, the checked
dataset plan identifies each older gap and the snapshot used as the base.

```text
Source snapshots not scheduled for transfer to [backup/iocage/jails/sftp]:
  tank/iocage/jails/sftp@older (GUID: 100): before newest common snapshot tank/iocage/jails/sftp@newer (GUID: 200) in source creation order; older gaps are not backfilled.
No new snapshots to transfer for [tank/iocage/jails/sftp] -> [backup/iocage/jails/sftp]: newest listed source snapshot is already shared: tank/iocage/jails/sftp@newer (GUID: 200).
```

If newer snapshots still need transfer, their normal sends proceed and only
the older missing identities get skip reasons. A GUID conflict, missing
eligible base or retention refusal still stops the run.

### Snapshot deletion checks

When `no source snapshots were listed for this dataset in discovery.` refers
to one dataset in a nonempty tree, `-d` could select all its destination
snapshots. In that case zxfer rechecks the source dataset live. If it now
lists snapshots, zxfer warns and skips that deletion. A failed recheck
stops the run. A successful empty recheck allows deletion to proceed
subject to retention checks.

With `-R -d`, zxfer also checks the full source dataset inventory, including
datasets with no snapshots. It preserves a dataset found only on the
destination and reports the skip. A failed source inventory stops the run.
With `-N`, discovery can list descendants outside the normal transfer queue.
**Adding `-d` can still queue descendants with extra destination snapshots.**
The recursive source inventory check applies only to `-R`.

If `-d -g DAYS` finds a protected snapshot at preflight, zxfer exits 2 before
any send, receive or destroy in that pass. The `-s` or `-m` snapshot may
already exist. For each dataset, zxfer refreshes creation times and checks
the clock after evaluating all candidates, just before destroy.
If this check exits 2, earlier datasets may have changed.
Check the reported snapshot name, creation date, system clock and source
retention policy before changing the threshold. Protection starts at
`DAYS` whole 24-hour periods. A missing creation time also stops the check.

## Destination Divergence Warnings And Failures

```text
WARNING: destination dataset [backup/pool/data] has 2 snapshot(s) whose names
match source dataset [pool/data] but whose guids differ ...
```

If either `-d` or `-F` is absent, the run stops with an error.

```text
Destination dataset [backup/pool/data] has diverged from source dataset
[pool/data]: ... Re-run with BOTH -d and -F to converge destructively ...
```

Look for snapshots recreated under the same names. Common causes include
a second replication job using a different source, manual `zfs receive` or
`zfs rollback`, a destination snapshot schedule that reuses source names,
or a source rebuilt after the destination received its original snapshots.

**Confirm the divergence before authorizing destruction.** Substitute
the exact datasets from the warning. Run the first read-only command on
the source host (`-O` if set) and the second on the destination host
(`-T` if set).

```sh
zfs list -H -d 1 -o name,guid -s creation -t snapshot pool/data
zfs list -H -d 1 -o name,guid -s creation -t snapshot backup/pool/data
```

Compare the part after `@` and the GUID. The newest match in **source
creation order** is the last common snapshot. A shared name alone is
insufficient. Without both `-d` and `-F`, zxfer stops at
`failure_stage: divergence reconciliation` before deleting or sending
snapshots for this dataset.

1. Stop competing writers, including other replication and snapshot jobs.
   Preserve and verify an independent copy of any destination data you need,
   outside the affected tree. Renaming a snapshot leaves it eligible for
   `-d` as a destination-only snapshot.
2. If you need to keep the current destination intact, reconcile it manually
   or choose a separate destination. Use `-d -F` only if you accept losing
   destination changes and **all** eligible destination-only snapshots
   across the selected datasets.
3. With both flags, zxfer can delete conflicting identities and recheck the
   destination. If newer snapshots were removed and a transfer remains,
   zxfer can roll back to the common snapshot before sending. Older gaps
   remain unfilled. If no snapshots remain, a full seed may follow.
4. If a receive reports `re-diverged after convergence`, compare the live
   listings again and identify the writer that recreated the conflict
   before retrying.

With `-V`, planning prints `Last common snapshot: ...; diverged destination
snapshots: N.` The profile's `diverged_snapshot_warnings` counter lets you
check unattended runs.

## Incremental Receive Refused After An External Prune

```text
cannot receive incremental stream: most recent snapshot of backup/pool/data
does not match incremental source (snap3)
```

At `failure_stage: send/receive`, this can mean another tool destroyed
the newest common snapshot during the run. zxfer plans from the destination
listing at the start of the pass. Before a send, it rechecks snapshots
only for datasets where its own `-d` destroyed snapshots. The incremental
stream can therefore name a base that has since disappeared.

Stop the external pruning or schedule it outside zxfer runs. Check both
listings and any earlier changes before retrying. The next run discovers
the destination afresh and can select an older common snapshot. If none
remains, review the [full receive rules](#destination-discovery-failures),
especially if pruning removed the last snapshot.

## Background Completion Failures

```text
zfs send/receive job failed for [tank/src@snap2 -> backup/dst] (PID 12345, exit 1).
zfs send/receive job failed for [tank/src@snap2 -> backup/dst] (PID 12345, exit 125).
```

Find the first `zfs send/receive job failed for [...]` line and the
diagnostics for that dataset. Later `zstd: unexpected end of file` or
`cannot receive: failed to read from stream` messages can follow when
zxfer aborts other background jobs.

Exit 125 can indicate missing or invalid completion data. Check whether
the job shell died before recording its status or its private status file
became unreadable or unwritable. Verify temp directory ownership and
permissions and whether a cleanup tool removed the directory mid-run.

The receive side determines the pipeline status. A send failure may first
appear as a truncated stream on the receiving end. Check earlier stderr
from the sender, SSH and compression helpers as well.

With one job (the default), all transfers run in the foreground. The first
full seed also runs in the foreground with multiple jobs. A foreground
pipeline failure prints the `zfs` messages, then `Error when executing
command.`, and zxfer exits 1 with `failure_stage: send/receive`.

## Migration Failures

`-m` is local and implies `-s` and `-P`. The optional `-c` service list
requires `-m` and Solaris/illumos SMF (`svcadm`).

With `-U`, the first property support check runs before any service stop,
unmount or snapshot. A changed inventory after the snapshot can trigger a
second check while sources are unmounted.

On the first pass, zxfer stops the requested services, checks the mount
state of each dataset on the initial source transfer list, then unmounts
those datasets before taking the snapshot. A recursive transfer list can
omit datasets already in sync. The recursive snapshot still covers the
whole source tree, including descendants excluded from transfer by `-x`.
A successful snapshot triggers fresh discovery. Later `-Y` passes skip
the service stops, unmounts and snapshot.

If the report names `migration service handling`, check for a failed mount
query, an unmounted source, a busy mount or an SMF error. zxfer attempts
to re-enable services it stopped, including during failure cleanup. It
does not remount sources already unmounted. Verify both mountpoints and
service state before resuming writes. A service restart failure during
cleanup can appear as a separate stderr warning alongside the original
failure.

## Performance Harness Results

`tests/run_perf_tests.sh` uses real pools. Run it only in a disposable
test environment. Baseline regressions produce a warning, `compare.tsv`
and `compare.md`, but they do not fail the run. For a nonzero exit,
check setup, zxfer execution, cleanup and replication correctness.

Use the saved results to distinguish slow runs from failed runs.

- `summary.md` for the readable per-case average
- `summary.tsv` for the machine-readable baseline to preserve with a PR or
  local benchmark note
- `samples.tsv` for each warmup and measured sample
- `raw/<case>/*.stderr` for `zxfer profile: key=value` lines and structured
  failure reports
- `raw/<case>/*.mock_ssh.log` when a remote-mock case changes round-trip
  counts

If `startup_latency_ms` and `send_receive_pipeline_commands` are both `0`,
zxfer did not dispatch a live send/receive pipeline for that sample. Where
`date` lacks `%N` (BSD, illumos, BusyBox) the `_ms` timings have whole-second
resolution, so a fast sample can also read `0`. If `cleanup_ms` increases
unexpectedly, inspect the same stderr log for cleanup warnings before
treating the sample as a throughput regression.

## Backup Metadata Restore Failures

```text
Cannot find backup property file
```

1. **Check the direction.** Repeat the source and destination arguments
   used with `-k`, including the source's trailing slash choice. Reversing
   the replication direction does not select that backup. A live `-e`
   run can also replicate snapshots.
2. **Check the host.** `-k` writes metadata on the destination side
   (`-T` when set). `-e` reads it on the source side (`-O` when set).
   Verify the trusted metadata is available there under `ZXFER_BACKUP_DIR`
   (default `/var/db/zxfer`).
3. **Check the key and headers.** The primary filename uses the normalized
   source root and the destination argument. For `-R tank/src backup/dst`,
   look under `$ZXFER_BACKUP_DIR/tank/src/`. The file must describe the
   mapped destination `backup/dst/src` in `#destination_root`. Changing
   the source to `tank/src/` changes the expected mapping to `backup/dst`.
   Each requested dataset needs exactly one
   [format-v2 relative row](./data-formats.md#property-backup-metadata)
   under `#source_root` and `#destination_root`. The retired checksum-keyed
   v2 filename is a read-only fallback only when the current chunked,
   lossless-keyed file is absent. Older layouts are unsupported.

### Path or ownership errors

```text
Refusing to use backup metadata PATH because it is owned by UID 1001 instead of root (UID 0) or UID 1000.
```

Choose a dedicated absolute directory other than `/`, with no `.` or `..`
components, tabs, carriage returns or line feeds. Keep the whole path
protected from replacement by other users. Verify the file and its
immediate directory are owned by root or the effective user on that host.
The file must be a regular file with mode 0600. `-k` sets the storage
directory to 0700 even if it already exists.

### Interrupted publication

`-k` stages the primary file and its forwarded alias before publishing
them. Each rename is atomic, but a crash between renames can leave the
pair inconsistent. If the second rename fails, zxfer tries to undo the
first. For `restoring backup metadata rollback state`, inspect the
preceding diagnostic before retrying.

- If it names a `.zxfer-backup-recovery.*` file, preserve that private
  0600 copy of the previous primary until you have repaired the pair.
- If there was no previous primary, the diagnostic can instead identify
  a newly published file that zxfer could not remove. Verify both paths
  and their contents before repairing the pair.

### Forwarded properties in chained backups

A chained `-k` run reads the forwarded alias of every dataset root at or above
each dataset it backs up, including descendants of the source root. It stops
when one of those aliases is old or invalid, under the current name or the
retired `.zxfer_backup_info.<tail>.k<cksum>.<len>` name.

```text
Forwarded backup property file PATH does not declare supported zxfer backup metadata format version #format_version:2.
```

Other possible messages include `... does not start with the required zxfer backup
metadata header.` or `... does not contain a current-format relative row for
source dataset DATASET.` Preserve the file and verify the original property
values before retrying. Removing it can change which properties a later
backup records. An alias without a row for its own root (written by `-k`
when `-x` excludes the source root) is valid.

Over `-O`, zxfer first lists the origin's storage directories. `find` is needed
there only when the source dataset has a storage directory on the origin. A
missing `find` stops the run with `Required dependency "find" not found on host
HOST in secure PATH (...)`, then the report message `Required remote
backup-metadata helper dependency not found on host HOST in secure PATH (...).
Review prior stderr for the missing tool name.` (`failure_class: dependency`).
Other listing failures (a symlinked storage-path component, or a failed `cd` or
`find`) stop with `Failed to list backup metadata under DIR on HOST.`

## Failure Report Logging And Email Alerts

Set `ZXFER_ERROR_LOG` to an absolute file path without `.` or `..`
components or untrusted symlinks. Use an existing directory owned by root
or the effective user. The parent must prevent writes by
other users unless the sticky bit is set. Prefer a private directory
with mode 0700 and protect its entire ancestry. A sticky shared directory
still allows a race during creation of a missing log. See
[security guidance](../SECURITY.md) and [known issues](../KNOWN_ISSUES.md).

The following example assumes `/var/log/zxfer` has already been secured.
It deliberately omits the destination to generate a usage failure without
running a transfer.

```sh
ZXFER_ERROR_LOG=/var/log/zxfer/error.log \
./zxfer -n -R tank/src
```

The log mirrors the structured stderr block. A full report also carries
`timestamp`, `hostname`, `zxfer_version`, `exit_status`, `message`,
`dry_run`, `mode`, `yield_iterations` and `invocation`, plus `origin_host`
and `target_host` when set. Empty fields are omitted, so an early usage
failure may lack dataset context.
Here is an abridged example from a **live receive failure**.

```text
zxfer: failure report begin
failure_class: runtime
failure_stage: send/receive
source_root: tank/src
current_source: tank/src
destination_root: backup/dst
current_destination: backup/dst/src
last_command: [redacted]
zxfer: failure report end
```

A run interrupted by HUP, INT, QUIT, or TERM still cleans up, reports
`failure_stage: signal`, and exits with 128 plus the signal number (129, 130,
131, or 143).

zxfer creates a missing log with mode 0600. An existing log must be a
regular file owned by root or the effective user, with mode 0600 and a
single link. When zxfer refuses the log or cannot write to it,
it prints a warning on `stderr` (`refusing
ZXFER_ERROR_LOG path ...` or `refusing ZXFER_ERROR_LOG file ...` with the
reason, `unable to create ZXFER_ERROR_LOG file ...`, or `unable to append
failure report to ZXFER_ERROR_LOG file ...`) and keeps its exit status and its
`stderr` failure report. A log that another user hard-linked into a shared
directory is refused as `... because it has 2 hard links`.

zxfer appends reports without locking. Small reports usually fit one write.
Concurrent reports can interleave on NFS or when a report exceeds the
`awk` output buffer (often 4 KiB). Use separate logs or capture stderr
per run if you need to distinguish concurrent failures. Earlier versions
used `.zxfer-error-log.lock.*` directories beside the log or a
`.zxfer-error-log.lock.d` tree under the temp directory. Current versions
do not use these locks. Remove leftovers only once no older zxfer is running.

### Redaction and report extraction

By default the report replaces `invocation` and `last_command` with
`[redacted]`. Only use `ZXFER_UNSAFE_FAILURE_REPORT_COMMANDS=1` for
deliberate local debugging on trusted log sinks. It exposes available
command text in both stderr and `ZXFER_ERROR_LOG`, including any sensitive
arguments. Even then zxfer escapes C0, DEL and C1 controls in report values.
The `-v` and `-V` property lines also escape property values. ESC appears
as `\x1B` and a backslash as `\\`.

For a log without interleaved entries, extract the last complete report,
then print the full block or just its failure stage.

```sh
latest_report=$(awk '
/^zxfer: failure report begin$/ { block=$0 ORS; capture=1; next }
capture {
	block = block $0 ORS
	if ($0 ~ /^zxfer: failure report end$/) {
		last = block
		block = ""
		capture = 0
	}
}
END { printf "%s", last }
' /var/log/zxfer/error.log)

printf '%s\n' "$latest_report"
printf '%s\n' "$latest_report" | awk -F': ' '/^failure_stage: / { print $2; exit }'
```

For a complete wrapper that runs zxfer, captures the current run's structured
failure report from stderr, and sends mail through `mailx`, BSD `mail`, or
`sendmail`, see
[examples/error-log-email-notify.sh](../examples/error-log-email-notify.sh). The
example auto-detects those mailers, accepts `MAIL_FROM`,
`MAIL_FROM_FLAG`, and `SENDMAIL_FROM_FLAG` overrides for sender-address
requirements, rejects multiline `sendmail` header values in `ALERT_TO` and
`MAIL_FROM`, can iterate sequentially across a whitespace-separated
`SRC_DATASETS` list, includes stderr warnings outside the structured failure
block in the alert body, inherits the default safe redaction, and honors
`ZXFER_UNSAFE_FAILURE_REPORT_COMMANDS=1` only when you deliberately want the
mailed report to include verbatim `invocation` and `last_command`. The wrapper
can be validated with
`sh ./examples/error-log-email-notify.sh --self-test` before you point it at a
real pool or MTA.

## Integration Harness Failures

Investigate real ZFS failures inside a disposable guest. See the
[testing guide](./testing.md) for VM profiles and host safety.

For `permission denied` from `zpool create`, check that the test user
inside the guest has the `zpool` and `zfs` privileges to create and use
file-backed pools.

For a snapshot visibility timeout on macOS/OpenZFS, compare the test's
output block and the snapshots listed in the assertion failure. Delayed
visibility can explain a timeout, but a persistent mismatch may indicate
a receive failure.
