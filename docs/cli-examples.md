# CLI Examples

Run these examples from the checkout root. **Except for `-h` and commands
with `-n`, these examples perform live replication.** Replace the sample
datasets, hosts and property lists first. Start with a disposable destination
and keep an independent backup of any data you need.

## Basic Command Shapes

Choose `-R` for a tree or `-N` for a single dataset. Add `-O` to pull from
a remote source or `-T` to push to a remote destination in either mode.

```text
./zxfer [options] -R SOURCE DESTINATION
./zxfer [options] -N SOURCE DESTINATION
./zxfer [options] -O 'user@host [wrapper]' -R SOURCE DESTINATION
./zxfer [options] -T 'user@host [wrapper]' -R SOURCE DESTINATION
```

## Choose the destination

Use dataset names such as `tank/data`, without a leading slash or a snapshot
suffix. In both `-R` and `-N` mode, zxfer appends the last source component to
the destination argument unless the **source** ends in `/`. A trailing slash
on the destination has no effect.

| Arguments | Destination of `tank/data` | Destination of `tank/data/app` |
| --- | --- | --- |
| `-R tank/data backup/replicas` | `backup/replicas/data` | `backup/replicas/data/app` |
| `-R tank/data/ backup/replicas` | `backup/replicas` | `backup/replicas/app` |
| `-N tank/data/app backup/replicas` | Outside the request | `backup/replicas/app` |
| `-N tank/data/app/ backup/replicas` | Outside the request | `backup/replicas` |

The examples assume the destination pool and parent dataset already exist.
Check the mapped dataset and any children before a live run. **If the mapped
dataset exists and has no snapshots, zxfer uses `zfs receive -F` for the
initial full receive even if you omit `-F`.** This can discard existing files.
The temporary flag applies only to that receive. A destination that still
has snapshots but shares no snapshot GUID with the source blocks a full
receive.

If the mapped root was missing during snapshot discovery, zxfer stops when
a later check finds a dataset in that tree that zxfer did not create or
receive. Inspect that dataset and its snapshots before retrying.

Live discovery requires at least one snapshot in the source tree. An empty
listing stops the run before `-s` or `-m` can take a fresh snapshot. For a
new tree, arrange the first snapshot with your regular snapshot tool.

## Core Examples

### `-h` Print help

```sh
./zxfer -h
```

### `-v` Verbose mode

```sh
./zxfer -v -R tank/data backup/replicas
```

The discovery summary counts differences in snapshot names and GUIDs.
Check the per-dataset messages to see what will transfer. The incremental
stream starts at the newest common snapshot, so zxfer skips older gaps.

### `-V` Very verbose mode with profiling counters

```sh
./zxfer -V -R tank/data backup/replicas
```

`-V` includes `-v`. When zxfer times a stage or records activity, it writes
`zxfer profile:` lines to stderr at exit. They cover time to the first live
send/receive pipeline, cleanup and discovery timings, SSH and ZFS calls by
role, temporary files, command rendering, live destination snapshot rechecks
and direct remote helper probes.

During a remote run, `-V` shows the SSH commands, probes and control socket
open and close commands as zxfer issues them. These diagnostics can contain
hostnames, paths and property values. Review them before sharing.

The manual performance runner in `tests/run_perf_tests.sh` consumes these
profile lines when producing sample and summary artifacts. Prefer
`tests/run_vm_matrix.sh --profile smoke --test-layer perf` when you want that
measurement inside a disposable guest.

### `-n` Dry-run preview

```sh
./zxfer -n -V -s -R tank/data backup/replicas
```

This previews the recursive snapshot command for the named source. With
`-n`, zxfer checks local dependencies and option syntax, including malformed
or repeated `-o` entries. It runs no ZFS commands and contacts no SSH hosts.
It skips descendant and snapshot discovery, remote helper checks, source
property checks, restore validation, unsupported-property probes and
`%%size%%` estimates. A successful preview cannot confirm the destination
state or show which snapshots would be sent, rolled back or deleted.
The eventual send, receive and property commands depend on that state and
do not appear in the preview.

Use `-v` to see the commands zxfer can preview or `-V` to see which steps it
skips. With `-k`, zxfer previews secure backup-directory preparation only.
It collects no rows and writes no metadata.

### `-R` Recursive replication

```sh
./zxfer -v -R tank/apps backup/replicas
```

This copies snapshots under `tank/apps` to `backup/replicas/apps`, preserving
relative paths. A live recursive run reports attempts to create missing
destination datasets on stderr even without `-v`.

### `-N` Non-recursive replication

```sh
./zxfer -v -N tank/apps/api backup/replicas
```

This replicates only `tank/apps/api` to `backup/replicas/api`. Discovery can
still list descendants. **Avoid combining `-N` with `-d` if children must
remain untouched.** Destination-only snapshots can add descendants to the
work queue, where zxfer can delete snapshots and send pending ones. Only
`-R -d` checks the source dataset inventory to protect datasets found solely
on the destination.

### `-s` Take a fresh source snapshot before replication

```sh
./zxfer -v -s -R tank/data backup/replicas
```

After initial discovery succeeds, zxfer creates
`tank/data@zxfer_<pid>_<YYYYmmddHHMMSS>` and discovers the snapshots again.
`-R` uses `zfs snapshot -r` on the whole source tree, even when `-x` excludes
datasets from replication. Use `-N` for a snapshot of just the named source.

### `-Y` Repeat until no sends or destroys are needed

```sh
./zxfer -v -Y -R tank/data backup/replicas
```

zxfer stops after a pass with no sends or destroys, or after eight passes,
whichever comes first. Each pass lists both sides afresh and picks up changes
made after the previous listing. Only the first pass takes the `-s` or `-m`
snapshot and, for `-m`, stops the `-c` services and unmounts the source.

### `-j jobs` Run concurrent send/receive jobs

```sh
./zxfer -v -j 4 -R tank/projects backup/replicas
```

`-j 4` allows up to four simultaneous send/receive jobs. A parent and its
descendants cannot receive concurrently on the same target. Independent
datasets can use the remaining slots while a child waits.

For `jobs > 1`, full discovery uses per-dataset listings on the source host.
The initial check for identical recursive snapshot trees, when eligible,
uses one recursive source listing. A local source requires `parallel` at
startup even if that check finds no work. With `-O`, zxfer checks for
`parallel` on the origin when it needs the per-dataset listings. The secure
PATH lookup checks availability only. Use a GNU Parallel-compatible helper
because an incompatible one fails discovery without a serial retry.

zxfer tracks the discovery process by PID and records a status file per
send/receive job. On abort it uses verified process groups where available
and a wrapper that tracks descendants elsewhere.

### `-x pattern` Exclude datasets from a recursive run

```sh
./zxfer -v -x '^tank/projects/(tmp|build-cache)$' -R tank/projects backup/replicas
```

The pattern matches anywhere in a dataset name, so an unanchored `tmp` also
excludes `tank/projects/build-tmp`. The example matches two exact names.
Use `^tank/projects/(tmp|build-cache)(/|$)` to exclude their children too.

## Snapshot Cleanup And Safety

The commands in this section include `-n` to check syntax. They cannot show
the planned deletions or verify retention limits. Inspect the actual
snapshot lists and GUIDs on both sides before removing `-n`.

### `-d` Delete destination-only snapshots

```sh
./zxfer -n -V -d -R tank/data backup/replicas
```

On a live `-R -d` run, zxfer checks the source dataset inventory before
cleanup. It leaves destination-only datasets and their snapshots intact and
reports skipped cleanup. If a source dataset exists but has no snapshots,
zxfer rechecks it live before deleting all its destination snapshots. A
failed recheck stops the run. With `-N -d`, a missing source child can cause
this recheck to fail.

If the dataset has a common snapshot, zxfer reads creation times for that
snapshot and the deletion candidates before running `zfs destroy`. It stops
if a lookup fails or a required time is missing. Avoid concurrent snapshot
changes because the check and destroy are separate commands.

### `-g days` Protect older destination snapshots from deletion

```sh
./zxfer -n -V -d -g 375 -R tank/data backup/replicas
```

For a retention policy that keeps yearly snapshots, choose a positive
whole number of days. Here, **a planned deletion of a snapshot at least 375
days old stops the whole pass with exit 2**. zxfer checks the planned
deletions after source preparation and before any send, receive or destroy
in that pass. It refreshes creation times and checks the oldest candidate
against the clock just before each dataset's destroy. A snapshot
that reaches 375 days during the run can stop a later deletion. Earlier
changes remain in place. Without `-d`, `-g` still
checks the datasets with snapshot work for divergence before transfers.

### `-F` Force rollback on the receive side

```sh
./zxfer -n -V -F -R tank/data backup/replicas
```

`-F` passes the force flag to `zfs receive`. Rollback can discard local
changes. If `-d` removed snapshots newer than the last common snapshot and
there is a pending send, `-F` also allows zxfer to run `zfs rollback -r` to
that common snapshot first.

If a destination snapshot has the same name as a source snapshot but a
different GUID, zxfer reports the conflict on stderr. It stops before deleting
or sending for that dataset unless **both `-d` and `-F`** are active. Together they
authorize destructive recovery. After a warning, zxfer can delete conflicting
snapshots, roll back if needed and send the pending range. Older gaps before
the last common snapshot stay unfilled. See [troubleshooting](./troubleshooting.md)
for diagnosis commands.

## Property Handling

### `-P` Transfer source properties

```sh
./zxfer -v -P -R tank/data backup/replicas
```

`-P` reconciles writable properties even when all snapshots are already
shared. An existing filesystem must match the required creation-time
properties, including `casesensitivity`, `normalization` and `utf8only`
where supported. A mismatch stops the run.

### `-o property=value,...` Override destination properties

```sh
./zxfer -v -o 'compression=lz4,atime=off' -R tank/data backup/replicas
```

In recursive runs, zxfer sets the override on the replicated root and leaves
descendants inherited when the property can inherit and the parent already
provides the requested value. Non-inheritable overrides, such as quotas and
reservations, remain local on descendants.

If `tank/data/app` already has the user property `user:note`, use `\,` for
literal commas and quote the full `-o` argument.

```sh
./zxfer -v -o 'user:note=value\,with\,commas' -N tank/data/app backup/replicas
```

Name each property once. A property named twice, as in
`-o compression=lz4,compression=gzip`, or an item without `NAME=` is a usage
error (exit 2) found before any `zfs` command runs, so it also stops a `-n`
run. Every `-o` property must also exist on the source root. A missing
property stops the live run with exit 2 when zxfer reads the root's
properties. This check precedes the root's sends and property changes.
Discovery has already listed the destination, and `-d` may already have
deleted destination-only snapshots.

### `-I properties,to,ignore` Skip selected properties

```sh
./zxfer -v -P -I 'quota,reservation' -R tank/data backup/replicas
```

An explicit `-o` override takes precedence over `-I`.

### `-U` Skip properties unsupported by the destination

```sh
./zxfer -v -P -U -T backup@example.com -R tank/data backup/replicas
```

Use this across platforms with different property support. zxfer checks
built-in properties separately for filesystems and volumes. With `-N` it
checks the named source even if only its children have snapshots. The
scan also covers any additional datasets queued for property changes by
`-d`. With `-v` it
warns when it skips unsupported properties. With `-s` or `-m`, the initial
checks precede service stops, unmounts and snapshot creation. zxfer repeats
the checks if the dataset inventory changes after the snapshot.

### `-k` Save original properties while replicating

```sh
ZXFER_BACKUP_DIR=/var/db/zxfer \
./zxfer -v -k -R tank/data backup/replicas
```

`-k` enables `-P`. It records the source values before any `-o` substitutions
and applies the requested properties to the replica. On a chained backup,
the nearest forwarded metadata file with a row for the dataset supplies
its original values. zxfer buffers rows after successful property work and
writes the files after reconciling newly seeded datasets and at run end.

Use a private directory outside the replicated mountpoints. The default is
`/var/db/zxfer`. `ZXFER_BACKUP_DIR` must be a single-line absolute path
without tabs, carriage returns or `.` and `..` components. In this example,
the [primary file](./data-formats.md#property-backup-metadata) declares
`#format_version:2`, `#source_root:tank/data` and
`#destination_root:backup/replicas/data`. The forwarded copy uses
`backup/replicas/data` for both roots. Each property row is keyed by its
path relative to the source root.

### `-e` Restore properties from a prior `-k` backup

```sh
ZXFER_BACKUP_DIR=/var/db/zxfer \
./zxfer -v -e -R tank/data backup/replicas
```

Repeat the same source, including its trailing slash choice, and the same
destination **argument** used with `-k`. Here, pass `backup/replicas` again.
zxfer applies the saved properties to `backup/replicas/data` and its children.
`-e` enables `-P` and can also transfer pending snapshots in that direction.
Reversing the operands looks for a different backup.

zxfer checks the current path under `$ZXFER_BACKUP_DIR/tank/data/`. The
path encodes the source and destination losslessly in chunks. zxfer tries
the retired checksum-keyed v2 name only if the current path is absent.
It validates the v2 headers before restoring. Older mountpoint-local
`.zxfer_backup_info.*` files are unsupported. A missing pair reports
`Cannot find backup property file`.

For remote runs, `-k` writes metadata on the destination side (`-T` if
specified), while `-e` reads it on the source side (`-O` if specified).
Ensure the matching file is available in the trusted source-side store
before restoring. Identical directory names on two hosts do not share files.

## Remote Replication And Stream Options

Set up noninteractive authentication and verify each host key before a
live run. zxfer defaults to `BatchMode=yes` and `StrictHostKeyChecking=yes`.
It resolves `zfs` locally at startup even when both endpoints are remote.

### `-O host` Pull from a remote origin host

```sh
./zxfer -v -O backup-src@example.com -R tank/data backup/replicas
```

On Solaris or illumos, include the wrapper in the quoted host argument.

```sh
./zxfer -v -O 'user1@solaris.example.com pfexec' -R tank/data backup/replicas
```

The `-O` and `-T` values are treated as literal whitespace-delimited tokens.
Outer shell quoting is fine, but embedded quote characters or backslash
escapes inside the value are rejected.

### `-T host` Push to a remote target host

```sh
./zxfer -v -T backup-dst@example.com -R tank/data backup/replicas
```

Destination discovery runs plain `zfs list` commands on the target, over the
target's ssh control master when the local ssh supports one, so the target
needs only `zfs` for it. If ssh itself fails during the destination snapshot
listing, zxfer stops with ssh's exit status 255.

### `-z` Compress the ssh stream with the default `zstd -3`

```sh
./zxfer -v -z -T backup-dst@example.com -R tank/data backup/replicas
```

`-z` requires either `-O` or `-T`. On remote-origin runs, the source snapshot
listings that run as one remote pipeline (the fast no-op proof's recursive
listing and the `-j` per-dataset listing) are compressed with the same
validated compression/decompression commands.

### `-Z command` Use a custom `zstd` compressor command

```sh
./zxfer -v -Z 'zstd -T2 -3' -T backup-dst@example.com -R tank/data backup/replicas
```

`-Z` enables `-z` and replaces the compressor. The receiver uses `zstd -d`,
so the compressor must produce a compatible stream. The same literal
token rules apply to `-Z`, `-O` and `-T`.

### `-D command` Pipe the send stream through a progress command

```sh
./zxfer -v -D 'pv -brt -s %%size%% -N %%title%%' -R tank/data backup/replicas
```

zxfer tees the send stream into a private FIFO that the progress command reads,
so `-D` also works with `-j`. The progress command must read the copied stream
from stdin until EOF. zxfer discards its stdout to protect the receive stream.
Send progress text to stderr. `%%size%%` expands to an estimated stream size
and `%%title%%` expands to the source `dataset@snapshot` label. Macros expand
from left to right. In `%%size%%title%%title%%`, the middle `title` stays
literal. In `%%title%%size%%`, the title consumes both closing percent
signs, so `size%%` stays literal and zxfer skips the estimate. To skip the
estimate in the example above, omit `-s %%size%%` from the `pv` argument.

### `-w` Use raw `zfs send`

```sh
./zxfer -v -w -T vault@example.com -R tank/secure backup/replicas
```

Raw sends are commonly used for encrypted datasets when the original raw stream
must be preserved.

## Migration And Service Handling

These examples include `-n` because live migration unmounts source
filesystems. Schedule downtime before removing it.

### `-m` Migrate the source mountpoint to the destination

```sh
./zxfer -n -v -m -N tank/apps/api backup/cutover
```

`-m` runs locally and implies `-s` and `-P`. After successful discovery,
zxfer checks that the selected source filesystems are mounted, unmounts
them, takes a snapshot and repeats discovery. Mountpoint transfer is
enabled, so `backup/cutover/api` can take over the source mountpoint.
Verify the mounts after a cutover or an interrupted migration.

### `-c 'service list'` Temporarily disable SMF services during migration

```sh
./zxfer -n -v -m -c 'svc:/network/nfs/server:default svc:/application/web:default' \
  -N tank/apps/api backup/cutover
```

`-c` requires `-m` and Solaris/illumos SMF. Even a preview requires
`svcadm`. Replace the sample service list with your service identifiers.
zxfer disables them before the mount checks and attempts to re-enable the
services it stopped when the pass finishes or fails.

## Notifications

### `-b` Beep on failure

```sh
./zxfer -b -v -R tank/data backup/replicas
```

### `-B` Beep on success or failure

```sh
./zxfer -B -v -R tank/data backup/replicas
```

Use `-B` on the last invocation in a script and `-b` on earlier steps if you
want only failure alerts until the script finishes. Beeps require the
FreeBSD speaker(4) device. Other hosts skip them.

## Composite Recipes

Recipes with `-d`, `-F` or `-m` keep `-n` in place. Check the mapped
destination and what can be lost before running them live.

### Recursive backup with deletion, rollback and a retention limit

```sh
ZXFER_BACKUP_DIR=/var/db/zxfer \
./zxfer -n -V -d -F -g 375 -k -R tank/storage backup01/pools
```

### Remote pull with concurrency, deletion, and convergence loops

```sh
./zxfer -n -V -d -F -j 8 -Y -O backup-src@example.com -R zroot tank/backups
```

### Remote push with custom compression and a progress display

```sh
./zxfer -v -Z 'zstd -T2 -3' \
  -D 'pv -brt -s %%size%% -N %%title%%' \
  -T backup-dst@example.com -R tank/archive backup/replicas
```

### Recursive property transfer while skipping incompatible destination properties

```sh
./zxfer -v -P -U -I 'quota,reservation' -T backup-omnios.example.com \
  -R tank/home backup/replicas
```

### Property backup before an override, then restore the original properties

```sh
ZXFER_BACKUP_DIR=/var/db/zxfer \
./zxfer -v -k -o 'compression=gzip,atime=off' -R tank/app backup/replicas
```

After the backup succeeds, run the following separately when you want to
restore the recorded properties on `backup/replicas/app` and its descendants.

```sh
ZXFER_BACKUP_DIR=/var/db/zxfer \
./zxfer -v -e -R tank/app backup/replicas
```

### Local cutover migration with service disable, fresh snapshot, and property sync

```sh
./zxfer -n -v -m -c 'svc:/network/nfs/server:default' \
  -N tank/prod/api backup/cutover
```

### Raw encrypted push over ssh

```sh
./zxfer -v -w -z -T vault@example.com -R tank/secure backup/replicas
```

## Important Option Rules

- Use exactly one of `-R` or `-N`.
- `-m` and `-c` cannot be combined with `-O` or `-T`.
- `-c` requires `-m`.
- `-z` and `-Z` require `-O` or `-T`.
- `-Z` also enables `-z`.
- `-k` and `-e` cannot be combined.
- `-k`, `-e`, and `-m` all imply `-P`.
- Name each `-o` property once. A repeated property or an item without
  `NAME=` is a usage error (exit 2).
- `-b` and `-B` cannot be combined.
- Avoid using `-O` and `-T` together unless you intentionally want the local
  host to relay traffic between two remote systems.
- Put an option that takes an argument at the end of its cluster.
  `-vR tank/src backup/dst` works, but in `-Rv tank/src backup/dst`
  getopts takes `v` as the `-R` source and `tank/src` becomes the
  destination. Giving such options separately, as in
  `-v -R tank/src backup/dst`, avoids the mistake.

## Related References

- [Full option semantics](../man/zxfer.8)
- [Solaris/illumos man page](../man/zxfer.1m)
- [Shell templates for common workflows](../examples/README.md)
