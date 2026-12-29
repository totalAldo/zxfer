# KNOWN ISSUES

This file tracks open issues that still matter for current releases. Issues are
ordered by remediation priority: exploitable security flaws and destructive
correctness bugs first, then reliability and interface drift, then lower-risk
documentation and portability gaps.

Generic architecture notes are intentionally omitted unless they currently
describe a concrete failure mode or exploit path.

File references below use the current flat `src/` layout and the shared
`src/zxfer_modules.sh` loader. The unit tests of `src/zxfer_NAME.sh` live in
`tests/test_zxfer_NAME.sh`; black-box pins live in the `tests/test_contract_*.sh`
suites.

The 2026-12-28 review of `631d3f7` confirmed all nine entries open at the
start of the review and added six more. The wrapper process listing and
child-volume probe fixes leave 13 open issues (5 High, 2 Medium and 6 Low).
Evidence comes from source, tests, documentation, Git
history and offline helper checks with simulated commands. The full test
suite, live replication and VM matrix were outside this review.

## Security, Correctness And Portability

### High: `-N -d` can delete snapshots on descendants of the named dataset

When a child has an extra destination snapshot, `zxfer_get_zfs_list` in
`src/zxfer_snapshot_discovery.sh` limits the source transfer list to the
named dataset but retains the child in the destination cleanup list.
`zxfer_copy_filesystems` in `src/zxfer_replication.sh` adds that list to the
queue under `-d`. Each child goes through `zxfer_process_source_dataset`,
which can delete its extra snapshots, reconcile properties and send missing
snapshots. A child that exists on the source can therefore lose destination
snapshots even when the operator selected only its parent.

With identical simulated discovery results, `-N` queued only the parent and
`-N -d` scheduled deletion planning and property work for the child as well
when `-P` was enabled. The `-n` preview skips discovery and cannot reveal this
expansion. Omit `-d` when descendants must stay untouched.

### High: seeding an existing dataset with no snapshots can overwrite its contents

In `src/zxfer_replication.sh`, `zxfer_seed_destination_for_snapshot_transfer`
adds `-F` to the first `zfs receive` when the mapped destination exists and
has no snapshots, even if the operator omitted `-F`. The snapshot count
says nothing about files already there. A successful full receive can
discard those files.

An offline check confirmed the implicit `-F` for an existing snapshotless
target. For a missing target, zxfer omitted `-F`. For a target with snapshots
but no common GUID, it refused the full receive. See
`tests/test_contract_planning.sh`. Check how the source trailing slash
affects the [destination mapping](README.md#check-the-destination-first).
Use a new target or preserve its contents before starting. The `-n` preview
does not inspect the target.

### High: `-d` can destroy snapshots before an `-o` or `-e` usage error

`zxfer_process_source_dataset` in `src/zxfer_replication.sh` calls
`zxfer_inspect_delete_snap` before `zxfer_transfer_properties`. A syntactically
valid `-o` can name a property missing from the source root. A valid `-e`
file can lack a row for a selected child. By the time the property pass
reports either error and exits 2, `-d` may already have destroyed that
dataset's extra destination snapshots. The deletion is permanent.

With a prepared deletion target and simulated ZFS commands, both cases
issued `destroy` before the usage error. The missing-override test in
`tests/test_contract_properties.sh` runs without `-d`. Before enabling
deletion, verify the override names on the root and check that every
dataset to restore has a matching metadata row. The `-n` preview skips
both checks.

### High: a dataset recreated during a recursive property read can take forged property values

With `-R` and `-P` or `-o`, `zxfer_prefetch_recursive_normalized_properties`
uses `zxfer_capture_property_views` in `src/zxfer_property_state.sh` to read
two `zfs get -r` value views and then a name list for each side.
`ZXFER_PROPERTY_NORMALIZE_AWK` joins those views. If a dataset is destroyed before
the value views and recreated (or renamed away and back) before the name list,
the name list holds its properties while the views do not. The lines of the
value printed just before it can then pass for its records, native ones
included. That value normally belongs to the previous dataset's last user
property, and it is itself cut at its first line. The dataset and property
names always come from the name list, so a forged value can land only on a
property the recreated dataset really has.

The destroy and recreate does not have to be done by whoever wrote that value:
a third party or a churn job can do it, while anyone allowed to set the user
property (for example through `zfs allow userprop`) supplies the forged lines.
With live `-P` transfers (including `-k` and `-m`), zxfer applies any forged
native property it does not treat as read-only to the destination copy of the
recreated dataset, with zxfer's privileges. Examples are `sharenfs`, `setuid`,
`exec`, `readonly`, `quota` and `canmount`, plus `mountpoint` under `-m`.
Those privileges can exceed what the writer of the value may set on the
source. With `-k` the forged values are also written to the backup metadata,
and a later `-e` restore can apply them again. With `-o` alone, zxfer takes
only the dataset type, the volume size and the creation-time
properties (`casesensitivity`, `normalization`, `utf8only`) from the source,
so a forged value can change only how a missing destination dataset is
created; on an existing destination, a forged creation-time value that differs
from the destination's stops the run (exit 1) with the error that the property
`may only be set at filesystem creation time`.

The priority reflects the crossing from user-property write permission to
zxfer's native-property privileges. The trigger is narrow: `-R` with `-P`
(or `-k`/`-m`) or `-o`; a dataset destroyed and recreated between two
`zfs get -r` calls; and write access to the value printed before it. A
property removed between the calls is never listed. A property added between
them can take its record only from the value printed just before it in the
same dataset. For an added native property that is another native value,
never a user property's text; an added user property is the next entry.
Per-dataset reads (`-N`, and every dataset the prefetch leaves out) cannot
take another dataset's values.
`test_recursive_read_race_residual_forges_a_recreated_dataset` in
`tests/test_contract_properties.sh` pins the current behavior: a forged
`readonly=on` reaches `zfs set`. Reading the name list both before and after
the value views, and publishing nothing unless the two lists match, would cost
one more `zfs get -r` per side but only narrow the window: a dataset destroyed
after the first name list and recreated with the same property names before
the second still passes.

### High: path checks do not protect against replacement through a writable ancestor

`zxfer_read_local_backup_file` and the program rendered by
`zxfer_build_remote_backup_read_cmd` (`src/zxfer_backup_metadata.sh`) check
for symlinks, validate the file's owner and 0600 mode, and validate its
immediate parent. They do not check whether another user can replace a higher
directory component. A private, correctly owned backup directory beneath a
non-sticky group- or world-writable ancestor passes these checks, but another
user can rename that directory entry and substitute a new path after
validation, before `cat` opens the file.

In the October review, a local helper reproduction replaced the checked
directory at that boundary. The reader returned 0, and the parser accepted the
substituted file with the expected roots and `readonly=on=local`. Thus `-e`
or a chained backup restore can consume native-property metadata supplied
by someone who cannot write the original 0700 directory or 0600 file. The
remote reader has the same pathname-check-then-open sequence; the remote
race was identified by inspection, not reproduced against an SSH host.

`zxfer_validate_error_log_parent` and
`zxfer_append_failure_report_to_log` (`src/zxfer_reporting.sh`) have the
same ancestor gap. A second reproduction in that review redirected an append
to a replacement path after validation, returning 0 and leaving the
original log unchanged. This can bypass the log's owner, mode and symlink
checks at the actual write.

This requires an ancestor that a less-privileged user can replace; the
default root-controlled backup tree does not expose that configuration.
Use paths whose entire ancestry is protected from such replacement.
Remediation must validate protection of each directory entry through its
parent, including ownership and sticky-directory semantics, or retain a
validated directory/file handle through the operation. Checking only the
leaf's owner and mode again does not close the gap.

### Medium: a user property created during a property read can cut the value before it and take its text

Every `zfs get all` read takes the machine and human value views first and the
property names alone last (`src/zxfer_property_state.sh`,
`ZXFER_PROPERTY_NORMALIZE_AWK`). A user property created between the value
views and the name list is listed while the views lack it, so the lines of the
value printed just before it (the carrier) can pass for its record. zfs prints
native properties before user properties, so a carrier whose text can forge a
record is always a user property (a created first user property follows the
last native value, which the permission to set user properties cannot write).
The read still succeeds and publishes three wrong things: the carrier's value
cut at its first line feed; a source for the carrier taken from its own text
(`received`, `default`, `inherited from X` or `-` instead of `local`, which
can make `-P` inherit or skip the carrier instead of setting it); and a value
and source for the created property, and for any property created right after
it, taken from that text. The cut stays even when the created property's line
is followed by more lines and it is re-read alone. zxfer exits 0, `-P` applies
the values with `zfs set` or `zfs create -o`, and `-k` writes them to the
backup metadata, which a later `-e` restore applies again.

It needs only the permission to set user properties on the source (for example
`zfs allow userprop`), or on the destination, whose read decides what `-P`
changes, plus timing one `zfs set` (or a set and inherit loop) between two of
zxfer's `zfs get` calls; the calls show in `ps`, repeat on every scheduled
run, and a miss is silent. It affects per-dataset reads (`-N`, and every
dataset the recursive prefetch leaves out) and the recursive prefetch, on both
sides, locally and over `-O`/`-T`. In a recursive read, a whole dataset
created between the calls (which needs the create permission, or a churn job)
cuts the last value printed before it the same way.

The impact is limited to user properties; native properties cannot be forged
this way. It is Medium because a successful read silently corrupts values and
provenance, and can persist them in the replica and backup metadata even when
the source never held that combined state.
`test_parse_property_views_residual_created_record_takes_text_from_the_value_before_it`
in `tests/test_zxfer_property_state.sh` pins the current
behavior. A complete fix reads every user property alone (two `zfs get` calls
per user property per dataset) or uses `zfs get -j` where OpenZFS 2.3 or later
provides it. Reading the name list, or the machine view, a second time costs
one more `zfs get` per read but only narrows the window: a property created
and removed again at the right moments still passes.

### Medium: interrupted `-k` publication can leave two versions of backup metadata

When the primary file and forwarded alias have distinct paths,
`zxfer_build_backup_pair_write_cmd` in `src/zxfer_backup_metadata.sh` renames
the primary first. A crash between renames leaves the new primary alongside
an old or missing alias. An exact-pair `-e` restore can then see newer
properties than a chained `-k` backup.

`tests/test_zxfer_backup_metadata.sh` covers rollback on detected failure,
deferred signals and the single-path case. Those safeguards cannot roll
back a crash between two renames. Before retrying, verify both files and
keep any reported recovery copy private. See
[Interrupted publication](docs/troubleshooting.md#interrupted-publication).

### Low: `-P` cannot set a user property whose name starts with `-`

The inheritance case was fixed in `5bff5ada`. For a name such as `-x:y`,
an offline argument check confirmed that `zxfer_execute_property_plan` in
`src/zxfer_property_transfer.sh` uses `zfs inherit -- -x:y` and creates the
property through `zfs create -o`. On an existing destination it still
passes `-x:y=VALUE` as a bare `zfs set` operand. A host that parses this
as an option stops the run with
`Error when setting properties on destination filesystem.` Later datasets
are left unreconciled.

Support for `--` with `zfs set` varies across hosts. A fix needs a per-host
capability check or a documented refusal. The inheritance test in
`tests/test_zxfer_property_transfer.sh` covers only the fixed operation.

### Low: wrapper spawn mode cannot safely stop reaped or reparented background work

When `zxfer_init_background_shell_spawn_mode` in `src/zxfer_exec.sh` cannot
verify process-group isolation with `setsid` or shell job control, it uses
`src/zxfer_cleanup_child_wrapper.sh`. The wrapper checks descendant start
times and refreshes the process tree twice during teardown. A helper that
forks and exits between observations can leave a child outside that tree.

- In `src/zxfer_send_receive.sh`, `zxfer_signal_send_job` skips a wrapper
  whose job already wrote its status file. Surviving descendants can
  outlive the abort. Without a status file, teardown still addresses the
  wrapper by PID. If the shell already reaped it and the PID was reused,
  a signal can reach the new process.
- In `src/zxfer_snapshot_discovery.sh`, `zxfer_kill_reaped_producer_group`
  avoids signalling a reaped producer by PID. Without a group, reparented
  pipeline stages can still be running when cleanup removes the run root.

In group mode a job with a status file can still receive a group signal.
In either mode, `zxfer_wait_for_any_send_job` refreshes the shell's job
table but relies on `kill -0` for a job with no status. A reused PID can
keep the wait polling until the unrelated process exits.

### Low: a FIFO raced into a missing failure-log path can block exit

`zxfer_append_failure_report_to_log` (`src/zxfer_reporting.sh`) creates a
missing `ZXFER_ERROR_LOG` with `noclobber`, after checking twice that the
path does not exist. In a shared sticky parent, another user can create a
FIFO at that name between the final check and the open. `noclobber` prevents
truncating an existing regular file but does not prevent opening a FIFO;
the open waits for a reader before the later file validation can refuse it.
When this happens in the exit trap, stderr already contains the failure
report, but zxfer does not finish exiting until the open unblocks. Keep the
log in a directory only root or the zxfer user can write. This residual
creation race is also documented in `SECURITY.md`; it is distinct from
replacement through an unprotected ancestor.

### Low: concurrent failure-log reports can interleave

`zxfer_append_failure_report_to_log` (`src/zxfer_reporting.sh`) uses an
unlocked `awk` append. A small report normally fits one `O_APPEND` write,
but a report larger than awk's output buffer takes multiple writes, which
can interleave with another run. NFS appends also lack the atomicity assumed
for local appends. The resulting log can mix fields from different runs;
each run's stderr report is unaffected. `SECURITY.md` already records this
limitation. Serialize report publication when complete concurrent log
records are required; `O_APPEND` alone does not guarantee that property.

### Low: a successful receive can mask a failed sender

`zxfer_zfs_send_receive` in `src/zxfer_send_receive.sh` checks the last
stage of the transfer pipeline. It does not collect the sender's status
independently. A sender or origin SSH command that fails after delivering
the stream can go unreported if the receive succeeds.

In a foreground helper check, a simulated sender wrote its payload and
exited 17. With a receiver returning 0, zxfer called the completion handler
and returned 0. With a receiver returning 9, zxfer reported
`Error when executing command.` and exited 1. The empty-stream cases in
`tests/test_contract_failures.sh` exercise a receiver that rejects the
stream. A `-j` job records the pipeline status too. Preserve the sender's
stderr when diagnosing which stage failed.

### Low: teardown can miss a live launcher when `ps -p` is unavailable

The BusyBox ash CI lane in `.github/workflows/tests.yml` uses Ubuntu
utilities. On a host whose `ps` lacks `-p`, the wrapper cannot recheck
descendant start times. In group mode, `zxfer_signal_background_shell` in
`src/zxfer_exec.sh` uses `ps -p` to verify a launcher before `setsid` has
established its group. With simulated group lookups failing, a live PID
and `ps` unavailable, the helper returned 0 without signalling the
launcher. This case remains unverified on a BusyBox-only host.

## Architectural Remediation Themes

- Use the same eligible datasets for cleanup, property probes and transfer.
  Enforce `-N` scope before adding cleanup work, and verify required `-o`
  names and `-e` rows before the first deletion. This prevents child work
  outside the requested scope, gaps in `-U` and late usage errors after `-d`.
- Bind property values to their dataset/property identities in one structured
  capture where supported, and reject ambiguous records before publishing a
  fallback capture. Both property-read races above arise from joining name
  and value views taken at different times. A repeated name list alone does
  not establish that the datasets or values stayed the same.
- Give path validation responsibility for the protected ancestry as well as
  the leaf, and keep that protection valid through the actual open. Backup
  reads and failure-log appends currently make the same unsupported
  assumption that a trusted immediate parent cannot be replaced through a
  higher component. Exclusive log creation additionally needs to reject
  non-regular entries without first opening a potentially blocking FIFO.
- Treat an unavailable or failed process listing as an incomplete teardown.
  Both the wrapper and the launcher check need a verified process identity
  before signalling and a way to report work they could not account for.

## Resolved Since 2026-10-03

`zxfer_calculate_unsupported_properties` now checks the named `-N` source
and any additional datasets queued for property changes by `-d`.
In `tests/test_contract_properties.sh`, a snapshotless child volume whose
destination rejects `dedup` no longer receives that assignment under
`-N -d -P -U`. The separate High issue about `-N -d` selecting descendants
remains open.

After the December review, `zxfer_cleanup_child_wrapper_list_descendants`
was fixed to discard partial `ps` output when both probes fail. With
`lstart` unavailable and `stime` printing just the wrapper before exiting
23, the helper now returns 23 and cleanup reports failure. The separate
limit on tracking reparented work remains open.

Six issues from the October inventory were resolved before this review.

- `e4515a1` moved large property lists out of the planner's environment.
  `zxfer_stage_property_inputs` stages the values in a private file.
- `356d0c0` fixed report quoting when a backslash is the trailing byte of
  a multibyte character.
- `356d0c0` restricted `-j` and `-g` numeric checks to ASCII digits.
- `5bff5ada` escaped C1 control characters in reports and `-U` warnings.
- `5bff5ada` extended recursive `-U` checks to dataset types with no pending
  sends and to additional `-R -d` cleanup targets.
- `5bff5ada` preserved fatal diagnostics during quiet remote capability
  checks.

One further fix was partial. `5bff5ada` corrected inheritance of dash-leading
properties. Setting them on existing datasets remains open.
