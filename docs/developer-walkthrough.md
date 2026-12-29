# Developer Walkthrough

Follow one incremental run through **session → pass → dataset**. Start with
the row that matches the behavior you are changing. See the [architecture guide](./architecture.md)
for the full call flow and [data formats](./data-formats.md) for private records.

## Find the owner and its tests

| Behavior | Module and state it owns | Focused tests | Operator contract |
| --- | --- | --- | --- |
| Options, startup and exit | [Session](../src/zxfer_session.sh) owns CLI options and coordinates traps | [Session](../tests/test_zxfer_session.sh) | [CLI goldens](../tests/test_contract_cli_golden.sh) |
| Trust and cleanup | [Path checks](../src/zxfer_path_security.sh), [runtime files](../src/zxfer_runtime.sh) and [owned children](../src/zxfer_exec.sh) | [Paths](../tests/test_zxfer_path_security.sh), [runtime](../tests/test_zxfer_runtime.sh), [execution](../tests/test_zxfer_exec.sh) | [Failures](../tests/test_contract_failures.sh) |
| Remote commands | [SSH transport](../src/zxfer_ssh_transport.sh) owns policy, sockets and capabilities | [Transport](../tests/test_zxfer_ssh_transport.sh), [host probes](../tests/test_zxfer_remote_hosts.sh) | [Remote](../tests/test_contract_remote.sh) |
| Listings and no-op proof | [Discovery](../src/zxfer_snapshot_discovery.sh) owns snapshot records and generation, [destination state](../src/zxfer_destination_state.sh) owns existence observations | [Discovery](../tests/test_zxfer_snapshot_discovery.sh), [destination](../tests/test_zxfer_destination_state.sh) | [Planning](../tests/test_contract_planning.sh) |
| Queue, migration and yield | [Replication](../src/zxfer_replication.sh) owns pass coordination and service recovery | [Replication](../tests/test_zxfer_replication.sh) | [Send and receive](../tests/test_contract_send_receive.sh), [failures](../tests/test_contract_failures.sh) |
| GUIDs, deletion and rollback | [Snapshot planner](../src/zxfer_snapshot_plan.sh) owns prepared plans, creation times and active transfer identities | [Plans](../tests/test_zxfer_snapshot_plan.sh) | [Planning](../tests/test_contract_planning.sh) |
| Property capture and mutation | [Property state](../src/zxfer_property_state.sh) owns row caches, [transfer](../src/zxfer_property_transfer.sh) owns policy and actions | [State](../tests/test_zxfer_property_state.sh), [transfer](../tests/test_zxfer_property_transfer.sh) | [Properties](../tests/test_contract_properties.sh) |
| Backup, forwarding and restore | [Metadata](../src/zxfer_backup_metadata.sh) owns restore rows, alias memo and buffered writes | [Metadata](../tests/test_zxfer_backup_metadata.sh) | [Backup](../tests/test_contract_backup.sh) |
| Streams and parallel jobs | [Send and receive](../src/zxfer_send_receive.sh) owns pipelines, running jobs and destination ancestry checks | [Jobs](../tests/test_zxfer_send_receive.sh) | [Send and receive](../tests/test_contract_send_receive.sh) |
| Diagnostics | [Reporting](../src/zxfer_reporting.sh) owns failure context, [profiling](../src/zxfer_profile.sh) owns counters | [Reporting](../tests/test_zxfer_reporting.sh), [profiling](../tests/test_zxfer_profile.sh) | [Verbose output](../tests/test_contract_verbose.sh) |

From the repository root, pass the module path to the offline quick check.
It selects the affected suites and prints wider recommendations. For example,
to work on snapshot planning, run the following commands.

```sh
./tests/validate.sh quick src/zxfer_snapshot_plan.sh
ZXFER_TEST_SHELL=/bin/dash ./tests/run_shunit_tests.sh \
  tests/test_zxfer_snapshot_plan.sh tests/test_contract_*.sh
./tests/validate.sh full
```

See [testing](./testing.md) for fault injection, mock benchmarks and disposable
guest validation. The contract suites run the real launcher against canned ZFS
and SSH commands. They require no live pools or remote hosts.

## Session

Consider a recursive `-R tank/src` run to `backup/dst` with `-P -k`. The source
has no trailing slash, so the destination root is `backup/dst/src`. Both roots
have `@one` with GUID `101`. Only the source has `@two` with GUID `102`.
The source has local `compression=lz4` and the destination has local
`compression=gzip`.

The [launcher](../zxfer) loads the [module manifest](../src/zxfer_modules.sh)
and calls `zxfer_main`. Session initialization drops inherited state before
installing cleanup traps. It resolves trusted tools and establishes a private
run directory. `zxfer_session_run` parses options, checks literal host tokens,
prepares local codecs and validates the property override policy.

For `-O` or `-T`, session setup opens SSH masters where supported and probes
each host's capabilities. Transport checks literal tokens again when building
a command. A wrapped pipeline passes through `sh -c` so a wrapper such as
`doas` runs the whole remote pipeline. A dry run skips live connections,
discovery and property reconciliation.

## Pass

`zxfer_run_zfs_mode_loop` calls `zxfer_run_zfs_mode` for each pass. A live
restore validates its metadata before discovery. In this example, `-k`
prepares backup storage and property work rules out the fast no-op proof.

1. **Discover identities.** `zxfer_get_zfs_list` resets pass state and advances
   the generation. `zxfer_collect_snapshot_records` starts the source producer
   and lists the destination once in the foreground. Eligible runs first
   compare sorted name/GUID records. A mismatch reuses the destination files
   while the source runs again in creation order. Full discovery retains the
   oldest-first source records and raw destination records when needed.
   `zxfer_run_snapshot_discovery` truncates spent scratch only after reaping.
2. **Prepare a requested snapshot.** After any required `-U` scan, `-m`
   stops requested services and prepares the source mounts. `-s`, `-m` or both
   take one snapshot and rediscover once. A changed inventory triggers a
   fresh `-U` scan. Later `-Y` passes skip the snapshot.
3. **Number the work.** `zxfer_copy_filesystems` combines snapshot and property
   work, ordering parents before children. The snapshot-only `-g` queue keeps
   the corresponding full-queue positions. `zxfer_prepare_snapshot_plans`
   writes one plan per position in a single AWK pass. Grandfather preflight
   checks those plans before the ready queue can make any destination change.
   Under `-j`, independent jobs can proceed while descendants wait for active
   ancestor receives.

## Dataset

`zxfer_process_source_dataset` maps the destination and passes the queue
position to `zxfer_inspect_delete_snap`.

1. **Check the plan.** Its generation and both dataset names must match.
   Here `@one` is the newest common identity and `@two` is pending. Equal
   names with different GUIDs indicate divergence. Destructive convergence
   requires both `-d` and `-F`. Before deleting snapshots, zxfer refreshes
   the creation times needed for rollback or `-g` protection. With `-g` it
   also checks the clock again. After a destroy the planner
   compares a live depth-1 destination listing with this dataset's saved
   source history. A replacement anchor must match an original common or
   pending identity.
2. **Apply properties.** `zxfer_transfer_properties` selects a prepared plan
   only while policy, endpoints and both row references match. Otherwise it
   calls `zxfer_plan_property_changes` with the initial-root flag, destination
   existence flag, type and two encoded property lists. Both paths validate
   the same ordered actions. Child decisions marked `parent` use current
   parent values after ancestor changes. Here a single `zfs set` applies
   `compression=lz4`. Sets precede individual inherits. Backup capture keeps
   the original source properties separate from overrides.
3. **Send the range.** `zxfer_copy_snapshots` sends from `@one` through
   `@two`. A missing destination is probed again before a full seed. A seed
   starts at the oldest pending snapshot and queues property reconciliation
   after receives finish. Receive completion invalidates destination caches.

After the queue drains, the pass reconciles seeded datasets, publishes any
post-seed backup checkpoint and restarts stopped services. `-Y` repeats only
after send or destroy work and within its limit. Session completion publishes
buffered `-k` rows. `zxfer_trap_exit` tears down owned processes before sockets
and files, handles pending service recovery and preserves failure reporting.

## Reading shell state

Read the owning module's contract first. A helper's result can be overwritten
by the next call. Check its status and retain any value needed later. For
example, both transfer endpoints use `g_zxfer_shell_command_result`, and table
and restore reads share `g_zxfer_property_row_payload_result`. POSIX shell
function arguments have function scope. Ordinary `l_*` assignments have
shell-wide scope, so nested helpers need distinct scratch names.

To see the example's decisions in isolation, inspect the recorded argv in
these cases.

```sh
./tests/run_shunit_tests.sh --suite tests/test_contract_planning.sh \
  --test test_recursive_discovery_pins_guid_identity_listings \
  --test test_identical_source_and_destination_is_a_proven_noop \
  --test test_property_pass_sets_differing_property_and_skips_identical_one \
  --test test_missing_destination_child_is_created_with_creation_properties_before_receive

./tests/run_shunit_tests.sh --suite tests/test_contract_send_receive.sh \
  --test test_post_seed_property_pass_reconciles_every_seeded_dataset_after_the_receives
```
