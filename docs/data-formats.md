# Data Formats for Developers

This guide covers the representations used along the
[developer walkthrough](./developer-walkthrough.md). Internal records are not
shell command text. Keep their delimiters, ordering, validation, and quoting
contracts when changing a producer or consumer.

In examples, `<TAB>` denotes one literal tab and `<LF>` one newline. They are
display notation, not characters to store. Dataset and snapshot names are
illustrative. Internal formats may evolve with their consumers; the on-disk
backup format has an explicit version and compatibility contract.

## Dataset Mapping and Iteration

[Destination state](../src/zxfer_destination_state.sh) owns
`zxfer_map_destination_dataset`. The source argument's trailing slash decides
whether the source root's final component is appended to the destination:

| Source argument | Destination argument | Mapped root | Mapped child |
| --- | --- | --- | --- |
| `tank/src` | `backup/dst` | `backup/dst/src` | `backup/dst/src/child` |
| `tank/src/` | `backup/dst` | `backup/dst` | `backup/dst/child` |

The replication iteration list uses `POSITION<TAB>SOURCE` rows:

```text
1<TAB>tank/src
2<TAB>tank/src/child
```

The position selects a prepared file for the current discovery. The full queue
includes any property-only work. The `-g` preflight queue contains only
snapshot work and retains the full queue's positions. Both order parents
before children. The ready queue also prevents conflicting destination
ancestry from running in parallel.

For multiple datasets, AWK writes the full rows, a carriage return,
`__ZXFER_PREFLIGHT__` followed by any newline-prefixed preflight rows, then
another carriage return and `__ZXFER_QUEUE_COMPLETE__`. Dataset names cannot
contain carriage returns. The shell checks this framing before publishing
either queue. Empty and single-dataset queues stay in the shell.

## Snapshot Identity and Plans

[Snapshot discovery](../src/zxfer_snapshot_discovery.sh) produces records shaped
as `dataset@snapshot<TAB>guid`:

```text
tank/src@one<TAB>101
tank/src@two<TAB>102
```

Full discovery stores source records oldest first. Planning visits them in
reverse to find the newest common snapshot. A common snapshot must
match both name and GUID on the mapped datasets. Same name with a different
GUID is divergence; a missing GUID is an invalid identity.

Discovery's temporary dataset rows are `ROLE<TAB>DATASET`, where `ROLE` is
`missing`, `extra`, or `inventory`. One C-locale unique sort orders and
deduplicates each role independently; the same dataset may belong to several
roles. The published globals remain newline-separated dataset lists. These
rows schedule inspection; they do not validate GUIDs or authorize deletion.

[Snapshot planning](../src/zxfer_snapshot_plan.sh) writes exact identity and
deletion rows, followed by a fixed-order summary. Its tagged rows are:

| Tag | Remaining fields | Meaning |
| --- | --- | --- |
| `dataset` | Discovery generation, source, destination | Required first row, checked against the requested pair and current pass |
| `common` | Snapshot record | Newest shared source snapshot |
| `diverged` | Name, source GUID, destination GUID | Up to three conflicting identities per dataset |
| `send` | Snapshot record | Pending source snapshot, newest first |
| `skip` | `before_common`, snapshot record | Under `-v`/`-V`, missing identity before the common snapshot in source creation order; diagnostic only |
| `delete` | Destination snapshot path | Candidate requiring deletion guards, in destination order |
| `error` | `3` | Invalid identity, refused at this dataset’s inspection boundary |

After `__ZXFER_SNAPSHOT_SUMMARY__`, the reader expects six whole lines.

1. First pending snapshot record (oldest)
2. Final pending snapshot record (newest)
3. Single destroy argument in reverse deletion order
4. Whether the destination has snapshots (`0` or `1`). An existing dataset
   with no snapshots also gives `0`.
5. Source snapshot count
6. Total divergence count, including conflicts beyond the three examples

Empty endpoints or destroy targets occupy empty lines. Tabs inside snapshot
records remain literal. The file ends with `__ZXFER_SNAPSHOT_PLAN__` and a
newline. This example has one pending snapshot and no destroy argument.

```text
dataset<TAB>1<TAB>tank/src<TAB>backup/dst/src
send<TAB>tank/src@two<TAB>102
common<TAB>tank/src@one<TAB>101
__ZXFER_SNAPSHOT_SUMMARY__
tank/src@two<TAB>102
tank/src@two<TAB>102

1
2
0
__ZXFER_SNAPSHOT_PLAN__
```

A prepared plan lives in `BASE.POSITION.p`. Both preflight and execution pass
the position to `zxfer_plan_dataset_snapshots SOURCE DEST [DEST_RECORD_FILE [POSITION]]`.
An explicit destination file forces a fresh comparison with the retained
source records. Plan reuse and creation-time caching require matching record
paths and discovery generation. A plan from a different generation or pair
fails validation even if its position is reused.

For a `-d` plan with deletions and source snapshots, `BASE.POSITION.s`
contains that dataset's source history in oldest-first order. Its first
line is `dataset<TAB>GENERATION<TAB>SOURCE<TAB>DESTINATION<TAB>COUNT`.
A live comparison checks this header and the number of matching records.
It can therefore check older identities without reading sibling histories.
The in-memory divergence marker appends `<TAB>GENERATION.POSITION` to the
destination and source pair when a prepared plan is available.

For `-g` preflight, `ZXFER_SNAPSHOT_PLAN_AWK` also emits one
delete-manifest row (`PLAN_FILE<TAB>HAS_DIVERGED<TAB>COMMON_DEST`)
per dataset with planned deletions so `zxfer_prepare_snapshot_delete_creation_state`
lazily batches `zfs get -H -o name,value -p creation` in chunks of up to
128 paths. Each eligible plan's private `BASE.POSITION.p.c` table starts
with `PLAN_FILE<TAB>COMMON_DEST`, followed by `PATH<TAB>EPOCH` rows in
request order. The common snapshot, when present, precedes the deletion
candidates. A missing response gets an explicit `-` epoch. A missing or
misordered row stops evaluation. Preflight uses one `date +%s` reading.
For a destroy, zxfer reads any required creation times afresh for the
affected dataset. A missing or invalid required epoch prevents deletion.
With `-g`, zxfer checks the clock after all candidate lookups.
Recursive discovery still uses only `name,guid` so OpenZFS
preserves `ZFS_ITER_SIMPLE`. The shell loads summaries
without another AWK process, rejecting missing values, invalid counts or
presence, wrong completion markers, and trailing data. An identity failure ends
with `error` instead of a summary. Preflight and execution read the same plans.
No plan is published when preparation fails, and loading a draft never changes
the active transfer plan. Verbose-only `skip` rows are reported after
divergence enforcement during dataset execution, so `-g` preflight does not
duplicate them. They never authorize sends, deletes or adoption of an older
live anchor.

Fields are tab-separated, including the name and GUID inside a snapshot
record. A delete candidate is not authorization to delete: option checks,
retention protection, and execution checks still govern the operation.

## Property Lists and Row Storage

[Property state](../src/zxfer_property_state.sh) represents a property list as
comma-separated `property=value=source` items:

```text
compression=lz4=local,user:note=a%3Db%2Cc%3B%25=local
```

The second value decodes to `a=b,c;%`. Property values encode the following
characters so they cannot be mistaken for record boundaries:

| Character | Encoding |
| --- | --- |
| `%` | `%25` |
| `,` | `%2C` |
| `=` | `%3D` |
| `;` | `%3B` |
| Tab | `%09` |
| Carriage return | `%0D` |
| Newline | `%0A` |

The source field carries provenance, such as `local` or
`inherited from tank/src`. Equal values can still require different actions
when provenance differs. Reuse the existing encoding and decoding helpers;
decode `%25` last so a literal encoded-looking value is not decoded twice.
An encoded list still needs normal argv quoting before any command execution.

Each property list occupies one private row file. Source and destination tables
are small indexes into that shared row store, with newest entries first:

```text
<LF>p2<TAB>tank/src/child<LF>p1<TAB>tank/src<LF>
```

`p1` and `p2` name row files, not property values. The first matching dataset
entry wins. A row name of `-` is a tombstone: lookup misses even if an older
entry exists. Empty or unreadable rows also hide older entries. Receive
invalidates that dataset's property entry; create, set, and inherit also
invalidate descendants because inherited values can change. Restore rows use
a separate private directory with an `r` prefix on each row file.

## Batched Property Plan

[Property transfer](../src/zxfer_property_transfer.sh) calls
`zxfer_plan_property_changes IS_INITIAL HAS_DESTINATION TYPE SOURCE_PVS DEST_PVS`
for a single dataset. Both flags are explicit `0` or `1`. A destination can
exist even when its property list is empty. The planner reads prepared
`-P`, `-o`, readonly and `-I` policies and uses the dataset type to select
the `-U` exclusions.

### Input

A single plan uses `source`, `override` and `destination` rows in
`g_zxfer_property_input_file`. Each row contains the key, a tab and an
encoded list, which can be empty. A final `__ZXFER_PROPERTY_INPUT__` line
closes the input. The file keeps large values out of the process environment.

For recursive work without `-e`, the planner can process multiple existing
prefetched pairs together. It stages the following sections in the same
private input file. The source and destination tables retain their enclosing
newlines.

```text
override<TAB><encoded overrides>
__ZXFER_BATCH_SOURCE__
<source table of ROW<TAB>DATASET entries>
__ZXFER_BATCH_DEST__
<destination table of ROW<TAB>DATASET entries>
__ZXFER_BATCH_DEST_LIST__
<existing destination dataset names>
__ZXFER_PROPERTY_INPUT__
```

### Actions

Both modes use the same private plan format. An action has the form
`VERB<TAB>NAME=ENCODED_VALUE=PARENT_DECISION=SOURCE`. The planner preserves
record order and distinct values for repeated properties, taking provenance
from the first record. For a root with local `compression=lz4` and destination
`compression=gzip`, the plan is

```text
set<TAB>compression=lz4=set=local
__ZXFER_PROPERTY_ACTIONS__
```

The verb is `create`, `set` or `inherit`. The decision gives the action when
a parent is available. Only `parent` needs a comparison with its current
value. A match drops a redundant creation override or lets an existing child
inherit. A mismatch keeps the explicit creation value or sets the property.
A matching inheritable override can request inheritance directly. One batched
set precedes the ordered individual inherits.

The planner checks creation-time constraints before emitting actions.
Optional `view<TAB>name=LIST` rows support `-V`. Deferred diagnostics use

```text
warn<TAB><property>=<encoded value>
error<TAB>3<TAB><property>
```

`zxfer_load_property_plan FILE [batch]` validates the complete file,
including the final marker and absence of trailing records. Batch plans
cannot create datasets. An error row cannot coexist with actions or views.
Only after validation does the loader replay warnings, report any creation
error and publish ordered actions in `g_zxfer_property_plan_actions_result`.
An empty list has no property commands. The final provenance field identifies
creation overrides even when a property value itself is the word `override`.

### Batch index

`g_zxfer_property_batch_plan_base` supplies the prefix for private
`BASE.POSITION.p` files written under `umask 077`. The batch planner checks
each close and emits an index on stdout.

```text
<POS>:<SROW>:<DROW><TAB><SOURCE>
__ZXFER_PROPERTY_BATCH_PLAN__
```

After validating the marker, framing, position and row names, the shell
retains the captured index. A zero position represents a fileless no-op
when no diagnostics are needed and `-V` is off. A hit requires matching
policy, endpoint mapping and current source and destination row references.
A changed row, missing destination, required live backfill or restore sends
the dataset through single planning. A corrupt selected plan fails closed.

## Property Backup Metadata

[Backup metadata](../src/zxfer_backup_metadata.sh) owns format version 2 and
its validation and publication. A shortened excerpt looks like:

```text
#zxfer property backup file
#format_version:2
#source_root:tank/src
#destination_root:backup/dst/src
.<TAB>compression=lz4=local
child<TAB>compression=lz4=inherited from tank/src
```

The writer also records zxfer version, recursive options, and backup date.
Rows use a relative dataset key and the same encoded property-list syntax.
`.` means the root; `child` means the same relative child under both roots.
The backup filename uses the normalized source and destination arguments.
The header records the mapped destination root. For `-e`, repeat the
`-k` source's trailing-slash choice as well as its destination argument.
Restore checks the root mapping and required headers before using a row.
The private read view contains a compact key-to-row index and individual
payload files; duplicate keys use a tombstone and fail when selected. Both
restore and forwarding consume this view without changing the on-disk format.
Metadata preserves source properties, including provenance, rather than only
the effective values applied through `-o`. The forwarded copy adjusts the
source root for the next replication hop.

Format validation complements filesystem security: private paths, ownership,
link checks, recovery, and atomic publication remain the metadata module's
responsibility. Keep readers and writers together when reviewing a format
change. See [SECURITY.md](../SECURITY.md) for the surrounding trust boundaries.
