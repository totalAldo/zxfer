# zxfer Examples

**These scripts run live replication by default.** Review the commands and
replace the dataset names, hosts and paths before using them. Each script
finds the checkout's `zxfer` relative to its own location. The mail wrapper
also accepts a `ZXFER_BIN` override.

For a safe first look from the checkout root, preview the local example
directly. The templates do not forward extra command-line flags to zxfer.

```sh
./zxfer -n -V -R tank/data backup/data
```

`-n` checks local dependencies and option syntax without invoking ZFS or
contacting a remote host. It skips snapshot discovery, so it cannot tell
you which snapshots would transfer or whether a target is safe to replace.
A live run requires a nonempty source snapshot listing, even with `-s` or
`-m`. See the [CLI examples](../docs/cli-examples.md) for all options.

## Included Templates

The table shows the scripts as shipped. Without a trailing slash on the
source, zxfer appends its last component to the destination argument.
For example, `-R tank/data backup/data` writes to `backup/data/data`.
Changing the source to `tank/data/` selects `backup/data` itself.

| Template | Source | Destination argument | Dataset receiving the source root |
| --- | --- | --- | --- |
| [Local recursive copy](./local-recursive-replication.sh) | `tank/data` | `backup/data` | `backup/data/data` |
| [Pull over SSH](./remote-pull-origin.sh) | `zroot` on the origin | `backup/zroot` | `backup/zroot/zroot` |
| [Compressed SSH push](./remote-push-target-compressed.sh) | `tank/src` | `backup/dst` | `backup/dst/src` on the target |
| [Property backup and restore](./property-backup-restore.sh) | `tank/src` | `backup/dst` | `backup/dst/src` |
| [Failure log and email](./error-log-email-notify.sh) | `tank/src` | `backup/dst` | `backup/dst/src` |

Check the receiving datasets, including descendants. **An existing dataset
without snapshots can contain files.** zxfer automatically uses
`zfs receive -F` for the initial full receive into such a dataset, which
can discard those files. Use a dedicated replica and keep independent
backups. If you adapt a script for `-N`, avoid `-d` when children must stay
untouched. A descendant with extra destination snapshots can still be
selected for cleanup and replication.

## Choose A Starting Template

```mermaid
flowchart TD
    A{"What do you need?"} -->|Failure alerts| B["error-log-email-notify.sh"]
    A -->|Save and restore properties| C["property-backup-restore.sh"]
    A -->|Replicate snapshots| D{"Which side is remote?"}
    D -->|Both sides local| E["local-recursive-replication.sh"]
    D -->|Source| F["remote-pull-origin.sh"]
    D -->|Destination| G["remote-push-target-compressed.sh"]
```

For an SSH transfer, configure noninteractive authentication and check the
remote host key first. The push template uses `-T` with `-z` and requires
`zstd` on both ends.

### Save and restore properties

The property template runs `-k` and then **immediately runs `-e`** if the
first command succeeds. Separate the commands if you intend to restore
later. Both enable `-P` and can also transfer snapshots. Keep the source,
its trailing slash choice, the destination argument and the private
`ZXFER_BACKUP_DIR` consistent across the two commands.

`-k` writes v2 metadata on the destination side. `-e` reads it on the
source side and reapplies the saved properties in the original direction.
If adapting this local template for SSH, make sure the matching file is
available on the source host. See the
[metadata format and lookup rules](../docs/data-formats.md#property-backup-metadata).

### Send failure alerts

Test the wrapper from the checkout root with mock zxfer and mail commands.
This does not access ZFS or send email.

```sh
sh ./examples/error-log-email-notify.sh --self-test
```

Before running the wrapper live, configure the following settings.

- Set `ALERT_TO` and an absolute `ERROR_LOG` path in a trusted directory.
  The wrapper passes the path as `ZXFER_ERROR_LOG`. It emails the current
  run's structured failure report and other stderr warnings, including a
  refused log path or failed append. Keep `invocation` and `last_command`
  at their default `[redacted]` values. Reserve
  `ZXFER_UNSAFE_FAILURE_REPORT_COMMANDS=1` for direct local debugging
  outside the mail wrapper.
- Set `SRC_DATASET` and `DEST_DATASET` for one source. For multiple roots,
  `SRC_DATASETS="tank/source tank/archive"` runs them sequentially and stops
  at the first failure. Choose distinct final components to avoid mapping
  two sources to the same destination. The wrapper splits on whitespace,
  so use the CLI directly for names with spaces.
- Set `TARGET_HOST`, `ORIGIN_HOST` or `RAW_SEND=1` to add `-T`, `-O` or
  `-w` to the default `-v -R` command.
- `MAILER=auto` tries `mailx`, BSD `mail` and `sendmail` in order. Linux
  and illumos systems often use `mailx`. FreeBSD and macOS commonly ship
  BSD `mail`. Set `MAILER` to one of those names to force it.
- Set `MAIL_FROM` if your mail system requires a sender.
  `MAIL_FROM_FLAG` defaults to `-r` for `mailx`
  and `mail`. `SENDMAIL_FROM_FLAG` defaults to `-f` for `sendmail`. Keep
  `ALERT_TO` and `MAIL_FROM` on one line for `sendmail`.
