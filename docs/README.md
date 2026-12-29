# zxfer documentation

## Run a replication

Start with the [quick start](../README.md#quick-start). Check the
[destination mapping](./cli-examples.md#choose-the-destination) before
running a live command. A trailing slash on the source changes which
dataset receives the data. A dry run skips discovery and cannot tell you
what will be overwritten.

| Task | Guide |
| --- | --- |
| Prepare a host | [Supported platforms](./platforms.md) and [required tools](./external-tools.md#installed-zxfer-runtime) |
| Choose options | [CLI examples](./cli-examples.md), [section 8 manual](../man/zxfer.8) and [Solaris/illumos manual](../man/zxfer.1m) |
| Review rollback, deletion and retention | [Snapshot safeguards](./cli-examples.md#snapshot-cleanup-and-safety) |
| Save or restore properties | [Property options](./cli-examples.md#property-handling) and [metadata format](./data-formats.md#property-backup-metadata) |
| Automate a job or send failure alerts | [Shell templates](../examples/README.md) |
| Diagnose a failure | [Troubleshooting by symptom](./troubleshooting.md) and [known issues](../KNOWN_ISSUES.md) |
| Upgrade an installation | [Changes since v1.1.7](./whats-new-since-v1.1.7.md) and [release history](../CHANGELOG.txt) |
| Review trust boundaries or report a vulnerability | [Security policy](../SECURITY.md) |

## Contribute or package zxfer

Follow one run through the [developer walkthrough](./developer-walkthrough.md).
Its [behavior and test map](./developer-walkthrough.md#find-the-owner-and-its-tests)
points to the module and tests responsible for each step.

- [Contributor workflow](../CONTRIBUTING.md), [coding style](./coding-style.md)
  and [coding agent evaluations](./agent-skill-evaluations.md)
- [Architecture and lifecycle diagrams](./architecture.md) and
  [internal data formats](./data-formats.md)
- [Validation, coverage and CI](./testing.md) and
  [performance measurements](../OPTIMIZATION.md)
- [Packaging instructions](../packaging/README.txt) and
  [external tool inventory](./external-tools.md)
- [Roadmap](./roadmap.md) and [upstream history](./upstream-history.md)
