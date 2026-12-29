---
name: zxfer-pr-review
description: Review a zxfer diff, commit, branch or PR for regressions and assess merge readiness.
---

# zxfer PR review

Review only unless implementation is requested. Identify the actual base
and head, or the staged, unstaged and untracked scope for a local review.
Use the branch's merge base for changes introduced on that branch. Verify
which revision any cited CI results cover.

Start with the highest-impact changed paths. Follow the public entry point
through the owning code and its failure handling. Use the relevant sections
of the [review checklist](references/review-checklist.md), module tests,
contract cases and operator docs. Include changes to the tests themselves.

For a suspected regression, compare the same inputs on both sides when
host-safe. A focused mock can show the command order, exit status and side
effects before a failure. If reproduction is impractical, give the source
path that establishes the behavior and state what remains unverified.
Distinguish introduced defects from pre-existing risks and missing evidence.

## Decision

Lead with actionable findings by severity. For each, cite a precise file
and line, trigger, expected and observed behavior, consequence and missing
regression check. If none qualify, say so. State reviewed scope, checks and
meaningful gaps.

When asked about merging, give a verdict and the conditions that would
change it. Hold for credible unintended destruction, loss of retention
protection, unsafe remote or local execution, or another release-blocking
regression even if CI passed. If asked for a score, anchor it to that risk.
