---
name: zxfer-known-issues
description: Check a concrete zxfer bug against KNOWN_ISSUES.md, deduplicate reports, or update the inventory when requested.
---

# zxfer known issues

An audit, diagnosis or review is read-only. Report the proposed disposition.
Edit `KNOWN_ISSUES.md` only when the request or existing authorization covers
tracking. That permission alone does not authorize a source fix.

## Decide whether the report belongs

Check the current inventory, including resolved entries and any remediation
themes. Trace the report through the owning function and relevant module or
contract tests. Verify the claimed trigger and consequence on the target
revision. Distinguish observed results from inferences and mock behavior from
real ZFS evidence.

Match by failure mechanism and affected operation. A different symptom or
line number can still describe the same issue. A partial fix may leave a
narrower risk. Report a duplicate, a resolved case or insufficient evidence
without creating a new entry. A style preference or missing test alone does
not qualify.

## When tracking is authorized

Use the inventory's existing headings and order open issues by priority.

- **Critical** covers likely direct data loss, destructive command selection,
  credential exposure or exploitable behavior in ordinary supported use.
- **High** covers narrower realistic data loss, rollback, remote execution,
  trust-boundary or fail-open risks.
- **Medium** covers silent correctness loss, stale state, metadata corruption
  or failures that break supported workflows.
- **Low** covers limited compatibility, diagnostics, documentation or
  operator impact.

Record the trigger, affected code, observed failure and operator consequence.
Update an existing entry only when evidence changes its scope, severity,
reproduction or priority. Verify a fix against the original failure before
moving it to the resolved section. Preserve unrelated entries and distinguish
dated review totals from counts of currently open issues.

Check for shared causes across the inventory. Add or revise a remediation
theme only when a single design change addresses multiple concrete issues
and the new evidence adds something to the theme.

Check heading order with `rg -n '^(##|###) ' KNOWN_ISSUES.md`, verify any
affected counts and references, and run `git diff --check`. Report the
disposition and evidence, what changed and any remaining uncertainty.
