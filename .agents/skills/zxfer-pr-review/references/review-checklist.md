# zxfer review checklist

Use the sections touched by the diff. Report only material findings.

## Replication and recovery

- Compare dataset selection, snapshot identity and order through discovery,
  preflight, send, receive, rollback and verification. Check what invalidates
  a cached decision across datasets, concurrent jobs and later passes.
- With `-d -g`, advance a mock clock across the age boundary or replace a
  snapshot under the same name. Inspect the last decision before destroy.
- Fail a required probe before migration. Inspect the service, mount and
  snapshot logs even when the exit status is correct. Check recovery after
  a later failure.
- For a recursive recheck, count source rows read per affected dataset as
  the tree grows. Keep row counts, helper counts and elapsed time distinct.

## Trust boundaries and portability

- Check each occurrence of repeated host flags, literal argv, wrappers such
  as `user@host pfexec`, `ZXFER_SECURE_PATH` and `ZXFER_SECURE_PATH_APPEND`
  locally and over `-O` and `-T`. Inspect changed `eval` sites, secret handling,
  temporary files, publication and cleanup.
- Check POSIX shell behavior and platform-specific flags. Try a mock helper
  that emits plausible partial output and exits nonzero. Trace the original
  status, process identity checks, fallback and structured report.
- Keep integration file-backed and confined to the approved disposable
  guest profiles in `AGENTS.md`. Check for accidental host-device access,
  new endpoints or privilege requirements.

## Tests and interfaces

- Check flags, defaults, environment, help, stdout, stderr, reports and exit
  codes against the relevant manual, examples, packaging and workflows.
- Require focused shunit2 coverage for changed helpers and launcher contracts
  for operator-facing behavior. Check `tests/test_contract_failures.sh` for
  command-order or failure changes, plus the relevant lint and coverage
  results. Coverage is report-only.
- When tests move or runners change, trace registration through completion
  and reporting. Check that a lost worker, missing result or failed status
  write cannot be counted as success or leave the runner waiting forever.
