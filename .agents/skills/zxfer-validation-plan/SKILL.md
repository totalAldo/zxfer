---
name: zxfer-validation-plan
description: Select host-safe zxfer checks for a change, diagnose a failed run, or plan disposable-guest validation.
---

# zxfer validation plan

For a plan, give the smallest useful checks first and explain what wider
checks cover. For an implementation, run the applicable checks and follow
through on failures. Inspect the diff and the relevant part of
`docs/testing.md`. Use `tests/validation_map.tsv` and
`tests/validation_profiles.tsv` for current routing.

## Match the evidence to the change

- **Docs or agent instructions only** — Check the diff, links, commands and
  rendered structure. Use `./tests/validate.sh docs` when relevant. For
  skill changes use `docs/agent-skill-evaluations.md` and distinguish
  structural validation from behavioral runs.
- **Shell, tests or validation tooling** — Start with
  `./tests/validate.sh quick [PATH...]`. Pass explicit paths for committed
  changes. The default uses local changes. Check the selected suites and
  run missing affected cases. Iterate with
  `./tests/run_shunit_tests.sh tests/test_zxfer_NAME.sh tests/test_contract_*.sh`,
  substituting the actual module. Use `ZXFER_TEST_SHELL=/bin/dash` for
  portability checks where available. For coverage changes include
  `tests/test_run_coverage.sh`. Finish with `./tests/validate.sh full` and
  confirm which lint, unit and report-only coverage steps completed.
- **Performance** — Bound fixture size, repetitions and resources. Compare
  `./tests/run_microbench.sh` and `./tests/run_perf_ab.sh --baseline-ref main`
  on representative mock scenarios. Spawn budgets only go down. For paths
  that the canned scenarios miss, measure the affected operation separately.
  Keep real throughput runs manual and non-gating unless the user requests
  the documented disposable-guest path.

## Guest boundaries

Never invoke `tests/run_integration_zxfer.sh` directly on the host, including
with `--yes`. Follow the file-backed and live-resource restrictions in
`AGENTS.md`. For end-to-end checks, use only disposable guests and
`./tests/validate.sh vm smoke` or `./tests/validate.sh vm local`. Verify the
guest boundary first. The `ci-managed` backend runs on the current machine
and `ZXFER_VM_CI_MANAGED_GUEST` can select it automatically. VM profiles
`full` and `ci`, and slow emulated guests, are human-run only.

For process groups, `ls` parsing or userland flags, also run
`./tests/run_vm_matrix.sh --profile local --guest freebsd --test-layer shunit2`
when an eligible guest is available. Narrow a guest integration run with
`--only-test NAME`. Never substitute host execution for an unavailable guest.

## Resolve failures

Identify the first failing stage and preserve its status. Reproduce with a
focused fixture. If a host restriction is suspected, verify the missing
capability and compare the same case on the baseline under the same limits
when safe. Retry with authorized access or an eligible environment. Treat
a failed helper that returns partial output as a separate case.

Fix in-scope regressions and rerun the affected checks. Report which revision,
platform and layer passed or failed. Name skipped steps, the concrete blocker
and the safest exact follow-up command. A passing focused rerun establishes
only the coverage it actually exercised.
