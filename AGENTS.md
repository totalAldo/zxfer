# AGENTS

`zxfer` replicates ZFS snapshots with POSIX `/bin/sh`. Its commands can change
real pools, datasets and remote hosts. Never risk data loss or host instability.
Protect credentials, transports, paths and trust boundaries. Optimize only
when safety, security and maintainability hold and the trade-off is measured.
Check [platform support](docs/platforms.md) before promising compatibility.
CI exercises the Solaris/illumos paths on OmniOS.

## Scope and completion

- For questions, reviews, diagnosis and plans, inspect and report. Edit only
  when the user asks for a change. A tracking request covers inventory edits.
  Fix source code when the request also covers implementation.
- For implementation, inspect `git status` and the focused diff first, including
  staged work. Never discard or rewrite user work to simplify the task.
  Preserve overlapping edits. Carry the smallest coherent change through
  tests, docs and self-review. Safe local reads, in-scope edits and host-safe
  unit, lint and coverage runs are authorized. Diagnose failures, fix in-scope
  regressions and rerun affected checks without stopping for routine approval.
- Require confirmation before touching live pools or datasets, writing to an
  external service, adding a production dependency or materially expanding
  scope. The integration restrictions below always apply.
- Before risky or behavior-changing work, establish the affected platforms,
  operator expectations, pool permissions, packaging and CI impact, and
  resource limits from the request and repository.
  Ask only when unresolved choices materially affect behavior, risk or scope.
  If one step is blocked, finish the independent authorized work.
- For multi-step work, keep a short visible checklist and report meaningful
  changes in direction. Verify the final diff against the request, including
  failure behavior, data loss, command injection, cleanup, portability and
  documentation drift.
  Report the outcome, validation, compatibility impact and remaining risk.
  For a requested commit, check its contents and the remaining working tree.

## Finding the right context

Start with `rg`, the relevant diff and the smallest useful source and test
paths. Check a second source if results are incomplete. For behavior changes,
trace the entry point through its owning modules, their
`tests/test_zxfer_NAME.sh` suites and the relevant `tests/test_contract_*.sh`
cases. Check the affected operator contract in `README.md`, `CHANGELOG.txt`,
the manual, inline help and examples. Use `docs/architecture.md` for state or
module ownership, `docs/testing.md` for validation changes and `SECURITY.md`
for trust boundaries.

Use the matching repository skills for the decisions the task requires.

- `zxfer-pr-review` for a diff, commit, branch, PR or merge decision.
- `zxfer-platform-portability` for differences in shell, utility, SSH or ZFS
  behavior across platforms.
- `zxfer-validation-plan` for selecting checks or diagnosing validation failures.
- `zxfer-release-docs` for mapping a behavior or release change to its docs.
- `zxfer-known-issues` for confirming, deduplicating or resolving a risk in
  `KNOWN_ISSUES.md`.

Parallelize independent reads and checks when useful. Delegate only substantial,
independent workstreams, each with a bounded deliverable and distinct file
ownership. Keep dependent steps sequential and tightly coupled changes with
one owner. The main agent integrates and verifies the combined result.

## Maintaining agent guidance

Keep durable project constraints here, repeatable workflows under
`.agents/skills/` and temporary requirements in the task prompt. Describe the
outcome, evidence of success and conditions that require a stop. Leave safe
implementation choices open. Keep skill descriptions short and specific to
their trigger. Load extra references only for the relevant decision.

Keep instructions portable across models. Put intentional shared settings in
`.codex/config.toml` if needed. Do not pin a model or reasoning effort here.
Consult current official OpenAI documentation when Codex settings or model
behavior matter. Compare changes using the
[behavioral evaluations](docs/agent-skill-evaluations.md) before adopting a
new default. Reserve maximum effort for demonstrated benefits on difficult
tasks.

## Repository and shell conventions

- Target POSIX `/bin/sh`. Gate shell extensions, GNU-only flags and optional
  tools with capability checks. Follow the [coding style](docs/coding-style.md)
  and `.editorconfig`. Use tabs for shell code and preserve documentation and
  workflow indentation and line endings.
- Keep `src/` flat. Extend the owning module and reuse its guardrails. Avoid
  generic `common`, `globals`, `utils` or `lib` modules.
  [src/zxfer_modules.sh](src/zxfer_modules.sh) owns source order for the
  launcher, partial-load checks and direct-sourcing tests.
- Keep major modules' `Module contract` headers current with owned and read
  globals, cache mutations and stdout results. Document top-level functions
  with `Purpose:` and `Usage:`, plus `Returns:` or `Side effects:` when needed.
- Use `zxfer_` for helpers, `g_` for globals, `g_option_*` for parsed options,
  `l_` for function-specific temporaries and `ZXFER_*` for operator settings.
  Keep initialization explicit, use early guards and short pipelines, and
  explain subtle shell, awk, SSH and quoting decisions.

## Safety and Security Invariants

- Treat flags, positional arguments, environment variables, help text, exit
  codes, stdout/stderr formats, structured failure reports, snapshot retention,
  deletion order, rollback, and replication semantics as public interfaces.
  Change them intentionally, document compatibility impact, and add regression
  coverage.
- Fail closed when state or command success is uncertain. Check exit statuses,
  preserve the original meaningful status where required, and route
  operator-facing failures through centralized reporting helpers such as
  `zxfer_throw_error*` so structured stderr reports and `ZXFER_ERROR_LOG`
  mirroring remain coherent.
- Preserve argument boundaries and quoting. Reuse the execution, dependency,
  path-security, staging, and remote-command helpers instead of adding ad hoc
  `eval`, helper lookup, shell interpolation, or command construction.
- Scrub CLI values, environment variables, host specs, and dataset names.
  Preserve wrapper-style remote specs such as `user@host pfexec` and
  `user@host doas`; do not flatten them or reintroduce injection surfaces.
- Preserve SSH control-socket reuse and least-privilege behavior. Do not leak
  keys, credentials, rendered secrets, or sensitive command arguments to logs,
  temp files, or diagnostics.
- Preserve trusted helper lookup and `ZXFER_SECURE_PATH` /
  `ZXFER_SECURE_PATH_APPEND` behavior locally and over `-O` / `-T`. Feature-test
  optional dependencies and platform-varying tool flags.
- Allocate temporary files, FIFOs, and private directories through the per-run
  0700 temp-root helpers. Do not add redundant per-file cleanup when trap-exit
  owns the root, and do not weaken ownership, symlink, hard-link, permission,
  or atomic-publication checks.
- Never add telemetry, network endpoints, raw-device integration paths, or new
  `sudo`/privilege requirements without an explicit design and user approval.

## Tests and documentation

- For shell behavior and public helpers, add or update focused shunit2
  coverage using `tests/test_helper.sh`. Exercise operator-visible changes
  through the launcher. For a regression, demonstrate the failure and its
  correction with the same inputs when host-safe.
- Update affected operator docs and release surfaces with the change.
  Update the Mermaid diagrams in `docs/architecture.md` when replication
  flow, lifecycle, state ownership or module boundaries change. Explain and
  test platform differences for FreeBSD, Linux/OpenZFS, illumos/Solaris and
  OpenZFS on macOS. Gate or annotate platform-specific cases.

## Validation

- For shell logic, tests and validation tooling, start with
  `./tests/validate.sh quick [PATH...]`. This runs offline budget and mapped
  unit checks. During iteration cover the affected entry and contract suites.
  Before handoff run `./tests/validate.sh full` for pinned lint, all shunit2
  suites and report-only bash-xtrace coverage. Inspect `summary.tsv` and
  `missing.txt` under `coverage/bash-xtrace/` when coverage behavior changes.
  There is no committed coverage policy or baseline.
- For docs or agent guidance alone, check `git diff --check`, links, command
  accuracy and rendered structure. Run `./tests/validate.sh docs` for spelling,
  workflow, budget and man-page checks when relevant. It may populate the
  pinned lint-tool cache.
- Automated agents must never invoke `tests/run_integration_zxfer.sh` directly
  on the host, including with `--yes`. When end-to-end ZFS coverage is warranted,
  use `tests/run_vm_matrix.sh` or `./tests/validate.sh vm` only with disposable
  guests and host-friendly `smoke` or `local` profiles. Broader `full` / `ci`
  profiles and slow emulated guests remain human-run only; do not execute them
  automatically.
- The integration harness must remain file-backed. Never target live pools,
  datasets, raw devices, loopback devices, or host import/export paths without
  explicit user confirmation. For a zero-host-risk requirement, recommend a
  disposable VM rather than claiming the harness is fully sandboxed.
- Performance work requires a representative baseline and explicit resource
  limits. Keep throughput tests manual/non-gating unless the user requests the
  documented disposable-guest path; report timing and resource trade-offs.
- If a required check cannot run because tooling, permissions, platform, or
  time is unavailable, state it as not run, explain why, and give the safest
  exact follow-up command.

## Review mode

Lead with actionable findings in severity order, with file and line, trigger,
operator impact and supporting evidence. Prioritize data safety, security,
replication correctness, failure handling, portability, missing tests and
public-interface or documentation drift. If there are no findings, say so.
Name unreviewed areas and residual risk. Ground a requested merge decision in
the demonstrated behavior and the checks run on the reviewed revision.
