---
name: zxfer-release-docs
description: Map a zxfer behavior, packaging or workflow change to the operator and contributor documentation it affects.
---

# zxfer release docs

For a proposal or audit, explain the affected surfaces without editing.
For an authorized update, verify the contract against the launcher, code,
tests and current docs. Distinguish a proposed change from shipped behavior.

## Follow the changed contract

- **CLI, defaults, environment, exit status or output** — Check inline help,
  `README.md`, `man/zxfer.8`, relevant examples, troubleshooting, golden
  output and `CHANGELOG.txt`. Keep examples safe and clearly label commands
  that could affect a real pool.
- **Replication and state** — Follow the operation through
  `docs/architecture.md` and its diagrams. Check `docs/data-formats.md` for
  metadata changes and `KNOWN_ISSUES.md` for newly confirmed or resolved risks.
- **Platform, tooling or trust** — Check `docs/platforms.md`,
  `docs/external-tools.md` and `SECURITY.md` as applicable. Distinguish the
  supported platform from the guest, shell or mock used to test it.
- **Tests and CI** — Check commands, diagrams and guest expectations in
  `docs/testing.md` against `tests/validate.sh`, the workflow files,
  `CONTRIBUTING.md` and the PR template.
- **Release or installation** — Compare the launcher version, changelog,
  `packaging/zxfer.spec`, `packaging/README.txt` and packaging workflow.
  Check installed paths and required helpers.

## Verify the result

Edit the canonical `man/zxfer.8` and regenerate `man/zxfer.1m` with
`./tests/generate_solaris_manpage.sh --write` when a manual change is
authorized. Verify with `./tests/generate_solaris_manpage.sh --check`.
Inspect links, commands and rendered structure. Use the docs checks in
`AGENTS.md`. Skip changelog entries for internal instructions or docs-only
maintenance unless requested. Report any unresolved discrepancy or why a
reviewed change needs no documentation update.
