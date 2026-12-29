---
name: zxfer-platform-portability
description: Check shell, utility, SSH or ZFS behavior that may differ across zxfer's supported platforms.
---

# zxfer platform portability

Identify the exact assumption, which side executes the command and the
affected shell or userland. Check the matching sections of
`docs/coding-style.md`, `docs/platforms.md` and `docs/external-tools.md`.
Use the owning module, its entry suite and relevant contract cases to verify
the observable behavior.

## Choose checks for the affected boundary

- **Shell** — Use POSIX `/bin/sh`. Check current-shell state, function scratch
  variables and status propagation. A failed command's status can be lost
  after `fi` or a pipeline. Exercise the failure path as well as syntax.
  On macOS Bash 3.2, locale ranges can include non-ASCII characters. On
  FreeBSD `sh` and ksh93, a variable prefix on a function call may fail to
  reach its child commands.
- **Utilities and ZFS** — Check flags, option parsing of dash-leading data,
  headers, locale and empty or partial output. Feature-test optional tools
  and varying flags. Require successful, complete evidence before acting
  on a listing. Trace any fallback through its exit status and diagnostics.
- **Remote execution** — Check `src/zxfer_ssh_transport.sh`, dependency
  resolution and quoting on the relevant side. Preserve literal argv,
  `user@host pfexec` and `user@host doas`, trusted PATH overrides and socket
  reuse. Test the remote login shell separately from the POSIX payload.
- **Files and processes** — Use the runtime and path-security helpers for
  private artifacts, ownership and modes. For process groups or cancellation
  check `src/zxfer_exec.sh` and `src/zxfer_cleanup_child_wrapper.sh` for
  verified identities, fallback behavior and cleanup on failure.

Report the trigger and platform evidence. Identify when a local shell used
the host's tools or a mock. A shell-only run cannot establish native ZFS or
userland compatibility. For requested fixes, preserve failure reports and
`ZXFER_ERROR_LOG`, cover the difference with a focused regression and update
affected platform guidance. Use `zxfer-validation-plan` for guest boundaries.
