Name:           zxfer
# MAJOR.MINOR.YYYYMMDD, the same string as g_zxfer_version and the v<version>
# tag. RPM rejects a "-" in Version, which the older 2.0.0-YYYYMMDD form used.
Version:        2.0.20261228
Release:        0.1%{?dist}
Summary:        Optimized ZFS snapshot replication script

License:        BSD-2-Clause
URL:            https://github.com/totalAldo/zxfer
Source0:        https://github.com/totalAldo/zxfer/archive/refs/tags/v%{version}.tar.gz

BuildArch:      noarch

# Keep the core dependency set portable. zxfer resolves runtime helpers through
# its secure-PATH model, so downstream packagers may swap these generic
# requirements for distro-specific package names or virtual provides.
Requires:       /bin/sh
Requires:       /usr/bin/awk
Requires:       zfs

# Optional feature helpers (ssh for `-O` / `-T` remote transport, `parallel`
# for local `-j > 1` discovery, a resolved remote `parallel` helper for
# remote-origin `-O ... -j ...` runs, and zstd for -z compression plus remote
# snapshot-discovery metadata compression when ssh compression is active)
Recommends:     /usr/bin/ssh
Recommends:     parallel
Recommends:     zstd

%description
zxfer is a maintained release of the long-standing zxfer utility. It adds
high-performance ZFS replication, dataset property synchronization, and
additional safety checks while retaining the original one-command workflow.
Optional features use ssh for remote `-O` / `-T` transports, `parallel` for
local `-j > 1` snapshot discovery, a resolved remote `parallel` helper for
remote-origin `-O ... -j ...` snapshot discovery, and zstd for `-z` / `-Z`
compressed ssh streams, including remote snapshot-discovery metadata
compression when that ssh-compression path is active. zxfer intentionally
checks only that `parallel` resolves; packages should depend on an
implementation compatible with the GNU Parallel-style options used by zxfer's
rendered source-discovery pipeline when they want to guarantee `-j > 1`
support.

%prep
%autosetup

%build
# Nothing to build, this is a shell script collection.

%install
rm -rf %{buildroot}

# Install the project into a private libexec tree so the helper modules can be
# located relative to the launcher.
install -d %{buildroot}%{_libexecdir}/%{name}
install -m0755 zxfer %{buildroot}%{_libexecdir}/%{name}/zxfer
for helper in src/*.sh; do
    install -Dm0644 "$helper" %{buildroot}%{_libexecdir}/%{name}/$helper
done

# Public wrapper script.
install -d %{buildroot}%{_bindir}
cat > %{buildroot}%{_bindir}/zxfer <<'EOF'
#!/bin/sh
exec %{_libexecdir}/%{name}/zxfer "$@"
EOF
chmod 0755 %{buildroot}%{_bindir}/zxfer

# Manual page
install -Dm0644 man/zxfer.8 %{buildroot}%{_mandir}/man8/zxfer.8

%files
%license COPYING
%doc README.md CHANGELOG.txt KNOWN_ISSUES.md OPTIMIZATION.md SECURITY.md CONTRIBUTING.md
%doc packaging/README.txt
%doc docs/
%doc examples/
%{_bindir}/zxfer
%{_libexecdir}/%{name}
%{_mandir}/man8/zxfer.8*

%changelog
* Mon Dec 28 2026 Aldo Gonzalez - 2.0.20261228-0.1
- Check snapshot ages immediately before deletion and probe properties before migration.

* Sat Dec 26 2026 Aldo Gonzalez - 2.0.20261226-0.1
- Verify snapshot plan provenance and simplify property transfer, SSH and backup handling.

* Fri Dec 04 2026 Aldo Gonzalez - 2.0.20261204-0.1
- Consolidate runtime modules, preserve OpenZFS fast-stat discovery, and speed up the test suite.

* Thu Nov 19 2026 Aldo Gonzalez - 2.0.20261119-0.1
- Simplify replication planning, property handling, and the test harness.

* Sat Oct 03 2026 Aldo Gonzalez - 2.0.20261003-0.1
- Track zxfer 2.0.20261003 release (see CHANGELOG.txt for upstream details).

* Wed Sep 30 2026 Aldo Gonzalez - 2.0.20260930-0.1
- Track zxfer 2.0.20260930 release and modernize Source URL (see CHANGELOG.txt for upstream details).
- Make platform/security docs clearer about remote helper hardening and macOS caveats, loosen the RPM spec away from a path-locked `/sbin/zfs` dependency, and make local ssh a weak dependency for remote features so downstream packagers can adapt it more easily.
