---
title: Releases & Versioning
description: Where to find HawDB release notes, how to check persistent format changes before upgrading, and distribution channels.
---

# Releases & Versioning

HawDB publishes release notes and prebuilt native C ABI archives on [GitHub Releases](https://github.com/nowledge-co/hawdb/releases). Every release note includes an explicit line indicating whether the on-disk format changed:

```text
Persistent format changed: yes|no (...)
```

Before upgrading a host application that embeds HawDB, compare the running library's `hawdb::persistent_format_version()` (C ABI: `hawdb_format_version()`) against the target release. See [Backup, Logical Dump & Upgrades](/operations/backup-and-upgrade/) for the exact procedure.

## Distribution channels

| Artifact | Location |
| --- | --- |
| **Source & release notes** | [GitHub Releases](https://github.com/nowledge-co/hawdb/releases/latest) |
| **Rust crate** | [`hawdb` on crates.io](https://crates.io/crates/hawdb) · [docs.rs](https://docs.rs/hawdb) |
| **Python wheels / sdist** | [`hawdb` on PyPI](https://pypi.org/project/hawdb/) |
| **Bun package** | [`@nowledge/hawdb-bun` on npm](https://www.npmjs.com/package/@nowledge/hawdb-bun) |
| **C / C++ prebuilt archives** | Attached to each GitHub Release (`hawdb_ffi.h` + shared/static libraries for macOS, Linux glibc, Windows x86-64) |
