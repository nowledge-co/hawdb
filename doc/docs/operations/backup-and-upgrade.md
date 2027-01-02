---
title: Backup, Logical Dump & Upgrades
description: Step-by-step guide to checking HawDB's persistent format version, exporting and verifying logical dumps, and upgrading embedded databases safely.
---

# Backup, Logical Dump & Upgrades

HawDB guarantees backward compatibility from v0.56.0 for supported public APIs, language bindings, query behavior and stored data. A newer release must read existing data directly or provide a tested, lossless migration. Read the [compatibility policy](https://github.com/nowledge-co/hawdb/blob/main/docs/COMPATIBILITY.md) for scope and exceptions. Keep a closed backup before upgrading. Downgrades are outside the guarantee.

1. **Persistent format version** — A single integer summarizing every on-disk codec, exposed as `hawdb::PERSISTENT_FORMAT_VERSION` / `hawdb::persistent_format_version()` in Rust and `hawdb_format_version()` in the C ABI. See [Persistent Storage Format](/reference/storage-format/) for the current version.
2. **Logical dump** — A versioned directory of documented JSON files independent of the physical layout. Every later HawDB release reads every dump format version up to its own.

## Step-by-step upgrade procedure

Before replacing the HawDB library embedded in your application:

1. **Compare format versions.** Check `hawdb_format_version()` of the running library against the target release. Each release note includes `Persistent format changed: yes|no (...)` naming both versions.
2. **If equal:** Replace the library. The new library opens the database in place.
3. **If different, check the release migration guide.** For a logical migration, export with the old library. Export every database your host owns into a new directory using `Database::export_logical_dump` (C ABI: `hawdb_export`). Keep the original database directory untouched until step 4 succeeds.
   - Optionally verify the dump with `hawdb::verify_logical_dump` (C ABI: `hawdb_verify_dump`) and confirm its `manifest_sha256` matches the export report.
4. **Import with the NEW library.** Import each dump into a **new** path using `Database::import_logical_dump` (C ABI: `hawdb_import`), then point the application at the imported database. Delete the old database and dump only after the imported database opens cleanly and the import report's counts match the export report's.

:::warning Export must run with the old library
Use the original library to produce a logical dump before a migration that requires it. If a host skips multiple releases, export **before** replacing the old library. If you accidentally open an older database with a newer library that refuses it, HawDB fails closed with `UnsupportedStorageFormat` (`unsupported_storage_format`) without modifying any files, so you can roll back to the old library and run step 3.
:::

:::caution Forward-readable upgrades are not trial runs
Some format transitions are forward-readable (for example, HawDB 0.38+ opening a 0.37 database). The first checkpoint — including an automatic checkpoint with no host writes — makes the database unreadable to the older library. Always export (or copy the closed directory) before opening for writing with a newer version.
:::

## Native backups and disk-capacity admission

When `DiskCapacityPolicy` is configured, native backups (`hawdb_backup` / Rust backup APIs) are subject to destination disk-capacity admission checks alongside writers. If the target volume is below the configured threshold or its free-space probe fails, the backup fails closed with `DiskCapacityError` (see [Disk-capacity admission, observers & reclamation](/operations/storage-and-durability/#disk-capacity-admission-observers--reclamation)).

## Engineering reference

- [`docs/LOGICAL_DUMP.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/LOGICAL_DUMP.md)
- [`docs/STORAGE.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/STORAGE.md)
