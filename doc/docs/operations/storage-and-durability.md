---
title: Storage, Durability & Upgrades
description: WAL durability policies, checkpoints, QoS budgets, deployment profiles, and logical dumps for upgrading across HawDB format versions.
---

# Storage, Durability & Upgrades

## Durability policies

A HawDB directory has one writer lease, held by one process. HawDB supports two explicit durability policies:

| Policy | Default | Behavior | Loss window on power failure |
| --- | :---: | --- | --- |
| `SyncOnEveryWrite` | **Yes** | Synchronizes the WAL before acknowledging each commit; group commit callers wait for the shared flush. | None for acknowledged commits (subject to storage hardware barrier semantics). |
| `SyncOnCheckpoint` | No (opt-in) | Flushes complete transaction WAL writes to the OS cache before returning; defers sync until checkpoint/seal boundaries. | May discard recent acknowledged transactions, but never exposes partial transactions. |

:::note Branch barriers stay synchronous
Branch creation, logical deletion, and head publication retain their durability barriers in **both** `SyncOnEveryWrite` and `SyncOnCheckpoint` modes.
:::

Opt into `SyncOnCheckpoint` through typed Rust configuration:

```rust
use hawdb::{DurabilityPolicy, HawDBEmbeddedOpenOptions};

let options = HawDBEmbeddedOpenOptions::new("data.hawdb")
    .with_durability(DurabilityPolicy::SyncOnCheckpoint);
```

Direct `Database` callers can use `Database::open_with_durability` or `Database::open_with_durability_and_config`.

## Checkpoints and recovery

- Checkpoints publish an immutable generation; `manifest.hawdb` is the sole pointer to the active generation.
- Recovery replays complete committed transactions under the configured `RecoveryMode`.
- Corruption or uncertain publication fails closed and retains evidence rather than discarding synced commits or recreating an empty store.

## Budgets and deployment profiles

Every read carries explicit row and payload budgets. When a result exceeds them, HawDB fails closed with `HawDBError::ReadBudgetExceeded(ReadBudgetError)` containing `ReadBudgetResource::Rows` or `ReadBudgetResource::PayloadBytes` and the configured `limit`. See [Query Limit & Truncation Inventory](/reference/query-limits/).

Two built-in deployment profiles tune defaults without altering the file format or query semantics:

- **`SharedHost`** — Desktop or server processes (default 16 MiB per-statement result budget through `HawDBEmbedded`).
- **`MobileEmbedded`** — Mobile / constrained processes (default 2 MiB per-statement result budget through `HawDBEmbedded`).

## Disk-capacity admission, observers & reclamation

Configure an optional volume-percentage admission policy via `DatabaseConfig::disk_capacity_policy` (`None` disables it; no disk space is pre-allocated). In Rust, hosts can inspect and update the policy and register state-transition observers at runtime:

- `Database::disk_capacity_policy()` — returns the active `Option<DiskCapacityPolicy>`.
- `Database::set_disk_capacity_policy(Option<DiskCapacityPolicy>)` — updates thresholds at runtime (propagating publication barrier errors).
- `Database::set_disk_capacity_observer(Option<Arc<dyn DiskCapacityObserver>>)` — receives `DiskCapacityTransition` notifications across `DiskCapacityState` changes (`Healthy` / `Low` / `Stopped`).
- `Database::disk_capacity_snapshot(...)` — reads the latest `DiskCapacitySnapshot`.

In the **C ABI** (`hawdb_open`), pass `disk_capacity_policy` in `options_json`:

```json
{
  "disk_capacity_policy": {
    "stop_percent": 95,
    "warning_percent": 85,
    "recovery_percent": 80
  }
}
```

*(An optional `"max_bytes"` ceiling is also supported; `"disk_capacity_policy": null` keeps it disabled.)* Disk-capacity refusals, `ENOSPC`/`EDQUOT` failures, and failed free-space probes return error kind `disk_capacity` (not automatically marked `retryable`) with structured metadata: `kind` (`admission`, `storage_full`, `quota_exceeded`, `probe_unavailable`), `recovery` (`retry_after_space_available` or `reopen_required`), `operation`, `sqlstate`, and nullable `os_code`. See [Error Codes & Classifications](/reference/errors/).

### Coordinated zero-WAL reclamation

When disk capacity enters `Low` or `Stopped`, `EmbeddedStoreHandle` exposes two safe recovery helpers:

- **`reclaimable_storage_inventory()`** — read-only inventory of pending cleanup debt (`ReclaimableStorageInventory`) separated from reader and fallback retention. Performs zero writes and takes no maintenance permit; categories can overlap and must not be summed as guaranteed free space.
- **`reclaim_storage_space(...)`** — runs a coordinated, **zero-WAL-allocation** pass across obsolete graph/branch immutable objects, superseded branch-WAL files, deferred search-projection cleanup, and previous out-of-core search generations. It never writes a new WAL record, checkpoint, or compacted segment, refreshes the `DiskCapacitySnapshot` on completion (notifying observers immediately on recovery to `Healthy`), and **never deletes WAL-doctor quarantine audit files** (which are preserved as operator evidence).

## Logical dump and upgrades

HawDB guarantees backward compatibility from v0.56.0 for supported public APIs, language bindings, query behavior and stored data. A newer release must read existing data directly or provide a tested, lossless migration. See [Backup and upgrades](/operations/backup-and-upgrade/). For a logical migration, follow these steps.

1. Export the database with the **old** HawDB version using logical dump.
2. Open a fresh database directory with the **new** HawDB version and import the dump.

See [`docs/LOGICAL_DUMP.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/LOGICAL_DUMP.md) and [`docs/STORAGE.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/STORAGE.md) for exact procedures and file layouts.
