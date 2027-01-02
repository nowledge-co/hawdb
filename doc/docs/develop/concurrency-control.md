---
title: Concurrency Control & Retries
description: Single-writer lease, MVCC snapshot isolation, row locking, abort-on-first-error transactions, lost-response semantics, and idempotent retries in HawDB.
---

# Concurrency Control & Retries

HawDB runs inside one host process with **MVCC snapshot isolation** and a **single-writer directory lease**.

## Process ownership and threads

- **One process per directory:** Opening a persistent database directory acquires an exclusive writer lease. A second writable open from the same or another process fails immediately.
- **Multi-threaded access:** Inside the owning process, share the handle (`ConcurrentDatabase` / `HawDBEmbedded`) across threads. Readers do not block writers and writers do not block readers.

## Snapshot isolation and epochs

- Every committed write advances the branch's monotonic `Database::commit_epoch`.
- Read transactions (`DatabaseReadTransaction`) and `EmbeddedReadSnapshot` scopes pin one published snapshot (`commit_epoch`), guaranteeing consistent multi-step reads without seeing uncommitted or partially committed writes.
- Explicit write transactions (`DatabaseTransaction` / `session.transaction(...)`) observe **read-your-own-writes**, including staged updates to synchronous materialized views and SQL search indexes.

## Pessimistic row locks and write conflicts

- In pessimistic concurrent SQL transactions, `SELECT ... FOR SHARE` and `SELECT ... FOR UPDATE` acquire row-level locks.
- When a transaction cannot commit on its snapshot or hits a lock cycle, HawDB aborts it with `TransactionRetryError` carrying `TransactionRetryReason`:
  - **`SnapshotChanged { read_epoch, committed_epoch }`** — A conflicting commit advanced the snapshot past `read_epoch`.
  - **`Deadlock { wait_cycle }`** — A lock wait cycle was detected.
- Graph compare-and-publish conflicts use the stable key `GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY` (`"graph_change_commit_epoch"`).

## Abort-on-first-error in SQL sessions

Inside `session.transaction(|tx| ...)`, the **first** statement error immediately rolls back all prior staged writes and aborts that transaction scope. Catching the error inside the Rust callback does not let the transaction commit — subsequent statements and the final `transaction(...)` call return the first error.

## Client-side retry and idempotency

When handling a retryable error (`TransactionRetryError` or a `RuntimeAdmissionRefusal` with `retryable == true`):

1. **Drop the aborted transaction** and start a **new** transaction against a fresh snapshot — never reuse an aborted handle.
2. **Design writes to be idempotent:**
   - Use `INSERT ... ON CONFLICT (...) DO NOTHING` or `DO UPDATE` for SQL ingestion.
   - Pass a stable `REQUEST KEY` on `CREATE BRANCH` so retrying after a lost response returns the same branch.
   - Pass `AT REVISION <metadata_revision>` with the branch UUID on `DROP BRANCH`.
3. **Respect lost-response semantics:** A failure after commit publication or a lost response may leave a **fully committed** transaction. Do not infer rollback merely from a missing acknowledgment; re-read state on a fresh snapshot or use idempotent keys before retrying.
4. **Distinguish non-retryable failures:** A `RuntimeAdmissionRefusal` with `retryable == false`, `ReadBudgetExceeded`, or `WalRecordLimitExceeded` will fail identically if retried unchanged — shrink the request or raise the configured limit instead.

## Related references

- [Error Codes & Classifications](/reference/errors/)
- [Transactions & Agent Branches](/develop/transactions-and-branches/)
- [In-Process SQL Sessions](/develop/sql-sessions/)
- [`docs/EMBEDDED_MVCC_CONCURRENCY.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/EMBEDDED_MVCC_CONCURRENCY.md)
- [`docs/MVCC_COMMIT_VALIDATION_PROTOCOL.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/MVCC_COMMIT_VALIDATION_PROTOCOL.md)
