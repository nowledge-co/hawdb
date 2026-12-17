---
title: Transactions & Agent Branches
description: MVCC snapshot isolation and durable copy-on-write branches for isolated AI agent execution in HawDB.
---

# Transactions & Agent Branches

HawDB combines MVCC snapshot isolation with **durable copy-on-write branches** inside a single project directory.

## Transactions and snapshot isolation

- Read transactions pin one published snapshot (`Database::commit_epoch`), so multi-step plans observe one consistent view of graph and relational data.
- Write transactions execute Cypher and SQL atomically and commit or roll back together with any synchronous materialized views.
- Inside a single owning process, threads share the database handle safely under HawDB's concurrency control.

## Durable branches for agents

When an agent needs an isolated workspace to try a plan, stage tentative facts, or run a long task without disturbing `main`, create a branch:

- **O(1) creation cost:** A branch shares its parent's sealed durable root and writes only catalog metadata plus an empty branch-local WAL. Parent data is never scanned or copied.
- **Fully writable and nestable:** Cypher and SQL reads, writes, and branch-local schema changes work the same as on `main`. A branch can be branched again.
- **Generated agent names:** Omitting a name assigns `agent/<branch-uuid>` (the `agent/` prefix is reserved). Every branch also has a stable UUID that is never reused.
- **Idempotent retries:** `CREATE BRANCH` accepts a `REQUEST KEY`, so retrying after a lost response returns the same branch instead of creating a duplicate. `DROP BRANCH` requires both UUID and `metadata_revision` to guard against delayed requests deleting a newer branch.
- **Durable until dropped:** Branches survive handle closure, process crashes, and machine restarts. There is no TTL or automatic expiry.

```sql
CREATE BRANCH FROM main AT REVISION $1 REQUEST KEY $2;
USE BRANCH ID $1;
SHOW CURRENT BRANCH;
SHOW BRANCHES LIMIT 10;
DROP BRANCH ID $1 AT REVISION $2;
```

`AT REVISION` is the source branch's committed epoch (`Database::commit_epoch`).

:::note No automatic branch merge
Branches record lineage but do not merge automatically. The host reads or selects the outcomes it wants to keep and writes them back to the target branch explicitly.
:::

## Engineering reference

- [`docs/specs/BRANCHING_STORAGE_SPEC.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/specs/BRANCHING_STORAGE_SPEC.md)
- [`docs/EMBEDDED_MVCC_CONCURRENCY.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/EMBEDDED_MVCC_CONCURRENCY.md)
