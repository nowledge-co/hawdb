# Mem search performance on HawDB 0.54.0

Measured on 2026-12-23.

## Findings

- **Filter pushdown had the largest effect.** For a common term with a Space filter, adding `INCLUDE`
  reduced median query time from 88.86 to 13.38 ms (6.6×). The engine hydrated 257 rows instead of 1,804.
  Both variants returned the same 257 hits.
- **Selectivity mattered.** Adding a thread and role filter reduced median latency from 78.45 to 0.87 ms.
  Without filters, both variants hydrated the same rows and P95 rose slightly with `INCLUDE`.
- **Shared snapshots preserved a consistent read boundary.** The isolated experiment found no consistent
  latency improvement. At 50% hit overlap, reusing accepted vector IDs saved about 9 µs per 100 full-text
  candidates.
- **Next step.** Compare the complete Mem Thread search routes, including parent eligibility checks and
  fallback, before changing the default or retiring the old projection.

## Scope

Mem [31480f04d0f](https://github.com/nowledge-co/mem/tree/31480f04d0fd04d9f7c21a97c1fe1a6e81c752ff) pins
HawDB [48634e957](https://github.com/nowledge-co/hawdb/tree/48634e957c734c042a69a022a1dc4c0e4aaf9048).
The measured components use this exact HawDB commit, macOS 27.2.1 arm64, rustc 1.99.1 and the default
release profile with the default HawDB feature set (including Tokio, unlike Mem's explicit feature list).
No Mem server, user data, embedding provider, network or production traffic was used. The workloads are
synthetic single-client probes. Results quantify individual mechanisms and cannot be added together or
used to claim an application speedup.

The benchmark used a standalone Rust harness and the repository's Zstd binding adapter. Build the tested
library with `cargo build --release --locked -p hawdb --lib -j 4` at the linked revision. The harness and
raw samples are outside this repository. The sections below describe the fixtures and timing boundaries.

The tables pool wall-clock samples from two runs using nearest-rank P50 and P95. The snapshot pilot that
overlapped compilation and the 1,000-row SQL pilot were excluded. No warm-cache outliers were trimmed.
The host was shared, so the SQL P95 values from 60 samples per variant are descriptive only.

## Thread SQL filter experiment

Both arms have a materialized SQL BM25 index on content. Mode 1 uses no INCLUDE columns. Mode 2 adds
space_id, thread_storage_id, thread_id and role as in [Mem #15172](https://github.com/nowledge-co/mem/pull/15172). Mode 0 is a write-only no-index control. The
reduced table has seven columns, no foreign keys and no graph. Each of 100 threads has 100 messages in
one of 10 spaces, with 5% empty space IDs, two roles and variable text lengths. Every row contains
checkpoint. Every 97th row contains sparse. The specified Space filter also accepts empty IDs as a
superset. The subsequent parent eligibility and inherited Space checks are outside the timer.

### Query and data distribution

The following query shows the most selective nonempty case. The plain index omits the `INCLUDE` clause.
Both queries use the same projection, ranking and limit. The Space-only cases omit the thread, role and
order filters and use a limit of 257.

```sql
CREATE SEARCH INDEX idx_thread_messages_content_search
ON thread_messages (content)
INCLUDE (space_id, thread_storage_id, thread_id, role);

SELECT content_message_id, thread_id, thread_storage_id, content,
       role, order_index, space_id, score
FROM text_search('idx_thread_messages_content_search', $1, top_k => $2)
WHERE space_id IN ($3, $4)
  AND thread_storage_id = $5 AND role = $6
  AND order_index >= $7 AND order_index <= $8
ORDER BY score DESC LIMIT $9;
```

Bind `('checkpoint', 10, 's8', '', 'ts8', 'assistant', 31, 65, 10)`. For zero-based row `i`, use thread
number `t = floor(i / 100)`, position `j = i % 100`, and a zero-padded six-digit primary key prefixed
with `m`. Use Space `s{t % 10}` except when `j % 20 = 19`, which uses the empty string. Even positions
have role `assistant` and odd positions have role `user`. Each message contains `checkpoint`, either
`sparse` or `routine`, topic `i % 71`, either `database search` or `system notes` depending on
divisibility by three, and `(17 * i) % 13` repetitions of `detail`.

### Read performance

Databases use the default sync policy, 100 batches of 100 rows per arm, checkpoint, close and reopen.
EXPLAIN ANALYZE and three warmup query pairs precede 30 timed pairs per query per run. Arm order
alternates, and build order and starting arm reverse in the second run. All paired queries assert full
row equality including ordering and score bits. Both runs produced identical `EXPLAIN ANALYZE` work
counters. Columns below show milliseconds and operator work per query. Scores count evaluations across
all ranking rounds.

| Case | Returned | P50 plain / INCLUDE | P95 plain / INCLUDE | Hydrated | Rounds | Scored |
|---|---:|---:|---:|---:|---:|---:|
| Common term without filters, k=257 | 257 | 13.10 / 12.71 | 16.49 / 17.72 | 257 / 257 | 1 / 1 | 10000 / 10000 |
| Common term with Space, k=257 | 257 | 88.86 / 13.38 | 253.82 / 35.77 | 1804 / 257 | 2 / 1 | 20000 / 1450 |
| Rare term with Space, k=257 | 15 | 5.81 / 1.20 | 8.47 / 1.53 | 104 / 15 | 1 / 1 | 104 / 15 |
| Space, thread and role, k=10 | 10 | 78.45 / 0.87 | 90.81 / 1.13 | 1603 / 10 | 4 / 1 | 40000 / 50 |
| Same plus residual order_index 31 through 65 | 10 | 254.09 / 1.85 | 452.25 / 2.61 | 5451 / 30 | 5 / 1 | 50000 / 50 |
| Nonexistent thread key, k=10 | 0 | 435.15 / 0.052 | 579.48 / 0.103 | 10000 / 0 | 5 / 0 | 50000 / 0 |

The large ratios depend on an intentionally frequent term, selective keys, key position and tie
distribution. A nonexistent key is a dictionary short circuit. The unfiltered P95 worsened slightly. For
Space, the index still decoded 10,000 postings but scored only 1,450. The selective window decoded 256
postings and scored 50. Optimize hydration and scoring separately from postings I/O.

### Write and storage costs

| Write path | P50 / P95 per 100 rows, ms | Logical files after checkpoint and close, MB |
|---|---:|---:|
| No SQL search index | 5.78 / 7.98 | 4.73 |
| Plain SQL search index | 7.52 / 9.60 | 8.15 |
| SQL search index with INCLUDE | 7.74 / 10.56 | 8.48 |

INCLUDE added about 3% to the pooled batch median and 4% to total directory bytes versus plain SQL BM25.
Versus no SQL index the changes were +34% and +79%. This excludes the existing projection, dual
maintenance, deferred backfill, update/delete churn and storage reclamation. File lengths include all
database files, not just the index. The insert timer excludes checkpoint and SQL string construction.

## Snapshot experiment

The [#14236](https://github.com/nowledge-co/mem/pull/14236) fast entity/community and two deep paths
share a snapshot when both engines share the same runtime. The probe isolates snapshot acquisition with
resident text candidates followed by a dependent indexed Memory graph read over 1,000 rows. Mode 0 opens
two bounded snapshots and mode 1 opens one. Each run alternates order for 20 warmup and 200 timed pairs
per k, asserting equal graph results. No writes, async dispatch, QoS contention, graph expansion or
production Mem scoring are modeled.

| k | P50 separate / shared, ms | P95 separate / shared, ms |
|---|---:|---:|
| 10 | 10.09 / 10.02 | 11.40 / 11.56 |
| 100 | 10.92 / 10.93 | 15.92 / 15.41 |

There is no consistent latency improvement here. Keep snapshot coherence. Measure queue wait, blocking
handoffs, mixed-epoch results and P95 under concurrent writes before attributing a speedup to shared
snapshots.

## Memory overlap experiment

The [#14634](https://github.com/nowledge-co/mem/pull/14634) mechanism was isolated with 1,000 resident
projection documents, each with roughly 1 KiB of body text and a 384-dimensional vector. The already
accepted 100 vector IDs and 100 FTS IDs are synthetic inputs. There is no retrieval, scoring, full Mem
conversion, snapshot acquisition or final fusion inside the timer. Mode 0 clones all FTS IDs and looks
them up. Mode 1 skips accepted IDs through a hash set first. Both use the public snapshot document lookup
and verify coverage of each ID outside the timer. Two runs each used 20 warmup and 200 timed pairs per
overlap level. P50 and P95 below are in microseconds.

| Shared IDs | Extra IDs before / after | P50 before / after, µs | P95 before / after, µs |
|---|---:|---:|---:|
| 0 | 100 / 100 | 20.08 / 20.71 | 27.71 / 25.67 |
| 25 | 100 / 75 | 20.29 / 15.96 | 25.46 / 20.00 |
| 50 | 100 / 50 | 19.96 / 11.00 | 22.46 / 12.63 |
| 100 | 100 / 0 | 20.33 / 0.67 | 25.50 / 0.92 |

The branch and hash probe have a small cost with zero overlap. Even at 50% overlap the absolute saving is
about nine microseconds per 100 hits in this resident case. Validate with out-of-core documents and
larger content before further tuning.

## Historical measurements and their limits

- [Mem #14634](https://github.com/nowledge-co/mem/pull/14634) submitted one extra FTS document ID before
  reuse and zero after reuse for the shared hit. The text-only control still reads one.
  [#14635](https://github.com/nowledge-co/mem/pull/14635) checked an older record four times before and
  once after. Exclusions must stay scoped to one snapshot and history policy.
  [#14636](https://github.com/nowledge-co/mem/pull/14636) folded first-page ID collection into the count
  pass, reducing initial Source projection visits from two to one on the two-chunk fixture. These are
  fixture work counts from the PRs against Mem 60566cd9d56. Source reparse is a maintenance path.
- [Mem #14775](https://github.com/nowledge-co/mem/pull/14775) reports an Entity import page 60
  improvement from 1.604 s to 0.029 s, and Memory page 30 from 3.206 s to 0.149 s, on an exported
  library. These are individual pages before further batching, outside the search request.
- [HawDB BM25 history](https://github.com/nowledge-co/hawdb/blob/48634e957c734c042a69a022a1dc4c0e4aaf9048/docs/SQL_SEARCH_INDEXES.md#bm25indexscan-versus-the-in-function-wand)
  compares layout 2 and 3 at 100k after reopen. Rare, English and Chinese cases went from 17.1 / 62.1 /
  83.8 ms to 3.9 / 9.1 / 9.7 ms. The live reject-all case increased from 3.48 s to 4.50 s on a loaded
  host. Keep the source's noise caveat. Neither arm represents the old Mem projection.

## Next experiments in Mem

### 1. Thread route comparison

Use identical development HawDB-only stores cloned from one closed fixture, frozen embeddings and
identical requests. Compare flag off, flag on with backfill complete, and forced fallback separately.
Instrument
[dispatch](https://github.com/nowledge-co/mem/blob/31480f04d0fd04d9f7c21a97c1fe1a6e81c752ff/nmem-rs/crates/nmem-server/src/hawdb_native_search_engine/mod.rs#L1504)
and
[eligibility](https://github.com/nowledge-co/mem/blob/31480f04d0fd04d9f7c21a97c1fe1a6e81c752ff/nmem-rs/crates/nmem-server/src/hawdb_native_search_engine/thread_messages_sql_search.rs#L322).
Separate SQL served, SQL attempted then fallback and projection-only requests. Count inherited Space
rechecks, unique parent IDs, SQL retries, parent lookup batches, payload bytes and final results. The
257-hit task path meets a 256-parent lookup batch boundary only if enough parents are distinct. Test
255/256/257 distinct parents plus repeated parents. The old filtered window caps at 1,024 candidates. Do
not remove fallback before unsupported filters, missing parents, stale results and backfill recovery are
covered.

### 2. Memory late materialization

[Native retrieval](https://github.com/nowledge-co/mem/blob/31480f04d0fd04d9f7c21a97c1fe1a6e81c752ff/nmem-rs/crates/nmem-server/src/hawdb_native_search_engine/mod.rs#L1608)
can request 80 vector and 160 FTS candidates when `base_limit=20` with filters, then break at 20 and 40
accepted hits respectively. Measure actual fetched, distinct, reused, rejected and consumed IDs and
bytes. Prototype ranked batches with a per-snapshot cache. For complete metadata pushdown try fetching
only a prefix first, expanding on rejection under the same ceilings. Do not truncate before checking
currentness, permissions or history. Compare to the existing implementation on vector-only, text-only,
high overlap and low selectivity. Verify semantic retrieval truly ran.

### 3. Deep Community

[This stage](https://github.com/nowledge-co/mem/blob/31480f04d0fd04d9f7c21a97c1fe1a6e81c752ff/nmem-rs/crates/nmem-server/src/rest_search/hawdb_search_aux.rs#L774)
examines at most three communities and skips those without AI summaries. [The traversal](https://github.com/nowledge-co/mem/blob/31480f04d0fd04d9f7c21a97c1fe1a6e81c752ff/nmem-rs/crates/nmem-graph/src/repo/search_auxiliary.rs#L124)
returns a full Memory and collects distinct entity IDs. First test a narrow projection preserving all
`candidate_info_from_node` inputs, ID, latest status and count. Where the caller only uses
`entity_ids.len()`, compare a distinct count while preserving missing-ID semantics. Then compare one
batched traversal preserving top one **per community**, score ordering and per-query work limits. A
global `LIMIT 1` changes semantics.

Measure request P50/P95, CPU, peak RSS, result bytes, timeout and fallback rates with paired queries,
warm and cold separately, concurrency 1 and 8, both idle and concurrent writes. Measure ingestion,
backfill time and disk amplification separately. Stop rollout for unexplained ID, order, score, Space or
history mismatches. Report tails by query class and observed traffic mix. No automatic feature
activation.
