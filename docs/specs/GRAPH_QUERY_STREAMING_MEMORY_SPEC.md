# Graph Query Streaming and Memory Optimization Specification

Status: Implementation contract for [#2341](https://github.com/nowledge-co/hawdb/issues/2341) (Phase 1 implemented in PR #2342; Phase 2 architectural extensions tracked as follow-up work).

Normative `MUST`, `MUST NOT`, `SHOULD`, and `MAY` clauses govern the behavior of the implemented Phase 1 capabilities. Existing query semantics, default limits, spill fail-closed guarantees, and binding contracts remain authoritative.

---

## 1. Objective and Scope

HawDB's Cypher read engine already executes on a push-based batched pipeline (`BindingBatch`), supports out-of-core demand-paged graph storage (`StorageResidencyMode::Auto` / `OutOfCore`), and provides spill-backed blocking operators (`SortExec`, `TopNExec`, `DistinctExec`, `AggregateExec`, `HashJoinExec`, `NodeCartesianProductExec`). However, a source audit at `f834b84a8` identified concrete memory amplifications, unnecessary materializations, and streaming-delivery bottlenecks that inflate peak query memory on multi-hop, wide-property, and high-cardinality graph workloads.

This specification defines:

- **Phase 1 (implemented in this delivery)**:
  1. Dead graph-slot liveness pruning at `ProjectExec`.
  2. ID-only adjacency traversal for variable-length trails (`visit_bounded_expand_trails`).
  3. Zero-copy `GraphSlots` sharing, move semantics, and memory-bounded key filtering in `GraphMatchExec` hash joins and `NodeColumnLookupExec`.
  4. Extended property pruning across `AdjacencyExpandExec`, `SeqNodeScan`, `IndexNode*`, `HashJoinExec`, `NodeColumnLookupExec`, and `ShortestPathExec`.
  5. Operator-scoped `QueryMemoryAccount` reuse eliminating per-batch `QueryMemoryLedgerState.accounts` growth.
  6. Reduced intermediate materialization in blocking/procedure operators (`DistinctExec`, `AggregateExec` distinct aggregates, `ShortestPathExec`, `ThreadRepairStatsExec`, `HostScoringExec`).
  7. Run-level string/schema dictionary encoding for `SpillWriter` / `SpillReader`.
  8. Late materialization of deferred `RETURN`-only payload properties above `TopNExec` and `LimitExec`.
  9. Order-aware $O(1)$-memory streaming `DistinctExec` and streaming `AggregateExec`.
  10. Opt-in `StreamDelivery::Incremental` streaming delivery on `DatabaseReadTransaction` and `EmbeddedStoreHandle`.
- **Phase 2 (prospective architectural follow-ups; not implemented by this PR)**:
  - Migrating general multi-hop Cypher execution from row-wise `Binding` (`BTreeMap<String, Value>`) to columnar `ColumnarBatch` + morsel-driven parallelism (see [`VECTORIZED_MORSEL_EXECUTION_SPEC.md`](VECTORIZED_MORSEL_EXECUTION_SPEC.md) and [`ZERO_COPY_COLUMNAR_INTERCHANGE_SPEC.md`](ZERO_COPY_COLUMNAR_INTERCHANGE_SPEC.md)).
  - Connecting `graph_columnar_shadow_checkpoint` (`crates/storage/src/store/graph_columnar_shadow.rs`) to the canonical graph read path with MVCC delta merging and full storage qualification.

---

## 2. Baseline Audit Anchors (`f834b84a8`)

| Area | Baseline Source Anchor | Observed Bottleneck |
| --- | --- | --- |
| `ProjectExec` dead slots | `crates/executor/src/transform.rs:240-247, 294-301` | Retains all `binding.nodes` and `binding.relationships` downstream into `DistinctExec`, `SortExec`, `TopNExec`, and spill files even when no upstream operator reads them. |
| Variable-length trails | `crates/executor/src/traversal.rs:1061` | `visit_bounded_expand_trails` calls `visit_ordered_adjacent_relationships_with_allocation`, decoding full `RelRecord` property maps at every intermediate hop despite only needing `(RelId, NodeId)`. |
| `GraphMatchExec` hash join | `crates/executor/src/graph_match/hash_join.rs:338-352, 460-484` | Deep-clones every `NodeRecord`/`RelRecord` per match instead of `GraphSlots::extend_shared`; clones `row.values` twice; clones owned probe rows; maintains an unspillable `keys: HashSet<u64>`. |
| `NodeColumnLookupExec` | `crates/executor/src/scan.rs:1848-1850` | Clones full `NodeRecord` per fan-out row instead of sharing `Arc<NodeRecord>`. |
| Property pruning scope | `crates/optimizer-graph/src/graph/match_reads.rs:249-289`, `crates/executor/src/traversal.rs:405, 255` | Only `GraphMatchExec` and single-node `NodeProjectionScanExec` prune properties; `AdjacencyExpandExec`, `SeqNodeScan`, `IndexNode*`, `HashJoinExec`, `NodeColumnLookupExec`, and `ShortestPathExec` decode full records. |
| Per-batch ledger account growth | `crates/executor/src/memory_ledger.rs:286-311`, `transform.rs:149-160, 561-585`, `batch/scan.rs:609-622`, `transform/scoring.rs:212-228` | Streaming operators allocate a fresh `TransformBatchBuilder` / `QueryMemoryAccount` inside each batch callback while `QueryMemoryLedgerState.accounts` is append-only (`Theta(batches)` growth). |
| Blocking operator materialization | `blocking/distinct.rs:89-105, 221-288`, `blocking/aggregate.rs:891-961`, `traversal.rs:145-203, 1447-1525`, `transform/host_scoring.rs:77-176` | `DistinctExec` stores full `BTreeMap` `Binding`s and copies `entries` into `selected`; `AggregateExec` buffers raw rows for `DISTINCT` aggregates; `ShortestPathExec` and `ThreadRepairStatsExec` double-materialize `Vec<Binding>`; `HostScoringExec` upfront-reserves `max_candidate_rows`. |
| Spill encoding | `crates/executor/src/spill.rs:791-813` | Writes full UTF-8 column/variable/property names on every spilled row. |
| Late materialization | `crates/optimizer-graph/src/graph/match_reads.rs:172-259`, `crates/executor/src/blocking/sort.rs:299-430` | Wide `RETURN`-only properties are fetched before `TopNExec`/`LimitExec` and retained in the Top-N heap / spill runs. |
| Ordered streaming ops | `crates/optimizer-graph/src/graph/properties/ordering.rs`, `blocking/distinct.rs`, `blocking/aggregate.rs` | Ordered inputs elide `SortExec` but never drive $O(1)$-memory streaming `DistinctExec` or `AggregateExec`. |
| Sync streaming API delivery | `crates/executor/src/result_delivery.rs:44-53`, `src/api/read.rs:280-361`, `src/embedded_store/handle.rs:1829-1869` | Sync streaming entrypoints hardcode `StreamDelivery::Validated`; under default `max_read_result_payload_bytes = Some(64 MiB)` they always enter `DeferredUntilValidated` and buffer all rows before invoking the callback. |

---

## 3. Normative Design & Invariants (Phase 1)

### 3.1 Plan-Level Read Memory Annotations (`crates/executor/src/plan_analysis.rs`)

To preserve full backward compatibility with `hawdb_plan_cypher::PhysicalPlan` enum variants (which are re-exported through `hawdb::optimizer::PhysicalPlan` and matched by plan-cache/explain/external tests), read-only liveness, property demand, late-materialization split points, and guaranteed-ordering annotations **MUST** be computed in a single lightweight top-down/bottom-up analysis pass over `&PhysicalPlan` at batch execution entry (`execute_prepared_binding_batches_in_scope`) and carried inside `BatchExecutionContext`.

- Annotations are keyed by `&PhysicalPlan` pointer identity (`plan as *const PhysicalPlan as usize`) for the immutable borrowed plan tree of a single execution.
- Because `PhysicalPlan` is immutable during execution, pointer keys are unique and stable across the execution scope.
- Analysis **MUST** be conservative: whenever an unrecognized operator, whole-entity reference (`RETURN n`, `n = m`, `collect(n)`, `n IN list`, path expression), or ambiguous alias is encountered, the analysis **MUST** fall back to retaining all graph slots / reading full records / disabling late materialization or ordered streaming.

### 3.2 Dead Graph-Slot Pruning in `ProjectExec`

- For every `ProjectExec` node where the root plan delivers values only (no graph slots read outside the plan), the analysis computes the exact set of graph node variables (`live_nodes`) and relationship variables (`live_relationships`) still referenced by any operator above that `ProjectExec`.
- A terminal `RETURN` `ProjectExec` (with only `DistinctExec`, `SortExec` on projected columns, `TopNExec` on projected columns, or `LimitExec` above it) has `live_nodes = ∅` and `live_relationships = ∅`.
- When emitting a projected `Binding`:
  - If `live_nodes` is empty, `Binding.nodes` **MUST** be `GraphSlots::new()` (0 bytes).
  - If `live_relationships` is empty, `Binding.relationships` **MUST** be `GraphSlots::new()` (0 bytes).
  - Otherwise, only variables in `live_nodes` / `live_relationships` are retained via `GraphSlots::retain_keys` (preserving `Arc` sharing for surviving records).
- `ProjectExec` **MUST** drop dead slots *before* computing `binding_memory_bytes` and emitting to downstream `DistinctExec`, `SortExec`, `TopNExec`, or `SpillWriter`.

### 3.3 ID-Only Variable-Length Trail Traversal

- `visit_bounded_expand_trails` (`crates/executor/src/traversal.rs`) **MUST** traverse adjacent edges using `store.visit_ordered_adjacency_entries_with_allocation(...)` (16-byte `OrderedAdjacencyEntry { neighbor_id, relationship_id }`) whenever `rel_properties.is_empty()`.
- Full relationship record reads (`visit_ordered_adjacent_relationships_with_allocation`) **MUST** only be used if `rel_properties` is non-empty.
- Relationship isomorphism (`!trail.relationships.contains(&entry.relationship_id)` and `!excluded.contains(&entry.relationship_id)`), direction, rel-type filtering, `max_hops`, recursion depth cap (`MAX_STREAMING_EXPAND_RECURSION_DEPTH`), and graph budget accounting **MUST** remain identical.

### 3.4 Shared `GraphSlots` Ownership & Spill-Safe Key Filtering

1. **`GraphMatchExec` Hash Join (`crates/executor/src/graph_match/hash_join.rs`)**:
   - `JoinAdapter::visit_candidate` **MUST** merge `build.nodes` and `build.relationships` into `row` using `GraphSlots::extend_shared` instead of cloning individual `NodeRecord` / `RelRecord` values.
   - `JoinAdapter` **MUST** move `row` into the output batch (`output.push_owned(row)`) rather than cloning `row` via `self.append(&row)`.
   - `stream_hash_join` **MUST** iterate `for row in batch` by value when `optional` / probe consumption does not require borrowing, eliminating the unconditional `row.clone()` per probe row.
   - The fast-path build key set `keys: HashSet<u64>` **MUST** be memory-bounded: its bytes **MUST** be tracked against the operator budget, and once the build side spills (or `keys` would exceed a bounded fraction of `blocking_operator_bytes`), `keys` **MUST** be cleared and disabled (`Option<HashSet<u64>>` -> `None`) so probes fall back to `AdmittedHashJoin::probe` without unspillable memory growth.
2. **`NodeColumnLookupExec` (`crates/executor/src/scan.rs`)**:
   - `LookupMatch` **MUST** store `Arc<NodeRecord>` and bind matched records via `GraphSlots::insert_arc`, sharing one `NodeRecord` allocation across all fan-out rows matching the same key.

### 3.5 Extended Property Pruning Across Scan, Expand, Join, Lookup, and Shortest Path

- The read-plan demand analysis computes required properties (`Option<BTreeSet<String>>`, where `None` = full record) for every variable introduced by:
  - `SeqNodeScan` (when `required_properties` is `Some(props)`, uses `visit_projected_nodes_with_allocation`).
  - `IndexNodeSeek`, `IndexNodeMultiSeek`, `IndexNodeRangeSeek`, `IndexNodeCompositeSeek`, `IndexNodeCompositeRangeSeek`, `IndexNodeTextSeek`, `IndexNodeUnionSeek` (uses projected node lookup when `Some(props)`).
  - `AdjacencyExpandExec`: passes `target_properties: Option<&BTreeSet<String>>` and `rel_properties_projected: Option<&BTreeSet<String>>` to `visit_one_hop_relationships_with_context` and `visit_bounded_expand_targets`, using `projected_node_for_labels_owned_admitted` and `visit_ordered_projected_relationships_with_allocation` when available.
  - `NodeColumnLookupExec`: decodes only required properties of the target node when `Some(props)`.
  - `HashJoinExec`: propagates upstream demand from both join keys, downstream operators, and `FilterExec`/`ProjectExec` above into `left` and `right` children.
  - `ShortestPathExec`:
    - `find_node_by_id_property` **MUST** use a scalar index seek (`visit_nodes_by_property_with_allocation` when indexed) or projected node scan (`required_properties = {"id"}` + visibility predicate properties) instead of scanning full unprojected `NodeRecord`s.
    - Endpoint/path hydration in `ShortestPathExec` **MUST** respect `returns` (e.g., if `returns` contains only `ShortestPathProjection::Length`, do not hydrate intermediate node/relationship property maps at all).

### 3.6 Operator-Scoped `QueryMemoryAccount` Reuse

- `ProjectExec`, `LimitExec`, `AdjacencyExistsExec`, `ScoringRerankExec`, and `ScoringProgramExec` **MUST** allocate their `QueryMemoryAccount` / `TransformBatchBuilder` **once per operator invocation** (outside the per-batch closure) and reset/reuse them across batches rather than registering a new account in `QueryMemoryLedgerState.accounts` per batch.
- Memory accounting invariant: for a query streaming $B$ batches, `QueryMemoryLedgerState.accounts.len()` **MUST** be $O(\text{operators})$, independent of $B$.

### 3.7 Blocking & Procedure Operator Materialization Reductions

1. **`DistinctExec` (`crates/executor/src/blocking/distinct.rs`)**:
   - `DistinctEntry` **MUST** store schema-indexed `values: Vec<Value>` alongside `schema_id: usize`, `nodes`, and `relationships`, eliminating per-entry `BTreeMap<String, Value>` allocation and duplicate column-name `String` clones.
   - `DistinctOperator::finish` on the unspilled path **MUST** truncate and drain `self.entries` directly into output batches without allocating a duplicate `selected: Vec<(u64, Binding)>`.
   - `entry_bytes` accounting **MUST** charge actual compact `DistinctEntry` size (values + graph slots + bucket entry) rather than double-charging `binding_memory_bytes + distinct_binding_key_memory_bytes`.
2. **`AggregateExec` Non-Mergeable Grouped Path (`crates/executor/src/blocking/aggregate.rs`)**:
   - When all aggregate items in a grouped `AggregateExec` are `COUNT(DISTINCT ...)`, `SUM(DISTINCT ...)`, or `AVG(DISTINCT ...)` (or mixed with ordinary `COUNT`/`SUM`/`AVG`/`MIN`/`MAX`, with no `COLLECT`), the operator **MUST** deduplicate distinct inputs incrementally per group in memory before spilling (deduplicated partial distinct state), reducing memory and spill volume from $O(N_{\text{rows}})$ to $O(N_{\text{distinct}})$ on skewed/repetitive inputs.
   - `COLLECT(...)` preserves exact input encounter order and retains its existing buffered-row spill path.
3. **Standalone `ShortestPathExec` (`crates/executor/src/traversal.rs`, `batch/procedures.rs`)**:
   - **MUST** lazily enumerate paths from `SearchDag` via parent-chain DFS and emit `AccountedBindingBatch`es incrementally, obeying `ExecutionLimit` / `BatchControl::Stop` early termination instead of materializing all `paths: Vec<Vec<NodeId>>` and `output: Vec<Binding>` upfront.
4. **`ThreadRepairStatsExec` (`crates/executor/src/traversal.rs`, `batch/procedures.rs`)**:
   - After sorting `threads`, **MUST** stream batches directly from `threads.into_iter()` into `AccountedBindingBatch` instead of building a full `rows: Vec<Binding>` vector first.
5. **`HostScoringExec` (`crates/executor/src/transform/host_scoring.rs`)**:
   - **MUST NOT** pre-reserve `max_candidate_rows * size_of::<Binding>()` upfront on the first batch; it **MUST** reserve memory incrementally as `cohort.rows` actually grows (still enforcing the `max_candidate_rows` cap).

### 3.8 Run-Level Dictionary Encoding in `SpillWriter` / `SpillReader`

- `crates/executor/src/spill.rs` **MUST** support a run-level string dictionary (`SpillFormat::DictionaryV2`, backward-isolated to temporary query spill files, never persistent on-disk storage) where column names, graph variable names, and property keys are interned once per spill run and written as compact `u32` dictionary IDs on every spilled `Binding`.
- Spill readers decode the dictionary on demand per record batch with strict bounds checking and memory-ledger accounting.
- Persistent storage formats (`WAL`, checkpoints, snapshots, indexes) are completely unaffected.

### 3.9 Late Materialization Above `TopNExec` and `LimitExec`

- For plans shaped `ProjectExec -> [FilterExec?] -> (TopNExec | LimitExec) -> Subplan` OR `(TopNExec | LimitExec) -> ProjectExec -> Subplan` (the canonical Cypher `RETURN ... ORDER BY ... LIMIT` lowering where non-sort-key graph property/entity projections can be hoisted across `TopNExec`/`LimitExec` when `Subplan` produces native graph slots via `GraphMatchExec`, `AdjacencyExpandExec`, `SeqNodeScan`, or `IndexNode*`):
  - **Early demand** (pushed below `TopNExec` / `LimitExec`): only properties referenced by predicates inside `Subplan`, predicates below `TopNExec`/`LimitExec`, `TopNExec` sort keys, and non-deferrable projection expressions.
  - **Deferred demand** (hydrated right after `TopNExec` / `LimitExec` yields a surviving batch): properties (or whole entity records) referenced only by `ProjectExec` / operators *above* `TopNExec` / `LimitExec` or by hoisted non-sort-key `Property`/`Variable` projection items.
  - **Eligibility**: triggered only when `deferred` is non-empty, `Subplan` is read-only (guaranteed by `BatchPlanRef`), and the deferred variable is a native graph slot (`NodeRecord` / `RelRecord`) whose `NodeId` / `RelId` survives `TopNExec` / `LimitExec`.
  - **Hydration**: on each surviving row emitted by `TopNExec` / `LimitExec`, the executor fetches only the deferred properties from the same immutable `GraphExecutionRead` snapshot (`projected_node_for_labels_owned_admitted` / `projected_relationship_with_allocation` / full record if `Need::Whole`) and merges them into the surviving slot before downstream `ProjectExec` runs.
  - **Safety**: missing slots (from `OPTIONAL MATCH` NULL bindings) are skipped without error; memory ledger admission and `task_context.checkpoint()` apply to every hydrated record.

### 3.10 Order-Aware Streaming `DistinctExec` and `AggregateExec`

- **Streaming `DistinctExec`**:
  - When the input plan is guaranteed ordered by the full set of output value columns (e.g., `SortExec` / `TopNExec` covering all projected columns, or single-column `ProjectExec` over an ordered `IndexNodeRangeSeek` / `NodeProjectionScanExec(CompositeOrdered)` matching that column), `DistinctExec` **MUST** execute in $O(1)$-row memory by comparing each incoming row's values only against the immediately preceding emitted row's values and emitting unique rows immediately in batches.
- **Streaming `AggregateExec`**:
  - When `group_keys` is non-empty, `graph_keys` is `GraphGroupKeys::Values`, all aggregate items have $O(1)$ per-group state (no `COLLECT`, no `DISTINCT`, and no `Ranked` target), and the input plan is guaranteed ordered on all `group_keys` (e.g., `SortExec` / `TopNExec` whose prefix matches `group_keys` as a set, or ordered single-key index scan matching the sole group key), `AggregateExec` **MUST** execute as an $O(1)$-group streaming aggregator: accumulating only the current group key's `GroupAccumulator` and emitting its output row immediately when the group key changes (or at EOF), with zero cross-group hash table allocation.
  - Queries with `COUNT(DISTINCT)` / `SUM(DISTINCT)` / `AVG(DISTINCT)` / `COLLECT` / `Ranked` aggregates continue using the spillable grouped hash aggregate path so unbounded per-group inputs can spill cleanly.

### 3.11 Opt-In Incremental Streaming Delivery API

- Existing streaming entrypoints (`DatabaseReadTransaction::query_streaming`, `query_with_params_streaming`, `query_with_params_streaming_ref`, `query_with_params_streaming_context`, `query_request_streaming`, and `EmbeddedStoreHandle::read_query_with_params_streaming*`) **MUST** preserve `StreamDelivery::Validated` as their default so no existing caller experiences a behavioral or breaking change.
- Additive opt-in methods **MUST** be provided for hosts that want true end-to-end incremental row delivery under default `DatabaseConfig` payload limits (accepting that a late error or limit violation is surfaced after earlier rows were delivered to the callback):
  - `DatabaseReadTransaction::query_with_params_streaming_incremental` (owned `Row`)
  - `DatabaseReadTransaction::query_with_params_streaming_ref_incremental` (borrowed `RowRef<'row>`)
  - `EmbeddedStoreHandle::read_query_with_params_streaming_incremental` / `_context` (owned `Row` with runtime governor admission)
- Both `max_rows` and `max_payload_bytes` limits remain strictly enforced on every emitted row (fail-closed immediately on the violating row); only the pre-callback full-result buffering (`DeferredUntilValidated`) is bypassed in favor of `ReleasedAfterCall`.

---

## 4. Compatibility, Durability, and Binding Impact

- **Public Rust API**: Purely additive (`query_with_params_streaming_incremental`, `query_with_params_streaming_ref_incremental` on `DatabaseReadTransaction`; `read_query_with_params_streaming_incremental` and `_context` on `EmbeddedStoreHandle`). No existing struct fields, enum variants (`PhysicalPlan`), method signatures, error codes, or default behaviors are changed.
- **Bindings**: All binding families (`bindings/ffi`, `bindings/python`, `bindings/node`, `bindings/bun`, `bindings/go`, `bindings/swift`, `bindings/moonbit`, `bindings/compression-zstd`) are unaffected in ABI, exported types, signatures, wire/JSON envelopes, and runtime semantics.
- **Persistent storage & durability**: Zero changes to WAL, checkpoint, snapshot, or persistent index formats. Spill dictionary encoding applies strictly to ephemeral per-query spill temp files.

---

## 5. Verification Matrix

Every Phase 1 mechanism **MUST** have targeted unit/integration regression tests proving both correctness (exact result equivalence) and memory/streaming behavior:

1. **Dead graph-slot pruning**: `ProjectExec -> DistinctExec / TopNExec / SortExec` drops `nodes`/`relationships` and measurably reduces `blocking_operator_peak_bytes` on wide-property nodes.
2. **ID-only variable-length trails**: multi-hop `*1..3` over wide-property relationships executes with bounded memory and exact isomorphism semantics without decoding relationship properties.
3. **Shared `GraphSlots` join & lookup**: `GraphMatchExec` hash join and `NodeColumnLookupExec` preserve exact results (including `OPTIONAL MATCH`, residual predicates, and spilled hash join) with `Arc` sharing and bounded key-set fallback on spill.
4. **Extended property pruning**: `AdjacencyExpandExec`, `SeqNodeScan`, `IndexNodeSeek`, `NodeColumnLookupExec`, `HashJoinExec`, and `ShortestPathExec` decode only required properties on wide-property nodes/edges.
5. **Ledger account reuse**: streaming $N$ batches (e.g., 50+ batches) through `ProjectExec`, `LimitExec`, `AdjacencyExistsExec`, and `ScoringRerankExec` keeps `QueryMemoryLedger` account count constant ($O(\text{operators})$), not $O(N)$.
6. **Blocking & procedure reductions**: `DistinctExec` (in-memory & spilled), `AggregateExec` (`COUNT(DISTINCT)` with high duplication under tight `blocking_operator_bytes`), `ShortestPathExec` (with `LIMIT`), `ThreadRepairStatsExec`, and `HostScoringExec` (small cohort with large `max_candidate_rows`).
7. **Spill dictionary encoding**: round-trip `Binding` spill + merge compaction for `SortExec`, `DistinctExec`, `AggregateExec`, and `HashJoinExec` with reduced spilled byte volume.
8. **Late materialization**: `MATCH (a:Item)-[:REL]->(b:Item) ORDER BY b.score DESC LIMIT 5 RETURN a.body, b.body` with multi-KB `body` executes under tight `blocking_operator_bytes` where pre-TopN hydration would spill or fail, returning exact results (including `OPTIONAL MATCH` NULLs and whole-entity returns).
9. **Ordered streaming `DistinctExec` / `AggregateExec`**: ordered inputs produce exact results with $O(1)$ peak blocking memory (zero spill under tight `blocking_operator_bytes`).
10. **Incremental streaming API**: `query_with_params_streaming_ref_incremental` and `EmbeddedStoreHandle::read_query_with_params_streaming_incremental` invoke the consumer callback before query completion (`fully_streamed == true`) without `DeferredUntilValidated` buffering, while still enforcing row/payload caps.
