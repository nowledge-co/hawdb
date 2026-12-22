# Temporal Knowledge Graph Primitives

## 0. Status, Decision Boundary, and Epistemic Split

Status: **exploratory proposal**. This specification defines prospective,
strictly-additive engine contracts for temporal representation, temporal
filtering, edge-constrained multi-hop traversal, relationship search, and
branch delta inspection. It does not modify any active contract indexed in
[`README.md`](README.md), does not alter the Mem stable-release exclusion rules
in [`AGENTS.md`](../../AGENTS.md), and does not authorize production activation
until each delivery slice lands in its own pull request targeting `main` with
qualification evidence.

### Engine vs. host epistemic boundary

HawDB owns deterministic data-plane primitives that must execute inside scan,
index, traversal, and Top-K loops so hosts never starve candidate recall or
exceed row and payload budgets. The host or agent layer owns epistemic policy.

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ HOST / AGENT LAYER (Nowledge Mem, gardeners, extraction pipelines)         │
│  • Epistemic adjudication: supersedes / enriches / confirms / challenges / │
│    retracts                                                                │
│  • Entity resolution, alias curation, source-precedence hierarchies        │
│  • Conflict surfacing for late arrivals and multi-source clock skew        │
│  • Explicit review and promotion from agent/<uuid> branches to main        │
└───────────────────────────────┬────────────────────────────────────────────┘
                                │ Parameterized Cypher / SQL + ScoringProgram
                                │ + TypedSearchPredicateSet
┌───────────────────────────────▼────────────────────────────────────────────┐
│ HAWDB EMBEDDED ENGINE (deterministic data-plane primitives)                │
│  1. Native temporal inputs in ScoringProgram + zone-map pruning (P0.1)     │
│  2. Read-time stability-modulated decay + bounded transforms (P1.2)        │
│  3. Half-open [start, end) fuzzy-date bounds normalization (P2.2)          │
│  4. Typed temporal & open-interval search pushdown (P0.2)                  │
│  5. Per-hop edge WHERE, materialized path quantifiers, temporal            │
│     CALL project_graph predicates (P1.1)                                   │
│  6. Opt-in relationship search projection + v2 edge changefeed (P1.3)      │
│  7. Read-only branch delta inspection via system.branch_changes (P2.1)     │
└────────────────────────────────────────────────────────────────────────────┘
```

### Owned primitives

| ID | Capability | Why it belongs in HawDB |
| --- | --- | --- |
| P0.1 | Native `DateTime`/`LocalDateTime`/`Date` inputs in `ScoringProgram` and per-tag temporal zone maps | Avoids silent missing-feature ranking and lets segment scans prune cold time blocks |
| P0.2 | Typed timestamp and open-interval overlap pushdown in `hawdb-search` and Filtered DiskANN | Post-filtering lexical/ANN Top-K returns empty or stale sets for historical `as-of` queries |
| P1.1 | Quantified per-hop edge `WHERE`, opt-in materialized path quantifiers, and temporal `CALL project_graph` predicates | Post-filtering `shortestPath` or bounded expansions drops valid paths when shorter structural paths are expired |
| P1.2 | Stability-modulated half-life and bounded term transforms in `ScoringProgram` | Evaluates ACT-R/FSRS-style recency and reinforcement at query time without WAL-heavy cached score rewrites |
| P1.3 | Additive relationship search projection with optional v2 edge changefeed and dual-endpoint scope recheck | Recalls temporal fact edges directly on the same pinned snapshot as node and lexical retrieval |
| P2.1 | Read-only `system.branch_changes` net-delta inspection | Lets verifier agents review staged CoW branch edits before writing promoted facts to `main` |
| P2.2 | Half-open `[start, end)` fuzzy-date bounds normalization | Replaces imprecise point dates paired with string precision tags with range-indexable intervals |

### Explicit non-goals

- **No engine-managed SQL:2011 `SYSTEM_TIME` or unbounded MVCC history:**
  `VersionIndex` (`crates/storage/src/version.rs`) stores conflict stamps, not
  historical values (see [`MVCC_COW_EVOLUTION_SPEC.md`](MVCC_COW_EVOLUTION_SPEC.md)).
  Retaining every overwrite forever bloats embedded storage and defeats
  checkpoint compaction; bitemporal histories belong in `strict_append` logs or
  explicit fact/episode edges carrying `(recorded_at, valid_from, valid_to, retracted_at)`.
- **No automatic branch 3-way merge:** Per
  [`BRANCHING_STORAGE_SPEC.md`](BRANCHING_STORAGE_SPEC.md), branches record
  lineage and isolate writes; HawDB MUST NOT auto-merge contradictory claims.
- **No in-storage last-writer-wins bitemporal fold:** Late arrivals, clock skew,
  and retractions require host-defined source precedence and distinct event
  semantics. HLC registers apply only to same-fact replica sync under
  [`HAWDB_CRDT_REPLICATION_SPEC.md`](HAWDB_CRDT_REPLICATION_SPEC.md).

---

## 1. Strict Additive Compatibility and Binding Contract

Every capability in this specification MUST be delivered as strictly additive
APIs and optional format extensions.

### Rust public surface

Existing non-`#[non_exhaustive]` public enums and public-field structs MUST
remain source-, exhaustiveness-, and pattern-match-compatible:

| Existing symbol | Location | Compatibility rule |
| --- | --- | --- |
| `ScoreFeature`, `ScoringSpec`, `ScoringTerm`, `DecayTerm` | [`crates/core/src/graph_rag/scoring.rs`](../../crates/core/src/graph_rag/scoring.rs) | MUST NOT add enum variants or struct fields |
| `ScoringFeatureSource` | [`crates/core/src/graph_rag/scoring.rs`](../../crates/core/src/graph_rag/scoring.rs) | New methods MUST carry default implementations delegating to existing methods |
| `ScoringProgram` | [`crates/core/src/graph_rag/scoring_program.rs`](../../crates/core/src/graph_rag/scoring_program.rs) | Fields are private; extend via additive builder methods and private shape fields |
| `SearchProjectionKind` | [`crates/search/src/lib.rs`](../../crates/search/src/lib.rs) | MUST remain the existing 6 variants; `hawdb_lightning_initial_import_required_search_projection_kinds()` in [`crates/bootstrap/src/lib.rs`](../../crates/bootstrap/src/lib.rs) stays unchanged |
| `ProjectionSourceScope` | [`src/api/dependency_read/full_source.rs`](../../src/api/dependency_read/full_source.rs) | MUST NOT add variants; introduce an additive `ProjectionDomainSpec` struct and `SearchProjectionDefinition::from_domains` constructor |
| `SearchScalarValue`, `SearchPredicateOp`, `SearchPredicateSet` | [`crates/optimizer-predicate/src/predicate.rs`](../../crates/optimizer-predicate/src/predicate.rs) | MUST remain unchanged; introduce parallel `TypedSearch*` types |
| `SearchDocument`, `SearchQueryOptions`, `SearchCandidateRequest` | [`crates/search/src/lib.rs`](../../crates/search/src/lib.rs) | Keep existing `metadata_filters: BTreeMap<String, String>` fields and behavior intact; attach typed predicates through an additive optional field/builder |
| `system.search_projection_changefeed` | `crates/system-sql/src/lib.rs` | Preserve existing column names, order, and arity; expose relationship feed state via a separate `system.search_projection_relationship_changefeed` view |

### Language and native bindings

All nine binding packages (`bindings/ffi`, `bindings/python`, `bindings/node`,
`bindings/bun`, `bindings/go`, `bindings/swift`, `bindings/android`,
`bindings/moonbit`, and `bindings/compression-zstd`) MUST keep existing C ABI
symbol names, struct
layouts, MoonBit `pub(all) struct` fields, error codes, and public signatures
unchanged.

- Cypher queries (temporal `bounds(...)`, per-hop `WHERE`, materialized path
  quantifiers, temporal `CALL project_graph`), SQL (`system.branch_changes`,
  `system.search_projection_relationship_changefeed`), and existing single-key
  tagged temporal JSON envelopes (`{"$date": ...}`, `{"$localtime": ...}`,
  `{"$localdatetime": ...}`, `{"$datetime": ...}`, `{"$duration": ...}` per
  [`../CYPHER_TEMPORAL.md`](../CYPHER_TEMPORAL.md)) MUST flow through existing
  parameterized query entrypoints without binding changes.
- Any later host-facing FFI/SDK wrapper for `ScoringProgram` builders or
  `TypedSearchPredicateSet` MUST use additive functions or optional arguments
  and record explicit per-binding compatibility verification in its PR body.

### Persistent format compatibility

- Databases that do not enable v2 temporal zone-map sidecars, v2 search numeric
  metadata columns, or relationship changefeed capture MUST continue emitting
  v1-compatible WAL records and checkpoints.
- Optional v2 artifacts or sections MUST carry explicit format tags, exact byte
  lengths, CRC32C, and SHA-256 bindings inside the manifest closure. Readers
  MUST fail closed on unknown tags, truncated frames, or checksum mismatches
  and MUST NOT reinterpret an incompatible artifact as v1 or recreate empty
  state.
- `CALL project_graph` V3 predicate persistence MUST retain V1 and V2 read
  compatibility.

---

## 2. Unified Temporal Values in `ScoringProgram` and Segment Zone Maps (P0.1)

### Current gap

`BindingScoreFeatures::timestamp_millis`
([`crates/executor/src/scoring.rs`](../../crates/executor/src/scoring.rs))
accepts only nonnegative `Value::Int` epoch milliseconds. Native
`Value::DateTime`, `Value::LocalDateTime`, and `Value::Date` are treated as
missing features. Existing Mem fixtures also mix `i64` epoch seconds
(`event_start`) and `i64` epoch nanoseconds (`CURRENT_TIMESTAMP()`). Columnar
and segment scans currently skip zone maps for temporal value tags 11–14
([`../CYPHER_TEMPORAL.md`](../CYPHER_TEMPORAL.md)).

### Additive `ScoringFeatureSource` contract

Define a `Copy` integer-unit descriptor in `hawdb-core::graph_rag`:

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum TimestampIntUnit {
    #[default]
    Millis,
    Seconds,
    Nanos,
}
```

Add a default-implemented method to `ScoringFeatureSource`
([`../../crates/core/src/graph_rag/scoring.rs`](../../crates/core/src/graph_rag/scoring.rs)):

```rust
fn timestamp_instant_millis(
    &self,
    property: &str,
    int_unit: Option<TimestampIntUnit>,
) -> Option<i64> {
    let _ = int_unit;
    self.timestamp_millis(property)
        .and_then(|millis| i64::try_from(millis).ok())
}
```

All existing `ScoringFeatureSource` implementations continue to compile and
behave identically without modification.

Configure per-property integer units on `ScoringProgram` via an additive
builder:

- `ScoringProgram::with_int_timestamp_unit(self, property: impl Into<String>, unit: TimestampIntUnit) -> Result<Self, ScoringProgramBuildError>`
- Unconfigured properties pass `int_unit = None` to `timestamp_instant_millis`,
  retaining the default nonnegative millisecond behavior for `Value::Int` while
  resolving native temporal values (see
  [`../SCORING_RERANK_EXECUTION.md`](../SCORING_RERANK_EXECUTION.md)).
- `ScoringProgramShape` includes the ordered list of `(property, TimestampIntUnit)`
  overrides so programs with different unit interpretations never collide in
  the plan cache.

### Resolution rules in `BindingScoreFeatures`

| `Value` variant | Resolution to signed UTC epoch milliseconds (`i64`) |
| --- | --- |
| `Value::DateTime(dt)` | `dt.unix_timestamp_nanos().div_euclid(1_000_000) as i64` via `hawdb_core::temporal::instant_epoch_millis` (all `large-dates` civil dates fit within `i64` milliseconds) |
| `Value::LocalDateTime(ldt)` | Assume UTC (`ldt.assume_utc()`), matching statement-clock UTC rules in [`../CYPHER_TEMPORAL.md`](../CYPHER_TEMPORAL.md), then apply the `DateTime` rule |
| `Value::Date(d)` | `d.midnight().assume_utc()`, then apply the `DateTime` rule |
| `Value::Int(v)` with `None` (unconfigured) | `(*v >= 0).then_some(*v)` (retains legacy nonnegative millisecond contract) |
| `Value::Int(v)` with `Some(Millis)` | `Some(*v)` (accepts signed pre-1970 timestamps) |
| `Value::Int(v)` with `Seconds` | `v.checked_mul(1_000)` |
| `Value::Int(v)` with `Nanos` | `Some(v.div_euclid(1_000_000))` |
| `Value::Float`, `String`, `Bool`, `Duration`, `LocalTime`, `Null`, overflow | `None` (reported as missing feature) |

Age calculation against `reference_time_millis: u64` MUST use widened signed
arithmetic:

```rust
let age_ms = (i128::from(reference_time_millis) - i128::from(instant_ms)).max(0);
```

Pre-1970 historical timestamps therefore produce a positive age and decay
monotonically instead of failing `u64::try_from`. Future instants
(`instant_ms > reference_time_millis`) retain `age_ms = 0` and decay factor
`1.0`. The legacy `ScoringSpec::evaluate` and unconfigured `Millis` path MUST
retain existing semantics when `Value::Int` is negative unless the caller opts
into native/signed evaluation through `ScoringProgram`.

### Per-tag temporal segment zone maps

Segment and block min/max synopses track temporal values **per distinct tag**
using canonical binary payloads from [`../CYPHER_TEMPORAL.md`](../CYPHER_TEMPORAL.md):

| Temporal tag | Synopsis key | Cross-tag pruning |
| --- | --- | --- |
| `Date` (tag 11) | `i32` CE-days | NEVER prune against other tags |
| `LocalTime` (tag 12) | `u64` nanoseconds of day | NEVER prune against other tags |
| `LocalDateTime` (tag 13) | `(i32 CE-days, u64 nanos)` | NEVER prune against other tags |
| `DateTime` (tag 14) | UTC instant `(i32 CE-days, u64 nanos)` | NEVER prune against other tags |
| `Duration` (tag 15) | Not indexed | NEVER generate zone-map bounds |

A block with mixed temporal tags (or non-temporal values alongside temporal
values) MUST mark the synopsis entry absent/non-prunable for the affected
predicate kind, or keep independent per-tag bounds with explicit mixed-kind
tracking so false skips are impossible.

**Normative `DateTime` offset boundary rule:** Because `Value::cmp` orders
equal UTC instants by fixed UTC offset ([`../CYPHER_TEMPORAL.md`](../CYPHER_TEMPORAL.md)),
a `DateTime` zone map stores UTC instants only and **MUST NOT** prune a block
when `block.max_utc == query.utc` or `block.min_utc == query.utc`:

- Prune for `prop > query` or `prop >= query` ONLY when `block.max_utc < query.utc`.
- Prune for `prop < query` or `prop <= query` ONLY when `block.min_utc > query.utc`.
- Prune for `prop = query` ONLY when `block.max_utc < query.utc || block.min_utc > query.utc`.
- Boundary blocks (`min_utc <= query.utc <= max_utc`) MUST always be decoded
  and evaluated by the exact residual predicate.

---

## 3. Stability-Modulated Decay and Bounded Feature Transforms (P1.2)

To express ACT-R / FSRS-style multi-factor scoring (recency, frequency
reinforcement, importance floor, engagement feedback) purely at read time over
canonical node properties — without WAL-amplifying background updates to
`decay_score_cached` — `ScoringProgram` gains two additive, private-field
extensions.

### Term transforms (`TermTransform`)

```rust
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TermTransform {
    Identity,
    /// `(1.0 + x).ln()`. Fails with `NonFiniteScore` if `x < 0.0` or non-finite.
    Log1p,
    /// `x / (x + pivot)` for finite `pivot > 0.0`. Fails if `x < 0.0` or non-finite.
    Saturating { pivot: f64 },
    /// Clamps finite `x` to `[min, max]`, where `min <= max` and both are finite.
    Clamp { min: f64, max: f64 },
}
```

Attached via:

- `ScoringProgram::with_term_transform(self, term_index: usize, transform: TermTransform) -> Result<Self, ScoringProgramBuildError>`

Validation rejects out-of-bounds `term_index`, non-finite bounds, `pivot <= 0.0`,
and `min > max`. Negative inputs to `Log1p` or `Saturating` MUST fail closed
with `ScoringProgramError::NonFiniteScore` (never silently clamp negative
evidence into zero).

### Decay stability modulation (`StabilityModulator`)

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct StabilityModulator {
    pub stability_property: String,
    pub transform: TermTransform,
    pub gain: f64,
    pub min_scale: f64,
    pub max_scale: f64,
}
```

Attached via:

- `ScoringProgram::with_decay_stability(self, decay_index: usize, modulator: StabilityModulator) -> Result<Self, ScoringProgramBuildError>`

Validation requires out-of-bounds-checked `decay_index`, nonempty
`stability_property`, valid `modulator.transform`, finite `gain >= 0.0`, and
finite `0.0 < min_scale <= max_scale`.

Evaluation formula for `decay[i]`:

```text
unscaled = 1.0 + gain * transform(stability_prop)   // non-finite fails closed
scale = unscaled.clamp(min_scale, max_scale)
effective_half_life = base_half_life * scale        // non-positive/non-finite fails closed
decay_factor = 0.5_f64.powf(age / effective_half_life).clamp(min_factor, 1.0)
```

If `stability_prop` is non-finite or fails its transform domain, or if
`unscaled` or `effective_half_life` is non-finite (or `effective_half_life <= 0.0`),
evaluation fails with `ScoringProgramError::NonFiniteScore`.

Missing `stability_property` obeys the program's `MissingScoringFeature`
policy:

- `Reject`: fails the entire scored request with
  `ScoringProgramError::MissingFeature(ScoreFeature::NodeProperty(stability_property))`.
- `Neutral`: uses `scale = 1.0` (unmodulated `base_half_life`) and records the
  missing feature in `ScoringEvaluation::missing_features`.

### Plan-cache and zero-allocation invariants

- `ScoringProgramShape` records transform **discriminant kinds** (`Identity`,
  `Log1p`, `Saturating`, `Clamp`) and `(decay_index, stability_property,
  transform_kind)` entries. `term_transforms` normalizes away `Identity`
  entries (matching unconfigured state), while `decay_stabilities` retains
  `Identity` entries because the modulator itself changes decay semantics. It
  **MUST NOT** include numeric coefficients (`pivot`, `min`, `max`, `gain`,
  `min_scale`, `max_scale`).
- `ScoringProgram::neutral_template()` replaces numeric transform/modulator
  coefficients with canonical constants (`pivot = 1.0`, `min = 0.0`,
  `max = 1.0`, `gain = 1.0`, `min_scale = 1.0`, `max_scale = 1.0`). Cached
  physical templates rebind live coefficients per execution without invalidating
  the cached plan.
- `evaluate_score` MUST perform zero heap allocations per candidate and MUST
  match `evaluate(...).combined_score` bit-for-bit (`f64::to_bits`).

---

## 4. Half-Open Fuzzy-Date Bounds `[start, end)` (P2.2)

### Problem

Mem fixtures currently store partial historical dates as point strings paired
with a precision label (for example `entity_created: '2024-01-01'` and
`temporal_precision: 'year'`). Range comparisons over point-collapsed dates
produce false positives and false negatives for interval overlap queries.

### Rust API (`hawdb-core::temporal`)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TemporalPrecision {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalBounds<T> {
    pub start: T,
    pub end: T,
    pub precision: TemporalPrecision,
}
```

Invariant: every returned `TemporalBounds<T>` MUST satisfy `start < end`,
representing the canonical half-open interval `[start, end)`.

Constructors:

- `parse_date_bounds(input: &str) -> TemporalResult<TemporalBounds<Date>>`
- `parse_datetime_bounds(input: &str, default_offset: UtcOffset) -> TemporalResult<TemporalBounds<OffsetDateTime>>`

Canonical examples (UTC default offset unless input carries an explicit offset):

| Input | Precision | Half-open `[start, end)` |
| --- | --- | --- |
| `'2024'` | `Year` | `[2024-01-01T00:00:00Z, 2025-01-01T00:00:00Z)` |
| `'2024-Q3'` | `Quarter` | `[2024-07-01T00:00:00Z, 2024-10-01T00:00:00Z)` |
| `'2024-02'` | `Month` | `[2024-02-01T00:00:00Z, 2024-03-01T00:00:00Z)` (leap-year aware) |
| `'2024-W30'` | `Week` | ISO Monday `00:00:00Z` to following Monday `00:00:00Z` |
| `'2024-07-15'` | `Day` | `[2024-07-15T00:00:00Z, 2024-07-16T00:00:00Z)` |
| `'2024-07-15T14:30Z'` | `Minute` | `[2024-07-15T14:30:00Z, 2024-07-15T14:31:00Z)` |
| `'2024-07-15T14:30:05.123456789Z'` | `Nanosecond` | `[t, t + 1ns)` |

Boundary rules:

- Inputs whose exclusive `end` would overflow year `+999999` (or UTC instant
  representation limits) MUST return `Err(TemporalError)` rather than saturating
  or wrapping.
- `parse_date_bounds` rejects sub-day precision inputs with `TemporalError`.
- Existing point parsers (`parse_date`, `parse_datetime`) remain unchanged.

### Cypher functions and constant folding

Add scalar functions in `crates/cypher` and `crates/expression`:

- `date.bounds(x)` -> `Value::Map({"start": Value::Date, "end": Value::Date, "precision": Value::String})`
- `datetime.bounds(x[, timezone])` -> `Value::Map({"start": Value::DateTime, "end": Value::DateTime, "precision": Value::String})`

`precision` values are lowercase ASCII strings matching the variant names
(`"year"`, `"quarter"`, `"month"`, `"week"`, `"day"`, `"hour"`, `"minute"`,
`"second"`, `"millisecond"`, `"microsecond"`, `"nanosecond"`). `NULL` input
returns `NULL`.

**Constant-folding rule:** In `WHERE`, when the arguments to
`date.bounds(x).start` / `.end` or `datetime.bounds(x[, tz]).start` / `.end`
are all literals or query parameters, planning folds the expression into a
native `PropertyCompare` constant so existing `CREATE RANGE INDEX` seeks and
per-tag temporal zone maps apply automatically. As documented in
[`../CYPHER_TEMPORAL.md`](../CYPHER_TEMPORAL.md), parameter-folded plans cache
per exact parameter value; latency-critical hot routes SHOULD pass precomputed
`$q_start` and `$q_end` temporal parameters instead.

---

## 5. Typed Temporal and Open-Interval Overlap Pushdown in `hawdb-search` (P0.2)

### Problem

`SearchScalarValue`
([`../../crates/optimizer-predicate/src/predicate.rs`](../../crates/optimizer-predicate/src/predicate.rs))
models only `String` and `Enum`, and `SearchPredicateSet` is a flat conjunction
that cannot express open-ended validity intervals
(`valid_from <= $t AND (valid_to IS NULL OR valid_to > $t)`) or bitemporal
`known_at R, valid_at T` checks before lexical/ANN Top-K trimming.

### Additive predicate IR (`hawdb-optimizer-predicate`)

Leave `SearchScalarValue`, `SearchPredicateOp`, `SearchPredicate`, and
`SearchPredicateSet` untouched. Add:

```rust
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypedSearchValue {
    Int64(i64),
    TimestampMillis(i64),
    Bool(bool),
    String(String),
    Enum(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum IntervalBoundMode {
    /// [start, end)
    #[default]
    HalfOpen,
    /// [start, end]
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum MissingStartPolicy {
    /// Documents without start_field do not match.
    #[default]
    Exclude,
    /// Missing start_field represents -infinity.
    Unbounded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedScalarOp {
    Eq(TypedSearchValue),
    Ne(TypedSearchValue),
    In(BTreeSet<TypedSearchValue>),
    NotIn(BTreeSet<TypedSearchValue>),
    Gt(TypedSearchValue),
    Gte(TypedSearchValue),
    Lt(TypedSearchValue),
    Lte(TypedSearchValue),
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedSearchPredicate {
    Scalar {
        field: SearchFieldRef,
        op: TypedScalarOp,
    },
    IntervalOverlaps {
        start_field: SearchFieldRef,
        end_field: SearchFieldRef,
        query_start: Option<i64>,
        query_end: Option<i64>,
        mode: IntervalBoundMode,
        missing_start: MissingStartPolicy,
    },
    BitemporalAsOf {
        recorded_field: SearchFieldRef,
        retracted_field: Option<SearchFieldRef>,
        valid_start_field: SearchFieldRef,
        valid_end_field: SearchFieldRef,
        known_at_millis: i64,
        valid_at_millis: i64,
        mode: IntervalBoundMode,
    },
}
```

### Exact match semantics

1. **`IntervalOverlaps`:**
   - Missing/NULL `start_field`: non-match under `Exclude`; treated as `-∞` under
     `Unbounded`.
   - Missing/NULL `end_field`: treated as `+∞` (open-ended ongoing interval).
   - Malformed stored value (unparseable non-null string or wrong type):
     fails closed as **non-match** and increments
     `malformed_typed_metadata_count` in `SearchPredicatePushdownReport`.
   - **Half-open `[doc_start, doc_end)` vs `[query_start, query_end)`:**
     - If both `query_start` and `query_end` are `Some` and
       `query_start >= query_end`, normalize the predicate set to
       `unsatisfiable` before scanning.
     - Matches iff `(query_end.is_none() || doc_start < query_end)` AND
       `(doc_end.is_none() || query_start.is_none() || doc_end > query_start)`.
   - **Closed `[doc_start, doc_end]` vs `[query_start, query_end]`:**
     - If `query_start > query_end`, normalize to `unsatisfiable`.
     - Matches iff `(query_end.is_none() || doc_start <= query_end)` AND
       `(doc_end.is_none() || query_start.is_none() || doc_end >= query_start)`.
   - Degenerate document intervals (`doc_start > doc_end`, or `doc_start == doc_end`
     in `HalfOpen`) MUST NOT match.

2. **`BitemporalAsOf`:**
   - Evaluates the two axes in order (matching the bitemporal definition:
     *known-at R* gates visibility before *valid-at T*):
     1. `recorded_field <= known_at_millis` (missing/malformed fails closed);
     2. if `retracted_field` is `Some(f)`: `f IS NULL OR f > known_at_millis`;
     3. valid interval `[valid_start_field, valid_end_field]` contains
        `valid_at_millis` using `mode` (`HalfOpen`: `start <= T && (end IS NULL || T < end)`;
        `Closed`: `start <= T && (end IS NULL || T <= end)`).

3. **Composition with existing filters and ACL:**
   - Attach via additive `.with_typed_predicates(TypedSearchPredicateSet)` on
     `SearchQueryOptions` and `SearchCandidateRequest`.
   - Effective filter = `AccessControl` scope **AND** `metadata_filters` **AND**
     `typed_predicates`. `typed_predicates` MUST NOT weaken, shadow, or override
     mandatory `AccessControl` fields (`space_id`, `tenant_id`, `workspace_id`,
     `visibility`).

### Segment synopsis (optional v2) and legacy v1 fallback

- **Optional v2 typed metadata sidecar block** per search segment stores, for
  each declared numeric/timestamp field: `(min_val: i64, max_val: i64,
  has_null: bool, has_malformed: bool, non_null_count: u32)`.
  - Segment pruning skips the entire segment before postings or vector-graph I/O
    when `IntervalOverlaps` is provably disjoint:
    - `missing_start == Exclude && !start.has_null && start.min_val >= query_end` (`HalfOpen`; `>` for `Closed`); or
    - `!end.has_null && end.max_val <= query_start` (`HalfOpen`; `<` for `Closed`).
    - When `non_null_count == 0` and `missing_start == Exclude`, prune the
      segment immediately.
- **v1 fallback:** Segments without the v2 sidecar remain readable without
  migration. Evaluation parses canonical ISO-8601 strings (for `TimestampMillis`)
  or base-10 integer strings (for `Int64`) from `SearchDocumentHeader.metadata`
  using the same fail-closed match rules.

### Filtered DiskANN integration

Per [`FILTERED_DISKANN_SPEC.md`](FILTERED_DISKANN_SPEC.md), the combined
`AccessControl AND metadata_filters AND typed_predicates` allowlist bitmap is
built **once per segment** before Vamana beam traversal. Rejected ordinals may
supply navigation links only and MUST NOT be hydrated or consume the result
window. Adaptive exact-scan switchover (`#1970`) and cross-segment distance
bounds (`#1918`) remain intact over the combined exact eligible domain.

---

## 6. Quantified Per-Hop Edge `WHERE`, Materialized Paths, and Temporal `project_graph` (P1.1)

### Current gap

`validate_bounded_relationship`
([`../../crates/plan-cypher/src/logical/pipeline.rs`](../../crates/plan-cypher/src/logical/pipeline.rs))
rejects relationship variables and relationship property patterns whenever the
hop range is not `1..1`. `bind_ordinary_pattern`
([`../../crates/plan-cypher/src/logical/pipeline/path.rs`](../../crates/plan-cypher/src/logical/pipeline/path.rs))
marks `p` as `BindingType::UnmaterializedPath`. `CALL project_graph` lacks `<`,
`<=`, `>`, `<>`, `IS NULL`, `IS NOT NULL`, open-end `OR`, and temporal
literals ([`../ARCHITECTURE.md`](../ARCHITECTURE.md)).

### Part A — Inline per-hop `WHERE` on bounded variable-length steps

Supported Cypher syntax:

```cypher
MATCH (a:Entity {id: $id})
      -[r:RELATES_TO|EVOLVES*1..3 WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->
      (b:Entity)
RETURN b.id
```

Contract rules:

- Hop bounds MUST be finite with `hi <= 256` (matching `MAX_SHORTEST_PATH_HOPS`
  in [`../SHORTEST_PATH_EXECUTION.md`](../SHORTEST_PATH_EXECUTION.md)).
  Unbounded `*` on non-`shortestPath` patterns remains rejected.
- Supports outgoing, incoming, and undirected directions, inline edge property
  maps `{key: value}`, and relationship-type disjunctions in read queries
  (mutations continue rejecting type disjunctions).
- **Scoping:**
  - Inside the bracket's `WHERE`, `r` is bound as `GraphEntityKind::Relationship`
    (the single candidate edge at the current hop). `startNode(r)` and
    `endNode(r)` refer to that edge's canonical stored source and target nodes
    regardless of traversal direction. Outer bound variables and `$params` are
    read-only in scope; rebinding or shadowing fails semantically.
  - Outside the bracket, `r` is bound as `BindingType::RelationshipList`.
- **Dead-slot pruning & streaming state:** If neither `r` nor `p` is referenced
  outside the `MATCH` clause, physical `Expand` MUST NOT materialize per-path
  `Vec<RelRecord>` lists. It retains only the `O(depth)` trail-visited `RelId`
  stack.
- **Execution (`crates/executor/src/traversal.rs`):**
  - Evaluates the compiled per-hop predicate inline on each candidate incident
    edge **before** target-node hydration (unless the predicate references
    endpoint properties or `startNode(r)`/`endNode(r)` properties) and
    **before** enqueueing/recursing to the next hop.
  - Preserves openCypher trail semantics (no repeated `RelId` in a path) and
    deterministic `(neighbor_id, rel_id)` ordered adjacency order.
  - Checks cancellation and charges `QueryMemoryLedger` per candidate edge;
    exceeding memory fails closed with no partial rows.

### Part B — Opt-in materialized paths and list quantifiers

When a bounded `MATCH p = (a)-[:T*lo..hi ...]->(b)` (`hi <= 256`) references `p`
via `relationships(p)`, `nodes(p)`, `length(p)`, or `properties(nodes(p), 'key')`,
`bind_ordinary_pattern` binds `p` as `BindingType::Path` instead of rejecting it
as `UnmaterializedPath`.

Add openCypher list quantifier predicates (`crates/cypher`, `crates/plan-cypher`,
`crates/expression`):

- `all(x IN list WHERE pred)`
- `any(x IN list WHERE pred)`
- `none(x IN list WHERE pred)`
- `single(x IN list WHERE pred)`

Semantics (aligned with [`../CYPHER_LIST_FUNCTIONS.md`](../CYPHER_LIST_FUNCTIONS.md)):

- Variable `x` MUST NOT shadow any variable or column already in scope
  (including enclosing comprehensions or quantifiers).
- A `NULL` list returns `NULL`. An empty list returns `true` for `all`/`none`
  and `false` for `any`/`single`.
- Three-valued openCypher `NULL` truth tables apply (short-circuiting allowed
  only when the final value is already determined: `false` for `all`, `true` for
  `any`/`none` falsification, two `true` elements for `single`).
- Iterations charge `MAX_LIST_EXPRESSION_WORK` (`10,000,000` work units/row) and
  respect `QueryMemoryLedger` and cancellation.

**Cascades pushdown rewrite (`crates/optimizer-graph`):**

```text
MATCH p = (a)-[:T*lo..hi]->(b) WHERE all(r IN relationships(p) WHERE P(r))
  ───► rewrite when P(r) reads only r, loop-invariant bindings, and $params ───►
MATCH p = (a)-[r:T*lo..hi WHERE P(r)]->(b)
  (demote p to unmaterialized O(depth) traversal if p has no remaining consumers)
```

Requirements for soundness:

- Apply ONLY when `P(r)` is pure (no side effects, no non-deterministic clock
  read changes across hops; statement clock is pinned per query) and does not
  depend on `nodes(p)` positions, `length(p)`, or another path element.
- Preserve three-valued logic: in `WHERE`, only rows evaluating to `true` pass,
  matching `all(...)` where any `NULL` or `false` edge rejects the path. For
  zero-hop matches (`min_hops = 0`), `relationships(p)` is empty, so `all(...)`
  is `true` and zero-hop paths MUST remain preserved under pushdown.
- Record the applied rewrite rule in `EXPLAIN` output traces.

### Part C — Temporal predicates in `CALL project_graph`

Extend the `project_graph` relationship-predicate grammar while keeping the
hard limits documented in [`../ARCHITECTURE.md`](../ARCHITECTURE.md) (16 KiB
decoded UTF-8, 16 comparisons):

- Add operators `<`, `<=`, `>`, `<>` / `!=`, `IS NULL`, `IS NOT NULL`.
- Allow parenthesized open-end disjunctions `(r.prop IS NULL OR r.prop > literal)`
  and `(r.prop IS NULL OR r.prop >= literal)`.
- Accept ISO-8601 temporal literal constructors `date('...')` and
  `datetime('...')` (plus existing numeric/string/bool literals).
- Persist extended predicates with a **V3** predicate format tag in projected
  graph artifacts; keep V1 and V2 readers intact for existing artifacts.

---

## 7. Additive Relationship Search Projection and Optional v2 Edge Changefeed (P1.3)

### Additive domain scope and identity

To enable BM25 + Filtered DiskANN recall over relationship facts (`RELATES_TO`,
`EVOLVES`, etc.) without breaking `SearchProjectionKind` or
`ProjectionSourceScope`:

1. Keep `SearchProjectionKind` (6 variants) and `ProjectionSourceScope` (2
   variants) unchanged.
2. Add `ProjectionDomainSpec` and
   `SearchProjectionDefinition::from_domains(...)`
   ([`../../src/api/search_projection_consumer/definition.rs`](../../src/api/search_projection_consumer/definition.rs)):

   ```rust
   #[derive(Debug, Clone, Default, PartialEq, Eq)]
   pub struct ProjectionDomainSpec {
       pub node_labels: Vec<String>,
       pub relational_tables: Vec<String>,
       pub relationship_types: Vec<String>,
   }
   ```

   Sorted, deduplicated `relationship_types` are hashed into the derived
   `SearchProjectionConsumerId`, so changing relationship scope automatically
   fences previously registered targets against silent reuse.
3. **Stable document identity:** Projected relationship documents MUST use a
   stable external edge identifier (a canonical unique `r.id` property, or a
   `stable_ids.hawdb` edge UUID mapping) — NEVER ephemeral physical `RelId`
   across logical dumps/imports.
4. **Standard metadata keys:** Populate `entity_class = "relationship"`,
   `rel_type`, `source_external_id`, `target_external_id`, and `space_id`,
   alongside typed temporal fields (`rel_start`, `rel_end`, `created_at`) for
   Section 5 pushdown.

### Optional v2 edge changefeed

Extend [`SEARCH_PROJECTION_CHANGEFEED_SPEC.md`](SEARCH_PROJECTION_CHANGEFEED_SPEC.md)
strictly additively:

- Default `DatabaseConfig::capture_relationship_search_changes = false`. When
  disabled (and no registered consumer specifies non-empty `relationship_types`),
  commits incur **zero** extra WAL/checkpoint bytes and emit byte-identical v1
  checkpoints.
- When enabled, staged graph commits derive net before/after relationship
  identities (`upsert_rel_ids`, `delete_rel_document_ids`) bounded by
  `RelationshipChangeCaptureLimits` (max keys and max encoded bytes per commit).
  - Exceeding either limit emits `RequiresRebuild(CaptureLimitExceeded)`
    atomically rather than publishing a partial key set or rejecting canonical
    writes.
  - WAL and checkpoint entries MUST NOT store search document text, tokens,
    embeddings, ranks, or `SearchIndex` watermarks.
  - Checkpoints write the relationship changefeed inside an optional v2
    manifest-bound section with length/CRC32C/SHA-256 verification.
- Expose retained relationship changefeed status through a new read-only view
  `system.search_projection_relationship_changefeed`, keeping
  `system.search_projection_changefeed` columns and arity unchanged.

### Dual-endpoint canonical authorization recheck

Adapting the pinned-snapshot invariants of
[`KNOWLEDGE_RETRIEVAL_PIPELINE_SPEC.md`](KNOWLEDGE_RETRIEVAL_PIPELINE_SPEC.md)
to relationship search hits: before hydrating or expanding a relationship
candidate inside `EmbeddedReadSnapshot` or `DatabaseReadTransaction`, the host
(or shared rebinding helper) MUST verify all three checks on the same pinned
epoch:

1. The canonical edge still exists at the snapshot epoch.
2. Both canonical endpoint nodes (`source` and `target`) exist at that epoch.
3. Canonical authorization-scope predicates (`space_id`, `tenant_id`,
   `workspace_id`, `visibility`) pass on **the edge AND both endpoint nodes**.

Stale or unauthorized relationship hits are dropped before hydration and
counted separately from valid hits; projection metadata alone MUST NEVER
authorize exposing an edge or either endpoint.

---

## 8. Read-Only Branch Delta Inspection (`system.branch_changes`) (P2.1)

To support agent review and explicit promotion workflows without violating
[`BRANCHING_STORAGE_SPEC.md`](BRANCHING_STORAGE_SPEC.md)'s no-auto-merge rule,
expose a read-only SQL system view `system.branch_changes` in `crates/system-sql`
backed by a bounded storage diff iterator in `crates/storage`.

### Schema

| Column | SQL type | Nullable | Contract |
| --- | --- | --- | --- |
| `branch_id` | `TEXT` | NO | Lowercase UUID of inspected branch |
| `branch_name` | `TEXT` | NO | Current validated catalog name |
| `parent_branch_id` | `TEXT` | YES | Fork parent UUID |
| `source_revision` | `BIGINT` | YES | Fork source commit epoch |
| `head_revision` | `BIGINT` | NO | Pinned inspected branch head epoch |
| `domain_kind` | `TEXT` | NO | `'node'`, `'relationship'`, or `'relational_row'` |
| `schema_name` | `TEXT` | NO | Node label set, relationship type, or SQL table name |
| `logical_key` | `TEXT` | NO | Stable external `id` / primary key encoding (or canonical internal key marker when no external `id` exists) |
| `change_kind` | `TEXT` | NO | `'created'`, `'updated'`, or `'deleted'` |
| `changed_fields` | `TEXT` | YES | Sorted JSON array of modified property/column names; `NULL` for `'deleted'` |

### Semantics and resource bounds

- Defaults to the session's active branch (`USE BRANCH`); accepts an optional
  equality filter `WHERE branch_id = $1`.
- Compares a pinned read snapshot of `branch_head` against the pinned
  `parent @ source_revision` root.
- **Bootstrap `main` refusal:** Because `main` has `parent_branch_id IS NULL`,
  querying `system.branch_changes` on `main` fails closed with a semantic error
  rather than dumping the entire database as `'created'`.
- **Net-delta folding:**
  - Create followed by update on the branch emits `'created'`.
  - Create followed by delete on the branch elides completely.
  - Update followed by revert to the exact fork-point value SHOULD elide (and
    MUST NOT claim a field changed if final and base values are equal).
  - Delete followed by recreate with the same logical key emits `'updated'` (or
    elides if identical) unless distinct occurrence identity is explicitly
    requested.
- **Fail-closed budgets:** Enforces `DatabaseConfig::max_read_result_rows`,
  `max_read_result_payload_bytes` (`HawDBError::ReadBudgetExceeded`),
  `QueryMemoryLedger`, and cancellation checkpoints. Missing base artifacts or
  physical corruption MUST return an error and MUST NOT emit a partial diff.
- **Metadata-only contract:** `changed_fields` records modified property or
  column names only (not old/new values). Consumers that need full values
  hydrate `'created'` and `'updated'` entries from a pinned
  `DatabaseReadTransaction` at `head_revision` (see the replay oracle in
  Section 9).

---

## 9. Verification, Differential Oracles, TLA+ Models, and Qualification Gates

### Differential and fuzz oracles (local verification)

Per [`AGENTS.md`](../../AGENTS.md), standalone fuzz tools (`tools/shiro`,
`crates/fuzz`) remain outside production dependencies and CI jobs. Each PR MUST
pair focused CI regression tests with its corresponding differential oracle:

| Slice | Oracle | What it verifies |
| --- | --- | --- |
| P0.1a + P1.2 | `ScoringProgram` bit-equality oracle | Scalar `evaluate_score`, diagnostic `evaluate`, resident TopN, and spilled TopN agree bit-for-bit across `DateTime`, `LocalDateTime`, `Date`, `Int(Millis/Seconds/Nanos)`, pre-1970 dates, `TermTransform`, and `StabilityModulator` |
| P0.1b + P2.2 | Temporal zone-map & bounds oracle | Pruned vs unpruned scans return identical rows, including mixed-kind tags and equal-UTC-instant / distinct-offset `DateTime` boundary blocks; `bounds()` satisfies `start < end` across leap years, quarters, ISO weeks, and max-year overflow |
| P0.2 | Typed search pushdown oracle | Segmented BM25 + Filtered DiskANN (full-beam and adaptive exact) match exhaustive canonical snapshot evaluation for `IntervalOverlaps` (`HalfOpen`/`Closed`, `Exclude`/`Unbounded`, malformed strings) and `BitemporalAsOf` across v1 and v2 segments |
| P1.1 | Multi-hop temporal traversal oracle | `[r:T*lo..hi WHERE P(r)]` and `WHERE all(r IN relationships(p) WHERE P(r))` (pushdown enabled vs disabled via `CYPHER system.optimizer_search`) match a standalone reference DFS trail evaluator over cyclic, parallel multi-edge, zero-hop, and `NULL`-bounded graphs |
| P1.3 | Edge changefeed & scope-recheck oracle | Incremental v2 edge deltas match full snapshot rebuilds across create/update/delete/tombstone/overflow barriers; dual-endpoint recheck drops hits whenever the edge OR either endpoint violates canonical scope |
| P2.1 | Branch delta replay oracle | Applying `system.branch_changes` net deltas hydrated from the same pinned `DatabaseReadTransaction` (`head_revision == tx.commit_epoch()`) onto a disposable copy of `parent @ source_revision` matches the reference canonical state digest and `changed_fields` set |

### Branch delta replay oracle pinning and hydration contract (P2.1)

To keep `system.branch_changes` metadata-only while making the acceptance test
reproducible under concurrent writers:

1. **Single pinned snapshot across diff, hydration, and digest:** Select the
   target branch and open one `DatabaseReadTransaction` via
   `begin_read_transaction()`, pinning `ReaderPin` and `commit_epoch()`. Inside
   that same transaction, query `system.branch_changes` via `query_sql`, hydrate
   every `'created'` and `'updated'` entry, and compute the reference canonical
   state digest of the head snapshot. Assert `head_revision == tx.commit_epoch()`
   on every returned row. When querying a non-active branch via
   `WHERE branch_id = $1`, hydration MUST open a read transaction on that branch
   and verify `tx.commit_epoch() == head_revision` (failing or retrying on
   mismatch) rather than reading an unpinned head.
2. **Full-state hydration per `domain_kind`:**
   - `'node'` (`'created'` or `'updated'`): hydrate the full label set and
     complete property map for `logical_key` from the pinned transaction and
     replace them wholesale on the disposable base copy so removed properties
     disappear.
   - `'relationship'` (`'created'` or `'updated'`): hydrate the relationship
     type, both canonical endpoint logical keys (`startNode(r)` and
     `endNode(r)`), and the full property map from the pinned transaction.
     Insert `'created'` edges between those hydrated endpoints. For `'updated'`,
     replace the property map wholesale so removed properties disappear. If a
     delete-then-recreate under the same logical key moved endpoints, re-create
     the edge between the hydrated head endpoints (or emit `'deleted'` plus
     `'created'` when endpoints differ, pinned explicitly in PR 6).
   - `'relational_row'` (`'created'` or `'updated'`): hydrate the full column
     tuple by primary key (`logical_key`) from the pinned transaction and upsert
     the full row so cleared nullable columns become `NULL`.
   - `'deleted'` (all domains): remove the entry by
     `(domain_kind, schema_name, logical_key)` without hydrating from head.
3. **Replay order and `changed_fields` verification:** Apply deltas to the
   disposable copy of `parent @ source_revision` in referential order: node
   creates and updates, relationship deletes, relationship creates and updates,
   node deletes, and relational row upserts and deletes. Before overwriting an
   `'updated'` entry on the base copy, compute the exact set of added, modified,
   and removed property or column names between base state and hydrated head
   state and assert it equals `changed_fields`. Finally, compare the canonical
   state digest of the replayed copy against the reference digest from the same
   pinned `DatabaseReadTransaction`.

### Formal TLA+ verification

- Extend `docs/tla/HawDBProjectionChangefeed.tla` (part of
  `//docs/tla:storage_models`) to model relationship identity capture,
  `RelationshipChangeCaptureLimits` rebuild barriers, and whole-commit GC floor
  advancement without partial-commit truncation.
- Model dual-endpoint canonical authorization rebinding for relationship search
  candidates (extending the stage-ordering invariants documented in
  [`KNOWLEDGE_RETRIEVAL_PIPELINE_SPEC.md`](KNOWLEDGE_RETRIEVAL_PIPELINE_SPEC.md)).

### Per-PR repository gates

Every implementation PR targeting `main` MUST:

1. Update its owning test-family entry under `docs/test-index/` (`Owner:`,
   `Lane:`, `Replay:` validated by `scripts/check-test-index.py`).
2. Fill `.github/PULL_REQUEST_TEMPLATE.md` directly and record an explicit
   compatibility assessment covering all 9 `bindings/*` packages.
3. Pass `prek run --all-files`, `cargo fmt --all -- --check`, and
   `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`.
4. Run `cargo clippy --locked -p hawdb --no-default-features --target wasm32-unknown-unknown --lib --test in_memory_portable -- -D warnings`
   whenever touching portable `hawdb` code paths.
5. Run local fuzz verification:
   `bazel test //tools/shiro:shiro_tests //tools/shiro:shiro_cli_tests //:hawdb_linux_ci_fuzz_smoke_test`.

---

## 10. Ordered 6-PR Delivery Plan

Per [`AGENTS.md`](../../AGENTS.md), every PR targets `main` directly (never
stacked branches). Land each slice independently before starting dependent work.

| PR | Scope (items) | Primary crates / paths | Key invariant / gate |
| --- | --- | --- | --- |
| **PR 1** | `ScoringProgram` native temporal inputs, transforms, and stability decay (P0.1a + P1.2) | `crates/core/src/graph_rag/{scoring.rs,scoring_program.rs}`, `crates/executor/src/scoring.rs`, `crates/plan-cache` | Zero-break default trait method; coefficients excluded from `ScoringProgramShape`; bit-identical scalar/diagnostic/spill scoring |
| **PR 2** | Half-open fuzzy-date bounds and per-tag temporal zone maps (P2.2 + P0.1b) | `crates/core/src/temporal/*`, `crates/cypher`, `crates/expression`, `crates/plan-cypher`, `crates/storage` | `start < end` with overflow rejection; `DateTime` zone maps never prune equal-UTC boundary blocks |
| **PR 3** | Typed temporal and open-interval search predicate pushdown (P0.2) | `crates/optimizer-predicate`, `crates/search`, `crates/vector-projection` | Optional v2 numeric sidecar + fail-closed v1 string fallback; ACL non-overridable; Filtered DiskANN single-bitmap build |
| **PR 4** | Per-hop edge `WHERE`, materialized paths, list quantifiers, and temporal `project_graph` (P1.1) | `crates/cypher`, `crates/plan-cypher`, `crates/optimizer-graph`, `crates/executor/src/traversal.rs`, `crates/analytics` | `O(depth)` dead-slot pruning; `hi <= 256`; sound zero-hop `all(...)` pushdown; V3 `project_graph` keeps V1/V2 reads |
| **PR 5** | Additive relationship search projection and optional v2 edge changefeed (P1.3) | `src/api/dependency_read`, `src/api/search_projection_consumer`, `crates/storage`, `crates/search`, `crates/system-sql`, `docs/tla/HawDBProjectionChangefeed.tla` | Zero WAL/checkpoint overhead when disabled; `SearchProjectionKind` unchanged; dual-endpoint scope recheck |
| **PR 6** | Read-only branch delta inspection `system.branch_changes` (P2.1) | `crates/storage`, `crates/system-sql/src/lib.rs` | Net-delta folding; `main` fails closed; row/payload/memory/cancellation fail-closed; replay-digest equivalence |
