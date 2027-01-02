# Plan-cache hit hot-path, catalog revision caching, and LFU compaction (#2197)

Owner: `api::plan_cache::tests::cached_environment_key_reuses_arc_on_hits_and_invalidates_on_ddl_index_stats_and_size_class`; `crates/plan-cache/src/lib.rs::tests::lfu_cache_borrowed_lookup_updates_frequency_without_owning_key`; `crates/plan-cache/src/lib.rs::tests::lfu_cache_thresholded_compaction_skips_steady_state_rebuilds_and_reclaims_bursts`; `crates/plan-cache/src/binding_cache.rs::tests::borrowed_lookup_matches_owned_key_lookup`; `crates/plan-cache/src/template.rs::tests::single_pass_marker_collection_preserves_conflicts_variants_and_nested_paths`; `crates/core/src/schema.rs::tests::catalog_revisions_distinguish_structural_and_lifecycle_mutations`
Lane: `//:hawdb_unit_general_tests`; `//crates/plan-cache:hawdb_plan_cache_tests`; `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-sql --lib template_cache`; `cargo test --locked --lib -- api::plan_cache::`; `cargo test --locked -p hawdb-plan-cache --all-targets`; `cargo test --locked -p hawdb-core --lib schema::tests::catalog_revisions_distinguish_structural_and_lifecycle_mutations`

Compare indexed SQL eviction with the exact LFU scan across promotion waves, replacements, overflow and saturated clocks.

Also verify graph statistics refresh preserves SQL templates, stamped schema snapshots and logical bindings while invalidating physical plans, explicit eviction drops both SQL pools and derived graph metadata, and previously prepared handles survive. Covers startup SQL cache limits, disabled retention, and admission when every resident has hits.

Protects Cypher plan-cache hit reuse, deferred trace materialization, borrowed
lookup keys, and thresholded LFU hash-table compaction:

- Verifies `OptimizerEnvironmentKey` reuses a shared `Arc` across repeated plan
  cache hits without rebuilding `OptimizerSchemaKey` or `BasicGraphStatistics`,
  while still invalidating immediately on DDL, index changes, statistics
  publication, and indexed-label small/large size-class transitions.
- Verifies `PlanTraceMode::Template` plan-cache hits defer `OptimizerTrace`
  cloning and `physical_plan.explain(0)` / `fingerprint()` formatting until
  tracing is requested, and produce byte-identical `selected_plan`,
  `selected_plan_fingerprint`, and `query_digest` when materialized or via
  `EXPLAIN`.
- Verifies `Catalog::schema_revision` and `Catalog::lifecycle_revision`
  separate structural schema changes from online DDL lifecycle transitions
  while keeping `Catalog`'s semantic `PartialEq` unchanged.
- Verifies `LfuCache::get` borrowed lookup (`Borrow<Q>`),
  `ParameterBindingCache::lookup_borrowed`, and thresholded compaction
  (`table_capacity_high_water > 2 * len.max(3)`) skip per-eviction table
  rebuilds in steady state while reclaiming oversized tables under byte
  pressure without breaking `actual_physical_cache_requested_heap_stays_within_charges_and_limits`.
- Verifies single-pass `collect_marker_uses` (`MarkerUses` inline-8 with
  `HashMap` spill) preserves the exact `None < Safe < SafeCase < Unsafe`
  conflict lattice across plan, predicate, `RelationshipValueEndpoint`, and
  `ShortestPath` variants, explicit scalar child arms, nested list marker
  paths, and `slot_count == 0` unused-parameter parity without cloning the plan.
