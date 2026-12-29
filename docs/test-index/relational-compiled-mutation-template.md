# CompiledMutationTemplate Step 1 cache in BoundRelationalPlanSlot (#2163)

Owner: `statement::mutation_template::tests::mutation_template_caches_invalidates_evaluates_defaults_bypasses_large_and_isolates_branches` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_unit_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- statement::mutation_template::tests::mutation_template_caches_invalidates_evaluates_defaults_bypasses_large_and_isolates_branches`

Protects `CompiledMutationTemplate` cached inside `CachedMutationTemplate.bound_mutation`
(`BoundRelationalPlanSlot`, keyed by `(schema_epoch, BoundPlanParamShape)`).

Verifies cache hits reuse validated templates with bit-identical `RelationalTransaction`
output, dynamic `UuidV7` defaults evaluate fresh on every execution, parameter-shape
switching (`Int`, `Float`, `Null`) matches uncached compilation, `ALTER TABLE ADD COLUMN`
invalidates stale `schema_epoch` entries, `INSERT` with more than 16 rows bypasses
retention, and separate branch template caches never share mutation slots. No lane,
profile, WAL, or checkpoint format changes.
