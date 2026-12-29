# CompiledMutationTemplate Step 1 cache in BoundRelationalPlanSlot (#2163)

Owner: `statement::mutation_template::tests::mutation_template_caches_invalidates_evaluates_defaults_bypasses_large_and_isolates_branches` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_unit_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- statement::mutation_template::tests::`

Also indexed:
- `statement::mutation_template::tests::mutation_template_comparison_normalization_matches_uncached_for_param_expressions` (hawdb-relational)
- `statement::mutation_template::tests::mutation_template_large_literal_bypasses_cache_across_insert_update_and_delete` (hawdb-relational)

Protects `CompiledMutationTemplate` cached inside `CachedMutationTemplate.bound_mutation`
(`BoundRelationalPlanSlot`, keyed by `(schema_epoch, BoundPlanParamShape)`).

Verifies cache hits reuse validated templates with bit-identical `RelationalTransaction`
output, dynamic `UuidV7` defaults evaluate fresh on every execution, parameter-shape
switching (`Int`, `Float`, `Null`) matches uncached compilation, `ALTER TABLE ADD COLUMN`
invalidates stale `schema_epoch` entries, `INSERT` with more than 16 rows and statements
with `> 16 KiB` literal payloads (`INSERT`, `ON CONFLICT DO UPDATE`, `UPDATE`, `DELETE`)
bypass retention, column-free parameter comparison expressions (`id = $1 + 1`,
`($1 + 1) = id`, `($1 + 1) < id`, `id = -$1`, `id = CAST($1 AS BIGINT)`, and cross-domain
`id = $1 + 0.5`) normalize identically to uncached compilation, and separate branch
template caches never share mutation slots. No lane, profile, WAL, or checkpoint format
changes.
