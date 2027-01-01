// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::timing::elapsed_nanos;
use crate::{prepare_postgres_sql, PreparedPostgresStatement, SqlStatement};
use hawdb_core::time::Instant;
use hawdb_core::Result;
use hawdb_plan_cache::{LfuCache, PlanCacheStats};
use std::any::Any;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

mod mutation_retention;

const MAX_MUTATION_TEMPLATES: usize = 256;
const MAX_MUTATION_TEMPLATE_BYTES: usize = 4 * 1024 * 1024;
const MAX_MUTATION_ENTRY_BYTES: usize = 256 * 1024;

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundPlanParamShape {
    len: u8,
    tags: [u8; Self::MAX_PARAMS],
}

impl BoundPlanParamShape {
    pub const MAX_PARAMS: usize = 64;

    pub fn from_parameters(parameters: &[hawdb_core::Value]) -> Option<Self> {
        if parameters.len() > Self::MAX_PARAMS {
            return None;
        }
        let mut tags = [0u8; Self::MAX_PARAMS];
        for (slot, value) in tags.iter_mut().zip(parameters.iter()) {
            *slot = match value {
                hawdb_core::Value::Null => 0,
                hawdb_core::Value::Bool(_) => 1,
                hawdb_core::Value::Int(_) => 2,
                hawdb_core::Value::Float(_) => 3,
                hawdb_core::Value::Decimal(_) => 4,
                hawdb_core::Value::String(_) => 5,
                hawdb_core::Value::Binary(_) => 6,
                hawdb_core::Value::Vector(_) => 7,
                hawdb_core::Value::Uuid(_) => 8,
                hawdb_core::Value::List(_) => 9,
                hawdb_core::Value::Map(_) => 10,
                hawdb_core::Value::Date(_) => 11,
                hawdb_core::Value::LocalTime(_) => 12,
                hawdb_core::Value::LocalDateTime(_) => 13,
                hawdb_core::Value::DateTime(_) => 14,
                hawdb_core::Value::Duration(_) => 15,
            };
        }
        Some(Self {
            len: parameters.len() as u8,
            tags,
        })
    }
}

const MAX_BOUND_PLAN_SHAPES_PER_TEMPLATE: usize = 4;

struct CachedBoundPlanEntry {
    schema_epoch: u64,
    param_shape: BoundPlanParamShape,
    plan: Arc<dyn Any + Send + Sync>,
}

#[doc(hidden)]
#[derive(Default)]
pub struct BoundRelationalPlanSlot {
    cached: Mutex<Vec<CachedBoundPlanEntry>>,
    query_identity: OnceLock<Arc<dyn Any + Send + Sync>>,
    transaction_syntax_admitted: OnceLock<()>,
}

impl fmt::Debug for BoundRelationalPlanSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundRelationalPlanSlot").finish()
    }
}

impl BoundRelationalPlanSlot {
    pub fn get(
        &self,
        schema_epoch: u64,
        param_shape: BoundPlanParamShape,
    ) -> Option<Arc<dyn Any + Send + Sync>> {
        let mut guard = self
            .cached
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let pos = guard.iter().position(|entry| {
            entry.schema_epoch == schema_epoch && entry.param_shape == param_shape
        })?;
        // Keep the most recently matched shape at index 0 so hot shapes hit on
        // the first comparison and LRU eviction drops the tail.
        if pos != 0 {
            let entry = guard.remove(pos);
            guard.insert(0, entry);
        }
        Some(Arc::clone(&guard[0].plan))
    }

    pub fn set(
        &self,
        schema_epoch: u64,
        param_shape: BoundPlanParamShape,
        plan: Arc<dyn Any + Send + Sync>,
    ) {
        let mut guard = self
            .cached
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Drop stale-schema entries when schema advances so old epochs never
        // occupy slots.
        guard.retain(|entry| entry.schema_epoch == schema_epoch);
        if let Some(pos) = guard
            .iter()
            .position(|entry| entry.param_shape == param_shape)
        {
            guard.remove(pos);
        } else if guard.len() >= MAX_BOUND_PLAN_SHAPES_PER_TEMPLATE {
            guard.pop();
        }
        guard.insert(
            0,
            CachedBoundPlanEntry {
                schema_epoch,
                param_shape,
                plan,
            },
        );
    }

    pub fn get_or_init_query_identity<T: Any + Send + Sync>(
        &self,
        init: impl FnOnce() -> T,
    ) -> Option<&T> {
        self.query_identity
            .get_or_init(|| Arc::new(init()))
            .downcast_ref::<T>()
    }

    pub fn is_transaction_syntax_admitted(&self) -> bool {
        self.transaction_syntax_admitted.get().is_some()
    }

    pub fn mark_transaction_syntax_admitted(&self) {
        let _ = self.transaction_syntax_admitted.set(());
    }
}

// Both handles are already shared. Store them directly so a hit only
// increments the two references moved into PreparedRelationalSql.
#[derive(Debug, Clone)]
struct CachedQueryTemplate {
    statement: Arc<PreparedPostgresStatement>,
    bound_plan: Arc<BoundRelationalPlanSlot>,
}

#[derive(Debug)]
struct CachedMutationTemplate {
    statement: Arc<PreparedPostgresStatement>,
    query_identity: Arc<OnceLock<Arc<dyn Any + Send + Sync>>>,
    bound_mutation: Arc<BoundRelationalPlanSlot>,
}

#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct PreparedRelationalSql {
    pub template: Arc<PreparedPostgresStatement>,
    pub parse_nanos: u64,
    pub bound_plan: Option<Arc<BoundRelationalPlanSlot>>,
    pub bound_mutation: Option<Arc<BoundRelationalPlanSlot>>,
}

impl PreparedRelationalSql {
    pub fn statement(&self) -> &SqlStatement {
        &self.template.statement
    }

    pub fn query_identity_slot(&self) -> Option<&BoundRelationalPlanSlot> {
        self.bound_plan
            .as_deref()
            .or(self.bound_mutation.as_deref())
    }

    pub fn is_transaction_syntax_admitted(&self) -> bool {
        self.query_identity_slot()
            .is_some_and(BoundRelationalPlanSlot::is_transaction_syntax_admitted)
    }

    pub fn mark_transaction_syntax_admitted(&self) {
        if let Some(slot) = self.query_identity_slot() {
            slot.mark_transaction_syntax_admitted();
        }
    }
}

/// Caches parsed, parameter-neutral relational statement templates.
///
/// Templates deliberately contain no schema binding, statistics-derived
/// estimates, access paths, or execution properties. Every lookup therefore
/// remains valid across data, statistics, schema, and snapshot changes;
/// planning still runs against the current relational state after the
/// template is cloned.
///
/// DML has a separate pool capped at 256 entries, 4 MiB total requested heap,
/// and 256 KiB per entry. The existing entry configuration can reduce or disable
/// that pool. DDL and branch commands bypass retention; `stats` keeps reporting
/// the original data-query pool.
#[doc(hidden)]
#[derive(Debug)]
pub struct RelationalPlanTemplateCache {
    entries: Mutex<TemplateCaches>,
}

#[derive(Debug)]
struct TemplateCaches {
    queries: LfuCache<Arc<str>, CachedQueryTemplate>,
    mutations: LfuCache<String, Arc<CachedMutationTemplate>>,
}

impl RelationalPlanTemplateCache {
    pub fn new(max_entries: Option<usize>) -> Self {
        Self {
            entries: Mutex::new(TemplateCaches {
                queries: LfuCache::with_shared_text_keys(max_entries),
                mutations: LfuCache::with_byte_limits(
                    Some(
                        max_entries
                            .unwrap_or(MAX_MUTATION_TEMPLATES)
                            .min(MAX_MUTATION_TEMPLATES),
                    ),
                    Some(MAX_MUTATION_TEMPLATE_BYTES),
                    Some(MAX_MUTATION_ENTRY_BYTES),
                ),
            }),
        }
    }

    /// Returns a cached template without parsing or recording cache misses on miss.
    pub fn get_cached(&self, sql: &str) -> Option<PreparedRelationalSql> {
        let mut entries = self.entries();
        if entries.queries.peek(sql).is_some()
            && let Some(cached) = entries.queries.get(sql)
        {
            return Some(PreparedRelationalSql {
                template: Arc::clone(&cached.statement),
                parse_nanos: 0,
                bound_plan: Some(Arc::clone(&cached.bound_plan)),
                bound_mutation: None,
            });
        }
        if entries.mutations.peek(sql).is_some()
            && let Some(cached) = entries.mutations.get(sql)
        {
            entries.queries.record_bypass();
            return Some(PreparedRelationalSql {
                template: Arc::clone(&cached.statement),
                parse_nanos: 0,
                bound_plan: None,
                bound_mutation: Some(Arc::clone(&cached.bound_mutation)),
            });
        }
        None
    }

    pub fn prepare(&self, sql: &str) -> Result<PreparedRelationalSql> {
        {
            let mut entries = self.entries();
            if let Some(cached) = entries.queries.get(sql) {
                return Ok(PreparedRelationalSql {
                    template: cached.statement,
                    parse_nanos: 0,
                    bound_plan: Some(cached.bound_plan),
                    bound_mutation: None,
                });
            }
            if let Some(cached) = entries.mutations.get(sql) {
                entries.queries.record_bypass();
                return Ok(PreparedRelationalSql {
                    template: Arc::clone(&cached.statement),
                    parse_nanos: 0,
                    bound_plan: None,
                    bound_mutation: Some(Arc::clone(&cached.bound_mutation)),
                });
            }
        }

        // Parse outside the cache lock. Concurrent misses may duplicate work,
        // but unrelated statements never serialize behind the parser.
        let started = Instant::now();
        let template = Arc::new(prepare_postgres_sql(sql)?);
        let parse_nanos = elapsed_nanos(started);
        if is_cacheable_query(&template.statement) {
            let key = Arc::from(sql);
            let bound_plan = Arc::new(BoundRelationalPlanSlot::default());
            let cached = CachedQueryTemplate {
                statement: Arc::clone(&template),
                bound_plan: Arc::clone(&bound_plan),
            };
            self.entries().queries.insert(key, cached);
            Ok(PreparedRelationalSql {
                template,
                parse_nanos,
                bound_plan: Some(bound_plan),
                bound_mutation: None,
            })
        } else {
            // Mutations and project-catalog commands must not evict reusable
            // data-query templates from the selected branch's cache.
            let key = sql.to_string();
            let mut entries = self.entries();
            entries.queries.record_bypass();
            let mut bound_mutation = None;
            if matches!(
                template.statement,
                SqlStatement::Insert(_)
                    | SqlStatement::InsertOverriding { .. }
                    | SqlStatement::Update(_)
                    | SqlStatement::Delete(_)
            ) {
                if let Some(charge) = mutation_retention::heap_charge(&key, &template) {
                    let slot = Arc::new(BoundRelationalPlanSlot::default());
                    entries.mutations.insert_weighted(
                        key,
                        Arc::new(CachedMutationTemplate {
                            statement: Arc::clone(&template),
                            query_identity: Arc::new(OnceLock::new()),
                            bound_mutation: Arc::clone(&slot),
                        }),
                        charge,
                    );
                    bound_mutation = Some(slot);
                } else {
                    entries.mutations.record_rejected_admission();
                }
            }
            Ok(PreparedRelationalSql {
                template,
                parse_nanos,
                bound_plan: None,
                bound_mutation,
            })
        }
    }

    pub fn get_or_init_mutation_query_identity<T: Any + Send + Sync>(
        &self,
        sql: &str,
        init: impl FnOnce() -> T,
    ) -> Option<Arc<T>> {
        // Use `peek` so observability identity lookups never inflate one-shot
        // DML frequency from 1 to 2 and trigger self-eviction of new templates.
        let slot = {
            let entries = self.entries();
            entries
                .mutations
                .peek(sql)
                .map(|cached| Arc::clone(&cached.query_identity))
        }?;
        // Compute identity outside the cache mutex so hashing/normalization
        // never serializes unrelated cache lookups.
        let value = slot.get_or_init(|| Arc::new(init()));
        Arc::clone(value).downcast::<T>().ok()
    }

    /// Drop both template pools and their bound-plan slots. Existing
    /// prepared statements keep their own Arc and remain usable.
    pub fn clear(&self) {
        let mut entries = self.entries();
        let limit = entries.queries.stats().max_entries;
        let fresh = Self::new(limit).entries.into_inner().expect("fresh cache");
        let old = std::mem::replace(&mut *entries, fresh);
        drop(entries);
        drop(old);
    }

    pub fn stats(&self) -> PlanCacheStats {
        // Preserve the existing data-query statistics contract. Mutation
        // retention is isolated and parse reuse is visible in stage timings.
        self.entries().queries.stats()
    }

    fn entries(&self) -> MutexGuard<'_, TemplateCaches> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn is_cacheable_query(statement: &SqlStatement) -> bool {
    match statement {
        SqlStatement::Select(_) => true,
        SqlStatement::Query(query) => !query.contains_data_modifying_cte(),
        SqlStatement::Explain(explain) => {
            matches!(
                explain.statement.as_ref(),
                SqlStatement::Select(_) | SqlStatement::Query(_)
            )
        }
        SqlStatement::Insert(_)
        | SqlStatement::InsertOverriding { .. }
        | SqlStatement::CreateMaterializedView(_)
        | SqlStatement::DropMaterializedView(_)
        | SqlStatement::CreateSearchIndex(_)
        | SqlStatement::DropSearchIndex(_)
        | SqlStatement::Update(_)
        | SqlStatement::Delete(_)
        | SqlStatement::CreateTable(_)
        | SqlStatement::DropTable(_)
        | SqlStatement::CreateIndex(_)
        | SqlStatement::DropIndex(_)
        | SqlStatement::AlterTableAddColumn(_)
        | SqlStatement::AlterTableRenameTable(_)
        | SqlStatement::AlterTableRenameColumn(_)
        | SqlStatement::AlterTableDropColumn(_)
        | SqlStatement::Branch(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn branch_inspection_does_not_replace_data_query_templates() {
        let cache = RelationalPlanTemplateCache::new(Some(1));
        let first = cache.prepare("SELECT id FROM items WHERE id = $1").unwrap();
        let before = cache.stats();
        for sql in [
            "SHOW BRANCHES LIMIT 2",
            "SHOW BRANCHES LIMIT 2",
            "SHOW CURRENT BRANCH",
        ] {
            assert!(matches!(
                cache.prepare(sql).unwrap().statement(),
                SqlStatement::Branch(_)
            ));
        }
        let inspected = cache.stats();
        assert_eq!(inspected.entries, before.entries);
        assert_eq!(inspected.hits, before.hits);
        let reused = cache.prepare("SELECT id FROM items WHERE id = $1").unwrap();
        assert!(Arc::ptr_eq(&first.template, &reused.template));
        assert_eq!(cache.stats().hits, before.hits + 1);
    }

    #[test]
    fn clearing_templates_detaches_both_pools_without_invalidating_readers() {
        let cache = RelationalPlanTemplateCache::new(Some(3));
        let sql = "SELECT id FROM items WHERE id = $1";
        let old = cache.prepare(sql).unwrap();
        cache.prepare("DELETE FROM items WHERE id = $1").unwrap();
        cache.clear();
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().max_entries, Some(3));
        assert_eq!(cache.entries().mutations.stats().entries, 0);
        assert!(!Arc::ptr_eq(
            &old.template,
            &cache.prepare(sql).unwrap().template
        ));
    }

    #[test]
    fn mutation_templates_reuse_unbound_parameters_without_evicting_queries() {
        let select = "SELECT id FROM items WHERE id = $1";
        for sql in [
            "INSERT INTO items (id, body) VALUES ($1, $2)",
            "INSERT INTO items (id, body) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
            "UPDATE items SET body = $1 WHERE id = $2",
            "DELETE FROM items WHERE id = $1",
        ] {
            let cache = RelationalPlanTemplateCache::new(Some(1));
            let query = cache.prepare(select).unwrap();
            let first = cache.prepare(sql).unwrap();
            let reused = cache.prepare(sql).unwrap();
            assert!(Arc::ptr_eq(&first.template, &reused.template), "{sql}");
            assert_eq!(reused.parse_nanos, 0);
            assert_eq!(first.template.parameters[0].position, 1);
            let entries = cache.entries();
            let mutations = entries.mutations.stats();
            assert_eq!(mutations.entries, 1);
            assert_eq!(mutations.hits, 1);
            assert_eq!(mutations.evictions, 0);
            assert!(mutations.charged_bytes.unwrap() <= MAX_MUTATION_TEMPLATE_BYTES);
            drop(entries);
            assert!(Arc::ptr_eq(
                &query.template,
                &cache.prepare(select).unwrap().template
            ));
        }
    }

    #[test]
    fn mutation_template_retention_refuses_oversize_and_disabled_caches() {
        let cache = RelationalPlanTemplateCache::new(None);
        let small = "UPDATE items SET body = $1 WHERE id = $2";
        let retained = cache.prepare(small).unwrap();
        let large = format!(
            "INSERT INTO items (body) VALUES ('{}')",
            "x".repeat(MAX_MUTATION_ENTRY_BYTES)
        );
        let first = cache.prepare(&large).unwrap();
        let second = cache.prepare(&large).unwrap();
        assert!(!Arc::ptr_eq(&first.template, &second.template));
        assert!(Arc::ptr_eq(
            &retained.template,
            &cache.prepare(small).unwrap().template
        ));
        assert_eq!(cache.entries().mutations.stats().rejected_admissions, 2);

        let disabled = RelationalPlanTemplateCache::new(Some(0));
        let first = disabled.prepare(small).unwrap();
        let second = disabled.prepare(small).unwrap();
        assert!(!Arc::ptr_eq(&first.template, &second.template));
        assert_eq!(disabled.entries().mutations.stats().entries, 0);
    }

    #[test]
    fn mutation_templates_bound_churn_and_share_immutable_concurrent_hits() {
        let cache = Arc::new(RelationalPlanTemplateCache::new(None));
        for id in 0..MAX_MUTATION_TEMPLATES + 20 {
            cache
                .prepare(&format!("DELETE FROM items WHERE id = {id}"))
                .unwrap();
        }
        let stats = cache.entries().mutations.stats();
        assert_eq!(stats.entries, MAX_MUTATION_TEMPLATES);
        assert_eq!(stats.evictions, 20);
        assert!(stats.charged_bytes.unwrap() <= MAX_MUTATION_TEMPLATE_BYTES);
        let sql = "UPDATE items SET body = $1 WHERE id = $2";
        let template = cache.prepare(sql).unwrap().template;
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let cache = &cache;
                let template = &template;
                scope.spawn(move || {
                    for _ in 0..32 {
                        assert!(Arc::ptr_eq(template, &cache.prepare(sql).unwrap().template));
                    }
                });
            }
        });
    }

    #[test]
    fn bound_plan_slot_retains_multiple_param_shapes_without_thrashing() {
        let slot = BoundRelationalPlanSlot::default();
        let shape_int = BoundPlanParamShape::from_parameters(&[hawdb_core::Value::Int(1)]).unwrap();
        let shape_null = BoundPlanParamShape::from_parameters(&[hawdb_core::Value::Null]).unwrap();
        let shape_str =
            BoundPlanParamShape::from_parameters(&[hawdb_core::Value::String("a".into())]).unwrap();
        let shape_bool =
            BoundPlanParamShape::from_parameters(&[hawdb_core::Value::Bool(true)]).unwrap();
        let shape_float =
            BoundPlanParamShape::from_parameters(&[hawdb_core::Value::Float(1.0)]).unwrap();

        let plan_int: Arc<dyn Any + Send + Sync> = Arc::new(1usize);
        let plan_null: Arc<dyn Any + Send + Sync> = Arc::new(2usize);
        let plan_str: Arc<dyn Any + Send + Sync> = Arc::new(3usize);
        let plan_bool: Arc<dyn Any + Send + Sync> = Arc::new(4usize);
        let plan_float: Arc<dyn Any + Send + Sync> = Arc::new(5usize);

        slot.set(1, shape_int, Arc::clone(&plan_int));
        slot.set(1, shape_null, Arc::clone(&plan_null));
        slot.set(1, shape_str, Arc::clone(&plan_str));
        slot.set(1, shape_bool, Arc::clone(&plan_bool));

        // Alternating between cached shapes hits without thrashing and updates LRU order.
        assert!(Arc::ptr_eq(&slot.get(1, shape_int).unwrap(), &plan_int));
        assert!(Arc::ptr_eq(&slot.get(1, shape_null).unwrap(), &plan_null));
        assert!(Arc::ptr_eq(&slot.get(1, shape_bool).unwrap(), &plan_bool));

        // Inserting a 5th shape evicts the least recently used shape (shape_str).
        slot.set(1, shape_float, Arc::clone(&plan_float));
        assert!(slot.get(1, shape_str).is_none());
        assert!(Arc::ptr_eq(&slot.get(1, shape_int).unwrap(), &plan_int));
        assert!(Arc::ptr_eq(&slot.get(1, shape_null).unwrap(), &plan_null));
        assert!(Arc::ptr_eq(&slot.get(1, shape_bool).unwrap(), &plan_bool));
        assert!(Arc::ptr_eq(&slot.get(1, shape_float).unwrap(), &plan_float));

        // Advancing schema epoch drops stale-epoch entries cleanly.
        slot.set(2, shape_int, Arc::clone(&plan_int));
        assert!(slot.get(1, shape_int).is_none());
        assert!(slot.get(2, shape_null).is_none());
        assert!(Arc::ptr_eq(&slot.get(2, shape_int).unwrap(), &plan_int));
    }

    #[test]
    fn query_identity_slots_initialize_once_for_queries_and_mutations() {
        let cache = RelationalPlanTemplateCache::new(Some(4));
        let select = "SELECT id FROM items WHERE id = $1";
        let prepared = cache.prepare(select).unwrap();
        let slot = prepared.bound_plan.as_ref().unwrap();
        let mut init_calls = 0usize;
        let first = slot
            .get_or_init_query_identity(|| {
                init_calls += 1;
                String::from("select-id")
            })
            .unwrap()
            .as_ptr();
        let second = slot
            .get_or_init_query_identity(|| {
                init_calls += 1;
                String::from("different")
            })
            .unwrap()
            .as_ptr();
        assert_eq!(init_calls, 1);
        assert_eq!(first, second);

        let update = "UPDATE items SET body = $1 WHERE id = $2";
        cache.prepare(update).unwrap();
        let mut mut_calls = 0usize;
        let m1 = cache
            .get_or_init_mutation_query_identity(update, || {
                mut_calls += 1;
                String::from("update-id")
            })
            .unwrap();
        let m2 = cache
            .get_or_init_mutation_query_identity(update, || {
                mut_calls += 1;
                String::from("different")
            })
            .unwrap();
        assert_eq!(mut_calls, 1);
        assert!(Arc::ptr_eq(&m1, &m2));
        assert!(cache
            .get_or_init_mutation_query_identity("DELETE FROM uncached", || String::from("x"))
            .is_none());
    }

    #[test]
    fn one_shot_literal_dml_with_query_identity_does_not_starve_new_parameterized_templates() {
        let max_entries = 128;
        let cache = RelationalPlanTemplateCache::new(Some(max_entries));
        for i in 0..max_entries {
            let sql = format!("INSERT INTO items (id, body) VALUES ({i}, 'seed_{i}')");
            let _ = cache.prepare(&sql).unwrap();
            assert!(cache
                .get_or_init_mutation_query_identity(&sql, || format!("seed-{i}"))
                .is_some());
        }
        let stats_before = cache.entries().mutations.stats();
        assert_eq!(stats_before.entries, max_entries);
        assert_eq!(stats_before.hits, 0);

        for param_sql in [
            "UPDATE items SET body = $1 WHERE id = $2",
            "INSERT INTO items (id, body) VALUES ($1, $2)",
            "DELETE FROM items WHERE id = $1",
        ] {
            let first = cache.prepare(param_sql).unwrap();
            let id1 = cache
                .get_or_init_mutation_query_identity(param_sql, || param_sql.to_owned())
                .expect("new template must stay resident for query_identity");
            let second = cache.prepare(param_sql).unwrap();
            assert!(
                Arc::ptr_eq(&first.template, &second.template),
                "new parameterized DML must not self-evict: {param_sql}"
            );
            assert_eq!(second.parse_nanos, 0);
            let id2 = cache
                .get_or_init_mutation_query_identity(param_sql, || String::from("unused"))
                .unwrap();
            assert!(Arc::ptr_eq(&id1, &id2));
        }

        // Subsequent one-shot literal DML churn must not evict hot (freq >= 2)
        // parameterized templates either.
        for i in max_entries..max_entries + 256 {
            let sql = format!("DELETE FROM items WHERE id = {i}");
            let _ = cache.prepare(&sql).unwrap();
            let _ = cache.get_or_init_mutation_query_identity(&sql, || format!("del-{i}"));
        }
        for param_sql in [
            "UPDATE items SET body = $1 WHERE id = $2",
            "INSERT INTO items (id, body) VALUES ($1, $2)",
            "DELETE FROM items WHERE id = $1",
        ] {
            let reused = cache.prepare(param_sql).unwrap();
            assert_eq!(
                reused.parse_nanos, 0,
                "hot template should survive literal DML churn: {param_sql}"
            );
        }
    }

    #[test]
    fn decimal_literal_mutation_templates_hit_cache_and_stay_budgeted() {
        let cache = RelationalPlanTemplateCache::new(Some(4));
        let select = "SELECT ol_amount FROM order_line WHERE ol_o_id = $1";
        let insert = "INSERT INTO order_line VALUES ($1, $2, $3, $4, $5, 1, 1, 10.5)";
        let query = cache.prepare(select).unwrap();
        let first = cache.prepare(insert).unwrap();
        let reused = cache.prepare(insert).unwrap();
        assert!(Arc::ptr_eq(&first.template, &reused.template));
        assert_eq!(reused.parse_nanos, 0);
        assert_eq!(first.template.parameters.len(), 5);
        let entries = cache.entries();
        let mutations = entries.mutations.stats();
        assert_eq!(mutations.entries, 1);
        assert_eq!(mutations.hits, 1);
        assert_eq!(mutations.rejected_admissions, 0);
        assert!(mutations.charged_bytes.unwrap() <= MAX_MUTATION_TEMPLATE_BYTES);
        drop(entries);

        let mut init_calls = 0usize;
        let id1 = cache
            .get_or_init_mutation_query_identity(insert, || {
                init_calls += 1;
                String::from("order-line-insert")
            })
            .unwrap();
        let id2 = cache
            .get_or_init_mutation_query_identity(insert, || {
                init_calls += 1;
                String::from("other")
            })
            .unwrap();
        assert_eq!(init_calls, 1);
        assert!(Arc::ptr_eq(&id1, &id2));
        assert!(Arc::ptr_eq(
            &query.template,
            &cache.prepare(select).unwrap().template
        ));
    }
}
