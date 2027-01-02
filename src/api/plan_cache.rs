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

mod environment;
mod keys;
mod stats;
use environment::*;
pub(super) use environment::{OptimizerEnvironmentKey, OptimizerPlanningCache};
pub(super) use hawdb_plan_cache::determinism;
use hawdb_plan_cache::output_schema;
use keys::*;
pub(super) use keys::{PlanCache, PlanCacheKey};
use stats::*;
#[cfg(test)]
pub(crate) mod retention_allocation;

use super::query_request::{BoundScoringRequest, ScoringPlanCacheKey};
use super::{
    optimizer_config_from_database_config, statement_body, DatabaseConfig,
    PlanCardinalityEstimateScope, QueryAccessControlContext, SharedState,
};
use crate::cypher;
use crate::error::{HawDBError, Result};
use crate::optimizer::{
    CascadesOptimizer, LogicalPlanRoot, OptimizerCatalog, OptimizerSearchDirective, OptimizerTrace,
    PhysicalPlan,
};
use crate::planner::{self, LogicalPlan, Predicate};
use crate::schema::{Catalog, GraphStatistics, IndexKind, LabelId, PropertyType, TableKind};
use crate::store::GraphStore;
use crate::value::Value;
use hawdb_core::RetainedHeapBytes;
use hawdb_optimizer::graph::{
    node_equality_index_seek_is_cheaper, optimizer_catalog_from_graph_statistics,
    NODE_INDEX_SMALL_LABEL_SCAN_THRESHOLD,
};
#[cfg(test)]
use hawdb_plan_cache::ParameterBindingTemplate;
use hawdb_plan_cache::{
    bind_physical_plan_parameters, parameter_scalar_types, parameter_statistics_values,
    parameterize_logical_plan, parameterize_value_list, prepare_physical_plan_for_cache,
    prepare_physical_regexes_for_execution, resolve_plan_template_value, LfuCache,
    OptimizerSchemaKey, ParameterBindingCache, ParameterBindingCacheConfig,
    ParameterizedLogicalPlan, PlanParameterCacheKey,
};
pub use hawdb_plan_cache::{PlanCacheBypassReason, PlanCacheLookup, PlanCacheStats};
use hawdb_plan_cypher::{BatchMutationOperation, ProjectionExpression};
use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

pub(crate) const DEFAULT_PLAN_CACHE_MAX_ENTRIES: usize = 1024;
const ACCESS_CONTROL_VALUES_PARAMETER: &str = "\0hawdb_access_control_visibility_values";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlanCacheMode {
    Use,
    Bypass(PlanCacheBypassReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlanTraceMode {
    Template,
    Bound,
}

pub(super) struct PlanCacheContext<'a, S = GraphStore> {
    pub(super) catalog: &'a Catalog,
    pub(super) store: &'a S,
    pub(super) optimizer: &'a CascadesOptimizer,
    pub(super) config: &'a DatabaseConfig,
    pub(super) cache: &'a SharedState<PlanCache>,
    pub(super) planning_cache: &'a SharedState<OptimizerPlanningCache>,
    pub(super) access_control: Option<&'a QueryAccessControlContext>,
    pub(super) optimizer_search: OptimizerSearchDirective,
    pub(super) scoring: Option<BoundScoringRequest<'a>>,
}

pub(super) enum DeferredPlanTrace {
    Materialized(Box<OptimizerTrace>),
    CachedHit {
        cached: Arc<CachedPlan>,
        query_digest: Arc<str>,
        binding_template_hit: bool,
        has_scoring: bool,
        access_control_policy_epoch: Option<u64>,
    },
    Taken,
}

pub(super) struct OptimizedQueryPlan {
    // Request-owned, never retained in a shared plan-cache entry. The recorder
    // takes this after planning so cache hits preserve the current text hash.
    pub(super) query_identity: Option<hawdb_query::QueryIdentity>,
    pub(super) physical_plan: Arc<PhysicalPlan>,
    pub(super) output_columns: Option<Arc<[String]>>,
    pub(super) trace: DeferredPlanTrace,
    pub(super) cardinality_estimate_scope: PlanCardinalityEstimateScope,
    pub(super) plan_cache_lookup: PlanCacheLookup,
    pub(super) optimizer_environment: OptimizerEnvironmentKey,
    pub(super) configured_max_optimizer_groups: Option<usize>,
    pub(super) effective_max_optimizer_groups: usize,
    /// The statement clock planning observed; execution pins it.
    pub(super) statement_clock: hawdb_core::temporal::OffsetDateTime,
}

impl OptimizedQueryPlan {
    fn materialize_cached_hit(
        cached: &CachedPlan,
        physical_plan: &PhysicalPlan,
        query_digest: &str,
        binding_template_hit: bool,
        has_scoring: bool,
        access_control_policy_epoch: Option<u64>,
    ) -> OptimizerTrace {
        let mut trace = cached.trace.clone();
        trace.query_digest = Some(query_digest.to_owned());
        if cached.has_parameter_slots || cached.has_source_regexes || has_scoring {
            refresh_materialized_plan_trace(&mut trace, physical_plan);
        }
        trace
            .decisions
            .push("plan cache hit: parameterized physical plan template".to_string());
        if binding_template_hit {
            trace
                .decisions
                .push("parameter binding cache hit: proven logical template".into());
        }
        if let Some(policy_epoch) = access_control_policy_epoch {
            trace.decisions.push(format!(
                "access control policy epoch {policy_epoch} bound to plan cache key"
            ));
            trace
                .decisions
                .push("access control scope values bound for this execution".to_string());
        }
        trace
    }

    pub(super) fn take_trace(&mut self) -> OptimizerTrace {
        match std::mem::replace(&mut self.trace, DeferredPlanTrace::Taken) {
            DeferredPlanTrace::Materialized(trace) => *trace,
            DeferredPlanTrace::CachedHit {
                cached,
                query_digest,
                binding_template_hit,
                has_scoring,
                access_control_policy_epoch,
            } => Self::materialize_cached_hit(
                &cached,
                &self.physical_plan,
                &query_digest,
                binding_template_hit,
                has_scoring,
                access_control_policy_epoch,
            ),
            DeferredPlanTrace::Taken => {
                unreachable!("optimizer trace already taken from OptimizedQueryPlan")
            }
        }
    }

    pub(super) fn trace_cow(&self) -> Cow<'_, OptimizerTrace> {
        match &self.trace {
            DeferredPlanTrace::Materialized(trace) => Cow::Borrowed(trace.as_ref()),
            DeferredPlanTrace::CachedHit {
                cached,
                query_digest,
                binding_template_hit,
                has_scoring,
                access_control_policy_epoch,
            } => Cow::Owned(Self::materialize_cached_hit(
                cached,
                &self.physical_plan,
                query_digest,
                *binding_template_hit,
                *has_scoring,
                *access_control_policy_epoch,
            )),
            DeferredPlanTrace::Taken => {
                unreachable!("optimizer trace already taken from OptimizedQueryPlan")
            }
        }
    }

    pub(super) fn materialize_trace(&mut self) -> &OptimizerTrace {
        if matches!(self.trace, DeferredPlanTrace::CachedHit { .. }) {
            let materialized = self.take_trace();
            self.trace = DeferredPlanTrace::Materialized(Box::new(materialized));
        }
        match &self.trace {
            DeferredPlanTrace::Materialized(trace) => trace.as_ref(),
            DeferredPlanTrace::CachedHit { .. } | DeferredPlanTrace::Taken => {
                unreachable!("optimizer trace materialized above")
            }
        }
    }

    pub(super) fn bind_vector_explain_metric(
        &mut self,
        definition: &hawdb_core::VectorIndexDescriptor,
    ) -> Result<()> {
        Arc::make_mut(&mut self.physical_plan).bind_vector_explain_metric(definition)?;
        if matches!(self.trace, DeferredPlanTrace::CachedHit { .. }) {
            let materialized = self.take_trace();
            self.trace = DeferredPlanTrace::Materialized(Box::new(materialized));
        }
        if let DeferredPlanTrace::Materialized(trace) = &mut self.trace {
            trace.selected_plan = self.physical_plan.explain(0);
        }
        Ok(())
    }

    pub(super) fn collect_named_rows(
        &self,
        rows: Vec<crate::executor::Row>,
    ) -> Result<hawdb_executor::QueryRows> {
        match &self.output_columns {
            Some(columns) => hawdb_executor::QueryRows::try_from_named_rows(
                hawdb_executor::QuerySchema::try_new(columns.iter().cloned())?,
                rows,
            ),
            None => Ok(rows.into()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct CachedPlan {
    physical_template: Arc<PhysicalPlan>,
    output_columns: Option<Arc<[String]>>,
    trace: OptimizerTrace,
    has_parameter_slots: bool,
    has_source_regexes: bool,
}

/// Plans `statement` under one stable statement clock and records that
/// instant in the result, so execution can pin the same instant for clock
/// reads evaluated per row.
pub(super) fn optimized_query_plan_for<S: crate::executor::ExecutionStore>(
    cypher_text: &str,
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
    cache_mode: PlanCacheMode,
    trace_mode: PlanTraceMode,
    context: PlanCacheContext<'_, S>,
) -> Result<OptimizedQueryPlan> {
    hawdb_core::temporal::with_stable_statement_clock(|| {
        // A statement that passes a clock-reading map parameter (`{}` or
        // `{"timezone": ...}`) directly to a temporal constructor reads the
        // clock while binding (`datetime($tz)`), so its plan must not be
        // replayed with another statement's instant (#1412).
        let cache_mode = if cache_mode == PlanCacheMode::Use
            && parameters
                .values()
                .any(hawdb_core::temporal::is_clock_reading_map)
            && determinism::statement_has_clock_reading_parameter(
                statement_body(statement),
                parameters,
            ) {
            PlanCacheMode::Bypass(PlanCacheBypassReason::StatementNotCacheable)
        } else {
            cache_mode
        };
        optimized_query_plan_for_pinned(
            cypher_text,
            statement,
            parameters,
            cache_mode,
            trace_mode,
            context,
        )
    })
}

fn optimized_query_plan_for_pinned<S: crate::executor::ExecutionStore>(
    cypher_text: &str,
    statement: &cypher::Statement,
    parameters: &BTreeMap<String, Value>,
    cache_mode: PlanCacheMode,
    trace_mode: PlanTraceMode,
    context: PlanCacheContext<'_, S>,
) -> Result<OptimizedQueryPlan> {
    #[cfg(feature = "qualification")]
    let _preparation = super::query_preparation_metrics::PlanPreparationTiming::start();
    if let Some(access_control) = context.access_control {
        context
            .config
            .runtime_capabilities
            .require(hawdb_core::RuntimeCapability::AccessControl)?;
        access_control.validate()?;
    }
    if let Some(capability) = required_runtime_capability(statement_body(statement)) {
        context.config.runtime_capabilities.require(capability)?;
    }
    let effective_max_optimizer_groups =
        optimizer_config_from_database_config(context.config).max_groups;
    let (query_identity, normalized_plan_cache_query) =
        OptimizerPlanningCache::query_identity_and_plan_cache_key(
            context.planning_cache,
            cypher_text,
            context.config.max_plan_cache_entries,
        );
    let make_query_optimizer = || {
        CascadesOptimizer::with_context(context.optimizer.context().clone().with_query_identity(
            query_identity.normalized_query(),
            query_identity.query_digest(),
        ))
    };
    let execution_parameters = parameters_with_access_control(parameters, context.access_control);
    let mut binding_template_hit = false;
    let parameterized = (cache_mode == PlanCacheMode::Use)
        .then(|| {
            OptimizerPlanningCache::parameterized(
                context.planning_cache,
                &normalized_plan_cache_query,
                statement_body(statement),
                parameters,
                context.config.max_plan_cache_entries,
                context.config.max_parameter_binding_cache_bytes,
            )
        })
        .transpose()?
        .map(|(plan, hit)| {
            binding_template_hit = hit;
            plan
        });
    // Every retained key/plan/trace is charged before weighted admission. CASE
    // marker trees use the same bounded policy as other immutable templates.
    let physical_cache_mode = cache_mode;
    let point_statistics = if trace_mode == PlanTraceMode::Template {
        parameterized
            .as_ref()
            .map(|plan| {
                point_statistics(&context, plan.logical(), parameters, plan.slot_count() > 0)
            })
            .transpose()?
            .flatten()
    } else {
        None
    };
    let fixed_leaf_statistics = parameterized
        .as_ref()
        .is_some_and(|plan| matches!(plan.logical(), LogicalPlan::GraphAlgorithm { .. }));
    let environment_hint = (cache_mode == PlanCacheMode::Use).then(|| {
        context.planning_cache.borrow_mut().environment_hint(
            context.catalog,
            context.store,
            point_statistics.is_some() || fixed_leaf_statistics,
            parameterized
                .as_ref()
                .is_some_and(|plan| tracks_property_proofs(plan.logical())),
        )
    });
    let collect_statistics_parameters = || {
        if point_statistics.is_none() && context.scoring.is_none() {
            parameterized
                .as_ref()
                .and_then(|plan| {
                    single_node_statistics_filter(plan.logical())?;
                    let planning = context.planning_cache.borrow();
                    let statistics = planning.statistics.as_ref()?;
                    if statistics.property_distributions.is_empty() {
                        return None;
                    }
                    let values = parameter_statistics_values(plan, parameters)?;
                    Some(indexed_equality_statistics_parameters(
                        plan.logical(),
                        context.catalog,
                        statistics,
                        &values,
                    ))
                })
                .unwrap_or_default()
        } else {
            StatisticsParameters::default()
        }
    };
    let mut statistics_parameters = collect_statistics_parameters();
    let scoring_cache_key = context.scoring.map(BoundScoringRequest::cache_key);
    if physical_cache_mode == PlanCacheMode::Use {
        let parameterized_plan = parameterized
            .as_ref()
            .expect("parameterized plan exists in use mode");
        let environment = environment_hint
            .as_ref()
            .expect("optimizer environment exists for a parameterized plan");
        let lookup_key = BorrowedPlanCacheKey {
            normalized_query: &normalized_plan_cache_query,
            parameters: parameterized_plan.cache_key(),
            environment,
            max_optimizer_groups: context.config.max_optimizer_groups,
            access_control: context.access_control.map(|ac| AccessControlKeyRef {
                policy_epoch: ac.policy_epoch(),
                visibility_property: ac.visibility_property(),
                visibility_value_count: ac.allowed_visibility_values().len(),
            }),
            scoring: scoring_cache_key.as_ref(),
            point_statistics: point_statistics
                .as_ref()
                .map(|point| PointStatisticsKeyRef {
                    label: point.label,
                    property: point.property,
                    matched_rows: point.matched_rows,
                    index_seek_is_cheaper: point.index_seek_is_cheaper,
                }),
            statistics_values: &statistics_parameters.classes,
        };
        let cached = context
            .cache
            .borrow_mut()
            .get(&lookup_key as &dyn PlanCacheKeyRef);
        if let Some(cached) = cached {
            let can_share_template = !cached.has_parameter_slots
                && !cached.has_source_regexes
                && context.scoring.is_none();
            let physical_plan = if can_share_template {
                Arc::clone(&cached.physical_template)
            } else {
                let mut physical_plan = bind_physical_plan_parameters(
                    &cached.physical_template,
                    execution_parameters.as_ref(),
                    cached.has_parameter_slots,
                )?;
                if cached.has_source_regexes && !cached.has_parameter_slots {
                    prepare_physical_regexes_for_execution(&mut physical_plan)?;
                }
                if let Some(scoring) = context.scoring {
                    scoring.rebind(&mut physical_plan)?;
                }
                Arc::new(physical_plan)
            };
            let trace = match trace_mode {
                PlanTraceMode::Template => DeferredPlanTrace::CachedHit {
                    cached: Arc::clone(&cached),
                    query_digest: query_identity.query_digest_arc(),
                    binding_template_hit,
                    has_scoring: context.scoring.is_some(),
                    access_control_policy_epoch: context
                        .access_control
                        .map(QueryAccessControlContext::policy_epoch),
                },
                PlanTraceMode::Bound => {
                    let query_optimizer = make_query_optimizer();
                    let mut trace = cached.trace.clone();
                    trace.query_digest = Some(query_identity.query_digest().to_string());
                    refresh_plan_trace(
                        &query_optimizer,
                        &mut trace,
                        &physical_plan,
                        trace_mode,
                        &context,
                    );
                    trace
                        .decisions
                        .push("plan cache hit: parameterized physical plan template".to_string());
                    if binding_template_hit {
                        trace
                            .decisions
                            .push("parameter binding cache hit: proven logical template".into());
                    }
                    record_access_control_plan_decision(&mut trace, context.access_control);
                    DeferredPlanTrace::Materialized(Box::new(trace))
                }
            };
            return Ok(OptimizedQueryPlan {
                query_identity: Some(query_identity),
                output_columns: cached.output_columns.clone(),
                physical_plan,
                trace,
                cardinality_estimate_scope: match trace_mode {
                    PlanTraceMode::Template => PlanCardinalityEstimateScope::TemplatePlan,
                    PlanTraceMode::Bound => PlanCardinalityEstimateScope::BoundPlan,
                },
                plan_cache_lookup: PlanCacheLookup::Hit,
                optimizer_environment: environment_hint
                    .expect("optimizer environment exists for a parameterized plan"),
                configured_max_optimizer_groups: context.config.max_optimizer_groups,
                effective_max_optimizer_groups,
                statement_clock: hawdb_core::temporal::statement_now(),
            });
        }
    }
    let query_optimizer = make_query_optimizer();
    let mut logical = if let Some(parameterized) = &parameterized {
        parameterized.logical().clone()
    } else {
        planner::plan_with_params(statement_body(statement), parameters)?
    };
    let output_columns: Option<Arc<[String]>> =
        output_schema::logical_output_columns(&logical, context.scoring.is_some()).map(Arc::from);
    if let Some(access_control) = context.access_control {
        logical = apply_access_control_to_logical_plan(
            logical,
            access_control,
            cache_mode == PlanCacheMode::Use,
        )?;
    }
    let catalog_access = optimizer_catalog_access_for_logical(
        &context,
        &logical,
        point_statistics.as_ref(),
        environment_hint.as_ref(),
    );
    // A miss can publish fresher statistics. Bind both costing and the cache
    // class to that same generation rather than the pre-lookup snapshot.
    statistics_parameters = collect_statistics_parameters();
    // Shape proofs are needed only on an ordered-query miss. Point queries and
    // all cache hits retain the shared catalog without cloning it.
    let has_parameter_slots = parameterized
        .as_ref()
        .is_some_and(|plan| plan.slot_count() > 0);
    let needs_type_proofs = has_parameter_slots
        && catalog_access.environment.has_ordered_composite_indexes()
        && ordered_query_shape(&logical);
    let query_catalog =
        (needs_type_proofs || !statistics_parameters.values.is_empty()).then(|| {
            catalog_access
                .catalog
                .as_ref()
                .clone()
                .with_statistics_parameter_values(statistics_parameters.values.clone())
                .with_parameter_scalar_types(parameter_scalar_types(
                    parameterized
                        .as_ref()
                        .expect("parameter proofs require a parameterized plan"),
                    parameters,
                ))
        });
    let planning_catalog = query_catalog.as_ref().unwrap_or(&catalog_access.catalog);
    let logical_root = LogicalPlanRoot::new(logical);
    let physical_root = query_optimizer
        .optimize_root_with_catalog_and_directive(
            &logical_root,
            planning_catalog,
            context.optimizer_search,
        )
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!(
                    "optimizer search directive could not be honored: {error}"
                ))
            })
        })?;
    let (physical_template, mut trace) = physical_root.into_parts();
    if binding_template_hit {
        trace
            .decisions
            .push("parameter binding cache hit: proven logical template".into());
    }
    let physical_template = match context.scoring {
        Some(scoring) => scoring.attach_template(physical_template)?,
        None => physical_template,
    };
    if context.scoring.is_some() {
        query_optimizer.refresh_trace_for_physical_plan(
            &mut trace,
            &physical_template,
            &catalog_access.catalog,
        );
    }
    trace.decisions.extend(catalog_access.decisions);
    let has_parameter_slots = parameterized
        .as_ref()
        .is_some_and(|parameterized| parameterized.slot_count() > 0)
        || (cache_mode == PlanCacheMode::Use && context.access_control.is_some());
    let can_share_miss = physical_cache_mode == PlanCacheMode::Use
        && !has_parameter_slots
        && context.scoring.is_none();
    let mut physical_plan = if can_share_miss {
        None
    } else {
        let mut plan = bind_physical_plan_parameters(
            &physical_template,
            execution_parameters.as_ref(),
            has_parameter_slots,
        )?;
        if let Some(scoring) = context.scoring {
            scoring.rebind(&mut plan)?;
        }
        Some(Arc::new(plan))
    };
    if let Some(parameterized) = &parameterized {
        trace.decisions.push(format!(
            "parameterized plan template: slots={} exact_variants={}",
            parameterized.slot_count(),
            parameterized.exact_variant_count()
        ));
    }
    let cached_trace = (physical_cache_mode == PlanCacheMode::Use).then(|| {
        let mut cached_trace = trace.clone();
        refresh_materialized_plan_trace(&mut cached_trace, &physical_template);
        cached_trace
    });
    let plan_for_trace = physical_plan.as_deref().unwrap_or(&physical_template);
    match trace_mode {
        PlanTraceMode::Template => refresh_materialized_plan_trace(&mut trace, plan_for_trace),
        PlanTraceMode::Bound => query_optimizer.refresh_trace_for_physical_plan(
            &mut trace,
            plan_for_trace,
            &catalog_access.catalog,
        ),
    }
    record_access_control_plan_decision(&mut trace, context.access_control);
    if physical_cache_mode == PlanCacheMode::Use {
        let key = PlanCacheKey {
            normalized_query: normalized_plan_cache_query.as_ref().to_owned(),
            parameters: parameterized
                .as_ref()
                .expect("parameterized plan exists in use mode")
                .cache_key()
                .clone(),
            environment: catalog_access.environment.clone(),
            max_optimizer_groups: context.config.max_optimizer_groups,
            access_control: context.access_control.map(AccessControlPlanCacheKey::from),
            scoring: scoring_cache_key,
            point_statistics: point_statistics.as_ref().map(PointStatisticsKey::from),
            statistics_values: statistics_parameters.classes,
        };
        let mut cached = Arc::new(CachedPlan {
            physical_template: Arc::new(physical_template),
            output_columns: output_columns.clone(),
            trace: cached_trace.expect("cached trace exists in physical cache use mode"),
            has_parameter_slots,
            has_source_regexes: false,
        });
        // Walk immutable ownership outside the host cache lock. Unknown or
        // overflowing retained allocations refuse admission without changing
        // the executable bound plan or weakening any query budget.
        let mut charged = key
            .retained_heap_bytes()
            .and_then(|key_bytes| key_bytes.checked_add(cached.retained_heap_bytes()?));
        if charged.is_none() {
            // Keep the cached owner immutable and bounded. Regex programs belong
            // only to execution clones; their validated sources remain cacheable.
            let source_template = Arc::get_mut(&mut cached).expect("new cache owner is exclusive");
            let template_mut = Arc::get_mut(&mut source_template.physical_template)
                .expect("new template owner is exclusive");
            if physical_plan.is_none() {
                // Keep compiled regex programs intact for this execution before
                // stripping the cached template copy.
                physical_plan = Some(Arc::new(template_mut.clone()));
            }
            source_template.has_source_regexes = prepare_physical_plan_for_cache(template_mut)?;
            charged = key
                .retained_heap_bytes()
                .and_then(|key_bytes| key_bytes.checked_add(cached.retained_heap_bytes()?));
        }
        let shared_plan = physical_plan
            .take()
            .unwrap_or_else(|| Arc::clone(&cached.physical_template));
        if let Some(charged) = charged {
            let admitted = context
                .cache
                .borrow_mut()
                .insert_weighted(key, cached, charged);
            trace.decisions.push(if admitted {
                format!("physical plan cache admission accepted: requested heap charge: {charged}")
            } else {
                format!("physical plan cache admission refused: entry/count/total limits; requested heap charge: {charged}")
            });
        } else {
            context.cache.borrow_mut().record_rejected_admission();
            trace.decisions.push(
                "physical plan cache admission refused: retained allocation cannot be bounded"
                    .into(),
            );
        }
        trace
            .decisions
            .push("plan cache miss: optimized parameterized physical plan template".to_string());
        return Ok(OptimizedQueryPlan {
            query_identity: Some(query_identity),
            output_columns,
            physical_plan: shared_plan,
            trace: DeferredPlanTrace::Materialized(Box::new(trace)),
            cardinality_estimate_scope: match trace_mode {
                PlanTraceMode::Template => PlanCardinalityEstimateScope::TemplatePlan,
                PlanTraceMode::Bound => PlanCardinalityEstimateScope::BoundPlan,
            },
            plan_cache_lookup: PlanCacheLookup::Miss,
            optimizer_environment: catalog_access.environment,
            configured_max_optimizer_groups: context.config.max_optimizer_groups,
            effective_max_optimizer_groups,
            statement_clock: hawdb_core::temporal::statement_now(),
        });
    } else if let PlanCacheMode::Bypass(reason) = physical_cache_mode {
        context.cache.borrow_mut().record_bypass();
        trace
            .decisions
            .push(format!("plan cache bypass: {}", reason.as_str()));
        return Ok(OptimizedQueryPlan {
            query_identity: Some(query_identity),
            output_columns,
            physical_plan: physical_plan.expect("bypass mode always binds an owned plan"),
            trace: DeferredPlanTrace::Materialized(Box::new(trace)),
            cardinality_estimate_scope: PlanCardinalityEstimateScope::BoundPlan,
            plan_cache_lookup: PlanCacheLookup::Bypass(reason),
            optimizer_environment: catalog_access.environment,
            configured_max_optimizer_groups: context.config.max_optimizer_groups,
            effective_max_optimizer_groups,
            statement_clock: hawdb_core::temporal::statement_now(),
        });
    }
    unreachable!("plan cache mode must be either use or bypass")
}

fn ordered_query_shape(logical: &LogicalPlan) -> bool {
    match logical {
        LogicalPlan::UnionAll { left, right } => {
            ordered_query_shape(left) || ordered_query_shape(right)
        }
        LogicalPlan::Sort { .. } => true,
        LogicalPlan::Limit { input, .. } | LogicalPlan::Project { input, .. } => {
            ordered_query_shape(input)
        }
        _ => false,
    }
}

fn tracks_property_proofs(logical: &LogicalPlan) -> bool {
    match logical {
        LogicalPlan::Sort { .. } | LogicalPlan::Distinct { .. } => true,
        LogicalPlan::Aggregate {
            group_keys, input, ..
        } => !group_keys.is_empty() || tracks_property_proofs(input),
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. } => tracks_property_proofs(input),
        LogicalPlan::UnionAll { left, right }
        | LogicalPlan::NodeCartesianProduct { left, right } => {
            tracks_property_proofs(left) || tracks_property_proofs(right)
        }
        _ => false,
    }
}

fn refresh_materialized_plan_trace(trace: &mut OptimizerTrace, physical_plan: &PhysicalPlan) {
    trace.selected_plan = physical_plan.explain(0);
    trace.selected_plan_fingerprint = physical_plan.fingerprint();
}

fn optimizer_catalog_access_for_logical<S: crate::executor::ExecutionStore>(
    context: &PlanCacheContext<'_, S>,
    logical: &LogicalPlan,
    point_statistics: Option<&PointStatistics<'_>>,
    environment_hint: Option<&OptimizerEnvironmentKey>,
) -> OptimizerCatalogAccess {
    if let Some(point) = point_statistics {
        let environment = environment_hint
            .expect("point statistics require a cache environment")
            .clone();
        let statistics = hawdb_storage::statistics::graph_statistics_from_basic(
            context.store.basic_statistics(),
            false,
        );
        let catalog = Arc::new(
            optimizer_catalog_from_graph_statistics(context.catalog, &statistics)
                .with_ordered_range_indexes(environment.ordered_range_indexes().to_vec())
                .with_ordered_composite_indexes(environment.ordered_composite_proofs())
                .with_property_equality_row_count(
                    point.label.to_owned(),
                    point.property.to_owned(),
                    point.matched_rows,
                ),
        );
        return OptimizerCatalogAccess {
            environment,
            catalog,
            decisions: vec![format!("optimizer statistics: bounded indexed equality on {}.{} has {} snapshot-local candidates; advanced statistics not requested", point.label, point.property, point.matched_rows)],
        };
    }
    let shape = match logical {
        LogicalPlan::CreateNode { .. } => "graph-independent CreateNode",
        LogicalPlan::CreateNodes { .. } => "graph-independent CreateNodes",
        LogicalPlan::UnwindMutation {
            operation: BatchMutationOperation::CreateNode { .. },
            ..
        } => "graph-independent UnwindCreateNode",
        LogicalPlan::GraphAlgorithm { .. } => "leaf GraphAlgorithm",
        _ => return optimizer_catalog_access(context, tracks_property_proofs(logical)),
    };
    // These bound leaves have no logical input or competing access path. Keep
    // schema and maintained counts current without scanning data or publishing
    // a statistics generation that a subsequent graph read could reuse.
    let statistics = hawdb_storage::statistics::graph_statistics_from_basic(
        context.store.basic_statistics(),
        false,
    );
    let environment = environment_hint.cloned().unwrap_or_else(|| {
        context
            .planning_cache
            .borrow_mut()
            .environment_without_size_classes(context.catalog, context.store)
    });
    let catalog = Arc::new(
        optimizer_catalog_from_graph_statistics(context.catalog, &statistics)
            .with_ordered_range_indexes(environment.ordered_range_indexes().to_vec())
            .with_ordered_composite_indexes(environment.ordered_composite_proofs()),
    );
    OptimizerCatalogAccess {
        environment,
        catalog,
        decisions: vec![format!(
            "optimizer statistics: {shape} uses live schema and maintained basic counts; advanced statistics not requested"
        )],
    }
}

fn optimizer_catalog_access<S: crate::executor::ExecutionStore>(
    context: &PlanCacheContext<'_, S>,
    tracks_properties: bool,
) -> OptimizerCatalogAccess {
    context.planning_cache.borrow_mut().optimizer_catalog(
        context.catalog,
        context.store,
        context.config.optimizer_statistics_inline_commit_lag,
        tracks_properties,
    )
}

fn refresh_plan_trace<S: crate::executor::ExecutionStore>(
    optimizer: &CascadesOptimizer,
    trace: &mut OptimizerTrace,
    physical_plan: &PhysicalPlan,
    trace_mode: PlanTraceMode,
    context: &PlanCacheContext<'_, S>,
) {
    match trace_mode {
        PlanTraceMode::Template => refresh_materialized_plan_trace(trace, physical_plan),
        PlanTraceMode::Bound => {
            // This leaf's lowering and cost have no statistical inputs, even
            // when refreshing a cached plan's bound explanation.
            let catalog = if matches!(physical_plan, PhysicalPlan::GraphAlgorithm { .. }) {
                let statistics = hawdb_storage::statistics::graph_statistics_from_basic(
                    context.store.basic_statistics(),
                    false,
                );
                Arc::new(optimizer_catalog_from_graph_statistics(
                    context.catalog,
                    &statistics,
                ))
            } else {
                optimizer_catalog_access(context, true).catalog
            };
            optimizer.refresh_trace_for_physical_plan(trace, physical_plan, &catalog);
            trace.decisions.push(
                "selected physical plan estimates refreshed for bound parameters".to_string(),
            );
        }
    }
}

fn required_runtime_capability(
    statement: &cypher::Statement,
) -> Option<hawdb_core::RuntimeCapability> {
    match statement {
        cypher::Statement::CreateFullTextIndex(_) => {
            Some(hawdb_core::RuntimeCapability::FullTextSearch)
        }
        cypher::Statement::VectorSearch(_) => Some(hawdb_core::RuntimeCapability::VectorSearch),
        cypher::Statement::ProjectGraph(_) | cypher::Statement::GraphAlgorithm(_) => {
            Some(hawdb_core::RuntimeCapability::GraphAnalytics)
        }
        cypher::Statement::Pipeline(query) => query.clauses.iter().find_map(|clause| {
            let cypher::ClauseKind::Call { procedure, .. } = &clause.kind else {
                return None;
            };
            Some(match &procedure.kind {
                cypher::ProcedureCallKind::GraphSeedSearch(_) => return None,
                cypher::ProcedureCallKind::VectorSearch(_)
                | cypher::ProcedureCallKind::VectorIndexSearch(_) => {
                    hawdb_core::RuntimeCapability::VectorSearch
                }
                cypher::ProcedureCallKind::TextSearch(_) => {
                    hawdb_core::RuntimeCapability::FullTextSearch
                }
                cypher::ProcedureCallKind::GraphAlgorithm { .. }
                | cypher::ProcedureCallKind::ProjectGraph { .. } => {
                    hawdb_core::RuntimeCapability::GraphAnalytics
                }
            })
        }),
        _ => None,
    }
}

fn record_access_control_plan_decision(
    trace: &mut OptimizerTrace,
    access_control: Option<&QueryAccessControlContext>,
) {
    if let Some(access_control) = access_control {
        trace.decisions.push(format!(
            "access control policy epoch {} bound to plan cache key",
            access_control.policy_epoch()
        ));
        trace
            .decisions
            .push("access control scope values bound for this execution".to_string());
    }
}

fn parameters_with_access_control<'a>(
    parameters: &'a BTreeMap<String, Value>,
    access_control: Option<&QueryAccessControlContext>,
) -> Cow<'a, BTreeMap<String, Value>> {
    let Some(access_control) = access_control else {
        return Cow::Borrowed(parameters);
    };
    let mut execution_parameters = parameters.clone();
    execution_parameters.insert(
        ACCESS_CONTROL_VALUES_PARAMETER.to_string(),
        Value::List(
            access_control
                .allowed_visibility_values()
                .iter()
                .cloned()
                .map(Value::String)
                .collect(),
        ),
    );
    Cow::Owned(execution_parameters)
}

/// Applies the node visibility policy, then refuses the plan if a pattern
/// program or endpoint read anywhere in it escaped the policy.
fn apply_access_control_to_logical_plan(
    logical: LogicalPlan,
    access_control: &QueryAccessControlContext,
    parameterized_values: bool,
) -> Result<LogicalPlan> {
    let predicate_for = |variable: &str| {
        access_control_node_predicate(variable, access_control, parameterized_values)
    };
    let logical = hawdb_plan_cypher::apply_node_visibility_predicates(logical, &predicate_for);
    hawdb_plan_cypher::validate_node_visibility_predicates(&logical, &predicate_for)?;
    Ok(logical)
}

fn access_control_node_predicate(
    variable: &str,
    access_control: &QueryAccessControlContext,
    parameterized_values: bool,
) -> Predicate {
    let values = access_control
        .allowed_visibility_values()
        .iter()
        .cloned()
        .map(Value::String)
        .collect::<Vec<_>>();
    Predicate::PropertyIn {
        variable: variable.to_string(),
        property: access_control.visibility_property().to_string(),
        values: if parameterized_values {
            parameterize_value_list(ACCESS_CONTROL_VALUES_PARAMETER, &values)
        } else {
            values
        },
    }
}

pub(super) fn statement_uses_plan_cache(statement: &cypher::Statement) -> bool {
    match statement_body(statement) {
        // Compound reads can contain uncached sources. Keep the whole
        // statement uncached until all branch eligibility checks are shared.
        cypher::Statement::UnionAll(_) => false,
        cypher::Statement::Pipeline(query) => {
            // Preserve legacy cache boundaries when queries move to clause ASTs.
            // Eligibility is not a substitute for semantic binding validation.
            !query.clauses.is_empty()
                && query.clauses.iter().all(|clause| match &clause.kind {
                    cypher::ClauseKind::Match {
                        patterns,
                        predicate,
                        ..
                    } => determinism::match_is_deterministic(patterns, predicate.as_ref()),
                    cypher::ClauseKind::With(projection)
                    | cypher::ClauseKind::Return(projection) => {
                        determinism::projection_is_deterministic(projection)
                    }
                    cypher::ClauseKind::Call { procedure, .. } => match &procedure.kind {
                        cypher::ProcedureCallKind::GraphAlgorithm { options, .. } => {
                            determinism::graph_options_are_deterministic(options)
                        }
                        cypher::ProcedureCallKind::VectorIndexSearch(_)
                        | cypher::ProcedureCallKind::VectorSearch(_)
                        | cypher::ProcedureCallKind::TextSearch(_)
                        | cypher::ProcedureCallKind::GraphSeedSearch(_)
                        | cypher::ProcedureCallKind::ProjectGraph { .. } => false,
                    },
                    // The plan keeps only the source and its parameter name;
                    // every execution opens and reads the file again.
                    cypher::ClauseKind::LoadCsv(_) => true,
                    cypher::ClauseKind::For { .. }
                    | cypher::ClauseKind::Unwind { .. }
                    | cypher::ClauseKind::UnwindExpression { .. }
                    | cypher::ClauseKind::CorrelatedCall { .. }
                    | cypher::ClauseKind::Create(_)
                    | cypher::ClauseKind::Merge { .. }
                    | cypher::ClauseKind::Set(_)
                    | cypher::ClauseKind::Delete { .. } => false,
                })
        }

        cypher::Statement::GraphAlgorithm(query) => {
            determinism::graph_options_are_deterministic(&query.options)
        }
        _ => false,
    }
}

// Retained query ownership: CachedPlan.
hawdb_core::impl_retained_heap_for_struct!(CachedPlan {
    physical_template,
    output_columns,
    trace,
    has_parameter_slots,
    has_source_regexes
});

#[cfg(test)]
mod tests;
