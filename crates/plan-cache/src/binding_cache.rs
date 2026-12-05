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

//! Bounded parameter-template retention, independent of database configuration
//! and host locking. Lookups return shared templates so expensive validation,
//! planning and admission preparation can run outside a caller's lock.

use crate::{
    parameter_binding_shape_fingerprint, LfuCache, ParameterBindingTemplate,
    ParameterizedLogicalPlan, PlanCacheStats,
};
use hawdb_core::Value;
use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParameterBindingCacheConfig {
    pub max_entries: Option<usize>,
    pub max_bytes: usize,
}

trait ParameterBindingKeyRef {
    fn query(&self) -> &str;
    fn fingerprint(&self) -> u64;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ParameterBindingKey {
    query: String,
    fingerprint: u64,
}

impl ParameterBindingKeyRef for ParameterBindingKey {
    fn query(&self) -> &str {
        &self.query
    }

    fn fingerprint(&self) -> u64 {
        self.fingerprint
    }
}

struct BorrowedBindingKey<'a> {
    query: &'a str,
    fingerprint: u64,
}

impl ParameterBindingKeyRef for BorrowedBindingKey<'_> {
    fn query(&self) -> &str {
        self.query
    }

    fn fingerprint(&self) -> u64 {
        self.fingerprint
    }
}

impl<'a> Borrow<dyn ParameterBindingKeyRef + 'a> for ParameterBindingKey {
    fn borrow(&self) -> &(dyn ParameterBindingKeyRef + 'a) {
        self
    }
}

impl PartialEq for dyn ParameterBindingKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.fingerprint() == other.fingerprint() && self.query() == other.query()
    }
}

impl Eq for dyn ParameterBindingKeyRef + '_ {}

impl Hash for dyn ParameterBindingKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.query().hash(state);
        self.fingerprint().hash(state);
    }
}

impl Hash for ParameterBindingKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.query.as_str().hash(state);
        self.fingerprint.hash(state);
    }
}

#[derive(Debug, Clone)]
pub struct ParameterBindingCache {
    config: ParameterBindingCacheConfig,
    templates: LfuCache<ParameterBindingKey, Arc<ParameterBindingTemplate>>,
}

/// Only the cache owner can construct a conservatively charged admission.
pub struct ParameterBindingAdmission {
    key: ParameterBindingKey,
    template: Arc<ParameterBindingTemplate>,
    retained_bytes: usize,
}

impl ParameterBindingCache {
    pub fn new(config: ParameterBindingCacheConfig) -> Self {
        Self {
            config,
            templates: LfuCache::with_byte_limit(config.max_entries, Some(config.max_bytes)),
        }
    }

    pub fn config(&self) -> ParameterBindingCacheConfig {
        self.config
    }

    pub fn fingerprint(parameters: &BTreeMap<String, Value>) -> u64 {
        parameter_binding_shape_fingerprint(parameters)
    }

    pub fn key(query: &str, parameters: &BTreeMap<String, Value>) -> (String, u64) {
        (query.to_owned(), Self::fingerprint(parameters))
    }

    /// Borrowed lookup that avoids cloning `query` on cache hits.
    ///
    /// The fingerprint selects a candidate only. Callers must validate the full
    /// shape and exact guards with `ParameterBindingTemplate::reuse`.
    pub fn lookup_borrowed(
        &mut self,
        query: &str,
        fingerprint: u64,
    ) -> Option<Arc<ParameterBindingTemplate>> {
        let key = BorrowedBindingKey { query, fingerprint };
        self.templates.get(&key as &dyn ParameterBindingKeyRef)
    }

    /// The fingerprint selects a candidate only. Callers must validate the full
    /// shape and exact guards with `ParameterBindingTemplate::reuse`.
    pub fn lookup(&mut self, key: &(String, u64)) -> Option<Arc<ParameterBindingTemplate>> {
        self.lookup_borrowed(&key.0, key.1)
    }

    pub fn prepare_admission(
        key: (String, u64),
        plan: &ParameterizedLogicalPlan,
        parameters: &BTreeMap<String, Value>,
    ) -> Option<ParameterBindingAdmission> {
        let template = ParameterBindingTemplate::new(plan, parameters)?;
        let retained_bytes = template
            .retained_heap_bytes()?
            .checked_add(key.0.capacity())?;
        Some(ParameterBindingAdmission {
            key: ParameterBindingKey {
                query: key.0,
                fingerprint: key.1,
            },
            template: Arc::new(template),
            retained_bytes,
        })
    }

    pub fn admit(&mut self, admission: ParameterBindingAdmission) {
        self.templates
            .insert_weighted(admission.key, admission.template, admission.retained_bytes);
    }

    pub fn stats(&self) -> PlanCacheStats {
        self.templates.stats()
    }
    pub fn charged_bytes(&self) -> Option<usize> {
        self.templates.charged_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parameterize_logical_plan;

    #[test]
    fn shared_template_can_be_bound_after_the_cache_is_dropped() {
        let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
        let statement = hawdb_cypher::parse(query).unwrap();
        let values = |id| BTreeMap::from([("ids".to_owned(), Value::List(vec![Value::Int(id)]))]);
        let parameters = values(1);
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        let config = ParameterBindingCacheConfig {
            max_entries: Some(2),
            max_bytes: 1024 * 1024,
        };
        let mut cache = ParameterBindingCache::new(config);
        let key = ParameterBindingCache::key(query, &parameters);
        assert!(cache.lookup(&key).is_none());
        cache.admit(
            ParameterBindingCache::prepare_admission(key.clone(), &plan, &parameters).unwrap(),
        );
        let template = cache.lookup(&key).unwrap();
        assert!(cache.charged_bytes().unwrap() <= config.max_bytes);
        drop(cache);
        let rebound = values(9);
        assert_eq!(
            template.reuse(&rebound).unwrap(),
            parameterize_logical_plan(&statement, &rebound).unwrap()
        );
    }

    #[test]
    fn prepared_admissions_are_rechecked_against_the_receiving_cache_budget() {
        let query = "MATCH (n:Item) WHERE n.id IN $ids RETURN n.id";
        let statement = hawdb_cypher::parse(query).unwrap();
        let parameters = BTreeMap::from([("ids".to_owned(), Value::List(vec![Value::Int(1)]))]);
        let plan = parameterize_logical_plan(&statement, &parameters).unwrap();
        for max_bytes in [0, 1] {
            let key = ParameterBindingCache::key(query, &parameters);
            let candidate =
                ParameterBindingCache::prepare_admission(key.clone(), &plan, &parameters).unwrap();
            let mut cache = ParameterBindingCache::new(ParameterBindingCacheConfig {
                max_entries: Some(128),
                max_bytes,
            });
            cache.admit(candidate);
            assert!(cache.lookup(&key).is_none());
            assert_eq!(cache.stats().entries, 0);
            assert_eq!(cache.charged_bytes(), Some(0));
        }
    }

    #[test]
    fn borrowed_lookup_matches_owned_key_lookup() {
        let query = "MATCH (n:Item) WHERE n.id = $id RETURN n.id";
        let statement = hawdb_cypher::parse(query).unwrap();
        let params_int = BTreeMap::from([("id".to_owned(), Value::Int(7))]);
        let params_str = BTreeMap::from([("id".to_owned(), Value::String("seven".into()))]);
        let plan = parameterize_logical_plan(&statement, &params_int).unwrap();
        let mut cache = ParameterBindingCache::new(ParameterBindingCacheConfig {
            max_entries: Some(4),
            max_bytes: 1024 * 1024,
        });
        let fp_int = ParameterBindingCache::fingerprint(&params_int);
        let fp_str = ParameterBindingCache::fingerprint(&params_str);
        assert!(cache.lookup_borrowed(query, fp_int).is_none());

        let owned_key = ParameterBindingCache::key(query, &params_int);
        cache.admit(
            ParameterBindingCache::prepare_admission(owned_key.clone(), &plan, &params_int)
                .unwrap(),
        );

        let via_borrowed = cache.lookup_borrowed(query, fp_int).unwrap();
        let via_owned = cache.lookup(&owned_key).unwrap();
        assert!(Arc::ptr_eq(&via_borrowed, &via_owned));
        assert!(cache.lookup_borrowed(query, fp_str).is_none());
        assert!(cache
            .lookup_borrowed("MATCH (n:Other) RETURN n.id", fp_int)
            .is_none());
        assert_eq!(cache.stats().hits, 2);
        assert_eq!(cache.stats().misses, 3);
    }
}
