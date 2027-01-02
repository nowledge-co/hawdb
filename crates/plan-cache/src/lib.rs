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

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

use std::borrow::Borrow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::hash::Hash;

mod binding_cache;
#[doc(hidden)]
pub mod determinism;
#[doc(hidden)]
pub mod output_schema;
mod schema;
mod template;

#[doc(hidden)]
pub use binding_cache::{
    ParameterBindingAdmission, ParameterBindingCache, ParameterBindingCacheConfig,
};
#[doc(hidden)]
pub use schema::OptimizerSchemaKey;

pub use template::{
    bind_physical_plan_parameters, parameter_binding_shape_fingerprint, parameter_scalar_types,
    parameter_statistics_values, parameterize_logical_plan, parameterize_value_list,
    prepare_physical_plan_for_cache, prepare_physical_regexes_for_execution,
    resolve_plan_template_value, ParameterBindingTemplate, ParameterizedLogicalPlan,
    PlanParameterCacheKey,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanCacheLookup {
    Hit,
    Miss,
    Bypass(PlanCacheBypassReason),
}

impl PlanCacheLookup {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Bypass(_) => "bypass",
        }
    }

    pub const fn bypass_reason(self) -> Option<PlanCacheBypassReason> {
        match self {
            Self::Bypass(reason) => Some(reason),
            Self::Hit | Self::Miss => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanCacheBypassReason {
    MutationPlanning,
    OptimizerDirective,
    StatementNotCacheable,
    /// Legacy diagnostic spelling retained for host source compatibility.
    /// CASE templates now use ordinary weighted admission; no planner emits it.
    ParameterizedCaseTemplate,
}

impl PlanCacheBypassReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MutationPlanning => "mutation_planning",
            Self::OptimizerDirective => "optimizer_directive",
            Self::StatementNotCacheable => "statement_not_cacheable",
            Self::ParameterizedCaseTemplate => "parameterized_case_template",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanCacheStats {
    pub max_entries: Option<usize>,
    /// Requested-heap retention limit; absent for a count-only cache.
    pub max_bytes: Option<usize>,
    /// Per-entry key/value limit, including the inline entry layout.
    pub max_entry_bytes: Option<usize>,
    /// Conservative retained charge, available only for weighted caches.
    pub charged_bytes: Option<usize>,
    pub entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub admissions: u64,
    pub disabled_misses: u64,
    pub bypasses: u64,
    pub evictions: u64,
    pub memory_pressure_events: u64,
    pub rejected_admissions: u64,
}

#[derive(Debug, Clone, PartialEq)]
struct LfuCacheEntry<V> {
    value: V,
    frequency: u64,
    last_access_tick: u64,
    heap_charge: usize,
}

type VictimHeap<K> = BinaryHeap<Reverse<(u64, u64, K)>>;

#[derive(Debug, Clone)]
pub struct LfuCache<K, V> {
    max_entries: Option<usize>,
    max_bytes: Option<usize>,
    max_entry_bytes: Option<usize>,
    entry_heap_charge: usize,
    table_capacity_high_water: usize,
    entries: HashMap<K, LfuCacheEntry<V>>,
    victims: Option<Box<VictimHeap<K>>>,
    access_tick: u64,
    hits: u64,
    misses: u64,
    admissions: u64,
    disabled_misses: u64,
    bypasses: u64,
    evictions: u64,
    memory_pressure_events: u64,
    rejected_admissions: u64,
}

impl<V: Clone> LfuCache<std::sync::Arc<str>, V> {
    /// Count-only cache for shared query text. Build an eviction index only
    /// on overflow. Heap keys share the allocation holding the SQL text.
    pub fn with_shared_text_keys(max_entries: Option<usize>) -> Self {
        let mut cache = Self::new(max_entries);
        if max_entries.is_some_and(|n| n >= 64) {
            cache.victims = Some(Box::default());
        }
        cache
    }
}

impl<K, V> LfuCache<K, V>
where
    K: Eq + Hash + Ord + Clone,
    V: Clone,
{
    pub fn new(max_entries: Option<usize>) -> Self {
        Self::with_byte_limit(max_entries, None)
    }

    /// A byte-limited cache requires `insert_weighted` with conservative heap
    /// charges for both key and value. Table storage is charged separately.
    pub fn with_byte_limit(max_entries: Option<usize>, max_bytes: Option<usize>) -> Self {
        Self::with_byte_limits(max_entries, max_bytes, None)
    }

    /// Bound both aggregate retention and one key/value entry. The per-entry
    /// limit includes its inline layout; the aggregate additionally accounts
    /// for spare hash-table capacity. Zero disables retention.
    pub fn with_byte_limits(
        max_entries: Option<usize>,
        max_bytes: Option<usize>,
        max_entry_bytes: Option<usize>,
    ) -> Self {
        Self {
            max_entries,
            max_bytes,
            max_entry_bytes,
            entry_heap_charge: 0,
            table_capacity_high_water: 0,
            entries: HashMap::new(),
            victims: None,
            access_tick: 0,
            hits: 0,
            misses: 0,
            admissions: 0,
            disabled_misses: 0,
            bypasses: 0,
            evictions: 0,
            memory_pressure_events: 0,
            rejected_admissions: 0,
        }
    }

    /// Look up an entry without mutating LFU frequency, access recency, or
    /// hit/miss statistics (for auxiliary metadata such as observability
    /// identity slots).
    pub fn peek<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.max_entries == Some(0)
            || self.max_bytes == Some(0)
            || self.max_entry_bytes == Some(0)
        {
            return None;
        }
        self.entries.get(key).map(|entry| &entry.value)
    }

    pub fn get<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if self.max_entries == Some(0)
            || self.max_bytes == Some(0)
            || self.max_entry_bytes == Some(0)
        {
            self.misses += 1;
            self.disabled_misses += 1;
            return None;
        }
        self.access_tick = self.access_tick.saturating_add(1);
        let Some(entry) = self.entries.get_mut(key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        entry.frequency = entry.frequency.saturating_add(1);
        entry.last_access_tick = self.access_tick;
        Some(entry.value.clone())
    }

    pub fn record_bypass(&mut self) {
        self.bypasses = self.bypasses.saturating_add(1);
    }

    pub fn record_rejected_admission(&mut self) {
        self.rejected_admissions = self.rejected_admissions.saturating_add(1);
    }

    /// Legacy count-only admission. Byte-limited caches refuse this path so
    /// callers cannot accidentally retain an uncharged key/value payload.
    pub fn insert(&mut self, key: K, value: V) {
        if self.max_bytes.is_none() && self.max_entry_bytes.is_none() {
            self.insert_weighted(key, value, 0);
        } else {
            self.rejected_admissions = self.rejected_admissions.saturating_add(1);
        }
    }

    /// Charge owned heap retained through the key/value, excluding their inline
    /// bucket layout. Rejected admissions leave an existing entry unchanged.
    /// In-flight cloned values are owned by callers, outside this cache bound.
    /// Returns whether admission checks accepted the entry. Subsequent LFU
    /// eviction can still remove it; this does not promise a future cache hit.
    pub fn insert_weighted(&mut self, key: K, value: V, heap_charge: usize) -> bool {
        let entry_bytes = heap_charge.checked_add(std::mem::size_of::<(K, LfuCacheEntry<V>)>());
        if entry_bytes.is_none()
            || self
                .max_entry_bytes
                .is_some_and(|limit| limit == 0 || entry_bytes.is_none_or(|bytes| bytes > limit))
            || self.max_entries == Some(0)
            || self.max_bytes.is_some_and(|limit| {
                // Pinned std's smallest nonempty table advertises three
                // entries. Refuse an entry that cannot fit even that table
                // before removing an existing key or evicting other plans.
                Self::table_heap_charge(3)
                    .and_then(|table| heap_charge.checked_add(table))
                    .is_none_or(|minimum| minimum > limit)
            })
        {
            self.rejected_admissions = self.rejected_admissions.saturating_add(1);
            return false;
        }
        let previous = self.entries.get(&key).map_or(0, |entry| entry.heap_charge);
        let Some(total) = self
            .entry_heap_charge
            .checked_sub(previous)
            .and_then(|bytes| bytes.checked_add(heap_charge))
        else {
            self.rejected_admissions = self.rejected_admissions.saturating_add(1);
            return false;
        };
        self.entry_heap_charge = total;
        self.access_tick = self.access_tick.saturating_add(1);
        // Replace the key too: an equal old key may retain more spare heap
        // capacity than the incoming key whose charge the caller supplied.
        if self.access_tick == u64::MAX {
            // The scan also handles ties with the protected insertion tick.
            self.victims = None;
        }
        let (key, frequency) = match self.entries.remove_entry(&key) {
            Some((old, entry)) => {
                // Shared text has no spare capacity. Keep the same allocation
                // as the index when concurrent misses publish equal SQL.
                let retained = if self.victims.is_some() { old } else { key };
                (retained, entry.frequency.saturating_add(1))
            }
            None => (key, 1),
        };
        // On count pressure the new key is protected. Select from the old
        // residents before adding it to the index. A replacement only raises
        // its rank and is repaired lazily like a hit.
        let mut indexed_victim = if frequency == 1 && self.max_entries == Some(self.entries.len()) {
            self.victims.as_mut().map(|heap| {
                let victim = Self::pop_victim(heap, &self.entries);
                heap.push(Reverse((1, self.access_tick, key.clone())));
                victim
            })
        } else {
            None
        };
        self.entries.insert(
            key,
            LfuCacheEntry {
                value,
                heap_charge,
                frequency,
                last_access_tick: self.access_tick,
            },
        );
        self.table_capacity_high_water =
            self.table_capacity_high_water.max(self.entries.capacity());
        self.admissions = self.admissions.saturating_add(1);
        if self.over_entry_limit() || self.over_byte_limit() {
            self.memory_pressure_events = self.memory_pressure_events.saturating_add(1);
        }
        // `shrink_to_fit` does not necessarily free buckets: tombstones can
        // lower `capacity()` while the original allocation remains. Rebuild a
        // compact table only when dead/tombstoned capacity actually exceeds
        // the live table so steady-state evictions avoid rehashing the map.
        if self.over_byte_limit() && self.should_compact_for_byte_pressure() {
            self.rebuild_compact_table();
        }
        let mut evicted = false;
        while self.over_entry_limit() || self.over_byte_limit() {
            let Some(victim) = indexed_victim.take().or_else(|| self.lfu_victim_key()) else {
                // An empty map must not retain an over-budget bucket buffer.
                self.entries = HashMap::new();
                self.table_capacity_high_water = 0;
                break;
            };
            let removed = self
                .entries
                .remove(&victim)
                .expect("selected victim exists");
            self.entry_heap_charge -= removed.heap_charge;
            self.evictions = self.evictions.saturating_add(1);
            evicted = true;
            if self.entries.is_empty() {
                self.entries = HashMap::new();
                self.table_capacity_high_water = 0;
            } else if self.over_byte_limit() && self.has_excess_table_capacity() {
                // Compact mid-eviction once dead capacity crosses the 2x
                // threshold so retained table charge does not force evicting
                // unrelated live entries.
                self.rebuild_compact_table();
            }
        }
        // Compact after eviction only when dead capacity exceeds the threshold
        // (`high_water > 2 * len`, floored at the minimum 3-slot table). This
        // keeps retained memory bounded while avoiding a full HashMap rebuild
        // on every single steady-state eviction.
        if evicted && !self.entries.is_empty() && self.has_excess_table_capacity() {
            self.rebuild_compact_table();
        }
        true
    }

    fn has_excess_table_capacity(&self) -> bool {
        self.table_capacity_high_water > self.entries.len().saturating_mul(2).max(3)
    }

    fn should_compact_for_byte_pressure(&self) -> bool {
        self.has_excess_table_capacity() || self.table_capacity_high_water > self.entries.capacity()
    }

    fn rebuild_compact_table(&mut self) {
        if self.entries.is_empty() {
            self.entries = HashMap::new();
            self.table_capacity_high_water = 0;
            return;
        }
        let entries = std::mem::take(&mut self.entries);
        self.entries = entries.into_iter().collect();
        self.table_capacity_high_water = self.entries.capacity();
    }

    pub fn max_bytes(&self) -> Option<usize> {
        self.max_bytes
    }

    /// Conservative requested-heap charge, including spare hash-table capacity.
    /// The pinned hashbrown table uses at most twice its original advertised
    /// capacity in buckets plus control bytes/alignment. Preserve the high-water
    /// capacity: tombstones can lower `HashMap::capacity()` without freeing its
    /// allocation. This excludes allocator rounding,
    /// the fixed cache object and heap owned by callers after cloning a value.
    pub fn charged_bytes(&self) -> Option<usize> {
        let index = match &self.victims {
            Some(heap) => heap
                .capacity()
                .checked_mul(std::mem::size_of::<(u64, u64, K)>())?
                .checked_add(std::mem::size_of::<VictimHeap<K>>())?,
            None => 0,
        };
        self.entry_heap_charge
            .checked_add(Self::table_heap_charge(self.table_capacity_high_water)?)?
            .checked_add(index)
    }

    fn table_heap_charge(capacity: usize) -> Option<usize> {
        if capacity == 0 {
            return Some(0);
        }
        let buckets = capacity.checked_mul(2)?;
        let bucket = std::mem::size_of::<(K, LfuCacheEntry<V>)>().checked_add(1)?;
        buckets
            .checked_mul(bucket)?
            .checked_add(32)?
            .checked_add(std::mem::align_of::<(K, LfuCacheEntry<V>)>())
    }

    fn over_entry_limit(&self) -> bool {
        self.max_entries
            .is_some_and(|limit| self.entries.len() > limit)
    }

    fn over_byte_limit(&self) -> bool {
        self.max_bytes
            .is_some_and(|limit| self.charged_bytes().is_none_or(|bytes| bytes > limit))
    }

    // Each rank is a lower bound: hits can only increase frequency and
    // recency. Once the minimum is current it is the exact LFU/LRU victim.
    // Rebuild after a broad promotion wave to bound repair work.
    fn pop_victim(heap: &mut VictimHeap<K>, entries: &HashMap<K, LfuCacheEntry<V>>) -> K {
        let rebuild = || {
            BinaryHeap::from(
                entries
                    .iter()
                    .map(|(key, entry)| {
                        Reverse((entry.frequency, entry.last_access_tick, key.clone()))
                    })
                    .collect::<Vec<_>>(),
            )
        };
        if heap.is_empty() {
            *heap = rebuild();
        }
        for _ in 0..entries.len().div_ceil(entries.len().ilog2() as usize) {
            let mut top = heap.peek_mut().expect("full shared text cache");
            let Reverse((frequency, tick, key)) = &mut *top;
            let current = &entries[key];
            if (*frequency, *tick) == (current.frequency, current.last_access_tick) {
                let Reverse((_, _, victim)) = std::collections::binary_heap::PeekMut::pop(top);
                return victim;
            }
            *frequency = current.frequency;
            *tick = current.last_access_tick;
        }
        *heap = rebuild();
        let Reverse((_, _, victim)) = heap.pop().expect("rebuilt full shared text cache");
        victim
    }

    fn lfu_victim_key(&self) -> Option<K> {
        // On count pressure choose among residents. Otherwise every new
        // template can evict itself forever once all residents have hits.
        // Byte pressure still considers the incoming entry, so a large
        // candidate cannot displace many small hot plans just to fit.
        let protect_new = self.over_entry_limit() && !self.over_byte_limit();
        self.entries
            .iter()
            .min_by_key(|(key, entry)| {
                (
                    protect_new && entry.last_access_tick == self.access_tick,
                    entry.frequency,
                    entry.last_access_tick,
                    *key,
                )
            })
            .map(|(key, _)| key.clone())
    }

    pub fn stats(&self) -> PlanCacheStats {
        PlanCacheStats {
            max_entries: self.max_entries,
            max_bytes: self.max_bytes,
            max_entry_bytes: self.max_entry_bytes,
            charged_bytes: (self.max_bytes.is_some() || self.max_entry_bytes.is_some())
                .then(|| self.charged_bytes())
                .flatten(),
            entries: self.entries.len(),
            hits: self.hits,
            misses: self.misses,
            admissions: self.admissions,
            disabled_misses: self.disabled_misses,
            bypasses: self.bypasses,
            evictions: self.evictions,
            memory_pressure_events: self.memory_pressure_events,
            rejected_admissions: self.rejected_admissions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{LfuCache, PlanCacheBypassReason, PlanCacheLookup};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;

    #[test]
    fn total_limit_refuses_a_replacement_that_cannot_fit_its_table() {
        let mut cache = LfuCache::with_byte_limits(Some(8), Some(512), Some(512));
        cache.insert_weighted(1u8, vec![1u8; 64], 64);
        assert_eq!(cache.stats().entries, 1);
        let before = cache.charged_bytes();
        // The payload and inline entry each fit their limits, but the payload
        // plus even a one-entry table cannot fit the total retention budget.
        cache.insert_weighted(1u8, vec![2u8; 400], 400);
        assert_eq!(cache.get(&1), Some(vec![1u8; 64]));
        assert_eq!(cache.charged_bytes(), before);
        assert_eq!(cache.stats().admissions, 1);
        assert_eq!(cache.stats().evictions, 0);
        assert_eq!(cache.stats().rejected_admissions, 1);
    }

    #[test]
    fn per_entry_limit_refuses_oversize_replacement_without_evicting_hot_entries() {
        let mut cache = LfuCache::with_byte_limits(Some(8), Some(8192), Some(1024));
        cache.insert_weighted(1, vec![1; 256], 256);
        cache.insert_weighted(2, vec![2; 256], 256);
        let before = cache.charged_bytes();
        cache.insert_weighted(1, vec![3; 1024], 1024);
        assert_eq!(cache.charged_bytes(), before);
        assert_eq!(cache.get(&1), Some(vec![1; 256]));
        assert_eq!(cache.get(&2), Some(vec![2; 256]));
        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.stats().evictions, 0);
        assert_eq!(cache.stats().rejected_admissions, 1);
        assert_eq!(cache.stats().max_entry_bytes, Some(1024));
        assert_eq!(cache.stats().charged_bytes, before);
    }

    #[test]
    fn per_entry_only_limit_requires_weighted_admission_and_zero_disables_retention() {
        let mut cache = LfuCache::with_byte_limits(None, None, Some(1024));
        cache.insert(1, vec![0; 8192]);
        assert_eq!(cache.stats().entries, 0);
        cache.insert_weighted(1, vec![1; 64], 64);
        assert_eq!(cache.get(&1), Some(vec![1; 64]));
        assert!(cache.stats().charged_bytes.unwrap() >= 64);

        let mut disabled = LfuCache::with_byte_limits(None, Some(8192), Some(0));
        disabled.insert_weighted(1, (), 0);
        assert_eq!(disabled.get(&1), None);
        assert_eq!(disabled.stats().disabled_misses, 1);
        assert_eq!(disabled.stats().charged_bytes, Some(0));
        assert_eq!(disabled.stats().rejected_admissions, 1);
    }

    #[test]
    fn weighted_replacement_retains_the_charged_key_capacity() {
        let mut cache = LfuCache::with_byte_limit(Some(8), Some(8192));
        let mut key = String::with_capacity(4096);
        key.push('a');
        cache.insert_weighted(key, (), 4096);
        let smaller_key = "a".to_owned();
        let charge = smaller_key.capacity();
        cache.insert_weighted(smaller_key, (), charge);
        assert_eq!(cache.entries.keys().next().unwrap().capacity(), charge);
        assert_eq!(cache.entry_heap_charge, charge);
    }

    #[test]
    fn byte_limited_lfu_bounds_a_burst_and_its_table_capacity() {
        let mut cache = LfuCache::with_byte_limit(Some(128), Some(4096));
        for key in 0..256 {
            cache.insert_weighted(key, vec![key as u8; 1024], 1024);
            assert!(cache.charged_bytes().unwrap() <= 4096);
            for (key, entry) in &cache.entries {
                assert_eq!(entry.value[0], *key as u8);
            }
        }
        assert!(cache.stats().evictions > 0);
        assert!(cache.stats().entries <= 3);
        assert!(cache.clone().charged_bytes().unwrap() <= 4096);
    }

    #[test]
    fn byte_pressure_rebuilds_a_bounded_table() {
        let mut cache = LfuCache::<u64, u64>::with_byte_limits(None, Some(10_000), None);
        for key in 0..60 {
            cache.insert_weighted(key, key, 100);
        }
        let stats = cache.stats();
        assert!(
            stats.entries > 10,
            "byte pressure collapsed the cache to {} entries",
            stats.entries
        );
        assert!(
            cache.table_capacity_high_water <= cache.entries.capacity().saturating_mul(2),
            "retained table charge {} is far above current capacity {}",
            cache.table_capacity_high_water,
            cache.entries.capacity()
        );
        assert!(cache.charged_bytes().unwrap() <= 10_000);
    }

    #[test]
    fn byte_limited_lfu_refuses_uncharged_admission() {
        let mut cache = LfuCache::with_byte_limit(Some(8), Some(4096));
        cache.insert(1, vec![0; 8192]);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.charged_bytes(), Some(0));
        cache.insert_weighted(1, vec![1; 16], 16);
        assert_eq!(cache.get(&1), Some(vec![1; 16]));
    }

    #[test]
    fn byte_limited_lfu_replacement_and_oversize_admission_are_atomic() {
        let mut cache = LfuCache::with_byte_limit(Some(8), Some(4096));
        assert!(cache.insert_weighted(1, vec![1; 1024], 1024));
        assert!(cache.insert_weighted(1, vec![2; 2048], 2048));
        assert_eq!(cache.entry_heap_charge, 2048);
        let before = cache.charged_bytes();
        assert!(!cache.insert_weighted(1, vec![3; 8192], 8192));
        assert_eq!(cache.charged_bytes(), before);
        assert_eq!(cache.get(&1), Some(vec![2; 2048]));
        assert_eq!(cache.stats().entries, 1);
    }

    #[test]
    fn zero_and_overflowing_byte_budgets_cannot_leave_retained_entries() {
        let mut disabled = LfuCache::with_byte_limit(None, Some(0));
        assert!(!disabled.insert_weighted(1, 1, 0));
        assert_eq!(disabled.get(&1), None);
        assert_eq!(disabled.stats().disabled_misses, 1);
        assert_eq!(disabled.charged_bytes(), Some(0));
        let mut overflow = LfuCache::with_byte_limit(None, Some(usize::MAX));
        assert!(!overflow.insert_weighted(1, 1, usize::MAX));
        assert_eq!(overflow.stats().entries, 0);
        assert_eq!(overflow.charged_bytes(), Some(0));
    }

    #[test]
    fn lfu_cache_evicts_least_frequently_used_entry() {
        let mut cache = LfuCache::new(Some(2));
        cache.insert("hot", 1);
        cache.insert("cold", 2);

        assert_eq!(cache.get(&"hot"), Some(1));
        cache.insert("new", 3);

        assert_eq!(cache.get(&"hot"), Some(1));
        assert_eq!(cache.get(&"new"), Some(3));
        assert_eq!(cache.get(&"cold"), None);
        assert_eq!(cache.stats().admissions, 3);
        assert_eq!(cache.stats().evictions, 1);
        assert_eq!(cache.stats().memory_pressure_events, 1);
    }

    #[test]
    fn shared_text_index_matches_scan_through_hits_replacements_and_churn() {
        let keys: Vec<Arc<str>> = (0..137).map(|i| Arc::from(format!("key-{i}"))).collect();
        let mut indexed = LfuCache::with_shared_text_keys(Some(64));
        let mut scan = LfuCache::new(Some(64));
        for (i, key) in keys[..64].iter().enumerate() {
            indexed.insert(Arc::clone(key), i);
            scan.insert(Arc::clone(key), i);
        }
        assert_eq!(indexed.victims.as_ref().unwrap().capacity(), 0);
        for i in 0..1500 {
            if i % 71 == 1 {
                for key in &keys {
                    assert_eq!(indexed.get(key.as_ref()), scan.get(key.as_ref()));
                }
            }
            let key = &keys[(64 + i * 37) % keys.len()];
            indexed.insert(Arc::clone(key), i);
            scan.insert(Arc::clone(key), i);
            if i % 5 == 0 {
                indexed.insert(Arc::from(key.as_ref()), i + 1);
                scan.insert(Arc::from(key.as_ref()), i + 1);
            }
            let touched = &keys[(i * 31) % keys.len()];
            assert_eq!(indexed.get(touched.as_ref()), scan.get(touched.as_ref()));
            assert_eq!(indexed.entries, scan.entries);
            assert_eq!(indexed.stats(), scan.stats());
            assert_eq!(indexed.victims.as_ref().unwrap().len(), 64);
        }
        indexed.access_tick = u64::MAX;
        scan.access_tick = u64::MAX;
        indexed.insert(Arc::from("late"), 42);
        scan.insert(Arc::from("late"), 42);
        assert_eq!(indexed.entries, scan.entries);
        assert!(indexed.victims.is_none());
    }

    #[test]
    fn full_hot_cache_gives_new_keys_a_second_access() {
        let mut cache = LfuCache::new(Some(2));
        cache.insert("hot", 1);
        cache.insert("warm", 2);
        assert_eq!(cache.get(&"warm"), Some(2));
        for _ in 0..3 {
            assert_eq!(cache.get(&"hot"), Some(1));
        }
        cache.insert("new", 3);
        assert_eq!(cache.get(&"new"), Some(3));
        assert_eq!(cache.get(&"hot"), Some(1));
        assert_eq!(cache.get(&"warm"), None);
        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.stats().evictions, 1);
    }

    #[test]
    fn lfu_cache_uses_oldest_access_as_tie_breaker() {
        let mut cache = LfuCache::new(Some(2));
        cache.insert("older", 1);
        cache.insert("newer", 2);
        cache.insert("third", 3);

        assert_eq!(cache.get(&"older"), None);
        assert_eq!(cache.get(&"newer"), Some(2));
        assert_eq!(cache.get(&"third"), Some(3));
    }

    #[test]
    fn zero_capacity_cache_records_misses_without_entries() {
        let mut cache = LfuCache::new(Some(0));
        cache.insert("ignored", 1);

        assert_eq!(cache.get(&"ignored"), None);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().misses, 1);
        assert_eq!(cache.stats().disabled_misses, 1);
        assert_eq!(cache.stats().admissions, 0);
        assert_eq!(cache.stats().memory_pressure_events, 0);
    }

    #[test]
    fn lookup_reports_cacheability_and_bypass_reason() {
        let bypass = PlanCacheLookup::Bypass(PlanCacheBypassReason::OptimizerDirective);

        assert_eq!(PlanCacheLookup::Hit.as_str(), "hit");
        assert_eq!(bypass.as_str(), "bypass");
        assert_eq!(
            bypass.bypass_reason(),
            Some(PlanCacheBypassReason::OptimizerDirective)
        );
        assert_eq!(
            PlanCacheBypassReason::StatementNotCacheable.as_str(),
            "statement_not_cacheable"
        );
    }

    #[test]
    fn hash_lookup_updates_lfu_accounting_once() {
        let mut cache = LfuCache::new(Some(2));
        cache.insert("query-a", 1);
        cache.insert("query-b", 2);

        assert_eq!(cache.get(&"query-b"), Some(2));
        assert_eq!(cache.get(&"query-c"), None);
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().misses, 1);
    }

    #[test]
    fn duplicate_hash_keys_update_one_entry() {
        let mut cache = LfuCache::new(Some(2));
        cache.insert("query", 1);
        cache.insert("query", 2);

        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.get(&"query"), Some(2));
        assert_eq!(cache.stats().entries, 1);
    }

    #[test]
    fn cache_records_bypassed_plans_separately_from_misses() {
        let mut cache: LfuCache<&str, i32> = LfuCache::new(Some(2));

        cache.record_bypass();

        assert_eq!(cache.stats().bypasses, 1);
        assert_eq!(cache.stats().misses, 0);
        assert_eq!(cache.stats().hits, 0);
        assert_eq!(cache.stats().admissions, 0);
    }

    #[test]
    fn unbounded_cache_records_admissions_without_pressure() {
        let mut cache = LfuCache::new(None);

        cache.insert("first", 1);
        cache.insert("second", 2);

        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.stats().admissions, 2);
        assert_eq!(cache.stats().memory_pressure_events, 0);
        assert_eq!(cache.stats().evictions, 0);
    }

    #[test]
    fn weighted_cache_bounds_survive_concurrent_misses_replacements_and_refusals() {
        let cache = Arc::new(Mutex::new(LfuCache::with_byte_limits(
            Some(8),
            Some(4096),
            Some(512),
        )));
        let start = Arc::new(Barrier::new(4));
        let handles = (0..4)
            .map(|worker| {
                let cache = Arc::clone(&cache);
                let start = Arc::clone(&start);
                thread::spawn(move || {
                    start.wait();
                    for offset in 0..64 {
                        // Build misses outside the cache lock, as the facade does.
                        let key = format!("key-{}", (worker + offset) % 32);
                        let value = vec![worker as u8; if offset % 11 == 0 { 1024 } else { 256 }];
                        let charge = key.capacity() + value.capacity();
                        let mut cache = cache.lock().unwrap();
                        cache.insert_weighted(key.clone(), value, charge);
                        let _ = cache.get(&key);
                        assert!(cache.stats().entries <= 8);
                        assert!(cache.charged_bytes().unwrap() <= 4096);
                    }
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join().unwrap();
        }
        let stats = cache.lock().unwrap().stats();
        assert!(stats.rejected_admissions > 0);
        assert!(stats.evictions > 0);
        assert!(stats.hits > 0);
    }

    #[test]
    fn cache_remains_bounded_under_mutex_protected_concurrent_access() {
        let cache = Arc::new(Mutex::new(LfuCache::new(Some(8))));
        let start = Arc::new(Barrier::new(4));

        let handles = (0..4)
            .map(|worker| {
                let cache = Arc::clone(&cache);
                let start = Arc::clone(&start);
                thread::spawn(move || {
                    start.wait();
                    for offset in 0..64 {
                        let key = format!("key-{}", (worker + offset) % 16);
                        let mut cache = cache.lock().unwrap();
                        cache.insert(key.clone(), worker * 100 + offset);
                        let _ = cache.get(&key);
                    }
                })
            })
            .collect::<Vec<_>>();

        for handle in handles {
            handle.join().unwrap();
        }

        let stats = cache.lock().unwrap().stats();
        assert_eq!(stats.entries, 8);
        assert_eq!(stats.admissions, 256);
        assert!(stats.hits > 0);
        assert!(stats.evictions > 0);
        assert!(stats.memory_pressure_events > 0);
    }

    #[test]
    fn lfu_cache_peek_preserves_frequency_recency_eviction_order_and_stats() {
        let mut cache: LfuCache<String, usize> = LfuCache::new(Some(2));
        cache.insert("older".to_owned(), 1);
        cache.insert("newer".to_owned(), 2);
        let stats_before = cache.stats();

        // Peeking "older" must not bump its frequency, recency, or stats, so
        // inserting a third entry still evicts "older" rather than "newer".
        assert_eq!(cache.peek("older"), Some(&1));
        assert_eq!(cache.peek("missing"), None);
        assert_eq!(cache.stats(), stats_before);

        cache.insert("third".to_owned(), 3);
        assert_eq!(cache.peek("older"), None);
        assert_eq!(cache.peek("newer"), Some(&2));
        assert_eq!(cache.peek("third"), Some(&3));

        // Disabled cache returns None from peek.
        let mut disabled: LfuCache<String, usize> = LfuCache::new(Some(0));
        disabled.insert("ignored".to_owned(), 1);
        assert_eq!(disabled.peek("ignored"), None);
    }

    #[test]
    fn lfu_cache_borrowed_lookup_updates_frequency_without_owning_key() {
        let mut cache: LfuCache<String, usize> = LfuCache::new(Some(2));
        cache.insert("hot".to_owned(), 1);
        cache.insert("cold".to_owned(), 2);

        // Borrowed `&str` lookup hits, updates frequency, and protects "hot" from eviction.
        assert_eq!(cache.get("hot"), Some(1));
        assert_eq!(cache.get("missing"), None);
        cache.insert("new".to_owned(), 3);

        assert_eq!(cache.get("hot"), Some(1));
        assert_eq!(cache.get("new"), Some(3));
        assert_eq!(cache.get("cold"), None);
        assert_eq!(cache.stats().hits, 3);
        assert_eq!(cache.stats().misses, 2);
    }

    #[test]
    fn lfu_cache_thresholded_compaction_skips_steady_state_rebuilds_and_reclaims_bursts() {
        // Steady-state churn at capacity 16 keeps table_capacity_high_water bounded
        // without rebuilding the HashMap on every single eviction.
        let mut steady = LfuCache::with_byte_limit(Some(16), Some(1 << 20));
        for key in 0u64..16 {
            assert!(steady.insert_weighted(key, key, 64));
        }
        // Trigger one eviction so the table reaches steady-state high-water capacity.
        assert!(steady.insert_weighted(16, 16, 64));
        let steady_high_water = steady.table_capacity_high_water;
        assert!(steady_high_water <= 32);
        for key in 17u64..200 {
            assert!(steady.insert_weighted(key, key, 64));
            assert_eq!(steady.stats().entries, 16);
            assert_eq!(steady.table_capacity_high_water, steady_high_water);
            assert!(steady.entries.capacity() <= steady_high_water);
        }
        assert_eq!(steady.stats().evictions, 184);

        // Sharp entry-count collapse under byte pressure crosses the 2x threshold
        // and compacts the table back down to track remaining entries.
        let mut burst = LfuCache::with_byte_limit(Some(64), Some(16_384));
        for key in 0u64..48 {
            assert!(burst.insert_weighted(key, vec![key as u8; 64], 64));
        }
        let peak_high_water = burst.table_capacity_high_water;
        assert!(peak_high_water >= 48);
        assert!(burst.insert_weighted(999, vec![9u8; 15_000], 15_000));
        assert!(burst.stats().entries < 10);
        assert!(burst.table_capacity_high_water < peak_high_water);
        assert!(burst.table_capacity_high_water <= burst.entries.len().saturating_mul(2).max(3));
        assert!(burst.charged_bytes().unwrap() <= 16_384);
    }
}

#[cfg(all(test, feature = "loom-tests"))]
mod loom_tests {
    use super::LfuCache;
    use loom::sync::{Arc, Mutex};
    use loom::thread;

    #[test]
    fn lfu_cache_preserves_bounds_under_modeled_concurrent_access() {
        loom::model(|| {
            let cache = Arc::new(Mutex::new(LfuCache::new(Some(2))));

            let writer = {
                let cache = Arc::clone(&cache);
                thread::spawn(move || {
                    let mut cache = cache.lock().unwrap();
                    cache.insert("first", 1);
                    cache.insert("second", 2);
                })
            };

            let reader_writer = {
                let cache = Arc::clone(&cache);
                thread::spawn(move || {
                    let mut cache = cache.lock().unwrap();
                    let _ = cache.get(&"first");
                    cache.insert("third", 3);
                })
            };

            writer.join().unwrap();
            reader_writer.join().unwrap();

            let stats = cache.lock().unwrap().stats();
            assert!(stats.entries <= 2);
            assert!(stats.admissions <= 3);
            assert!(stats.evictions <= 1);
            assert_eq!(stats.max_entries, Some(2));
        });
    }
}
