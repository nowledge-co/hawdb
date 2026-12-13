// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::RuntimeMemoryBenefit;
use std::num::NonZeroU8;

/// Optional bounded weighting above protected floors. No observation or stale
/// observations reproduce V1; aged active queries converge to the same weight
/// as the most valuable phase. Cache owners retain weight one.
#[derive(Debug, Clone, Copy)]
pub struct ElasticBenefitPolicy {
    freshness: Duration,
    aging: Duration,
    max_weight: u8,
}

impl ElasticBenefitPolicy {
    pub fn new(
        freshness: Duration,
        aging: Duration,
        max_weight: NonZeroU8,
    ) -> Result<Self, ElasticMemoryError> {
        if freshness.is_zero() || aging.is_zero() || max_weight.get() > 4 {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        Ok(Self {
            freshness,
            aging,
            max_weight: max_weight.get(),
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Observation {
    value: RuntimeMemoryBenefit,
    observed_at: Instant,
    requested: u64,
}

#[derive(Debug)]
pub struct ElasticMemoryBenefit {
    query: Arc<Query>,
    epoch: u64,
}

/// Sampled advisory state; it neither reserves memory nor proves saved I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticMemoryBenefitSnapshot {
    pub observations: u64,
    pub active: bool,
    pub weight: u64,
}

impl hawdb_core::RuntimeMemoryBenefitGuard for ElasticMemoryBenefit {}

impl ElasticMemoryPool {
    /// Opt in independently from V1. Changing policy never changes live grants.
    pub fn set_benefit_policy(&self, policy: Option<ElasticBenefitPolicy>) {
        let mut state = lock(&self.inner.state);
        state.benefit_policy = policy;
        if policy.is_none() {
            for entry in state.entries.iter_mut().flatten() {
                entry.benefit = None;
            }
            state.active_benefit_count = 0;
        }
        self.inner
            .benefits_enabled
            .store(policy.is_some(), Ordering::Release);
        state.retarget(self.inner.limit);
    }
}

impl ElasticQueryMemory {
    pub fn benefit_snapshot(&self) -> Result<ElasticMemoryBenefitSnapshot, ElasticMemoryError> {
        let pool = lock(&self.inner.pool.state);
        let entry = pool
            .entries
            .get(self.inner.slot)
            .and_then(Option::as_ref)
            .filter(|entry| entry.id == self.inner.id)
            .ok_or(ElasticMemoryError::Closed)?;
        let policy = active_policy(&pool);
        Ok(ElasticMemoryBenefitSnapshot {
            observations: entry.benefit_epoch,
            active: entry.phase == Phase::Active
                && entry.reclaimer.is_none()
                && policy.is_some_and(|(policy, now)| {
                    entry
                        .benefit
                        .is_some_and(|sample| sample.useful(policy, now))
                }),
            weight: weight(entry, policy),
        })
    }

    pub fn observe_benefit(
        &self,
        value: RuntimeMemoryBenefit,
    ) -> Result<ElasticMemoryBenefit, ElasticMemoryError> {
        observe(self.inner.clone(), value)
    }
}

pub(super) fn observe(
    query: Arc<Query>,
    value: RuntimeMemoryBenefit,
) -> Result<ElasticMemoryBenefit, ElasticMemoryError> {
    let mut pool = lock(&query.pool.state);
    if pool.benefit_policy.is_none() {
        return Err(ElasticMemoryError::InvalidPolicy);
    }
    let entry = pool.entry_mut(query.slot, query.id)?;
    if entry.phase != Phase::Active || entry.reclaimer.is_some() {
        return Err(ElasticMemoryError::InvalidPolicy);
    }
    let epoch = entry
        .benefit_epoch
        .checked_add(1)
        .ok_or(ElasticMemoryError::IdentityExhausted)?;
    entry.benefit_epoch = epoch;
    let had_benefit = entry.benefit.is_some();
    entry.benefit = Some(Observation {
        value,
        observed_at: Instant::now(),
        requested: entry
            .granted
            .saturating_add(value.additional_bytes())
            .min(entry.policy.hard),
    });
    if !had_benefit {
        pool.active_benefit_count += 1;
    }
    let before = query.target.load(Ordering::Relaxed);
    pool.retarget(query.pool.limit);
    let increased = query.target.load(Ordering::Relaxed) > before;
    drop(pool);
    // Never acquire a query lock while holding the pool lock.
    {
        let events = &mut lock(&query.state).events;
        events.benefit_observations = events.benefit_observations.saturating_add(1);
        if increased {
            events.benefit_target_increases = events.benefit_target_increases.saturating_add(1);
        }
    }
    Ok(ElasticMemoryBenefit { query, epoch })
}

impl Drop for ElasticMemoryBenefit {
    fn drop(&mut self) {
        let mut pool = lock(&self.query.pool.state);
        if let Ok(entry) = pool.entry_mut(self.query.slot, self.query.id)
            && entry.benefit_epoch == self.epoch
            && entry.benefit.take().is_some()
        {
            pool.active_benefit_count = pool.active_benefit_count.saturating_sub(1);
            pool.retarget(self.query.pool.limit);
        }
    }
}

impl Entry {
    // An estimate may raise the target but must never become a durable draw.
    // Real growth can occur while the observation is live, so restoring a
    // saved demand on guard drop would also lose legitimate requests.
    pub(super) fn effective_demand(&self, active: Option<(ElasticBenefitPolicy, Instant)>) -> u64 {
        if self.reclaimer.is_some() {
            return self.demand;
        }
        match (active, self.benefit) {
            (Some((policy, now)), Some(sample)) if sample.useful(policy, now) => {
                self.demand.max(sample.requested)
            }
            _ => self.demand,
        }
    }

    pub(super) fn reset_demand(&mut self, demand: u64) {
        self.demand = demand;
        if let Some(sample) = &mut self.benefit {
            sample.requested = 0;
        }
    }
}

impl Observation {
    fn useful(self, policy: ElasticBenefitPolicy, now: Instant) -> bool {
        now.saturating_duration_since(self.observed_at) <= policy.freshness
            && self.value.avoided_spill_bytes() >= self.value.additional_bytes()
    }
}

pub(super) fn active_policy(pool: &PoolState) -> Option<(ElasticBenefitPolicy, Instant)> {
    if pool.active_benefit_count == 0 {
        return None;
    }
    let policy = pool.benefit_policy?;
    let now = Instant::now();
    pool.entries
        .iter()
        .flatten()
        .any(|entry| {
            entry.phase == Phase::Active
                && entry.reclaimer.is_none()
                && entry
                    .benefit
                    .is_some_and(|sample| sample.useful(policy, now))
        })
        .then_some((policy, now))
}

pub(super) fn weight(entry: &Entry, active: Option<(ElasticBenefitPolicy, Instant)>) -> u64 {
    let Some((policy, now)) = active else {
        return 1;
    };
    if entry.reclaimer.is_some() {
        return 1;
    }
    let aged = (now.saturating_duration_since(entry.created_at).as_nanos()
        / policy.aging.as_nanos())
    .min(u128::from(policy.max_weight - 1)) as u64;
    let benefit = entry
        .benefit
        .filter(|sample| sample.useful(policy, now))
        .map_or(0, |sample| {
            (sample.value.avoided_spill_bytes() / sample.value.additional_bytes())
                .min(u64::from(policy.max_weight - 1))
        });
    1 + aged.max(benefit)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(bytes: u64) -> NonZeroU64 {
        NonZeroU64::new(bytes).unwrap()
    }
    fn policy() -> ElasticBenefitPolicy {
        ElasticBenefitPolicy::new(
            Duration::from_secs(10),
            Duration::from_secs(60),
            NonZeroU8::new(4).unwrap(),
        )
        .unwrap()
    }
    fn setup() -> (ElasticMemoryPool, ElasticQueryMemory, ElasticQueryMemory) {
        let pool = ElasticMemoryPool::new(n(120), n(1), NonZeroUsize::new(4).unwrap()).unwrap();
        let admit = || {
            pool.request(ElasticMemoryPolicy::new(n(10), n(10), n(100)).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap()
        };
        let a = admit();
        let b = admit();
        pool.set_benefit_policy(Some(policy()));
        {
            let mut state = lock(&pool.inner.state);
            for entry in state.entries.iter_mut().flatten() {
                entry.demand = 100;
            }
            state.retarget(120);
        }
        (pool, a, b)
    }
    fn target(query: &ElasticQueryMemory) -> u64 {
        query.inner.target.load(Ordering::Acquire)
    }
    fn sample() -> RuntimeMemoryBenefit {
        RuntimeMemoryBenefit::new(10, 100, 100).unwrap()
    }

    #[test]
    fn benefit_projection_prices_competing_demand_without_publishing_a_draw() {
        let (pool, peer, owner) = setup();
        owner.release_unused();
        let task = owner
            .bind_task_context(RuntimeTaskContext::default())
            .unwrap();
        // Both grants are ten. The peer wants a hundred, but has no live draw.
        assert_eq!(task.working_memory_target(100), 100);
        let before = (pool.snapshot(), peer.snapshot(), owner.snapshot());
        assert_eq!(task.memory_benefit_target(100), 60);
        assert_eq!(task.memory_benefit_target(40), 40);
        assert_eq!((pool.snapshot(), peer.snapshot(), owner.snapshot()), before);
        assert_eq!(task.working_memory_target(100), 100);
        assert_eq!(owner.benefit_snapshot().unwrap().observations, 0);

        // The ordinary draw cannot cross the projected share. The exact same
        // draw succeeds with a useful observation and sufficient free capacity.
        assert!(matches!(
            owner.reserve(80),
            Err(ElasticMemoryError::Capacity)
        ));
        let guard = owner.observe_benefit(sample()).unwrap();
        let lease = owner.reserve(80).unwrap();
        drop(guard);
        assert_eq!(target(&owner), 60);
        let peer_lease = peer.reserve(40).unwrap();
        assert_eq!(pool.snapshot().granted_bytes, 120);
        assert_eq!(task.memory_benefit_target(100), 80);
        assert_eq!(owner.snapshot().used_bytes, 80);
        drop((peer_lease, lease));
        owner.release_unused();
        let pending = pool
            .request(ElasticMemoryPolicy::new(n(20), n(20), n(20)).unwrap())
            .unwrap();
        assert_eq!(task.memory_benefit_target(100), 50);
        drop(pending);
        pool.set_growth_paused(true);
        assert_eq!(task.memory_benefit_target(100), 10);
        pool.set_growth_paused(false);
        peer.release_unused();
        assert_eq!(task.memory_benefit_target(100), 100);
        drop(owner);
        assert_eq!(task.memory_benefit_target(100), 0);
    }

    #[test]
    fn weighted_targets_preserve_live_grants_caps_and_return_to_fairness() {
        let (pool, a, b) = setup();
        assert_eq!((target(&a), target(&b)), (60, 60));
        let live = a.reserve(60).unwrap();
        let old = b.observe_benefit(sample()).unwrap();
        let current = b.observe_benefit(sample()).unwrap();
        assert_eq!(
            b.benefit_snapshot().unwrap(),
            ElasticMemoryBenefitSnapshot {
                observations: 2,
                active: true,
                weight: 4,
            }
        );
        assert_eq!((target(&a), target(&b)), (30, 90));
        drop(old);
        assert_eq!(target(&b), 90);
        assert_eq!(a.snapshot().used_bytes, 60);
        assert!(matches!(b.reserve(80), Err(ElasticMemoryError::Capacity)));
        drop(live);
        a.reclaim_unused();
        let live = b.reserve(80).unwrap();
        assert!(matches!(b.reserve(21), Err(ElasticMemoryError::HardLimit)));
        drop(current);
        assert_eq!(
            b.benefit_snapshot().unwrap(),
            ElasticMemoryBenefitSnapshot {
                observations: 2,
                active: false,
                weight: 1,
            }
        );
        assert_eq!((target(&a), target(&b)), (60, 60));
        assert_eq!(b.snapshot().used_bytes, 80);
        drop((live, a, b));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn advisory_demand_expires_without_undoing_real_draws() {
        let (pool, a, b) = setup();
        b.release_unused();
        let large = || RuntimeMemoryBenefit::new(80, 320, 320).unwrap();
        assert_eq!((target(&a), target(&b)), (100, 10));
        let weak = b
            .observe_benefit(RuntimeMemoryBenefit::new(80, 40, 40).unwrap())
            .unwrap();
        assert_eq!((target(&a), target(&b)), (100, 10));
        drop(weak);
        let old = b.observe_benefit(large()).unwrap();
        assert_eq!((target(&a), target(&b)), (30, 90));
        let current = b.observe_benefit(sample()).unwrap();
        drop(old);
        assert_eq!((target(&a), target(&b)), (100, 20));
        drop(current);
        assert_eq!((target(&a), target(&b)), (100, 10));

        let guard = b.observe_benefit(large()).unwrap();
        let live = b.reserve(35).unwrap();
        {
            let mut state = lock(&pool.inner.state);
            state
                .entry_mut(b.inner.slot, b.inner.id)
                .unwrap()
                .benefit
                .as_mut()
                .unwrap()
                .observed_at = Instant::now() - Duration::from_secs(11);
            state.retarget(120);
        }
        assert_eq!((target(&a), target(&b)), (85, 35));
        drop(guard);
        assert_eq!(b.snapshot().used_bytes, 35);
        let guard = b.observe_benefit(large()).unwrap();
        pool.set_benefit_policy(None);
        assert_eq!((target(&a), target(&b)), (85, 35));
        let trace = b.observation();
        drop((guard, live, a, b));
        let events = trace.report().events;
        assert_eq!(events.benefit_observations, 5);
        assert_eq!(events.benefit_target_increases, 3);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn stale_samples_fall_back_and_aging_restores_equal_weight() {
        let (pool, a, b) = setup();
        let guard = b.observe_benefit(sample()).unwrap();
        {
            let mut state = lock(&pool.inner.state);
            state
                .entry_mut(b.inner.slot, b.inner.id)
                .unwrap()
                .benefit
                .as_mut()
                .unwrap()
                .observed_at = Instant::now() - Duration::from_secs(11);
            state.retarget(120);
        }
        assert_eq!((target(&a), target(&b)), (60, 60));
        drop(guard);
        let guard = b.observe_benefit(sample()).unwrap();
        {
            let mut state = lock(&pool.inner.state);
            state
                .entry_mut(a.inner.slot, a.inner.id)
                .unwrap()
                .created_at = Instant::now() - Duration::from_secs(181);
            state.retarget(120);
        }
        assert_eq!((target(&a), target(&b)), (60, 60));
        pool.set_benefit_policy(None);
        assert!(matches!(
            b.observe_benefit(sample()),
            Err(ElasticMemoryError::InvalidPolicy)
        ));
        drop((guard, a, b));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn weighted_water_filling_matches_independent_round_robin_model() {
        for capacity in 3..=24 {
            for demand in 1..=8 {
                let pool = ElasticMemoryPool::new(n(capacity), n(1), NonZeroUsize::new(3).unwrap())
                    .unwrap();
                let owners: Vec<_> = (0..3)
                    .map(|_| {
                        pool.request(ElasticMemoryPolicy::new(n(1), n(1), n(capacity)).unwrap())
                            .unwrap()
                            .try_admit()
                            .unwrap()
                            .unwrap()
                    })
                    .collect();
                pool.set_benefit_policy(Some(policy()));
                let samples = [
                    owners[1]
                        .observe_benefit(RuntimeMemoryBenefit::new(10, 10, 10).unwrap())
                        .unwrap(),
                    owners[2]
                        .observe_benefit(RuntimeMemoryBenefit::new(10, 30, 30).unwrap())
                        .unwrap(),
                ];
                let demands = [demand.min(capacity), (demand + 2).min(capacity), capacity];
                {
                    let mut state = lock(&pool.inner.state);
                    for (owner, demand) in owners.iter().zip(demands) {
                        state
                            .entry_mut(owner.inner.slot, owner.inner.id)
                            .unwrap()
                            .reset_demand(demand);
                    }
                    state.retarget(capacity);
                }
                let mut expected = [1u64; 3];
                let mut left = capacity - 3;
                while left > 0 {
                    let before = left;
                    for (index, weight) in [1, 2, 4].into_iter().enumerate() {
                        for _ in 0..weight {
                            if left > 0 && expected[index] < demands[index] {
                                expected[index] += 1;
                                left -= 1;
                            }
                        }
                    }
                    if left == before {
                        break;
                    }
                }
                assert_eq!(
                    owners.iter().map(target).collect::<Vec<_>>(),
                    expected,
                    "capacity={capacity}, demand={demand}"
                );
                drop((samples, owners));
                assert_eq!(pool.snapshot().granted_bytes, 0);
            }
        }
    }
}
