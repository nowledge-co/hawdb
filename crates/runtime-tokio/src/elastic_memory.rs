// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bounded async admission without blocking a runtime worker or owning CPU slots.

use hawdb_core::RuntimeTaskContext;
use hawdb_qos::unstable::{ElasticMemoryError, ElasticMemoryRequest, ElasticQueryMemory};
use std::time::{Duration, Instant};

/// Permit holding a bounded planning-gate slot.
#[doc(hidden)]
pub type ElasticPlanningPermit = tokio::sync::OwnedSemaphorePermit;

/// Limits simultaneous retained planning work in an embedded instance.
/// These permits only schedule work. The governor still charges every byte.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ElasticPlanningGate {
    permits: std::sync::Arc<tokio::sync::Semaphore>,
    limit: u32,
    per_task: u64,
}

impl ElasticPlanningGate {
    const UNIT: u64 = 4096;

    pub fn for_governor(limits: &hawdb_qos::RuntimeGovernorLimits) -> Self {
        Self::new(limits.memory_capacity_bytes, limits.foreground_task_limit)
    }

    fn new(capacity: u64, tasks: std::num::NonZeroUsize) -> Self {
        // Leave about one third for execution. A single large plan must
        // still be able to reach the governor for an exact admission check.
        let limit = (capacity.saturating_sub(capacity / 3) / Self::UNIT).clamp(
            1,
            tokio::sync::Semaphore::MAX_PERMITS.min(u32::MAX as usize) as u64,
        ) as u32;
        Self {
            permits: std::sync::Arc::new(tokio::sync::Semaphore::new(limit as usize)),
            limit,
            per_task: u64::from(limit) / tasks.get() as u64 * Self::UNIT,
        }
    }

    /// If an entire foreground wave of requests this size fits the
    /// planning share, rely on ordinary governor admission alone.
    pub fn needs_queue(&self, bytes: u64) -> bool {
        bytes > self.per_task
    }

    pub async fn acquire(
        &self,
        bytes: u64,
        task: &RuntimeTaskContext,
        timeout: Duration,
    ) -> Result<(tokio::sync::OwnedSemaphorePermit, Duration), ElasticMemoryError> {
        let units = bytes.div_ceil(Self::UNIT).clamp(1, self.limit.into()) as u32;
        task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
        if let Ok(permit) = self.permits.clone().try_acquire_many_owned(units) {
            return Ok((permit, timeout));
        }
        if timeout.is_zero() {
            return Err(ElasticMemoryError::TimedOut);
        }
        let start = Instant::now();
        let deadline = start
            .checked_add(timeout)
            .ok_or(ElasticMemoryError::InvalidPolicy)?;
        let task_deadline = task.deadline();
        let task_first = task_deadline.is_some_and(|d| d <= deadline);
        let until = task_deadline.map_or(deadline, |d| d.min(deadline));
        let mut timer = std::pin::pin!(tokio::time::sleep_until(until.into()));
        let mut cancelled = std::pin::pin!(task.cancellation().cancelled());
        let mut waiting = std::pin::pin!(self.permits.clone().acquire_many_owned(units));
        std::future::poll_fn(|cx| {
            use std::task::Poll;
            let _ = cancelled.as_mut().poll(cx);
            task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
            let now = Instant::now();
            if now >= deadline {
                return Poll::Ready(Err(ElasticMemoryError::TimedOut));
            }
            if timer.as_mut().poll(cx).is_ready() {
                task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
                if task_first {
                    return Poll::Ready(Err(ElasticMemoryError::Stopped(
                        hawdb_core::RuntimeCancellationReason::DeadlineExceeded,
                    )));
                }
                return Poll::Ready(Err(ElasticMemoryError::TimedOut));
            }
            waiting.as_mut().poll(cx).map(|permit| {
                Ok((
                    permit.expect("planning semaphore stays open"),
                    timeout.saturating_sub(start.elapsed()),
                ))
            })
        })
        .await
    }
}

/// Waits for an elastic grant. Dropping this future drops its queue request.
/// Pool progress wakes the selected waiter. The timer covers governor-only
/// changes and cancellation wakes immediately.
/// No blocking worker or task execution permit is held while queued.
pub async fn admit_elastic_memory(
    mut request: ElasticMemoryRequest,
    task: &RuntimeTaskContext,
    timeout: Duration,
) -> Result<ElasticQueryMemory, ElasticMemoryError> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(ElasticMemoryError::InvalidPolicy)?;
    let mut notification = request.admission_notification()?;
    let mut cancelled = std::pin::pin!(task.cancellation().cancelled());
    let mut first = true;
    loop {
        task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
        let now = Instant::now();
        if !first && now >= deadline {
            return Err(ElasticMemoryError::TimedOut);
        }
        first = false;
        let governor_refusal = match request.try_admit() {
            Ok(Some(owner)) => {
                task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
                return Ok(owner);
            }
            Ok(None) => false,
            Err(ElasticMemoryError::Governor(error)) if error.retryable => true,
            Err(error) => return Err(error),
        };
        let now = Instant::now();
        let remaining = deadline.saturating_duration_since(now);
        if remaining.is_zero() {
            return Err(ElasticMemoryError::TimedOut);
        }
        let task_remaining = task
            .deadline()
            .map(|until| until.saturating_duration_since(now));
        if task_remaining.is_some_and(|d| d.is_zero()) {
            task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
            return Err(ElasticMemoryError::Stopped(
                hawdb_core::RuntimeCancellationReason::DeadlineExceeded,
            ));
        }
        let remaining = task_remaining.map_or(remaining, |d| remaining.min(d));
        let wait_duration = if governor_refusal {
            remaining.min(Duration::from_millis(5))
        } else {
            remaining
        };
        let mut available = std::pin::pin!(notification.notified());
        let mut sleep = std::pin::pin!(tokio::time::sleep(wait_duration));
        std::future::poll_fn(|cx| {
            if cancelled.as_mut().poll(cx).is_ready()
                || available.as_mut().poll(cx).is_ready()
                || sleep.as_mut().poll(cx).is_ready()
            {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_qos::unstable::{ElasticMemoryPolicy, ElasticMemoryPool};
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::task::Poll;

    #[test]
    fn planning_queue_only_applies_above_the_foreground_share() {
        let tasks = NonZeroUsize::new(4).unwrap();
        let gate = ElasticPlanningGate::new(6 << 20, tasks);
        assert!(!gate.needs_queue(1 << 20));
        assert!(gate.needs_queue((1 << 20) + 1));
        assert!(gate.needs_queue(u64::MAX));
        assert!(!ElasticPlanningGate::new(1 << 30, tasks).needs_queue((1 << 20) + 1));
    }

    #[test]
    fn planning_weights_bound_retention_and_cancel_without_losing_units() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let gate = ElasticPlanningGate::new(4 << 20, NonZeroUsize::new(4).unwrap());
            let task = RuntimeTaskContext::default();
            let wait = Duration::from_secs(1);
            let bytes = (1 << 20) + 1;
            let first = gate.acquire(bytes, &task, wait).await.unwrap().0;
            let second = gate.acquire(bytes, &task, wait).await.unwrap().0;
            assert!(matches!(
                gate.acquire(bytes, &task, Duration::ZERO).await,
                Err(ElasticMemoryError::TimedOut)
            ));
            assert!(matches!(
                gate.acquire(bytes, &task, Duration::from_millis(1)).await,
                Err(ElasticMemoryError::TimedOut)
            ));
            let cancelled = RuntimeTaskContext::default();
            let mut pending = Box::pin(gate.acquire(bytes, &cancelled, wait));
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            cancelled.cancellation().cancel();
            assert!(matches!(pending.await, Err(ElasticMemoryError::Stopped(_))));
            drop((first, second));
            // A plan larger than the scheduling share can run alone. The
            // actual governor charge can still reject it.
            let all = gate
                .acquire(u64::MAX, &task, Duration::ZERO)
                .await
                .unwrap()
                .0;
            assert_eq!(all.num_permits(), gate.limit as usize);
            drop(all);
            assert_eq!(gate.permits.available_permits(), gate.limit as usize);
        });
    }

    #[test]
    fn queued_wait_observes_cancellation_and_capacity_return() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let n = |v| NonZeroU64::new(v).unwrap();
            let pool = ElasticMemoryPool::new(n(16), n(1), NonZeroUsize::new(4).unwrap()).unwrap();
            let policy = ElasticMemoryPolicy::new(n(16), n(16), n(16)).unwrap();
            let first = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
            let task = RuntimeTaskContext::default();
            let mut pending = Box::pin(admit_elastic_memory(
                pool.request(policy).unwrap(),
                &task,
                Duration::from_secs(1),
            ));
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            task.cancellation().cancel();
            assert!(matches!(pending.await, Err(ElasticMemoryError::Stopped(_))));
            assert_eq!(pool.snapshot().pending_queries, 0);
            assert_eq!(pool.snapshot().granted_bytes, 16);

            let task = RuntimeTaskContext::default();
            let mut pending = Box::pin(admit_elastic_memory(
                pool.request(policy).unwrap(),
                &task,
                Duration::from_secs(1),
            ));
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(first);
            let next = pending.await.unwrap();
            assert_eq!(pool.snapshot().active_queries, 1);
            assert_eq!(pool.snapshot().pending_queries, 0);
            drop(next);
            assert_eq!(pool.snapshot().granted_bytes, 0);
        });
    }

    #[test]
    fn async_wait_preserves_queue_ownership_and_cleans_cancelled_requests() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let n = |v| NonZeroU64::new(v).unwrap();
            let pool = ElasticMemoryPool::new(n(16), n(1), NonZeroUsize::new(4).unwrap()).unwrap();
            let policy = ElasticMemoryPolicy::new(n(16), n(16), n(16)).unwrap();
            let first = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
            let task = RuntimeTaskContext::default();
            let mut pending = Box::pin(admit_elastic_memory(
                pool.request(policy).unwrap(),
                &task,
                Duration::from_secs(1),
            ));
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert_eq!(pool.snapshot().pending_queries, 1);
            drop(pending);
            assert_eq!(pool.snapshot().pending_queries, 0);
            let cancelled = RuntimeTaskContext::default();
            cancelled.cancellation().cancel();
            assert!(matches!(
                admit_elastic_memory(
                    pool.request(policy).unwrap(),
                    &cancelled,
                    Duration::from_secs(1)
                )
                .await,
                Err(ElasticMemoryError::Stopped(_))
            ));
            assert_eq!(pool.snapshot().pending_queries, 0);
            assert!(matches!(
                admit_elastic_memory(pool.request(policy).unwrap(), &task, Duration::ZERO).await,
                Err(ElasticMemoryError::TimedOut)
            ));
            drop(first);
            let next =
                admit_elastic_memory(pool.request(policy).unwrap(), &task, Duration::from_secs(1))
                    .await
                    .unwrap();
            drop(next);
            assert_eq!(pool.snapshot().granted_bytes, 0);
        });
    }
}
