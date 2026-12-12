// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bounded async admission without blocking a runtime worker or owning CPU slots.

use hawdb_core::RuntimeTaskContext;
use hawdb_qos::unstable::{ElasticMemoryError, ElasticMemoryRequest, ElasticQueryMemory};
use std::time::{Duration, Instant};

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
    let mut first = true;
    loop {
        task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
        if !first && Instant::now() >= deadline {
            return Err(ElasticMemoryError::TimedOut);
        }
        first = false;
        match request.try_admit() {
            Ok(Some(owner)) => {
                task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
                return Ok(owner);
            }
            Ok(None) => {}
            Err(ElasticMemoryError::Governor(error)) if error.retryable => {}
            Err(error) => return Err(error),
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ElasticMemoryError::TimedOut);
        }
        let remaining = task.deadline().map_or(remaining, |until| {
            remaining.min(until.saturating_duration_since(Instant::now()))
        });
        let mut cancelled = std::pin::pin!(task.cancellation().cancelled());
        let mut available = std::pin::pin!(notification.notified());
        let mut sleep = std::pin::pin!(tokio::time::sleep(remaining.min(Duration::from_millis(5))));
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
