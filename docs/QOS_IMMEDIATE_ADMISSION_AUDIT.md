# QoS Immediate Admission Audit and Policies (#1969)

Follow-up to #1951. This document records:

1. An audit of every production immediate-admission site against permits its thread may already hold beside a queued waiter.
2. The decision on reserving a checkpoint slot against explicit `Background`-pool reads.
3. The policy chosen to bound multi-resource waiters against complementary immediate request streams.

## 1. Immediate admission call-site audit

Immediate admission calls `RuntimeGovernor::try_admit` (or `try_admit_ranked` with default `RuntimeAdmissionWait::Refuse`). Under `admission_queue_error`, an immediate request yields `QueuedAhead` when it competes with the selected queued waiter (unless Foreground-ranked work preempts an unaged Background-ranked waiter, or strict Foreground precedence is enabled). A deadlock cycle requires a thread to hold a permit (or lock needed by a permit holder) while issuing a nested immediate admission that can yield to or compete with a waiter waiting on the held permit.

| Call site | Request pool / kind / resources | Permits or locks held on entry | Cycle risk & disposition |
|---|---|---|---|
| `src/api/retained_query/node.rs:762` (`open_node`) | `Foreground / Query`, `cpu=1, mem=control_bytes, io=0, blocking=false` | No runtime permit held (`permit` dropped at line 775 before calling `admit_node`). | No cycle on this call itself. |
| `src/api/retained_query/node.rs:950` (`admit_node`) | `Foreground / Query`, `cpu=1, mem=0, result=work_bytes, io=0, blocking=false` | Prior permit from line 762 was already dropped at line 775. Holds `store` read lock during closure; no runtime permit held. | **No nested permit cycle.** Returns retryable error immediately without waiting. |
| `src/api/retained_query.rs:681` (`open_numeric_cursor`) | `Foreground / Query`, `cpu=1, mem=0, result=work_bytes, io=0, blocking=false` | No runtime permit held; drops `permit` at line 787 before returning cursor. | No cycle. |
| `src/api/retained_query.rs:1119` (`next_batch_with_metadata`) | `Foreground / Query`, `cpu=1, mem=0, result=work_bytes, io=0, blocking=false` | Caller may hold previously returned `RetainedQueryBatch` retained-result memory charges, **not** an active `RuntimePermit` (CPU/task/blocking/IO slots). | No execution-slot cycle; fails fast with retryable refusal if result/memory budget is saturated. |
| `src/api/search_projection_consumer/mod.rs:83` (`admit_consumer_publication`) | `Background / Maintenance`, `cpu=1, mem=working_bytes, result=result_bytes, io_wave=1` | Uses `try_admit` only when caller explicitly passed `RuntimeAdmissionWait::Refuse`; otherwise queues via `admit_waiting` with `DEFAULT_MAINTENANCE_ADMISSION_WAIT`. Callers hold no store guard or runtime permit. | No cycle. |
| `src/api/search_projection_consumer/mod.rs:1381` (`search_projection_consumer_read_permit`) | Caller-supplied `RuntimeWorkRequest` | Host entrypoint; caller holds no internal HawDB permit. | No internal cycle; caller owns permit lifecycle. |
| `src/embedded_store/incremental_search.rs:2354` (`admit_incremental_search_maintenance`) | `Background / Maintenance`, `cpu=1, mem=working+input, io=1, blocking=true` | Called from `apply_search_projection_delta_and_checkpoint`, `catch_up_search_projection_with_batch_hydrator`, and `apply_batched_search_projection_delta` before any runtime permit is acquired. | No cycle. |
| `src/embedded_store/search_projection_rebuild.rs:281` | `options.priority / Maintenance`, `cpu=1, mem=working, result=host_query_result, io=1, blocking=true` | Acquires permit once at rebuild entry before binding `task` and running `rebuild_into_stage`; drops store read guard immediately. | No cycle. |
| `src/embedded_store/handle.rs:3504` (`try_admit_runtime`) | Helper delegating to `governor.try_admit` | Used by `EmbeddedGraph::prepare_admitted_query` (before execution permit), `search_projection_rebuild`, and `incremental_search` (above). | No nested permit held at any caller. |
| `src/embedded_store/handle.rs:3533` (`admit_runtime` / `try_admit_runtime_ranked`) | Operation request at `queue_rank(request, task_context)` | Context-free callers take `RuntimeAdmissionWait::Refuse`. `handle.rs:3521` requires no store guard or publication lock held; `admit_metadata_epoch_advance` and `admit_typed_maintenance_context` release store guards first. | No nested permit cycle. |
| `src/embedded_store/read_execution.rs:338` (`admit_reusable_prepared`) | Prepared query request (with `retained_memory_bytes` for planning) | Holds only `RuntimeRetainedMemory` (no CPU/task/IO/blocking slot). On any refusal, drops `prepared` and releases retained memory before retrying via `admit_runtime`. | No cycle; retained memory is released on contention. |
| `src/embedded.rs:195` (`admit_query`) | Prepared or planning query request | Holds at most `RuntimeRetainedMemory` from planning; releases before retrying in caller. | No cycle. |
| `src/api/database_maintenance.rs:1744` (`admit_optimizer_statistics_refresh_memory`) | `Background / Maintenance`, `cpu=1, mem=memory_budget_bytes` | Called before refresh starts; refusal skips the refresh and counts it without waiting. | No cycle. |
| `src/api/graph_analytics.rs:437` (`analytics_runtime_permit`) | `Background / Maintenance`, `cpu=1, mem=memory_bytes, result=min(result_bytes, budget), io=1, blocking=true` | Called at analytics entry before computation; no permit held. | No cycle. |
| `crates/storage/src/store/graph_columnar_shadow.rs:1014` (`acquire_columnar_shadow_admission`) | `Background / Control`, `cpu=1, mem=allowance, io=1` | Invoked only when caller passes `admission: None` at checkpoint entry (embedded typed checkpoint passes `Some(admission)`). Non-retrying: failure records `Failed` and preserves dirty state. | No cycle. |
| `crates/search/src/out_of_core/generation_writer/unordered/consumer.rs:134` (`Drop for SearchComparedConsumerDocuments`) | `Background / Maintenance`, `cpu=1, mem=cleanup_working_bytes, io_wave=1` | Runs only when `self.execution.is_some()` is false (no permit held by this struct). Best-effort: refusal preserves the funded native cleanup ticket. | No cycle. |
| `crates/search/src/out_of_core/generation_writer/governed.rs:54` (`SearchGenerationAdmission::acquire`) | Caller-supplied `RuntimeWorkRequest` | Acquires permit before constructing writer/update; callers holding a permit use `from_permit`. | No cycle. |
| `crates/qos/src/runtime/maintenance.rs:357,463` (`try_admit_maintenance_memory`, `resume`) | `Background / Maintenance` | Entry admission holds no permit; `resume` only runs when paused (CPU/task/IO released). | No cycle. |
| `crates/runtime-tokio/src/lib.rs:930,948` (`acquire_with_state_priority`) | Fast path for async queued admission | On refusal with retained `state`, drops `state` before rebuilding and retrying or queueing. | No cycle. |

**Audit result:** No production immediate-admission site holds an execution `RuntimePermit` (CPU, task, blocking, or I/O slot) while issuing a nested immediate admission that could form a cycle with a queued waiter. Retained-memory/result owners (`retained_query`, `admit_reusable_prepared`, `acquire_with_state_priority`) release or drop cleanly on contention and do not block inside immediate admission.

## 2. Decision: reserving a checkpoint slot against explicit Background reads

**Decision:** Do **not** reserve an extra hidden checkpoint slot below eight CPUs or allow automatic checkpoints to bypass `background_task_limit`.

**Rationale:**
- `RuntimeResourceBudget::from_limits` sets `background_parallelism = (effective / 4).max(1)` so hosts with fewer than eight CPUs strictly bound concurrent background work to `1` task. Several runtime and integration contracts assert `background_task_limit == 1` on small hosts.
- Adding an implicit second slot for automatic checkpoints would silently double background CPU/I/O concurrency on constrained hosts (1-4 CPUs) whenever a long Background-pool read runs.
- Existing API guidance (`RuntimeTaskContext::with_admission_priority` and `with_admission_queue_priority`) already directs callers to use `with_admission_queue_priority(RuntimeWorkPriority::Background)` for long reads and replay writers so they rank behind Foreground work while staying in the Foreground pool and leaving the single Background slot free for automatic checkpoints. Committing writers already ignore `with_admission_priority` for pool selection (`prioritized_request`).

Locked in by `explicit_background_read_holds_single_background_slot_while_ranked_read_does_not` in `crates/qos/src/runtime/blocking_admission_tests.rs`.

## 3. Decision: bounding multi-resource waiters

**Decision:** Keep the shortage-only relaxation of #1947 while the selected waiter is fresh (`wait < BACKGROUND_ADMISSION_AGING`, 100 ms). Once the selected waiter ages past `BACKGROUND_ADMISSION_AGING`, tighten `contends_with_waiter` (`strict_aging = true`) for all immediate requests **except** `Background / Maintenance` so that any immediate request that would leave the aged waiter short of any shared resource (`request_would_short_waiter`) yields `QueuedAhead`.

**Rationale:**
- Two complementary immediate streams (e.g. CPU-only and memory-only) can alternate holding whatever single resource a multi-resource waiter is currently short of while fresh. Once the waiter reaches `BACKGROUND_ADMISSION_AGING`, both streams yield `QueuedAhead` because admitting either one would leave the waiter short of a shared resource, bounding the starvation window without reverting #1947's uncontended throughput.
- Keeping `Background / Maintenance` exempt from `strict_aging` preserves deadlock freedom on small hosts (e.g. two CPUs where writer A holds CPU 1 + the sole Foreground I/O slot and waits on an automatic checkpoint, while waiter B has aged waiting on that Foreground I/O slot).

Locked in by `aged_multi_resource_waiter_blocks_complementary_immediate_requests` and `aged_waiter_short_of_io_still_lets_background_maintenance_pass_on_two_cpus` in `crates/qos/src/runtime/blocking_admission_tests.rs`.
