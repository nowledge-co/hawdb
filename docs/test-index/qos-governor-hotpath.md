# RuntimeGovernor lock fusion, lock-free memory target, and lazy permit arcs

Owner: `runtime::tests` (hawdb-qos)
Lane: `//crates/qos:hawdb_qos_unit_tests` (existing QoS unit lane)
Replay: `cargo test --locked -p hawdb-qos`

Every admitted query previously acquired the global `RuntimeGovernorInner::state`
mutex 10+ times (separate locks for waiter enqueue/attempt/drop, permit
release + waiter notify, `admitted_result_budget_bytes` snapshot, unused
`admit_prepared` snapshots, and `GovernorMemoryTarget::target_bytes` every 64
rows), allocated 3 `Arc`s per permit even when unbound or `io_slots == 0`, and
acquired the `telemetry` `RwLock` 4 times per query even with no sink installed.

Waiter notification is now fused into existing release/shrink/drop critical
sections (short-circuiting when `admission_waiters.is_empty()`), `has_telemetry`
gates `RuntimeGovernorInner::record`, `RuntimePermit` initializes its memory
target and I/O wave controller lazily on `bind_task_context` (reusing a
singleton zero-slot controller when `io_slots == 0` and omitting
`TaskIoReservation` for wave-scoped I/O), `GovernorMemoryTarget::target_bytes`
reads packed pressure/policy bits lock-free from `memory_admission` (with
immutable `process_memory_policy` and `resident_limit_bytes` outside mutexes),
`admit_waiting_inner` takes a single-lock uncontended fast path,
`RuntimeAdmissionWaiter::drop` skips locking once dequeued,
`contends_with_waiter` uses a stack array, `LocalQosScheduler` short-circuits
`Foreground`, and `src/embedded*.rs` reads immutable `result_budget_bytes()`
directly without snapshotting.

The `hawdb-qos` unit tests verify lock-free `working_memory_target` and
admitted-waiter drops while `governor.state` is held, lazy permit allocation
with zero-slot I/O refusal parity, uncontended `admit_waiting` counter and
fairness preservation, and telemetry sink gating. Production latency is
measured separately by `cargo bench --locked -p hawdb-qos --bench
governor_hotpath`. No lane, profile, or persistent format changes.
