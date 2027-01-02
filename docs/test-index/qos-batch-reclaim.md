# Background batch admission and reclamation

Owner: `hawdb_qos::batch_tests`
Lane: `//crates/qos:hawdb_qos_tests` (existing crate unit lane)
Replay: `cargo test --locked -p hawdb-qos --lib batch_tests`

A one-operation budget must never admit both an idle batch resuming and
a competitor reclaiming its slot. Force one reclaim, then race 1,000 times
with both decisions observable before either permit is released. Check
the running count after each race and after teardown. The receive timeout
guards against stalls. The previous free-running loop could starve the
owner under host load (#1939).
