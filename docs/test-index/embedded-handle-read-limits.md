# Embedded handle effective read limits (#1699)

Owner: `embedded_store::read_limits_tests`
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib embedded_store::read_limits_tests::`

`EmbeddedStoreHandle::read_limits` reports the effective `DatabaseConfig`
read ceilings so a host can clamp its own read admission instead of copying
engine defaults: the default 64 MiB payload ceiling, no result-row ceiling,
and the intermediate-row ceiling that inherits the result-row ceiling when
unset. The family pins default values, configured values and inheritance
(including `Some(0)` disabling only the intermediate ceiling or both row
ceilings), `max_read_result_payload_bytes: None` reporting `None` and refusing
admitted typed reads, an admitted snapshot reporting its narrower budget while
preserving the database's intermediate-row ceiling, and clamping/refusal before
execution on both `with_bounded_read_snapshot` and
`with_bounded_graph_read_snapshot`. No new lane, profile, timeout or feature.
