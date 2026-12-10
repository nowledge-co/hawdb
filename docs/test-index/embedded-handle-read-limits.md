# Embedded handle effective read limits (#1699)

Owner: `embedded_store::read_limits_tests`
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib embedded_store::read_limits_tests::`

`EmbeddedStoreHandle::read_limits` reports the effective `DatabaseConfig`
read ceilings so a host can clamp its own read admission instead of copying
engine defaults: the default 64 MiB payload ceiling, no result-row ceiling,
and the intermediate-row ceiling that inherits the result-row ceiling when
unset. The family pins default values, configured values and inheritance,
`Some(0)` meaning no ceiling, that an admitted snapshot reports its budget,
and that a read clamped to the reported limits is admitted while one row or
byte above is refused before execution. No new lane, profile, timeout or
feature.
