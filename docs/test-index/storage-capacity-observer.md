# Disk capacity observer, runtime policy tuning, backup admission, and FFI metadata (#2449)

Owner: `pressure::disk_capacity::tests`; `store::tests::disk_capacity_observer_runtime_policy_update_and_backup_admission`; `embedded_store::tests::disk_capacity_observer_tests`; `bindings/ffi` (`open_options_tests`, `error_tests`)
Lane: `//crates/storage:hawdb_storage_tests`; `//:hawdb_unit_root_tests`; `//:hawdb_unit_test_support_tests`; `//bindings/ffi:hawdb_ffi_tests`
Replay: `cargo test --locked -p hawdb-storage --lib disk_capacity`; `cargo test --locked -p hawdb --lib disk_capacity_observer_tests`; `cargo test --locked -p hawdb --features test-support --lib disk_capacity_observer_tests`; `cargo test --locked --manifest-path bindings/ffi/Cargo.toml --lib -- disk_capacity open_options_tests error_tests`

See [Disk capacity admission and recovery (#2175)](storage-disk-capacity.md) for the underlying WAL/checkpoint capacity admission and native `ENOSPC`/`EDQUOT` recovery tests.

Covers the observer, runtime policy tuning, backup destination admission, and FFI metadata surface of `#2449`:

- **Observer & monitor concurrency (`pressure::disk_capacity::tests`)**: verifies `DiskCapacityObserver::on_transition` fires only on state changes, `reset()` rearms notifications and invalidates stale policy generations, concurrent observations deliver transitions in strict causal order, and `set_observer(None)` waits for any in-flight transition callback to finish before returning.
- **Runtime policy updates & destination-scoped backup admission (`store::tests::disk_capacity_observer_runtime_policy_update_and_backup_admission`)**: verifies live threshold changes without reopen, independent destination-volume probing for `backup_to` (healthy source -> stopped destination refuses; stopped source -> healthy destination succeeds without perturbing source WAL hysteresis or observer state).
- **Embedded open options & hysteresis isolation (`embedded_store::tests::disk_capacity_observer_tests`)**: ordinary build verifies `EmbeddedStoreOpenOptions::with_disk_capacity_policy`, runtime observer registration, and live policy disable; `test-support` build verifies an oversized single-request estimate refuses without latching global WAL hysteresis into `Stopped`.
- **C ABI & Node `direct_bridge` (`bindings/ffi`)**: verifies additive `"disk_capacity_policy"` open option validation and identical structured `"disk_capacity"` error envelopes across both C ABI `set_error` and `direct_bridge::error_to_json_string`, with negative controls ensuring ordinary errors stay byte-identical.
