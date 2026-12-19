# Android Bionic and SELinux Storage Fallbacks

Owner: `crates/storage/src/file_io.rs`; `src/logical_dump/files/tests.rs`
Lane: `//crates/storage:hawdb_storage_tests`; `//:hawdb_unit_fast_tests`
Replay: `cargo test --locked -p hawdb-storage --lib android_fallback_tests`; `cargo test --locked --lib logical_dump::files::tests::import_anchors_private_stage_to_destination_parent`

Covers Android-safe exclusive file copy (`exclusive_copy_file`), exclusive no-replace file move (`rename_file_new`, backed by `SYS_renameat2(RENAME_NOREPLACE)` on Android API 23+), Bionic `faccessat` flags (`0` on Android), Bionic `flock` advisory locks, SELinux-safe immutable object publication and `link_child_new`, and anchoring `logical_dump` import's private staging database open at the destination parent directory so sandboxed roots (for example `/data/user/0/<app>/no_backup`) do not fail syncing unreadable ancestors.

The `exclusive_copy_file` and `rename_file_new` unit tests run on every platform in ordinary checked profiles. The `import_anchors_private_stage_to_destination_parent` test uses an execute-only (`0o111`) outer directory on non-root Unix to simulate an inaccessible ancestor above the app directory.
