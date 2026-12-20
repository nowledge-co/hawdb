# Android Bionic and SELinux Storage Fallbacks

Owner: `crates/storage/src/file_io.rs`; `crates/storage/src/file_io/source_directory/unix.rs`; `src/logical_dump/files/tests.rs`
Lane: `//crates/storage:hawdb_storage_tests`; `//:hawdb_unit_fast_tests`
Replay: `cargo test --locked -p hawdb-storage --lib android_fallback_tests`; `cargo test --locked -p hawdb-storage --lib android_copy_child_tests`; `cargo test --locked --lib logical_dump::files::tests::import_anchors_private_stage_to_destination_parent`

Covers Android-safe exclusive file copy (`exclusive_copy_file`), exclusive no-replace file move (`rename_file_new`, backed by `SYS_renameat2(RENAME_NOREPLACE)` on Android API 23+), atomic temp-copy-and-renameat2 `link_child_new` with zero-FD `fstatat` verification (`copy_child_new`, `matches_copied_child_file`), Bionic `faccessat` flags (`0` on Android), Bionic `flock` advisory locks, SELinux-safe immutable object publication, and anchoring `logical_dump` import's private staging database open at the destination parent directory so sandboxed roots (for example `/data/user/0/<app>/no_backup`) do not fail syncing unreadable ancestors.

The `exclusive_copy_file`, `rename_file_new`, and `android_copy_child_tests` unit tests run on host Linux in ordinary checked profiles (`exclusive_copy_file` and `rename_file_new` on every platform). The `import_anchors_private_stage_to_destination_parent` test uses an execute-only (`0o111`) outer directory on non-root Unix to simulate an inaccessible ancestor above the app directory.
