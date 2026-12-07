# Storage permission refusals are typed and refused at writable open (#2054)

Owner: embedded_store::tests::writable_open_permission_tests; hawdb_core::error::permission_denied_tests; hawdb_storage::column_group::manifest::tests::windows_access_denied_replace_is_retried_through_the_path_label; //:native_os_error_test; //:native_os_error_script_test; hawdb_ffi::error_tests::storage_permission_denied_carries_its_path; hawdb_moonbit_native::lifecycle_tests::engine_errors_report_the_stable_code_not_the_variant_name
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib writable_open_permission`; `python3 scripts/check-native-os-error.py`; `python3 scripts/check-native-os-error.test.py`; `cargo test --locked -p hawdb-core permission_denied`; `(cd bindings/ffi && cargo test --locked storage_permission_denied)`

An OS refusal for permission or a read-only mount (`EACCES`, `EPERM`, `EROFS`)
anywhere in a storage error's cause chain becomes
`HawDBError::StoragePermissionDenied` (code `storage_permission_denied`, not
retryable) with a `StoragePermissionReason` (`PermissionDenied` for
`EACCES`/`EPERM`, `ReadOnlyFilesystem` for `EROFS`), never a generic `Storage`
string. The MoonBit shim reports `code()` as its kind, not the variant name. `hawdb_storage::file_io` opens and
namespace operations (create, rename, link, remove) attach the path they
addressed (for a rename, the destination); the FFI error JSON carries it as
`path`, plus `reason`. A writable `EmbeddedStore` open checks, before opening the graph,
that it may write the graph root and the maintained search projection directory
(or its nearest existing ancestor when absent), and refuses with that path.
Read-only and qualified out-of-core opens are not checked. The embedded tests
cover: an unwritable search directory (only the directory's mode changes)
refusing a writable open while a `ShadowReadOnly` open still serves, and a
writable open succeeding once access is restored; an absent search directory
under an unwritable parent (nothing is created); an unwritable graph root; and
a mid-run search checkpoint into an unwritable directory returning the typed
refusal with the directory path, graph writes still succeeding, and the same
batch succeeding once access returns. The open-check cases fail without the
check. Unix only; skipped for euid 0.

On Windows, `ERROR_SHARING_VIOLATION` (32) and `ERROR_LOCK_VIOLATION` (33),
which Rust leaves uncategorized, map to `StoragePermissionReason::FileInUse`:
the same variant, but with its own code `storage_file_in_use`, so a host can
back off and retry instead of reporting a permission problem or a generic
storage failure (#2188). It is not `is_retryable()`: whether repeating the
call is enough depends on the stage; where the outcome is uncertain the handle
fences its writes (`storage_writes_fenced`, #2217) and needs a reopen. Like every other refusal, they carry the path the
file layer addressed (#2220). The path label hides the native code from
`io::Error::raw_os_error()`, so code that branches on a native code reads it
with `hawdb_core::error::native_os_error`.
`windows_sharing_and_lock_violations_map_to_file_in_use` checks the mapping,
code, retryability and message on every platform, and on Windows that a
labelled 32/33 keeps its native code through `native_os_error` and converts to
`FileInUse` with its path. `native_os_error_reads_through_the_path_label`
checks the helper on every platform. The file-descriptor test
`windows_sharing_violation_returns_quota_and_native_handles_for_retry` reads
32 through the label.

From #2054 until #2220 the column-group manifest replace retry checked
`raw_os_error()` for `ERROR_ACCESS_DENIED` (5), which the label hid, so a
replace refused with 5 failed at once.
`column_group::manifest::tests::windows_access_denied_replace_is_retried_through_the_path_label`
(Windows) makes the destination read-only, checks that the refusal is a
labelled 5, then clears the attribute from another thread and requires the
publish to succeed through the retry.

`scripts/check-native-os-error.py` (Bazel `//:native_os_error_test`, prek hook
`native-os-error`) refuses any new production `.raw_os_error()` call outside
its allowlist; each allowlist entry states why that error is never labelled and how many such calls the file holds, so a duplicate of an allowed line is refused too.
`//:native_os_error_script_test` (`scripts/check-native-os-error.test.py`)
holds its controls: refused calls (including rustfmt-wrapped ones and a duplicate of an allowed line), the
helper passing, test code, comments and strings skipped, `cfg(any(test, ..))`
still scanned, and stale allowlist entries reported.
`immutable_files::tests::refused_alias_mount_is_safe_to_repeat`
refuses a checkpoint alias mount at its hard link and requires the next mount
(as a reopen performs it) to install the verified alias with no candidate
left behind.
