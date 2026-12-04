# Storage permission refusals are typed and refused at writable open (#2054)

Owner: embedded_store::tests::writable_open_permission_tests; hawdb_core::error::permission_denied_tests; hawdb_ffi::error_tests::storage_permission_denied_carries_its_path; hawdb_moonbit_native::lifecycle_tests::engine_errors_report_the_stable_code_not_the_variant_name
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb --lib writable_open_permission`; `cargo test --locked -p hawdb-core permission_denied`; `(cd bindings/ffi && cargo test --locked storage_permission_denied)`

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
fences its writes (`storage_writes_fenced`, #2217) and needs a reopen. These native errors are not
wrapped with the path (the error has `path: None`), so callers that inspect
`raw_os_error()`, such as the file-descriptor retry, still see 32/33.
`windows_sharing_and_lock_violations_map_to_file_in_use` checks the mapping,
code, retryability and message on every platform, and on Windows that the
native code survives `with_permission_denied_path` and converts to `FileInUse`. `immutable_files::tests::refused_alias_mount_is_safe_to_repeat`
refuses a checkpoint alias mount at its hard link and requires the next mount
(as a reopen performs it) to install the verified alias with no candidate
left behind.
