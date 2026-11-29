# Nested runtime admission refusals keep the outer context in Display only (#2088)

Owner: `error::runtime_admission_tests` (hawdb-core); `hawdb_ffi::error_tests::nested_runtime_admission_refusal_adds_context_only_to_the_message`; `hawdb_python::errors::tests::nested_runtime_admission_refusal_adds_context_only_to_the_message`
Lane: `//crates/core:hawdb_core_tests` (existing core lane); `//bindings/ffi:hawdb_ffi_tests` (existing native FFI lane); the Python binding's Rust unit tests run under `cargo test` only, as before
Replay: `cargo test --locked -p hawdb-core --lib runtime_admission_tests`; `(cd bindings/ffi && cargo test --locked nested_runtime_admission_refusal)`; `(cd bindings/python && cargo test --locked nested_runtime_admission_refusal)`

`HawDBError::from_execution_error` returns the typed `RuntimeAdmissionRefused`
for a governor refusal anywhere in the cause chain (#2073). When the refusal
is nested, the outer errors' own text becomes `RuntimeAdmissionRefusal::context`
and is shown as a trailing ` (in <context>)`.

The core cases pin both texts: a direct refusal (the error itself, a
`HawDBError`, or behind a transparent `io::Error::other`) stays byte-identical
to `execution error: runtime admission background_task_saturated: requested 1,
available 0`; a refusal under a `consumer publication permit: <inner>` wrapper
is `... available 0 (in consumer publication permit)`, with the context and the
refusal text each appearing once. They also cover `waited` plus context, several
wrappers (outermost first), re-wrapping a refusal that already has a context,
an `io::Error` on either side of the wrapper, a wrapper that does not print its
cause, and one that prints it in parentheses. `code()`, `is_retryable()` and
`RuntimeAdmissionRefusal::code` are unchanged in every case.

The binding cases build a refusal with and without a context and check that the
FFI error JSON has the same keys and values apart from `message`, and that the
Python exception has the same attributes (`kind`, `code`, `reason`, `requested`,
`available`, `retryable`) apart from its message. All cases take milliseconds;
no lane, profile or timeout changes.
