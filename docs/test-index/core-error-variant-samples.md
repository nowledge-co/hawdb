# Every HawDBError variant is sampled for error-code tests (#2056)

Owner: hawdb_core::error::code_tests; hawdb_ffi::error_tests::ffi_kind_equals_the_engine_code; hawdb_python::errors::tests::every_engine_error_variant_reports_its_stable_code_in_python; hawdb_moonbit::lifecycle_tests::engine_errors_report_the_stable_code_not_the_variant_name
Lane: `//:hawdb_unit_general_tests` (existing required native general lane)
Replay: `cargo test --locked -p hawdb-core code_tests`; `(cd bindings/ffi && cargo test --locked ffi_kind_equals_the_engine_code)`

`hawdb_core::error::every_variant_sample()` (doc-hidden, re-exported as
`hawdb::error::every_variant_sample`) returns one sample of every
`HawDBError` variant. A private `variant_ordinal` matches the enum
exhaustively without a wildcard (`#[non_exhaustive]` does not relax that
inside hawdb-core), so a new variant fails to compile until it gets an
ordinal; `every_variant_has_exactly_one_sample` then fails until it also has
a sample. `every_variant_has_a_distinct_snake_case_code` checks that every
variant's `code()` is non-empty `snake_case` and unique; `codes_are_stable`
keeps the explicit expected code and retryability table. The FFI test
delivers every sample on both the direct and the embedded-query paths and
checks `kind == code()` and that `retryable: true` is present exactly when
`is_retryable()`.

`HawDBError::all_codes()` is the public list of every stable code: one per
variant in `variant_ordinal` order, built from those samples so it cannot omit
a variant, followed by the reason-specific codes from `reason_code_samples`
(`storage_file_in_use`, #2188). `all_codes_lists_every_variant_code_once_in_variant_order`
checks both parts and that every code is distinct.
Hosts compare it against the codes they classify explicitly.

The Python binding test converts every sample and requires a mapped exception
subclass (never the base `Error` fallback), `code == code()` (except a runtime
admission refusal, whose `code` is the refused resource's reason), any `kind`
equal to `code()`, and `retryable == is_retryable()` for every variant. The
MoonBit native shim test checks `kind == code()` for every sample on both
error paths.
