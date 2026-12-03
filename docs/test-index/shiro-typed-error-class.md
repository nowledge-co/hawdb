# Shiro typed error classification

Owner: `tools/shiro/src/lib.rs::tests`
Lane: Existing local-only Shiro unit targets; independent unpublished workspace.
Replay: `cargo test --locked --manifest-path tools/shiro/Cargo.toml error_class_preserves_unclassified_typed_causes_without_reading_prose`

The non-exhaustive native error fallback preserves the native stable code.
Storage permission and execution errors carrying identical prose remain
different classes. This guards compilation as the native error enum grows and
prevents unknown typed failures from becoming false differential agreement.
No new production dependency or CI lane is added.
