# Go database open compatibility

Owner: `bindings/go/`
Lane: Native Bindings, `//bindings/go:hawdb_go_tests`
Replay: `bazel test //bindings/go:hawdb_go_tests --test_output=errors`

The external Go consumer opens a database with the original two-field positional
literal and variadic signature. Deployment tests exercise the mobile profile,
sandbox anchor, read-only reopen and invalid profile rejection against the C ABI.
