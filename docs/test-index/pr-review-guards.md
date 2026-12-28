# Typed format-error and PR metadata guard scripts (#2163, #2262)

Owner: `scripts/check-typed-format-errors.py`; `scripts/check-typed-format-errors.test.py`; `scripts/check-pr-body.py`; `scripts/check-pr-body.test.py`
Lane: `//:typed_format_errors_test`, `//:typed_format_errors_script_test`, `//:pr_body_script_test` in root Bazel tests; `typed-format-errors` hook in `prek.toml`
Replay: `python3 scripts/check-typed-format-errors.py && python3 scripts/check-typed-format-errors.test.py && python3 scripts/check-pr-body.test.py`

Guards production format validators (`ProjectionManifest::validate()`,
`verify_projection_payload(...)`) against flattening typed
`UnsupportedFormat` errors into generic `InvalidArtifact`/`CorruptArtifact`
text, and validates PR bodies against `.github/PULL_REQUEST_TEMPLATE.md` and
the `bindings/*` compatibility requirement in `AGENTS.md`.
