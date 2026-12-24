# Native build cache

Issue: #2234. Native Release, Node Bindings and Swift Apple use the canonical
Bazel graph. Non-Windows jobs use `.github/actions/native-bazel`; existing
Windows cache ownership remains unchanged. Profiles and runtime acceptance
are unchanged. Cargo lint keeps download caching, not target-directory archives.

## Local execution

Node Bindings, Native Release, Swift Apple and the manual Native Cache Main
Intel build run without a Bazel remote action cache on all refs. Clearing
the former GCS bucket cannot block setup. These build jobs do not request
OIDC tokens, probe a marker or write Google credentials to the Bazel config.
Publication jobs keep their independent authentication.

The shared action restores Bazelisk, repository and external dependencies.
It keeps disk-cache uploads disabled. Expect additional compilation on fresh
runners. Compare BEP analysis and compile times on the same source, toolchain
and profile separately from runtime acceptance.

This workflow change does not revoke cloud IAM grants or remove stored objects.
Older workflow revisions may still require the original cache configuration.
