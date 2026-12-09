# Native build cache

Issue: #2234. Native Release, Node Bindings and Swift Apple use the canonical
Bazel graph. Non-Windows jobs use `.github/actions/native-bazel`; existing
Windows cache ownership remains unchanged. Profiles and runtime acceptance
are unchanged. Cargo lint keeps download caching, not target-directory archives.

## Deployed boundary

- Project: `ci-cd-503413` (`789880242959`).
- Bucket: `gs://hawdb-native-bazel-cache`, US, STANDARD, uniform bucket access,
  public access prevention enforced, no versioning and no soft delete.
- Bazel endpoint: `https://storage.googleapis.com/hawdb-native-bazel-cache/v1`.
- Pool: `hawdb-native-cache`; OIDC provider: `github`.
- Repository variable `HAWDB_CACHE_WORKLOAD_IDENTITY_PROVIDER`:
  `projects/789880242959/locations/global/workloadIdentityPools/hawdb-native-cache/providers/github`.
- No service-account key or project-wide role is granted to GitHub. This pool
  has bucket-only bindings and no access to the private Mem cache.

The provider trusts `https://token.actions.githubusercontent.com` and requires:

```text
assertion.repository_id == '1300138241' &&
assertion.repository_owner_id == '210230799' &&
assertion.event_name in ['push', 'pull_request', 'release', 'workflow_dispatch']
```

Mapping:

```text
google.subject = assertion.sub
attribute.access = (assertion.event_name == 'push' && assertion.ref == 'refs/heads/main') ? 'write' : 'read'
```

Bucket IAM binds this pool's `attribute.access/read` principal set to
`roles/storage.objectViewer` and `attribute.access/write` to
`roles/storage.objectUser`. Existing project-administrator access remains.
The numeric repository/owner IDs prevent name-reuse trust. PRs cannot obtain
write permission by changing a Bazel flag, workflow condition or repository variable.
Only trusted main-push code is a cache producer. Release and manual jobs read.
Fork PR jobs skip Google authentication and retain all local builds and tests;
no `pull_request_target` execution is introduced.

The pinned Google auth action writes an ephemeral external-account credential
file that obtains fresh GitHub OIDC tokens through the runner endpoint. Bazel
uses that file, not a fixed bearer token. It is ignored by Git and excluded from
cache/artifact paths. The action removes it at job completion. Credentials are
never included in an action key or passed to a compiler.

## Capacity and qualification

Objects under `v1/` and temporary `health/probe-` objects expire after ten days.
The permanent `health/auth-v1` marker is excluded from lifecycle expiration.
There is no retained soft-deleted copy. This bounds age, not total bytes or GCS
request/egress charges; no paid GitHub cache quota increase was made.

Each authenticated job reads the fixed marker and probes write permission:
main push must write/delete its unique probe, while PR/release/manual jobs must
receive HTTP 403 on PUT. A failure stops the job before native compilation.

`Native Cache Main` builds Intel prebuilt FFI on the same runner image as Native
Release on manual dispatch. All hosted macOS builds use the read-only cache identity.
First builds have no warm-cache guarantee. BEP is retained for all three lanes;
compare the same source/toolchain/profile on subsequent runs, separating remote
hits, analysis, compilation and runtime acceptance. A successful IAM probe does
not prove a Bazel hit. PR runtimes are not skipped when compilation is cached.

## Read-only audit

```sh
gcloud iam workload-identity-pools providers describe github \
  --project=ci-cd-503413 --location=global \
  --workload-identity-pool=hawdb-native-cache --format=json
gcloud storage buckets describe gs://hawdb-native-bazel-cache --format=json
gcloud storage buckets get-iam-policy gs://hawdb-native-bazel-cache --format=json
gh variable get HAWDB_CACHE_WORKLOAD_IDENTITY_PROVIDER --repo nowledge-co/hawdb
```

Disable the dedicated provider to revoke future token exchange if needed;
previously issued short-lived tokens may remain valid until expiry. Reverting
workflow changes restores local compilation without affecting database or
published artifacts. Do not grant this pool access to `bazel-cache-nowledge`.
