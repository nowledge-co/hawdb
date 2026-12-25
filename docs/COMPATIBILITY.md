# HawDB backward compatibility

Starting with **v0.56.0**, HawDB guarantees backward compatibility across stable
releases, including minor and patch releases in the 0.x series. A later stable
release must support applications and data from each covered earlier release.
The commitment applies to documented, supported behavior. A newer feature
enters the contract when it first ships as stable.

## What you can rely on

- **Stored data.** A newer engine must open a supported database directly or
  provide a tested, lossless migration. Preserve committed data, schema and
  supported metadata. Rebuild derived indexes only from verified source data.
  Recreating an empty database is never an upgrade.
- **Public interfaces.** Preserve public Rust source compatibility, binding
  signatures and types, C ABI symbols and layouts, documented error codes,
  result envelopes, configuration and defaults. Check existing callers,
  including struct literals and exhaustive matches.
- **Queries.** Preserve supported SQL and Cypher syntax, parameter binding,
  documented results, transaction semantics and errors. Plans and timings
  can change. Specify ordering explicitly when it matters.

This commitment does not retroactively cover databases written before
v0.56.0, private implementation details, or explicitly experimental features.
Existing [logical dump](LOGICAL_DUMP.md) compatibility commitments still apply.
Development builds must protect existing data and follow the same change
review rules. The policy does not authorize HawDB inclusion in stable Mem.

## Upgrading and rolling back

Read the target release notes and keep a verified backup before replacing
the library. Follow the [upgrade procedure](LOGICAL_DUMP.md) and any
format-specific instructions. An older engine may be unable to read data
written by a newer one. Keep the old engine and an untouched copy for
rollback until you have verified the upgraded database.

If a format is unsupported, the engine must refuse it before mutation and
identify the incompatible version. A one-way migration requires explicit host
authorization. The release must document supported source and target versions,
space requirements, verification, interruption recovery and rollback.
A logical dump is sufficient only if it preserves everything in scope.

## Change and release requirements

Preserve the existing behavior by default. When an incompatible change is
unavoidable, announce it in advance, identify affected consumers and versions,
and obtain explicit approval from the responsible maintainers. Ship the
compatibility adapter or migration and its tests with the change. Approval
and release notes alone do not satisfy this contract.

Before release, record the candidate revision, baseline and last stable version,
commands, results and limitations. Test affected old clients, bindings and
queries. For storage changes verify real old data, reopening after writes,
refusal without mutation, data preservation and failed migration recovery.
Block publication until the applicable checks pass.

Run `bash scripts/compatibility/check.sh` from a checkout with the v0.56.0
commit available. The [upgrade smoke test](test-index/stable-upgrade.md)
checks one SQL workload through the Rust API, including native reopen and
logical import. It supplements the change-specific checks above.
