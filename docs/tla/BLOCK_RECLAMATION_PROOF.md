# Block Checkpoint Reclamation

`HawDBBlockReclamation.tla` is the bounded safety model for block-level COW
checkpoint generations. It covers the obligations required by
[`BLOCK_COW_CHECKPOINT_SPEC.md`](../specs/BLOCK_COW_CHECKPOINT_SPEC.md): blocks
are published before the manifest that references them, the selected manifest
is the commit point, reclamation removes only blocks unreferenced by retained
roots, and a crash cannot select an incomplete generation.

The active retention policy is chosen nondeterministically in `Init`, so TLC
explores both configured policies in one finite run: `current-and-previous`
keeps the selected generation and its immediate predecessor, and `current-only`
keeps only the selected generation. The retention invariants are conditioned on
the chosen policy.

The model is a safety oracle. It does not assume fairness and therefore does
not prove eventual reclamation, a reclamation latency bound or a free-space
outcome.

## Model actions

| Model action | Production path |
|---|---|
| `PublishBlock` | `publish_checkpoint_block_plan` / `publish_checkpoint_block_table` |
| `PersistManifest` | `CanonicalPreparationState::advance` and `DurableManifest` block binding (inline-only blocks; spill-dependent generations fall back) |
| `PublishGeneration` | durable checkpoint / branch-head selection of the durable manifest |
| `Reclaim` | `ImmutableObjectStore::expand_reclamation_closure` over retained generation manifests |
| `BeginRead` / `EndRead` | database reader pins and pin release |
| `Crash` | process loss with the selected durable generation intact |

`PublishBlock` may only add a block that is not already published; a carried
block is already present and needs no transition. `PersistManifest` requires
its complete block set to be a subset of published blocks, so a manifest can
never name a missing block. `PublishGeneration` is the only action that makes a
generation current, and only after its manifest is durable.

`Reclaim` uses an atomic root snapshot while the writer is idle or holds a
complete durable prepared manifest. It computes `RetentionFloor` from the
active policy, adds all reader-pinned generations, and protects the prepared
manifest's blocks before removing unreferenced blocks. A prepared generation
is not made selected or available by reclamation. This exercises reclamation
with active readers and prepared publication, rather than disabling
reclamation whenever either exists.

Before a block preparation has a complete root to register, it owns a native
`root-pins/unpublished` lease. The registered owner remains opaque to other
collectors, so they defer project reclamation without holding the catalog
metadata lock across preparation pauses. The guard follows the owned
preparation into its candidate and retires only after a complete candidate
root pin is registered, selector publication completes, or the preparation is
abandoned. A crashed process loses this transient lease; branch existence and
the authoritative head still come from durable catalog/head state. This maps
the model's exclusion of `Reclaim` while the writer is building unpublished
dependencies, rather than treating those dependencies as unreferenced garbage.

## Checked invariants

| Invariant | Obligation |
|---|---|
| `TypeOK` | State variables stay in their declared domains. |
| `SelectedGenerationAvailable` | The selected generation is retained. |
| `PreviousGenerationRetained` | Under `current-and-previous`, the immediate predecessor is retained; `current-only` is exempt. |
| `SelectedManifestComplete` | Every block named by the selected manifest is published. |
| `RetainedManifestComplete` | Every block named by any retained manifest is published; no live block is removed. |
| `PinnedGenerationRetained` | Every active reader pins a retained generation. |
| `PinnedManifestComplete` | Every active reader's manifest blocks are published. |
| `DurableManifestBlocksPublished` | A durable but not yet selected manifest already names only published blocks. |

## Safety argument

1. `PersistManifest` requires `blocks \subseteq publishedBlocks`. A manifest
   therefore cannot become durable before all of its blocks exist.
2. `PublishGeneration` requires `writerPhase = "manifestDurable"` and adds only
   the target generation to `availableGenerations`. The selected generation is
   always one whose manifest was persisted by rule 1.
3. Reclamation retains every reader-pinned generation in addition to the
   policy roots, even when a reader's generation is older than the policy
   floor. A durable prepared manifest adds its blocks to the protected union
   without changing the selected generation. Removing only the complement of
   that union preserves reader, prepared, current and previous block closure.
4. `Crash` resets only transient writer and reader state. `currentGeneration`,
   `availableGenerations`, `manifestBlocks`, `publishedBlocks` and the policy
   are unchanged, so a crash cannot select a manifest that was prepared but not
   published. After that crash, an abandoned durable-but-unselected manifest
   is not in `availableGenerations` and has lost its transient preparation
   root; only a later reclamation may remove its unreferenced blocks.
5. `Reclaim` can drop generation manifests below the retention floor. Blocks
   referenced only by a dropped manifest become unreferenced and may be removed;
   blocks shared with any retained manifest remain because the retained union
   still contains them. This is the block-sharing obligation that motivates
   content-addressed blocks.

## Mutation controls

`HawDBBlockReclamationRemoveLiveBlock.cfg` sets `RemoveLiveBlocks = TRUE`, which
makes `Reclaim` also remove one block from the retained live set. TLC rejects it
with `Invariant LiveManifestsComplete is violated.` in the checked
configuration. `LiveManifestsComplete` is exactly the conjunction of
`SelectedManifestComplete`, `RetainedManifestComplete`,
`PinnedManifestComplete` and `DurableManifestBlocksPublished`: the same four
completeness assertions previously listed separately in this mutant config.
The positive config still checks each original predicate independently.

A counterexample can remove a prepared manifest's block before selection,
violating `DurableManifestBlocksPublished`; a different exploration order can
expose another live root first. Grouping the predicates gives the standalone
mutant manifest one exact diagnostic without depending on which root TLC
reports first. It preserves all four safety obligations, both retention
policies, reader pins, model transitions and bounds. No invariant is disabled,
and the checker still rejects unexpected diagnostics and surviving mutants.

`HawDBBlockReclamationDropPreviousGeneration.cfg` sets
`DropPreviousGeneration = TRUE`, which removes the policy-retained previous
generation before the sweep under `current-and-previous`. TLC rejects it with
`Invariant PreviousGenerationRetained is violated.` Its exclusive blocks then
become unreferenced and are removed, so the control covers both the policy root
and its block closure. The policy-drop control is disabled under
`current-only`, which is allowed to reclaim that generation and its blocks.

## Limits

The model abstracts:

- content addressing and hard-link aliases; a block is identified by its
  logical identity only;
- per-block spill-namespace binding and spill-artifact closure. Those are
  authenticated by the block table, `CheckpointBlockManifest` validation and
  the durable manifest/root closure; a namespace mismatch fails closed rather
  than participating in block reachability;
- the concrete retention-policy selection. Each run fixes one policy and TLC
  explores both; policy transitions between generations are not modeled;
- physical crash ordering, filesystem barriers, checksums and torn writes.
  Those remain implementation and power-loss qualification concerns;
- branch/catalog lifetime and creation-baseline roots. The production root
  snapshot also includes every non-deleted branch and its catalog baseline,
  independently of runtime leases; those membership obligations belong to
  `HawDBBranchLifecycle.tla`, not this single-lineage generation model;
- Rust refinement, MLFQ fairness, reclamation liveness and free-space
  guarantees. The safety model cannot establish eventual completion of an
  uncapped logical job across cooperative dispatches, or urgent callers'
  ability to bypass the background queue. Those require implementation
  regressions; automatic GC deliberately has no total memory/I/O quota.

## Reproduction

```bash
bazel test //docs/tla:HawDBBlockReclamation_check --test_output=errors
bazel test //docs/tla:HawDBBlockReclamationRemoveLiveBlock_check --test_output=errors
bazel test //docs/tla:HawDBBlockReclamationDropPreviousGeneration_check --test_output=errors
scripts/check-storage-tla.sh --check-mutants
```

The checked finite instance uses blocks `{b0, b1, b2}`, one reader and
generations `0..3`. The positive check completed with no error over 321,780
generated and 71,831 distinct states, complete depth 20 (`result.txt`: `ok`,
exit `0`). The live-block mutant completed with `invariant_violation`, exit
`12`, first error `Invariant LiveManifestsComplete is violated.`,
over 419 generated and 223 distinct states, depth 7. The previous-generation mutant
completed with `invariant_violation`, exit `12`, first error
`Invariant PreviousGenerationRetained is violated.`, over 674 generated and
309 distinct states, depth 7. These results cover the positive target and both
affected mutation controls listed above; they do not claim a fresh run of the
unrelated full storage-model mutant registry.
