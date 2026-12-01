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
| `PersistManifest` | future durable-manifest selection of `CheckpointBlockManifest`, binding the table and spill closure |
| `PublishGeneration` | future branch-head selection of the durable manifest |
| `Reclaim` | future block-root mark/sweep over retained generation manifests |
| `BeginRead` / `EndRead` | database reader pins and pin release |
| `Crash` | process loss with the selected durable generation intact |

`PublishBlock` may only add a block that is not already published; a carried
block is already present and needs no transition. `PersistManifest` requires
its complete block set to be a subset of published blocks, so a manifest can
never name a missing block. `PublishGeneration` is the only action that makes a
generation current, and only after its manifest is durable.

`Reclaim` is enabled only while the writer is idle and no reader exists. It
computes `RetentionFloor` from the active policy: `currentGeneration - 1` for
`current-and-previous` and `currentGeneration` for `current-only`. It retains
the available generations at or above that floor, drops the other generation
manifests and removes only blocks that no retained manifest references.
`current-only` therefore removes the previous generation and its exclusive
blocks; `current-and-previous` keeps both generations and all blocks they
reference.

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
3. Reclamation is disabled while any reader exists, so a pinned generation is
   never removed. When it runs, the retention floor keeps the selected
   generation and, under `current-and-previous`, its immediate predecessor.
   `current-only` may drop the predecessor and its exclusive blocks, which is
   the configured policy rather than a lost root. The published set is reduced
   to the union of the retained manifests' blocks, so blocks shared with any
   retained manifest survive.
4. `Crash` resets only transient writer and reader state. `currentGeneration`,
   `availableGenerations`, `manifestBlocks`, `publishedBlocks` and the policy
   are unchanged, so a crash cannot select a manifest that was prepared but not
   published. A durable-but-unselected manifest is not in
   `availableGenerations` and is not a root; only a later reclamation may remove
   its unreferenced blocks.
5. `Reclaim` can drop generation manifests below the retention floor. Blocks
   referenced only by a dropped manifest become unreferenced and may be removed;
   blocks shared with any retained manifest remain because the retained union
   still contains them. This is the block-sharing obligation that motivates
   content-addressed blocks.

## Mutation controls

`HawDBBlockReclamationRemoveLiveBlock.cfg` sets `RemoveLiveBlocks = TRUE`, which
makes `Reclaim` also remove one block from the retained live set. TLC rejects it
with `Invariant SelectedManifestComplete is violated.` This control
demonstrates that the no-live-block-removal invariant has teeth.

`HawDBBlockReclamationDropPreviousGeneration.cfg` sets
`DropPreviousGeneration = TRUE`, which removes the policy-retained previous
generation before the sweep under `current-and-previous`. TLC rejects it with
`Invariant PreviousGenerationRetained is violated.` Its exclusive blocks then
become unreferenced and are removed, so the control covers both the policy root
and its block closure. The control is disabled under `current-only`, which is
allowed to reclaim that generation and its blocks.

## Limits

The model abstracts:

- content addressing and hard-link aliases; a block is identified by its
  logical identity only;
- per-block spill-namespace binding and spill-artifact closure. Those are
  authenticated by the block table, `CheckpointBlockManifest` validation and
  the future manifest/root closure; a namespace mismatch fails closed rather
  than participating in block reachability;
- the concrete retention-policy selection. Each run fixes one policy and TLC
  explores both; policy transitions between generations are not modeled;
- physical crash ordering, filesystem barriers, checksums and torn writes.
  Those remain implementation and power-loss qualification concerns;
- Rust refinement, reclamation liveness and free-space guarantees.

## Reproduction

```bash
bazel test //docs/tla:HawDBBlockReclamation_check --test_output=errors
bazel test //docs/tla:HawDBBlockReclamationRemoveLiveBlock_check --test_output=errors
bazel test //docs/tla:HawDBBlockReclamationDropPreviousGeneration_check --test_output=errors
scripts/check-storage-tla.sh --check-mutants
```

The checked finite instance uses blocks `{b0, b1, b2}`, one reader and
generations `0..3`. The positive check completed with no error over 217,874
generated and 53,784 distinct states, complete depth 20 (`result.txt`: `ok`,
exit `0`). The live-block mutant completed with `invariant_violation`, exit
`12`, first error `Invariant SelectedManifestComplete is violated.`, over 976
generated and 487 distinct states, depth 8. The previous-generation mutant
completed with `invariant_violation`, exit `12`, first error
`Invariant PreviousGenerationRetained is violated.`, over 1,208 generated and
577 distinct states, depth 9. The full mutant registry rejected every
registered control, including both new mutants.
