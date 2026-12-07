# Block reclamation negative-control diagnostics (#2190)

Owner: `HawDBBlockReclamation`; `HawDBBlockReclamationRemoveLiveBlock`; `HawDBBlockReclamationDropPreviousGeneration`; `scripts/check-storage-tla.sh --check-mutants`
Lane: `//docs/tla:storage_models` (post-merge TLA+ lane); manually run both reclamation mutant check targets and the complete strict mutant manifest before review
Replay: `bazel build //docs/tla:HawDBBlockReclamation_check.run //docs/tla:HawDBBlockReclamationRemoveLiveBlock_check.run //docs/tla:HawDBBlockReclamationDropPreviousGeneration_check.run`; `scripts/check-storage-tla.sh --check-mutants`

Protects the exact diagnostic contract between the live-block negative control
and `docs/tla/mutants/mutants.txt`. Live-block deletion can invalidate selected,
retained, pinned or durable-but-unselected manifest completeness. The mutant
checks their equivalent conjunction, `LiveManifestsComplete`, so TLC exploration
order cannot choose a different expected invariant name. The positive config
keeps all original predicates individually, and the previous-generation
control still requires `PreviousGenerationRetained`.

Scope remains three blocks, one reader and generations 0..3, both retention
policies and all original transitions/safety obligations. No profile, timeout,
worker count, state-space bound or runtime-engine behavior changes. Check the
three evidence directories' result.txt and full tlc.log; a negative result
must name its exact registered invariant, not merely return a nonzero code.
The full standalone mutant run also prevents an earlier successful mutant
from hiding a later manifest mismatch. See
[the proof](../tla/BLOCK_RECLAMATION_PROOF.md) for the state model and limits.
