--------------------- MODULE HawDBBlockReclamation ---------------------
EXTENDS Integers, FiniteSets, Naturals

(***************************************************************************)
(* Block-level COW checkpoint generations publish immutable blocks before  *)
(* the generation manifest that references them. The selected manifest and *)
(* every retained or reader-pinned manifest are block roots: reclamation    *)
(* may remove only blocks that no retained manifest references.             *)
(*                                                                        *)
(* The model fixes one retention policy per run. CurrentAndPrevious keeps  *)
(* the selected generation and its immediate predecessor; CurrentOnly      *)
(* keeps only the selected generation. This is a safety model. It does not *)
(* assume fairness and therefore does not prove eventual reclamation or a  *)
(* particular free-space outcome.                                          *)
(***************************************************************************)

CONSTANT Blocks, Readers, MaxGeneration, RemoveLiveBlocks, DropPreviousGeneration,
         SkipSweepRevalidation

ASSUME /\ Blocks # {}
       /\ Readers # {}
       /\ MaxGeneration \in Nat
       /\ RemoveLiveBlocks \in BOOLEAN
       /\ DropPreviousGeneration \in BOOLEAN
       /\ SkipSweepRevalidation \in BOOLEAN

Generations == 0..MaxGeneration
ReaderGenerations == (-1)..MaxGeneration
WriterPhases == {"idle", "building", "manifestDurable"}
SweepPhases == {"idle", "marked"}
RetentionPolicies == {"current-and-previous", "current-only"}

VARIABLES
    currentGeneration,
    availableGenerations,
    manifestBlocks,
    publishedBlocks,
    readerGeneration,
    writerPhase,
    targetGeneration,
    retentionPolicy,
    sweepPhase,
    sweepRoots

vars == <<
    currentGeneration,
    availableGenerations,
    manifestBlocks,
    publishedBlocks,
    readerGeneration,
    writerPhase,
    targetGeneration,
    retentionPolicy,
    sweepPhase,
    sweepRoots
>>

NoReaders == \A reader \in Readers: readerGeneration[reader] = -1

Init ==
    /\ currentGeneration = 0
    /\ availableGenerations = {0}
    /\ manifestBlocks = [generation \in Generations |-> {}]
    /\ publishedBlocks = {}
    /\ readerGeneration = [reader \in Readers |-> -1]
    /\ writerPhase = "idle"
    /\ targetGeneration = 0
    /\ retentionPolicy \in RetentionPolicies
    /\ sweepPhase = "idle"
    /\ sweepRoots = {}

BeginRead(reader) ==
    /\ readerGeneration[reader] = -1
    /\ readerGeneration' =
        [readerGeneration EXCEPT ![reader] = currentGeneration]
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        publishedBlocks,
        writerPhase,
        targetGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

EndRead(reader) ==
    /\ readerGeneration[reader] >= 0
    /\ readerGeneration' = [readerGeneration EXCEPT ![reader] = -1]
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        publishedBlocks,
        writerPhase,
        targetGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

BeginCheckpoint ==
    /\ writerPhase = "idle"
    /\ currentGeneration < MaxGeneration
    /\ writerPhase' = "building"
    /\ targetGeneration' = currentGeneration + 1
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        publishedBlocks,
        readerGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

PublishBlock(block) ==
    /\ writerPhase = "building"
    /\ block \notin publishedBlocks
    /\ publishedBlocks' = publishedBlocks \cup {block}
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        readerGeneration,
        writerPhase,
        targetGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

PersistManifest(blocks) ==
    /\ writerPhase = "building"
    /\ blocks \subseteq publishedBlocks
    /\ manifestBlocks' =
        [manifestBlocks EXCEPT ![targetGeneration] = blocks]
    /\ writerPhase' = "manifestDurable"
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        publishedBlocks,
        readerGeneration,
        targetGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

PublishGeneration ==
    /\ writerPhase = "manifestDurable"
    /\ targetGeneration > currentGeneration
    /\ currentGeneration' = targetGeneration
    /\ availableGenerations' = availableGenerations \cup {targetGeneration}
    /\ writerPhase' = "idle"
    /\ targetGeneration' = 0
    /\ UNCHANGED <<
        manifestBlocks,
        publishedBlocks,
        readerGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

RetentionFloor ==
    IF retentionPolicy = "current-and-previous" /\ currentGeneration > 0
    THEN currentGeneration - 1
    ELSE currentGeneration

RetainedByPolicy ==
    {generation \in availableGenerations: generation >= RetentionFloor}

(* The negative control removes the policy-retained previous generation
   before the sweep. CurrentOnly never retains that generation, so the
   control only applies under CurrentAndPrevious. *)
RetainedAfterDrop ==
    IF DropPreviousGeneration
        /\ retentionPolicy = "current-and-previous"
        /\ currentGeneration > 0
    THEN RetainedByPolicy \ {currentGeneration - 1}
    ELSE RetainedByPolicy

LiveBlocks(retained) == UNION {manifestBlocks[g] : g \in retained}

Removed(retained) ==
    LET unreferenced == publishedBlocks \ LiveBlocks(retained)
    IN IF RemoveLiveBlocks /\ LiveBlocks(retained) # {}
       THEN unreferenced \cup {CHOOSE block \in LiveBlocks(retained): TRUE}
       ELSE unreferenced

(* Cooperative sweep captures the root snapshot while no unpublished root
   guard is active, may yield while writers or readers proceed, and must
   revalidate the root snapshot and writer guard before unlinking blocks. *)
PinnedRoots == {readerGeneration[r] : r \in {r \in Readers: readerGeneration[r] >= 0}}
CurrentRoots == RetainedAfterDrop \cup PinnedRoots

StartSweep ==
    /\ sweepPhase = "idle"
    /\ writerPhase = "idle"
    /\ sweepPhase' = "marked"
    /\ sweepRoots' = CurrentRoots
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        publishedBlocks,
        readerGeneration,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

RestartSweep ==
    /\ sweepPhase = "marked"
    /\ sweepPhase' = "idle"
    /\ sweepRoots' = {}
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        publishedBlocks,
        readerGeneration,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

FinishSweep ==
    /\ sweepPhase = "marked"
    /\ (SkipSweepRevalidation \/ (writerPhase = "idle" /\ CurrentRoots = sweepRoots))
    /\ availableGenerations' =
        IF SkipSweepRevalidation
        THEN availableGenerations
        ELSE sweepRoots
    /\ publishedBlocks' = publishedBlocks \ Removed(sweepRoots)
    /\ sweepPhase' = "idle"
    /\ sweepRoots' = {}
    /\ UNCHANGED <<
        currentGeneration,
        manifestBlocks,
        readerGeneration,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

Reclaim ==
    /\ sweepPhase = "idle"
    /\ writerPhase \in {"idle", "manifestDurable"}
    /\ LET retained == CurrentRoots
            protected == IF writerPhase = "manifestDurable"
                         THEN retained \cup {targetGeneration}
                         ELSE retained
       IN /\ availableGenerations' = retained
          /\ publishedBlocks' = publishedBlocks \ Removed(protected)
    /\ UNCHANGED <<
        currentGeneration,
        manifestBlocks,
        readerGeneration,
        writerPhase,
        targetGeneration,
        retentionPolicy,
        sweepPhase,
        sweepRoots
        >>

Crash ==
    /\ writerPhase' = "idle"
    /\ targetGeneration' = 0
    /\ readerGeneration' = [reader \in Readers |-> -1]
    /\ sweepPhase' = "idle"
    /\ sweepRoots' = {}
    /\ UNCHANGED <<
        currentGeneration,
        availableGenerations,
        manifestBlocks,
        publishedBlocks,
        retentionPolicy
        >>

Next ==
    \/ \E reader \in Readers: BeginRead(reader)
    \/ \E reader \in Readers: EndRead(reader)
    \/ BeginCheckpoint
    \/ \E block \in Blocks: PublishBlock(block)
    \/ \E blocks \in SUBSET publishedBlocks: PersistManifest(blocks)
    \/ PublishGeneration
    \/ StartSweep
    \/ RestartSweep
    \/ FinishSweep
    \/ Reclaim
    \/ Crash

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ currentGeneration \in Generations
    /\ availableGenerations \subseteq Generations
    /\ availableGenerations # {}
    /\ manifestBlocks \in [Generations -> SUBSET Blocks]
    /\ publishedBlocks \subseteq Blocks
    /\ readerGeneration \in [Readers -> ReaderGenerations]
    /\ writerPhase \in WriterPhases
    /\ targetGeneration \in Generations
    /\ retentionPolicy \in RetentionPolicies
    /\ sweepPhase \in SweepPhases
    /\ sweepRoots \subseteq Generations

SelectedGenerationAvailable ==
    currentGeneration \in availableGenerations

PreviousGenerationRetained ==
    retentionPolicy = "current-only" \/
    currentGeneration = 0 \/
        currentGeneration - 1 \in availableGenerations

SelectedManifestComplete ==
    manifestBlocks[currentGeneration] \subseteq publishedBlocks

RetainedManifestComplete ==
    \A generation \in availableGenerations:
        manifestBlocks[generation] \subseteq publishedBlocks

PinnedGenerationRetained ==
    \A reader \in Readers:
        readerGeneration[reader] = -1 \/
            readerGeneration[reader] \in availableGenerations

PinnedManifestComplete ==
    \A reader \in Readers:
        readerGeneration[reader] = -1 \/
            manifestBlocks[readerGeneration[reader]] \subseteq publishedBlocks

DurableManifestBlocksPublished ==
    writerPhase = "manifestDurable" =>
        manifestBlocks[targetGeneration] \subseteq publishedBlocks

(* Keep the live-block negative control's diagnostic independent of which
   root loses a block first. This is exactly the conjunction of the four
   individually checked completeness predicates in the positive model. *)
LiveManifestsComplete ==
    /\ SelectedManifestComplete
    /\ RetainedManifestComplete
    /\ PinnedManifestComplete
    /\ DurableManifestBlocksPublished

=============================================================================
