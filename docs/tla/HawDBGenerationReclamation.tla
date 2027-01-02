-------------------- MODULE HawDBGenerationReclamation --------------------
EXTENDS Integers, Naturals, FiniteSets

(***************************************************************************)
(* Readers pin immutable checkpoint generations. WAL rotations may advance *)
(* the shared generation counter without publishing a checkpoint, leaving  *)
(* non-consecutive checkpoint generations.                                 *)
(*                                                                         *)
(* When reader pin identities are known, reclamation may remove unpinned   *)
(* generations even while readers remain active, retaining the current     *)
(* checkpoint generation, the previous checkpoint generation under         *)
(* CurrentAndPrevious, any durable unpublished target, and all pinned      *)
(* generations. When active readers exist whose pins are unknown, data-    *)
(* root reclamation conservatively defers.                                 *)
(***************************************************************************)

CONSTANT Readers, MaxGeneration, ReclaimPinned, DropPrevious, ReclaimWithUnknownPins

ASSUME /\ Readers # {}
       /\ MaxGeneration \in Nat
       /\ {ReclaimPinned, DropPrevious, ReclaimWithUnknownPins} \subseteq BOOLEAN

Generations == 0..MaxGeneration
OptionalGenerations == (-1)..MaxGeneration
WriterPhases == {"idle", "building", "durable"}
RetentionPolicies == {"current-and-previous", "current-only"}

VARIABLES
    currentGeneration,
    previousGeneration,
    nextGeneration,
    availableGenerations,
    readerGeneration,
    pinsKnown,
    writerPhase,
    targetGeneration,
    retentionPolicy

vars == <<
    currentGeneration,
    previousGeneration,
    nextGeneration,
    availableGenerations,
    readerGeneration,
    pinsKnown,
    writerPhase,
    targetGeneration,
    retentionPolicy
>>

NoReaders == \A reader \in Readers: readerGeneration[reader] = -1
PinnedRoots == {readerGeneration[r] : r \in {r \in Readers: readerGeneration[r] >= 0}}

Init ==
    /\ currentGeneration = 0
    /\ previousGeneration = -1
    /\ nextGeneration = 1
    /\ availableGenerations = {0}
    /\ readerGeneration = [reader \in Readers |-> -1]
    /\ pinsKnown \in BOOLEAN
    /\ writerPhase = "idle"
    /\ targetGeneration = 0
    /\ retentionPolicy \in RetentionPolicies

BeginRead(reader) ==
    /\ readerGeneration[reader] = -1
    /\ readerGeneration' =
        [readerGeneration EXCEPT ![reader] = currentGeneration]
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        nextGeneration,
        availableGenerations,
        pinsKnown,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

EndRead(reader) ==
    /\ readerGeneration[reader] >= 0
    /\ readerGeneration' = [readerGeneration EXCEPT ![reader] = -1]
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        nextGeneration,
        availableGenerations,
        pinsKnown,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

RotateWal ==
    /\ writerPhase = "idle"
    /\ nextGeneration <= MaxGeneration
    /\ nextGeneration' = nextGeneration + 1
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        availableGenerations,
        readerGeneration,
        pinsKnown,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

BeginCheckpoint ==
    /\ writerPhase = "idle"
    /\ nextGeneration <= MaxGeneration
    /\ writerPhase' = "building"
    /\ targetGeneration' = nextGeneration
    /\ nextGeneration' = nextGeneration + 1
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        availableGenerations,
        readerGeneration,
        pinsKnown,
        retentionPolicy
        >>

PersistGeneration ==
    /\ writerPhase = "building"
    /\ availableGenerations' =
        availableGenerations \cup {targetGeneration}
    /\ writerPhase' = "durable"
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        nextGeneration,
        readerGeneration,
        pinsKnown,
        targetGeneration,
        retentionPolicy
        >>

PublishGeneration ==
    /\ writerPhase = "durable"
    /\ targetGeneration \in availableGenerations
    /\ previousGeneration' = currentGeneration
    /\ currentGeneration' = targetGeneration
    /\ writerPhase' = "idle"
    /\ targetGeneration' = 0
    /\ UNCHANGED <<nextGeneration, availableGenerations, readerGeneration, pinsKnown, retentionPolicy>>

PolicyRetained ==
    {currentGeneration}
    \cup (IF retentionPolicy = "current-and-previous" /\ previousGeneration >= 0 /\ ~DropPrevious
          THEN {previousGeneration}
          ELSE {})

EffectivePins ==
    IF pinsKnown /\ ~ReclaimPinned THEN PinnedRoots ELSE {}

ProtectedGenerations ==
    PolicyRetained
    \cup EffectivePins
    \cup (IF writerPhase = "durable" THEN {targetGeneration} ELSE {})

Reclaim ==
    /\ writerPhase \in {"idle", "durable"}
    /\ (pinsKnown \/ NoReaders \/ ReclaimWithUnknownPins)
    /\ availableGenerations' = availableGenerations \intersect ProtectedGenerations
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        nextGeneration,
        readerGeneration,
        pinsKnown,
        writerPhase,
        targetGeneration,
        retentionPolicy
        >>

Crash ==
    /\ writerPhase' = "idle"
    /\ targetGeneration' = 0
    /\ readerGeneration' = [reader \in Readers |-> -1]
    /\ UNCHANGED <<
        currentGeneration,
        previousGeneration,
        nextGeneration,
        availableGenerations,
        pinsKnown,
        retentionPolicy
        >>

Next ==
    \/ \E reader \in Readers: BeginRead(reader)
    \/ \E reader \in Readers: EndRead(reader)
    \/ RotateWal
    \/ BeginCheckpoint
    \/ PersistGeneration
    \/ PublishGeneration
    \/ Reclaim
    \/ Crash

TypeOK ==
    /\ currentGeneration \in Generations
    /\ previousGeneration \in OptionalGenerations
    /\ nextGeneration \in 1..(MaxGeneration + 1)
    /\ availableGenerations \subseteq Generations
    /\ readerGeneration \in [Readers -> OptionalGenerations]
    /\ pinsKnown \in BOOLEAN
    /\ writerPhase \in WriterPhases
    /\ targetGeneration \in Generations
    /\ retentionPolicy \in RetentionPolicies

ManifestGenerationAvailable ==
    currentGeneration \in availableGenerations

PinnedReadersRemainAvailable ==
    \A reader \in Readers:
        readerGeneration[reader] = -1 \/
            readerGeneration[reader] \in availableGenerations

PreviousGenerationRetained ==
    retentionPolicy = "current-only" \/
    previousGeneration = -1 \/
        previousGeneration \in availableGenerations

GenerationOrdering ==
    previousGeneration < currentGeneration /\ currentGeneration < nextGeneration

PublishedOnlyAfterDurable ==
    writerPhase = "durable" =>
        targetGeneration \in availableGenerations

Spec == Init /\ [][Next]_vars

=============================================================================
