---------------- MODULE HawDBRelationshipProjectionChangefeed ----------------
EXTENDS Integers, Naturals, TLC

(***************************************************************************)
(* Optional v2 relationship search projection changefeed.                  *)
(* When disabled, retained edge deltas are cleared and commits record      *)
(* "disabled". Enabling over prior history advances relResumeFloor to      *)
(* visibleEpoch so consumers cannot resume across uncaptured epochs.       *)
(* Reopening a v1 checkpoint with capture enabled likewise advances the    *)
(* resume floor past pre-checkpoint uncaptured history.                    *)
(* Note: search_projection_relationship_changes_after returns None when    *)
(* disabled or when after_epoch < relResumeFloor; otherwise it returns the *)
(* retained events (including any RequiresRebuild barrier) with            *)
(* commit_epoch > after_epoch (omitting epochs with no relationship ops).  *)
(***************************************************************************)

CONSTANTS
    MaxEpoch,
    SkipFloorOnEnable,
    SkipFloorOnDisableReenable,
    AllowResumeAcrossUncaptured

ASSUME MaxEpoch \in Nat \ {0}
ASSUME SkipFloorOnEnable \in BOOLEAN
ASSUME SkipFloorOnDisableReenable \in BOOLEAN
ASSUME AllowResumeAcrossUncaptured \in BOOLEAN

Epochs == 0..MaxEpoch
CommittedEpochs == 1..MaxEpoch
RelChangeKinds == {"none", "disabled", "exact", "barrier"}
ConsumerPhases == {"idle", "reading", "processed"}

Max(a, b) == IF a >= b THEN a ELSE b

VARIABLES
    walEpoch,
    visibleEpoch,
    relCaptureEnabled,
    hadPriorDisable,
    relChangeKind,
    relResumeFloor,
    projectionEpoch,
    consumerPhase,
    batchTarget,
    processedThrough

vars == <<
    walEpoch,
    visibleEpoch,
    relCaptureEnabled,
    hadPriorDisable,
    relChangeKind,
    relResumeFloor,
    projectionEpoch,
    consumerPhase,
    batchTarget,
    processedThrough
>>

Init ==
    /\ walEpoch = 0
    /\ visibleEpoch = 0
    /\ relCaptureEnabled = FALSE
    /\ hadPriorDisable = FALSE
    /\ relChangeKind = [epoch \in CommittedEpochs |-> "none"]
    /\ relResumeFloor = 0
    /\ projectionEpoch = 0
    /\ consumerPhase = "idle"
    /\ batchTarget = 0
    /\ processedThrough = 0

(***************************************************************************)
(* Enabling capture runs under the serialized owner lock (no pending       *)
(* invisible WAL tail). Unless mutated, it advances relResumeFloor past    *)
(* all prior uncaptured history (including after true -> false -> true).   *)
(***************************************************************************)
EnableRelCapture ==
    /\ ~relCaptureEnabled
    /\ visibleEpoch = walEpoch
    /\ relCaptureEnabled' = TRUE
    /\ relResumeFloor' =
        IF (~hadPriorDisable /\ SkipFloorOnEnable)
           \/ (hadPriorDisable /\ SkipFloorOnDisableReenable)
        THEN relResumeFloor
        ELSE Max(relResumeFloor, visibleEpoch)
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        hadPriorDisable,
        relChangeKind,
        projectionEpoch,
        consumerPhase,
        batchTarget,
        processedThrough
        >>

DisableRelCapture ==
    /\ relCaptureEnabled
    /\ visibleEpoch = walEpoch
    /\ relCaptureEnabled' = FALSE
    /\ hadPriorDisable' = TRUE
    /\ relResumeFloor' = 0
    /\ consumerPhase' = "idle"
    /\ batchTarget' = 0
    /\ processedThrough' = projectionEpoch
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relChangeKind,
        projectionEpoch
        >>

AppendWal(kind) ==
    /\ kind \in {"exact", "barrier"}
    /\ walEpoch < MaxEpoch
    /\ walEpoch' = walEpoch + 1
    /\ relChangeKind' = [relChangeKind EXCEPT
        ![walEpoch + 1] = IF relCaptureEnabled THEN kind ELSE "disabled"]
    /\ UNCHANGED <<
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relResumeFloor,
        projectionEpoch,
        consumerPhase,
        batchTarget,
        processedThrough
        >>

PublishCanonical ==
    /\ visibleEpoch < walEpoch
    /\ visibleEpoch' = visibleEpoch + 1
    /\ UNCHANGED <<
        walEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor,
        projectionEpoch,
        consumerPhase,
        batchTarget,
        processedThrough
        >>

(***************************************************************************)
(* Lowering capture limits retroactively converts retained "exact" entries *)
(* into "barrier" (RequiresRebuild) entries.                               *)
(***************************************************************************)
LowerCaptureLimits ==
    /\ relCaptureEnabled
    /\ \E epoch \in 1..visibleEpoch:
        /\ relChangeKind[epoch] = "exact"
        /\ relChangeKind' = [relChangeKind EXCEPT ![epoch] = "barrier"]
        /\ consumerPhase' =
            IF consumerPhase \in {"reading", "processed"} /\ epoch > projectionEpoch /\ epoch <= batchTarget
            THEN "idle"
            ELSE consumerPhase
        /\ batchTarget' =
            IF consumerPhase \in {"reading", "processed"} /\ epoch > projectionEpoch /\ epoch <= batchTarget
            THEN 0
            ELSE batchTarget
        /\ processedThrough' =
            IF consumerPhase \in {"reading", "processed"} /\ epoch > projectionEpoch /\ epoch <= batchTarget
            THEN projectionEpoch
            ELSE processedThrough
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relResumeFloor,
        projectionEpoch
        >>

BeginResume ==
    /\ consumerPhase = "idle"
    /\ projectionEpoch >= relResumeFloor
    /\ projectionEpoch < visibleEpoch
    /\ (AllowResumeAcrossUncaptured \/ relCaptureEnabled)
    /\ \E target \in (projectionEpoch + 1)..visibleEpoch:
        /\ \A epoch \in (projectionEpoch + 1)..target:
            IF AllowResumeAcrossUncaptured
                THEN relChangeKind[epoch] \in {"exact", "disabled"}
                ELSE relChangeKind[epoch] = "exact"
        /\ consumerPhase' = "reading"
        /\ batchTarget' = target
        /\ processedThrough' = projectionEpoch
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor,
        projectionEpoch
        >>

ProcessIdentitySet ==
    /\ consumerPhase = "reading"
    /\ processedThrough < batchTarget
    /\ processedThrough' = processedThrough + 1
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor,
        projectionEpoch,
        consumerPhase,
        batchTarget
        >>

FinishBatch ==
    /\ consumerPhase = "reading"
    /\ processedThrough = batchTarget
    /\ consumerPhase' = "processed"
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor,
        projectionEpoch,
        batchTarget,
        processedThrough
        >>

PublishProjection ==
    /\ consumerPhase = "processed"
    /\ processedThrough = batchTarget
    /\ projectionEpoch' = batchTarget
    /\ consumerPhase' = "idle"
    /\ batchTarget' = 0
    /\ processedThrough' = batchTarget
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor
        >>

GarbageCollect ==
    /\ relCaptureEnabled
    /\ relResumeFloor < visibleEpoch
    /\ \E newFloor \in (relResumeFloor + 1)..visibleEpoch:
        relResumeFloor' = newFloor
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        projectionEpoch,
        consumerPhase,
        batchTarget,
        processedThrough
        >>

FullRebuild ==
    /\ consumerPhase = "idle"
    /\ projectionEpoch < visibleEpoch
    /\ \/ ~relCaptureEnabled
       \/ projectionEpoch < relResumeFloor
       \/ \E epoch \in (projectionEpoch + 1)..visibleEpoch:
            relChangeKind[epoch] \in {"barrier", "disabled"}
    /\ projectionEpoch' = visibleEpoch
    /\ processedThrough' = visibleEpoch
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor,
        consumerPhase,
        batchTarget
        >>

CrashAndRecover ==
    /\ consumerPhase' = "idle"
    /\ batchTarget' = 0
    /\ processedThrough' = projectionEpoch
    /\ UNCHANGED <<
        walEpoch,
        visibleEpoch,
        relCaptureEnabled,
        hadPriorDisable,
        relChangeKind,
        relResumeFloor,
        projectionEpoch
        >>

Next ==
    \/ EnableRelCapture
    \/ DisableRelCapture
    \/ AppendWal("exact")
    \/ AppendWal("barrier")
    \/ PublishCanonical
    \/ LowerCaptureLimits
    \/ BeginResume
    \/ ProcessIdentitySet
    \/ FinishBatch
    \/ PublishProjection
    \/ GarbageCollect
    \/ FullRebuild
    \/ CrashAndRecover

TypeOK ==
    /\ walEpoch \in Epochs
    /\ visibleEpoch \in Epochs
    /\ relCaptureEnabled \in BOOLEAN
    /\ hadPriorDisable \in BOOLEAN
    /\ relChangeKind \in [CommittedEpochs -> RelChangeKinds]
    /\ relResumeFloor \in Epochs
    /\ projectionEpoch \in Epochs
    /\ consumerPhase \in ConsumerPhases
    /\ batchTarget \in Epochs
    /\ processedThrough \in Epochs

DurableBeforeVisible == visibleEpoch <= walEpoch

ProjectionNeverExceedsCanonical == projectionEpoch <= visibleEpoch

FloorNeverExceedsCanonical == relResumeFloor <= visibleEpoch

EveryWalCommitHasRelState ==
    /\ \A epoch \in 1..walEpoch: relChangeKind[epoch] # "none"
    /\ \A epoch \in (walEpoch + 1)..MaxEpoch: relChangeKind[epoch] = "none"

EnableOverHistoryAdvancesFloor ==
    \A epoch \in CommittedEpochs:
        (relCaptureEnabled /\ epoch <= visibleEpoch /\ relChangeKind[epoch] = "disabled")
            => epoch <= relResumeFloor

ActiveBatchIsWholeAndExact ==
    consumerPhase \in {"reading", "processed"} =>
        /\ projectionEpoch < batchTarget
        /\ batchTarget <= visibleEpoch
        /\ processedThrough \in projectionEpoch..batchTarget
        /\ \A epoch \in (projectionEpoch + 1)..batchTarget:
            relChangeKind[epoch] = "exact"

UncapturedHistoryNeverResumed ==
    consumerPhase \in {"reading", "processed"} =>
        \A epoch \in (projectionEpoch + 1)..batchTarget:
            relChangeKind[epoch] # "disabled"

ProcessedPhaseIsComplete ==
    consumerPhase = "processed" => processedThrough = batchTarget

ExpiredIdleCursorCannotResume ==
    /\ consumerPhase = "idle"
    /\ projectionEpoch < relResumeFloor
    => batchTarget = 0

Spec == Init /\ [][Next]_vars

=============================================================================
