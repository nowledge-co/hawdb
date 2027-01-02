-------------------- MODULE HawDBRuntimeAdmission --------------------
EXTENDS Integers, Naturals, FiniteSets

(***************************************************************************)
(* Memory admission with a capacity and a dynamic budget. Capacity is       *)
(* stable with respect to sensed headroom, but a resource refresh may       *)
(* change it when the sensed host or cgroup policy ceiling changes; explicit *)
(* configuration remains an upper bound. The budget is further bounded by   *)
(* sensed availability. A request above current capacity terminates         *)
(* non-retryably before any dynamic gate. Within capacity, a request admits *)
(* against the uncommitted budget or waits. A capacity shrink does not      *)
(* revoke admitted work; it blocks further admission, and an affected       *)
(* waiter terminates on its next retry.                                     *)
(* Progress floor (#2003, #2389): when no active permit is held             *)
(* (ActiveCount = 0), a Foreground or Background request fitting within     *)
(* remaining capacity (AdmittedBytes + size <= capacity, including retained *)
(* memory) is admitted even above the dynamic budget. A 0-byte active       *)
(* permit counts toward ActiveCount and blocks the progress floor even if   *)
(* AdmittedBytes = 0.                                                       *)
(* Incremental floor (#2070): an admitted sole owner may grow one           *)
(* allocation at a time up to capacity even above budget.                   *)
(* Unadmitted resident accounting (charge_resident) adjusts retained bytes  *)
(* directly without going through admission, and is tracked separately from *)
(* admission steps just like Refresh.                                       *)
(***************************************************************************)

CONSTANT MaxCapacity, Waiters,
         SkipStaticCapacityCheck, FloorWithoutIdleCheck,
         GrowFloorWithoutSoleOwner, FloorIgnoresRetained

ASSUME /\ MaxCapacity \in Nat \ {0}
       /\ Waiters # {}
       /\ {SkipStaticCapacityCheck, FloorWithoutIdleCheck,
           GrowFloorWithoutSoleOwner, FloorIgnoresRetained} \subseteq BOOLEAN

Sizes == 0..(MaxCapacity + 1)
GrowSizes == 1..MaxCapacity
Statuses == {"idle", "waiting", "admitted", "rejected", "cancelled"}
StepKinds == {"init", "admit", "charge_resident", "refresh", "other"}

VARIABLES
    capacity,
    budget,
    requested,
    status,
    retained,
    lastStep

vars == <<capacity, budget, requested, status, retained, lastStep>>

AdmittedWaiters == {waiter \in Waiters: status[waiter] = "admitted"}
ActiveCount == Cardinality(AdmittedWaiters)

WaiterBytes ==
    LET Sum[chosen \in SUBSET AdmittedWaiters] ==
            IF chosen = {} THEN 0
            ELSE LET waiter == CHOOSE waiter \in chosen: TRUE
                 IN requested[waiter] + Sum[chosen \ {waiter}]
    IN Sum[AdmittedWaiters]

AdmittedBytes == WaiterBytes + retained

UncommittedBudget == budget - AdmittedBytes

FloorAdmits(size) ==
    /\ (ActiveCount = 0 \/ FloorWithoutIdleCheck)
    /\ (IF FloorIgnoresRetained THEN WaiterBytes ELSE AdmittedBytes) + size <= capacity

Admissible(size) == size <= UncommittedBudget \/ FloorAdmits(size)

SoleOwner(waiter) == AdmittedWaiters = {waiter}

GrowFloorAdmits(waiter, size) ==
    /\ (SoleOwner(waiter) \/ GrowFloorWithoutSoleOwner)
    /\ AdmittedBytes + size <= capacity

GrowAdmissible(waiter, size) ==
    size <= UncommittedBudget \/ GrowFloorAdmits(waiter, size)

Init ==
    /\ capacity \in 0..MaxCapacity
    /\ budget \in 0..capacity
    /\ requested = [waiter \in Waiters |-> 0]
    /\ status = [waiter \in Waiters |-> "idle"]
    /\ retained = 0
    /\ lastStep = "init"

Submit(waiter, size) ==
    /\ status[waiter] = "idle"
    /\ requested' = [requested EXCEPT ![waiter] = size]
    /\ LET nextStatus ==
            IF size > capacity /\ ~SkipStaticCapacityCheck THEN "rejected"
            ELSE IF Admissible(size) THEN "admitted"
            ELSE "waiting"
       IN /\ status' = [status EXCEPT ![waiter] = nextStatus]
          /\ lastStep' = IF nextStatus = "admitted" THEN "admit" ELSE "other"
    /\ UNCHANGED <<capacity, budget, retained>>

Retry(waiter) ==
    /\ status[waiter] = "waiting"
    /\ IF requested[waiter] > capacity
          THEN /\ status' = [status EXCEPT ![waiter] = "rejected"]
               /\ lastStep' = "other"
          ELSE /\ Admissible(requested[waiter])
               /\ status' = [status EXCEPT ![waiter] = "admitted"]
               /\ lastStep' = "admit"
    /\ UNCHANGED <<capacity, budget, requested, retained>>

Grow(waiter, size) ==
    /\ status[waiter] = "admitted"
    /\ requested[waiter] + size <= MaxCapacity + 1
    /\ GrowAdmissible(waiter, size)
    /\ requested' = [requested EXCEPT ![waiter] = @ + size]
    /\ lastStep' = "admit"
    /\ UNCHANGED <<capacity, budget, status, retained>>

ChargeRetained(delta) ==
    /\ retained + delta <= MaxCapacity + 1
    /\ Admissible(delta)
    /\ retained' = retained + delta
    /\ lastStep' = "admit"
    /\ UNCHANGED <<capacity, budget, requested, status>>

ChargeResident(delta) ==
    /\ retained + delta <= MaxCapacity + 1
    /\ retained' = retained + delta
    /\ lastStep' = "charge_resident"
    /\ UNCHANGED <<capacity, budget, requested, status>>

ReleaseRetained(delta) ==
    /\ delta <= retained
    /\ retained' = retained - delta
    /\ lastStep' = "other"
    /\ UNCHANGED <<capacity, budget, requested, status>>

Refresh ==
    /\ \E next_capacity \in 0..MaxCapacity:
          \E next_budget \in 0..next_capacity:
            /\ capacity' = next_capacity
            /\ budget' = next_budget
    /\ lastStep' = "refresh"
    /\ UNCHANGED <<requested, status, retained>>

Release(waiter) ==
    /\ status[waiter] = "admitted"
    /\ status' = [status EXCEPT ![waiter] = "idle"]
    /\ requested' = [requested EXCEPT ![waiter] = 0]
    /\ lastStep' = "other"
    /\ UNCHANGED <<capacity, budget, retained>>

Cancel(waiter) ==
    /\ status[waiter] = "waiting"
    /\ status' = [status EXCEPT ![waiter] = "cancelled"]
    /\ lastStep' = "other"
    /\ UNCHANGED <<capacity, budget, requested, retained>>

Reset(waiter) ==
    /\ status[waiter] \in {"rejected", "cancelled"}
    /\ status' = [status EXCEPT ![waiter] = "idle"]
    /\ requested' = [requested EXCEPT ![waiter] = 0]
    /\ lastStep' = "other"
    /\ UNCHANGED <<capacity, budget, retained>>

Next ==
    \/ \E waiter \in Waiters: \E size \in Sizes: Submit(waiter, size)
    \/ \E waiter \in Waiters: Retry(waiter)
    \/ \E waiter \in Waiters: \E size \in GrowSizes: Grow(waiter, size)
    \/ \E delta \in GrowSizes: ChargeRetained(delta)
    \/ \E delta \in GrowSizes: ChargeResident(delta)
    \/ \E delta \in GrowSizes: ReleaseRetained(delta)
    \/ Refresh
    \/ \E waiter \in Waiters: Release(waiter)
    \/ \E waiter \in Waiters: Cancel(waiter)
    \/ \E waiter \in Waiters: Reset(waiter)

TypeOK ==
    /\ capacity \in 0..MaxCapacity
    /\ budget \in 0..capacity
    /\ requested \in [Waiters -> 0..(MaxCapacity + 1)]
    /\ status \in [Waiters -> Statuses]
    /\ retained \in 0..(MaxCapacity + 1)
    /\ lastStep \in StepKinds

BudgetNeverExceedsCapacity ==
    budget <= capacity

OverCapacityWaiterIsRejectable ==
    \A waiter \in Waiters:
        status[waiter] = "waiting" /\ requested[waiter] > capacity
            => ENABLED Retry(waiter)

SubmissionNeverWaitsAboveCapacity ==
    [][\A waiter \in Waiters:
        status[waiter] = "idle" /\ status'[waiter] = "waiting"
            => requested'[waiter] <= capacity']_vars

TerminalRejectionRequiresCurrentOverCapacity ==
    [][\A waiter \in Waiters:
        status[waiter] # "rejected" /\ status'[waiter] = "rejected"
            => requested'[waiter] > capacity']_vars

AdmissionNeverCreatesCapacityOvercommit ==
    [][lastStep' = "admit" /\ AdmittedBytes' > AdmittedBytes
        => AdmittedBytes' <= capacity']_vars

CapacityOvercommitNeverGrows ==
    [][lastStep' = "admit" /\ AdmittedBytes > capacity
        => AdmittedBytes' <= AdmittedBytes]_vars

BudgetOvercommitOnlyFromIdle ==
    [][lastStep' = "admit" /\ AdmittedBytes' > AdmittedBytes /\ AdmittedBytes' > budget'
        => ActiveCount <= 1 /\ ActiveCount' <= 1]_vars

SharedGovernorNeverGrowsAboveBudget ==
    [][lastStep' = "admit" /\ ActiveCount >= 2 /\ AdmittedBytes' > AdmittedBytes
        => AdmittedBytes' <= budget']_vars

Spec == Init /\ [][Next]_vars

=============================================================================
