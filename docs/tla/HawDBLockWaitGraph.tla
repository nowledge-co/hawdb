----------------------- MODULE HawDBLockWaitGraph -----------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
CONSTANT Fault

(* One additional request per participant. A grant is <<owner, key, mode>>.
   Key 0 spans both keys. Wait edges are <<waiter, blocker, kind>>. *)
VARIABLES scenario, ready, queue, held, index, scanning, awake, fair, exact, withdrawn
vars == <<scenario, ready, queue, held, index, scanning, awake, fair, exact, withdrawn>>
Tx == 1..4
Members(q) == {q[i] : i \in 1..Len(q)}
Waiting == Members(queue)
Done == Tx \ (Waiting \union ready)
Limit == IF scenario = "Boundary" THEN 2 ELSE 4
Budget == IF scenario = "ScanReader" THEN 3 ELSE 16
(* Reader: T3 requests database X, T4 requests S2, T1 requests X2.
   Boundary and ScanReader replay this at smaller policy limits.
   Cycle makes T2 request X1. Bridge makes T2 request S1 behind X1. *)
Initial ==
    IF scenario = "Bridge" THEN {<<1,1,"S">>, <<2,2,"X">>}
    ELSE {<<1,1,"X">>, <<2,2,"S">>}
Want(t) ==
    CASE t = 1 -> <<1,2,"X">>
      [] t = 2 -> <<2,1,IF scenario = "Bridge" THEN "S" ELSE "X">>
      [] t = 3 -> <<3,IF scenario = "Bridge" THEN 1 ELSE 0,"X">>
      [] t = 4 -> <<4,2,"S">>
Conflict(a,b) ==
    /\ a[1] # b[1]
    /\ a[2] = 0 \/ b[2] = 0 \/ a[2] = b[2]
    /\ a[3] = "X" \/ b[3] = "X"
Older(q,t) == {q[i] : i \in 1..((CHOOSE j \in 1..Len(q): q[j] = t) - 1)}
Remove(q,t) == SelectSeq(q,LAMBDA x: x # t)
Row(q,h,t) ==
    {<<t,g[1],"H">> : g \in {a \in h: Conflict(Want(t),a)}}
    \union {<<t,w,"F">> : w \in {x \in Older(q,t): Conflict(Want(t),Want(x))}}
Scan(q,h) == UNION {Row(q,h,t) : t \in Members(q)}
Current == IF scanning THEN Scan(queue,held) ELSE index
Pred(e,s) == {a[1] : a \in {b \in e: b[2] \in s}}
Hard(e) == {a \in e: a[3] = "H"}
Expand(e,s,t) == (s \union Pred(e,s)) \ {t}
(* Four vertices need at most three hops to a distinct transaction. *)
Reverse(e,t,seed) == Expand(e,Expand(e,seed,t),t)
Pass(e,t,n) ==
    LET direct == Pred(Hard(e),{t})
        seed == IF Fault = "QueueOnly" THEN Pred(e,{t}) ELSE direct
    IN IF (n > Limit /\ Fault # "OverLimit") \/ Fault = "DirectOnly" THEN direct ELSE Reverse(e,t,seed)
Effective(e,n) ==
    {a \in e: IF a[3] = "H" THEN Fault # "IgnoreHard"
              ELSE a[2] \notin Pass(e,a[1],n)}
Cycle(e,t) ==
    \E graph \in {TLCEval(e)}:
    \E back \in {Reverse(graph,t,Pred(graph,{t}))}:
    \E a \in graph: a[1] = t /\ a[2] \in back

(* Independent forward oracle over the queue and grants. Stop before the
   requester. Only a real conflicting grant may finish the path. *)
Owners(h,t) == {g[1] : g \in {a \in h: Conflict(Want(t),a)}}
Prior(q,t) == {w \in Older(q,t): Conflict(Want(t),Want(w))}
Step(q,h,s,t) ==
    (s \union UNION {Owners(h,w) \union Prior(q,w) : w \in s \intersect Members(q)}) \ {t}
Justified(q,h,w,t,n) ==
    LET via == IF n > Limit THEN {w} ELSE Step(q,h,Step(q,h,{w},t),t)
    IN \E v \in via \intersect Members(q): t \in Owners(h,v)
Expected(q,h,t,n) ==
    Owners(h,t) \union {w \in Prior(q,t): ~Justified(q,h,w,t,n)}
RealCycle(q,h,t) ==
    \E adj \in {[w \in Members(q) |-> Expected(q,h,w,Len(q))]}:
       \E s \in {adj[t]}:
       \E u \in {s \union UNION {adj[w] : w \in s \intersect Members(q)}}:
       \E v \in {u \union UNION {adj[w] : w \in u \intersect Members(q)}}:
           t \in v \union UNION {adj[w] : w \in v \intersect Members(q)}
CanGrant(q,h,t) == Expected(q,h,t,Len(q)) = {}

Init ==
    /\ scenario \in {"Reader","Cycle","Bridge","Boundary","ScanReader"}
    /\ ready = (IF scenario \in {"Reader","Boundary","ScanReader"} THEN {1,3,4} ELSE {1,2,3})
    /\ queue = <<>> /\ held = Initial /\ index = {} /\ awake = {}
    /\ withdrawn = {}
    /\ scanning = FALSE /\ fair = TRUE /\ exact = TRUE

(* Recompute only edges incident to the changing actor. Other pairs
   preserve their relative order and conflicts. A scan lasts until drain. *)
Update(t,q,h,action) ==
    LET outgoing == IF t \in Members(q) THEN Row(q,h,t) ELSE {}
        incoming == {<<w,t,"H">> : w \in {v \in Members(q): t \in Owners(h,v)}}
        fifo == {<<w,t,"F">> : w \in {v \in Members(q): t \in Prior(q,v)}}
        keep == {a \in index: t \notin {a[1],a[2]}}
        next == TLCEval(keep \union outgoing \union incoming \union fifo)
        drop == q # <<>> /\ (scanning \/ Cardinality(next) > Budget)
        change == IF t \in Members(q) THEN next ELSE Current
        affected == {w \in Reverse(change,t,Pred(change,{t})):
                       \E a \in change: a[1] = w /\ a[3] = "F"}
        crossing == (Len(queue) > Limit) # (Len(q) > Limit)
        notify == IF q = queue /\ h = held THEN {}
                  \* Match scheduler.rs: immediate unqueued grant (!waiting && !blocked)
                  \* and enqueue strictly above MAX_INDIRECT_WAITERS + 1 emit no wakes.
                  ELSE IF action = "TryImmediateGrant" THEN {}
                  ELSE IF action = "TryEnqueue" /\ Len(q) > Limit + 1 THEN {}
                  ELSE IF drop \/ scanning \/ crossing THEN Members(q)
                  ELSE IF action = "Release" THEN
                      Pred(Hard(Current), {t}) \union
                      (IF t \in Waiting THEN (IF Len(queue) > Limit THEN Pred(Current, {t}) ELSE affected) ELSE {})
                  ELSE IF t \in Done THEN Pred(Hard(Current),{t})
                  ELSE IF Len(queue) > Limit THEN Pred(Current,{t})
                  ELSE affected
        stale == (action = "Cancel" /\ Fault = "StaleCancel")
                 \/ (action = "Restore" /\ Fault = "StaleRestore")
    IN /\ queue' = q /\ held' = h /\ scanning' = drop
       /\ index' = IF drop THEN {} ELSE IF stale THEN index ELSE next
       /\ awake' = ((awake \ {t}) \union
                     (IF Fault = "MissWake" /\ t \in ready THEN {} ELSE notify)) \intersect Members(q)
       /\ UNCHANGED scenario

Try(t) ==
    /\ t \in ready \union awake
    \* Bind each snapshot once, including inside the next-state update.
    /\ \E q \in {IF t \in ready THEN Append(queue,t) ELSE queue}:
       \E e \in {IF t \in ready THEN Current \union Row(q,held,t) ELSE Current}:
       \E grant \in {~(\E a \in Effective(e,Len(queue)): a[1] = t)}:
       \E abort \in {~grant /\ Fault # "SkipCycle" /\ Cycle(Effective(e,Len(q)),t)}:
          /\ ready' = ready \ {t}
          /\ withdrawn' = IF abort THEN withdrawn \union {t} ELSE withdrawn
          /\ fair' = (fair /\ (grant = (Expected(q,held,t,Len(queue)) = {})))
          /\ exact' = (exact /\ (abort = (~grant /\ RealCycle(q,held,t))))
          /\ Update(t, IF grant \/ abort THEN Remove(q,t) ELSE q,
                    IF grant THEN held \union {Want(t)} ELSE held,
                    IF t \in ready /\ grant THEN "TryImmediateGrant"
                    ELSE IF t \in ready /\ ~grant /\ ~abort THEN "TryEnqueue"
                    ELSE "Try")

Cancel(t) ==
    /\ t \in Waiting
    /\ withdrawn' = withdrawn \union {t}
    /\ Update(t,Remove(queue,t),held,"Cancel")
    /\ UNCHANGED <<ready,fair,exact>>
Release(t) ==
    /\ t \in Done \union Waiting /\ \E g \in held: g[1] = t
    /\ withdrawn' = IF t \in Waiting THEN withdrawn \union {t} ELSE withdrawn
    /\ Update(t, Remove(queue,t), {g \in held: g[1] # t}, "Release")
    /\ UNCHANGED <<ready,fair,exact>>
Restore(t) ==
    /\ t \in Done /\ Want(t) \in held
    /\ Update(t,queue,held \ {Want(t)},"Restore")
    /\ UNCHANGED <<ready,fair,exact,withdrawn>>
Next == \E t \in Tx: Try(t) \/ Cancel(t) \/ Release(t) \/ Restore(t)
Spec == Init /\ [][Next]_vars
        /\ \A t \in Tx: WF_vars(Try(t)) /\ WF_vars(Release(t))

TypeInvariant ==
    /\ Cardinality(Waiting) = Len(queue) /\ Waiting \intersect ready = {}
    /\ ready \subseteq Tx /\ Waiting \subseteq Tx
    /\ withdrawn \subseteq Done /\ awake \subseteq Waiting /\ Cardinality(index) <= Budget
    /\ held \subseteq Initial \union {Want(t): t \in Tx}
NoConflictingHolders == \A a,b \in held: ~Conflict(a,b)
(* Check both unjustified overtaking and needless rejection of a holder. *)
NoUnjustifiedPass == fair
ExactCycleDecision == exact
IndexMatchesScan == index = (IF scanning THEN {} ELSE Scan(queue,held))
WakeComplete == \A t \in Waiting: CanGrant(queue,held,t) => t \in awake
EventualGrantOrWithdrawal ==
    \A t \in Tx: [](t \in Waiting => <>(Want(t) \in held \/ t \in withdrawn))
(* Coverage probes. Each is deliberately false when checked separately. *)
NoScanWitness == ~scanning
NoCrossingWitness == Len(queue) <= Limit
NoBridgeWitness == ~(scenario = "Bridge" /\ 2 \in awake /\ 3 \in Waiting /\ CanGrant(queue,held,2))
=============================================================================
