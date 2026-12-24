------------------ MODULE HawDBPrimaryKeyPredicate ------------------
EXTENDS Integers, FiniteSets, Sequences
CONSTANTS Keys, Values, ExtractThroughOr, ExtractThroughNotIn, DropAbsentIntent
Absent == -1
Null == -2
ASSUME /\ Keys # {} /\ Values # {}
       /\ Absent \notin Values /\ Null \notin Values
       /\ {ExtractThroughOr, ExtractThroughNotIn, DropAbsentIntent} \subseteq BOOLEAN
InSets == SUBSET Keys \union {{Null}} \union {{k, Null}: k \in Keys}
EqAtoms == {<<"key", k>>: k \in Keys} \union {<<"value", v>>: v \in Values}
InAtoms == {<<"in", S>>: S \in InSets} \union {<<"not_in", S>>: S \in InSets}
Pairs == {<<"and", a, b>>: a,b \in EqAtoms}
         \union {<<"or", a, b>>: a,b \in EqAtoms}
         \union {<<"not", a>>: a \in EqAtoms}
InPairs == {<<"and", a, b>>: a \in EqAtoms, b \in InAtoms}
           \union {<<"or", a, b>>: a \in EqAtoms, b \in InAtoms}
           \union {<<"not", a>>: a \in InAtoms}
Predicates == EqAtoms \union InAtoms \union Pairs \union InPairs
              \union {<<"and", a, p>>: a \in EqAtoms, p \in Pairs}
And3(x, y) == IF x = "F" \/ y = "F" THEN "F"
              ELSE IF x = "T" /\ y = "T" THEN "T" ELSE "U"
Or3(x, y) == IF x = "T" \/ y = "T" THEN "T"
             ELSE IF x = "F" /\ y = "F" THEN "F" ELSE "U"
Not3(x) == IF x = "T" THEN "F" ELSE IF x = "F" THEN "T" ELSE "U"
In3(k, S) == IF k \in S THEN "T" ELSE IF Null \in S THEN "U" ELSE "F"
RECURSIVE Eval(_, _, _)
Eval(p, k, v) == CASE p[1] = "key" -> IF k = p[2] THEN "T" ELSE "F"
                   [] p[1] = "value" -> IF v = Null THEN "U"
                                        ELSE IF v = p[2] THEN "T" ELSE "F"
                   [] p[1] = "in" -> In3(k, p[2])
                   [] p[1] = "not_in" -> Not3(In3(k, p[2]))
                   [] p[1] = "and" -> And3(Eval(p[2],k,v), Eval(p[3],k,v))
                   [] p[1] = "or" -> Or3(Eval(p[2],k,v), Eval(p[3],k,v))
                   [] OTHER -> Not3(Eval(p[2],k,v))
Unbounded == [narrow |-> FALSE, keys |-> Keys]
Bounded(S) == [narrow |-> TRUE, keys |-> S]
Intersect(x, y) == IF ~x.narrow THEN y
                   ELSE IF ~y.narrow THEN x
                   ELSE Bounded(x.keys \intersect y.keys)
RECURSIVE Necessary(_)
Necessary(p) == CASE p[1] = "key" -> Bounded({p[2]})
                  [] p[1] = "in" -> Bounded(p[2] \ {Null})
                  [] p[1] = "not_in" /\ ExtractThroughNotIn -> Bounded(p[2] \ {Null})
                  [] p[1] = "and" -> Intersect(Necessary(p[2]), Necessary(p[3]))
                  [] p[1] = "or" /\ ExtractThroughOr -> Necessary(p[2])
                  [] OTHER -> Unbounded
Selected(p, rows) == {k \in Keys: rows[k] # Absent /\ Eval(p,k,rows[k]) = "T"}
VARIABLES predicate, before, after, checked
vars == <<predicate, before, after, checked>>
Extracted == Necessary(predicate)
Bound == Extracted.keys
Narrow == Extracted.narrow
Claimed == IF Narrow THEN
              IF DropAbsentIntent THEN {k \in Bound: before[k] # Absent} ELSE Bound
           ELSE Keys
RowDomain == Values \union {Null, Absent}
Init == /\ checked = FALSE
        /\ predicate \in Predicates
        /\ before \in [Keys -> RowDomain]
        /\ after \in [Keys -> RowDomain]
Next == /\ ~checked /\ checked' = TRUE
        /\ UNCHANGED <<predicate, before, after>>
TypeInvariant == /\ checked \in BOOLEAN
                 /\ predicate \in Predicates
                 /\ before \in [Keys -> RowDomain]
                 /\ after \in [Keys -> RowDomain]
KeyBound == checked /\ Narrow => Selected(predicate, after) \subseteq Bound
ReplayStable == checked /\ (\A k \in Claimed: before[k] = after[k]) =>
                  Selected(predicate, before) = Selected(predicate, after)
\* The OR-extraction mutant may violate either obligation first. Keep both
\* under one diagnostic without weakening their conjunction.
PredicateReplaySafe == KeyBound /\ ReplayStable
NoResidualWitness == ~(checked /\ Narrow /\ Selected(predicate,before) = {} /\ Selected(predicate,after) # {})
NoDisjointWitness == ~(checked /\ Narrow /\ before # after /\
                       (\A k \in Bound: before[k] = after[k]) /\ Selected(predicate,before) # {})
Spec == Init /\ [][Next]_vars
=============================================================================
