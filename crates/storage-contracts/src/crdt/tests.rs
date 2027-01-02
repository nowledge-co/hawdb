// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;

fn assert_semilattice_laws<T>(samples: &[T])
where
    T: CrdtMerge + Eq + std::fmt::Debug,
{
    // Idempotence: a ⊔ a == a
    for a in samples {
        assert_eq!(a.merge(a).unwrap(), *a, "idempotence failed for {a:?}");
    }
    // Commutativity: a ⊔ b == b ⊔ a
    for a in samples {
        for b in samples {
            assert_eq!(
                a.merge(b).unwrap(),
                b.merge(a).unwrap(),
                "commutativity failed for {a:?} and {b:?}"
            );
        }
    }
    // Associativity: (a ⊔ b) ⊔ c == a ⊔ (b ⊔ c)
    for a in samples {
        for b in samples {
            let ab = a.merge(b).unwrap();
            for c in samples {
                let bc = b.merge(c).unwrap();
                assert_eq!(
                    ab.merge(c).unwrap(),
                    a.merge(&bc).unwrap(),
                    "associativity failed for {a:?}, {b:?}, {c:?}"
                );
            }
        }
    }
}

#[test]
fn hlc_tick_and_receive_enforce_monotonicity_drift_and_overflow() {
    let r1 = ReplicaId::new(1);
    let r2 = ReplicaId::new(2);
    let mut c1 = HybridLogicalClock::new(r1, 100, 0);

    // Physical wall clock advance resets logical counter.
    let t1 = c1.tick(150, 50).unwrap();
    assert_eq!(t1, HybridLogicalClock::new(r1, 150, 0));

    // Equal or slightly lagging wall clock increments logical counter monotonically.
    let t2 = c1.tick(150, 50).unwrap();
    let t3 = c1.tick(120, 50).unwrap();
    assert_eq!(t2, HybridLogicalClock::new(r1, 150, 1));
    assert_eq!(t3, HybridLogicalClock::new(r1, 150, 2));
    assert!(t1 < t2 && t2 < t3);

    // Backward drift past max_drift_ms fails closed without mutating state.
    let before = c1;
    let err = c1.tick(90, 50).unwrap_err();
    assert!(matches!(err, CrdtError::ClockDriftExceeded { .. }));
    assert_eq!(c1, before);

    // Receive from ahead remote within drift bound strictly dominates both clocks.
    let remote = HybridLogicalClock::new(r2, 180, 4);
    let t4 = c1.receive(150, remote, 50).unwrap();
    assert_eq!(t4, HybridLogicalClock::new(r1, 180, 5));
    assert!(t4 > t3 && t4 > remote);

    // Receive with equal physical time merges logical max + 1.
    let peer_same = HybridLogicalClock::new(r2, 180, 9);
    let t5 = c1.receive(150, peer_same, 50).unwrap();
    assert_eq!(t5, HybridLogicalClock::new(r1, 180, 10));

    // Receive exceeding max_drift_ms fails closed atomically.
    let far_future = HybridLogicalClock::new(r2, 500, 0);
    let before = c1;
    let err = c1.receive(150, far_future, 50).unwrap_err();
    assert!(matches!(err, CrdtError::ClockDriftExceeded { .. }));
    assert_eq!(c1, before);

    // Logical counter overflow fails closed atomically on both tick and receive.
    let mut max_clock = HybridLogicalClock::new(r1, 200, u32::MAX);
    assert_eq!(
        max_clock.tick(200, 50).unwrap_err(),
        CrdtError::LogicalCounterOverflow { physical_ms: 200 }
    );
    assert_eq!(max_clock.logical, u32::MAX);

    let peer_max = HybridLogicalClock::new(r2, 200, u32::MAX);
    assert_eq!(
        max_clock.receive(200, peer_max, 50).unwrap_err(),
        CrdtError::LogicalCounterOverflow { physical_ms: 200 }
    );
    assert_eq!(max_clock.logical, u32::MAX);

    // HLC merge satisfies semilattice laws.
    assert_semilattice_laws(&[
        HybridLogicalClock::new(r1, 10, 0),
        HybridLogicalClock::new(r2, 10, 0),
        HybridLogicalClock::new(r1, 10, 1),
        HybridLogicalClock::new(r2, 11, 0),
    ]);
}

#[test]
fn lww_register_and_tombstone_satisfy_semilattice_laws() {
    let r1 = ReplicaId::new(1);
    let r2 = ReplicaId::new(2);
    let t10_r1 = HybridLogicalClock::new(r1, 10, 0);
    let t10_r2 = HybridLogicalClock::new(r2, 10, 0);
    let t11_r1 = HybridLogicalClock::new(r1, 11, 0);

    let reg_samples = [
        LwwRegister::new("alpha", t10_r1),
        LwwRegister::new("beta", t10_r1), // exact HLC tie broken by value
        LwwRegister::new("alpha", t10_r2),
        LwwRegister::new("gamma", t11_r1),
    ];
    assert_semilattice_laws(&reg_samples);

    // Strictly newer set replaces; older/equal set is ignored.
    let mut reg = LwwRegister::new("v1", t10_r1);
    assert!(!reg.set("stale", t10_r1));
    assert_eq!(reg.get(), &"v1");
    assert!(reg.set("v2", t10_r2));
    assert_eq!(reg.get(), &"v2");

    // Tombstone: delete wins exact tie; strictly newer live write resurrects.
    let tomb_samples = [
        LwwTombstone::live("alpha", t10_r1),
        LwwTombstone::live("beta", t10_r1),
        LwwTombstone::tombstone(t10_r1),
        LwwTombstone::tombstone(t10_r2),
        LwwTombstone::live("reborn", t11_r1),
    ];
    assert_semilattice_laws(&tomb_samples);
    assert!(LwwTombstone::live("alpha", t10_r1)
        .merge(&LwwTombstone::tombstone(t10_r1))
        .unwrap()
        .is_deleted());
    assert_eq!(
        LwwTombstone::tombstone(t10_r2)
            .merge(&LwwTombstone::live("reborn", t11_r1))
            .unwrap()
            .value(),
        Some(&"reborn")
    );
}

#[test]
fn version_vector_tracks_causal_order_and_enforces_bounds() {
    let r1 = ReplicaId::new(1);
    let r2 = ReplicaId::new(2);
    let r3 = ReplicaId::new(3);

    let mut a = VersionVector::new();
    let mut b = VersionVector::new();
    assert_eq!(a.compare_causal(&b), CausalOrder::Equal);

    // Observing zero never allocates a slot.
    a.observe(r3, 0).unwrap();
    assert!(a.is_empty());

    assert_eq!(a.increment(r1).unwrap(), 1);
    assert_eq!(a.compare_causal(&b), CausalOrder::After);
    assert_eq!(b.compare_causal(&a), CausalOrder::Before);
    assert!(a.dominates(&b));
    assert!(!b.dominates(&a));

    b.observe(r2, 1).unwrap();
    assert_eq!(a.compare_causal(&b), CausalOrder::Concurrent);
    assert!(a.is_concurrent_with(&b));

    let joined = a.join(&b).unwrap();
    assert_eq!(joined.get(r1), 1);
    assert_eq!(joined.get(r2), 1);
    assert!(joined.dominates(&a) && joined.dominates(&b));

    let mut c = VersionVector::new();
    c.observe(r1, 2).unwrap();
    c.observe(r3, 1).unwrap();
    assert_semilattice_laws(&[a, b, c, joined]);

    // Counter overflow fails closed atomically.
    let mut overflow = VersionVector::new();
    overflow.observe(r1, u64::MAX).unwrap();
    assert_eq!(
        overflow.increment(r1).unwrap_err(),
        CrdtError::VersionCounterOverflow { replica_id: r1 }
    );
    assert_eq!(overflow.get(r1), u64::MAX);

    // Enforcing MAX_REPLICAS on increment, observe, and join.
    let mut full = VersionVector::new();
    for id in 0..MAX_REPLICAS as u64 {
        full.increment(ReplicaId::new(id)).unwrap();
    }
    assert_eq!(full.len(), MAX_REPLICAS);
    let extra = ReplicaId::new(MAX_REPLICAS as u64 + 1);
    assert_eq!(
        full.increment(extra).unwrap_err(),
        CrdtError::ReplicaLimitExceeded {
            attempted: MAX_REPLICAS + 1,
            max_replicas: MAX_REPLICAS
        }
    );
    assert_eq!(
        full.observe(extra, 1).unwrap_err(),
        CrdtError::ReplicaLimitExceeded {
            attempted: MAX_REPLICAS + 1,
            max_replicas: MAX_REPLICAS
        }
    );
    let mut other = VersionVector::new();
    other.increment(extra).unwrap();
    assert_eq!(
        full.join(&other).unwrap_err(),
        CrdtError::ReplicaLimitExceeded {
            attempted: MAX_REPLICAS + 1,
            max_replicas: MAX_REPLICAS
        }
    );
    assert_eq!(full.len(), MAX_REPLICAS);
}

#[test]
fn crdt_primitives_round_trip_serde_json_and_reject_oversized_vectors() {
    let r1 = ReplicaId::new(7);
    let r2 = ReplicaId::new(9);
    let hlc = HybridLogicalClock::new(r1, 1_700_000_000_123, 42);
    assert_eq!(
        serde_json::from_str::<HybridLogicalClock>(&serde_json::to_string(&hlc).unwrap()).unwrap(),
        hlc
    );

    let reg = LwwRegister::new("hello".to_owned(), hlc);
    assert_eq!(
        serde_json::from_str::<LwwRegister<String>>(&serde_json::to_string(&reg).unwrap()).unwrap(),
        reg
    );

    let tomb = LwwTombstone::<String>::tombstone(hlc);
    assert_eq!(
        serde_json::from_str::<LwwTombstone<String>>(&serde_json::to_string(&tomb).unwrap())
            .unwrap(),
        tomb
    );

    let mut vv = VersionVector::new();
    vv.observe(r1, 3).unwrap();
    vv.observe(r2, 5).unwrap();
    assert_eq!(
        serde_json::from_str::<VersionVector>(&serde_json::to_string(&vv).unwrap()).unwrap(),
        vv
    );

    // Oversized JSON version vector is rejected on deserialize.
    let mut oversized = BTreeMap::new();
    for id in 0..=MAX_REPLICAS as u64 {
        oversized.insert(ReplicaId::new(id), 1u64);
    }
    let json = serde_json::json!({ "entries": oversized }).to_string();
    assert!(serde_json::from_str::<VersionVector>(&json).is_err());
}
