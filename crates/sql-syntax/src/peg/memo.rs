// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{Memo, MAX_RULES};

const INLINE_OLDER_CAPACITY: usize = 8;
const INITIAL_BUCKETS: usize = 32;
const INITIAL_ENTRIES: usize = 16;
const DENSE_PROMOTION_COUNT: u8 = 9;
const MAX_OLDER_SCAN_FOR_PROMOTION: usize = 4_096;
const DENSE_NONE: u8 = 0;
const DENSE_PERMANENT_SPARSE: u8 = u8::MAX;
const MAX_DENSE_RULES: usize = (u8::MAX - 1) as usize;
const MAX_PACKED_POSITION: u64 = (1u64 << 56) - 1;

pub(super) struct MemoTable<'a> {
    // Forward parsing and probes at the current token avoid hashing completely.
    latest: [Option<(usize, Memo<'a>)>; MAX_RULES],
    // 0 = in `older`; 1..=254 = index + 1 into `dense_rules`; 255 = stay in `older`.
    dense_id: [u8; MAX_RULES],
    // Saturating count of historical entries currently stored in `older` per rule.
    older_counts: [u8; MAX_RULES],
    dense_rules: Vec<DenseRule<'a>>,
    older: OlderTable<'a>,
    len: usize,
}

struct DenseRule<'a> {
    start: usize,
    slots: Vec<Option<Memo<'a>>>,
    count: usize,
}

struct OlderTable<'a> {
    // Tiny parses (such as DDL) keep their few evicted entries inline with
    // zero heap allocation.
    inline_keys: [u64; INLINE_OLDER_CAPACITY],
    inline_values: [Option<Memo<'a>>; INLINE_OLDER_CAPACITY],
    inline_len: u8,
    // Separate compact packed keys (8 B) from Memo payloads (32 B) and hash
    // buckets (4 B) so rehashing and probing never touch 32-byte payloads until match.
    keys: Vec<u64>,
    values: Vec<Memo<'a>>,
    // 0 = empty; otherwise index + 1 into `keys`/`values`.
    buckets: Vec<u32>,
    overflow: Vec<(u8, usize, Memo<'a>)>,
}

#[inline]
fn pack_key(rule: usize, position: usize) -> Option<u64> {
    if rule < MAX_RULES && (position as u64) <= MAX_PACKED_POSITION {
        Some(((position as u64) << 8) | (rule as u64))
    } else {
        None
    }
}

#[inline]
fn unpack_key(key: u64) -> (usize, usize) {
    ((key & 0xff) as usize, (key >> 8) as usize)
}

impl<'a> MemoTable<'a> {
    pub fn new(rules: usize) -> Self {
        assert!(rules <= MAX_RULES, "compiled grammar bounds the memo table");
        Self {
            latest: [const { None }; MAX_RULES],
            dense_id: [DENSE_NONE; MAX_RULES],
            older_counts: [0; MAX_RULES],
            dense_rules: Vec::new(),
            older: OlderTable {
                inline_keys: [0; INLINE_OLDER_CAPACITY],
                inline_values: [const { None }; INLINE_OLDER_CAPACITY],
                inline_len: 0,
                keys: Vec::new(),
                values: Vec::new(),
                buckets: Vec::new(),
                overflow: Vec::new(),
            },
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn get(&self, rule: usize, position: usize) -> Option<&Memo<'a>> {
        // Grammar compilation resolves all IDs within its validated rule count.
        match &self.latest[rule] {
            Some((latest, memo)) if position == *latest => Some(memo),
            None => None,
            Some((latest, _)) if position > *latest => None,
            Some(_) => {
                let id = self.dense_id[rule];
                if id != DENSE_NONE && id != DENSE_PERMANENT_SPARSE {
                    self.dense_rules[(id - 1) as usize].get(position)
                } else {
                    self.older.get(rule, position)
                }
            }
        }
    }

    pub fn insert(&mut self, rule: usize, position: usize, memo: Memo<'a>) {
        match &mut self.latest[rule] {
            slot @ None => {
                *slot = Some((position, memo));
                self.len += 1;
            }
            Some((latest, value)) if position == *latest => *value = memo,
            Some((latest, value)) if position > *latest => {
                let old_position = std::mem::replace(latest, position);
                let old_value = std::mem::replace(value, memo);
                let inserted = self.insert_older(rule, old_position, old_value);
                debug_assert!(
                    inserted,
                    "evicted latest memo cannot already exist in older"
                );
                self.len += 1;
            }
            Some(_) => self.len += usize::from(self.insert_older(rule, position, memo)),
        }
    }

    fn insert_older(&mut self, rule: usize, position: usize, memo: Memo<'a>) -> bool {
        let id = self.dense_id[rule];
        if id != DENSE_NONE && id != DENSE_PERMANENT_SPARSE {
            let dense_index = (id - 1) as usize;
            let memo = match self.dense_rules[dense_index].try_insert(position, memo) {
                Ok(inserted) => return inserted,
                Err(memo) => memo,
            };
            // A backwards visit or large gap demotes permanently to `older` so
            // density oscillations can never cause repeated linear copying.
            let mut dense = std::mem::replace(
                &mut self.dense_rules[dense_index],
                DenseRule {
                    start: 0,
                    slots: Vec::new(),
                    count: 0,
                },
            );
            self.dense_id[rule] = DENSE_PERMANENT_SPARSE;
            for (offset, value) in dense.slots.drain(..).enumerate() {
                if let Some(value) = value {
                    let inserted = self.older.insert(rule, dense.start + offset, value);
                    debug_assert!(inserted, "demoted dense memo cannot already exist in older");
                }
            }
            let inserted = self.older.insert(rule, position, memo);
            debug_assert!(inserted, "out-of-range dense memo cannot already exist");
            return true;
        }
        let inserted = self.older.insert(rule, position, memo);
        if inserted && id == DENSE_NONE {
            let count = self.older_counts[rule].saturating_add(1);
            self.older_counts[rule] = count;
            if count == DENSE_PROMOTION_COUNT {
                self.try_promote_dense(rule);
            }
        }
        inserted
    }

    fn try_promote_dense(&mut self, rule: usize) {
        if self.dense_rules.len() >= MAX_DENSE_RULES
            || self.older.buckets.is_empty()
            || self.older.overflow.iter().any(|(r, _, _)| *r == rule as u8)
            || self
                .older
                .keys
                .len()
                .saturating_add(self.older.overflow.len())
                > MAX_OLDER_SCAN_FOR_PROMOTION
        {
            self.dense_id[rule] = DENSE_PERMANENT_SPARSE;
            return;
        }
        let Some((start, end, count)) = self.older.rule_span(rule) else {
            return;
        };
        if end.saturating_sub(start) >= 4usize.saturating_mul(count) {
            self.dense_id[rule] = DENSE_PERMANENT_SPARSE;
            return;
        }
        let mut dense = DenseRule {
            start,
            slots: std::iter::repeat_with(|| None)
                .take(end - start + 1)
                .collect(),
            count,
        };
        self.older.extract_rule(rule, &mut dense);
        self.dense_rules.push(dense);
        self.dense_id[rule] = self.dense_rules.len() as u8;
    }
}

impl<'a> DenseRule<'a> {
    fn get(&self, position: usize) -> Option<&Memo<'a>> {
        position
            .checked_sub(self.start)
            .and_then(|index| self.slots.get(index))
            .and_then(Option::as_ref)
    }

    // Returns Err(memo) when `position` falls outside the dense window (caller demotes).
    fn try_insert(&mut self, position: usize, memo: Memo<'a>) -> Result<bool, Memo<'a>> {
        let Some(index) = position.checked_sub(self.start) else {
            return Err(memo);
        };
        if index < self.slots.len() {
            let fresh = self.slots[index].replace(memo).is_none();
            self.count += usize::from(fresh);
            return Ok(fresh);
        }
        if index < 4usize.saturating_mul(self.count.saturating_add(1)) {
            self.slots.resize_with(index + 1, || None);
            self.slots[index] = Some(memo);
            self.count += 1;
            return Ok(true);
        }
        Err(memo)
    }
}

impl<'a> OlderTable<'a> {
    fn rule_span(&self, rule: usize) -> Option<(usize, usize, usize)> {
        if self.buckets.is_empty() && self.overflow.is_empty() {
            return None;
        }
        let rule_byte = rule as u8;
        let mut min_pos = usize::MAX;
        let mut max_pos = 0usize;
        let mut count = 0usize;
        for &key in &self.keys {
            let (entry_rule, position) = unpack_key(key);
            if entry_rule == rule {
                min_pos = min_pos.min(position);
                max_pos = max_pos.max(position);
                count += 1;
            }
        }
        for &(entry_rule, position, _) in &self.overflow {
            if entry_rule == rule_byte {
                min_pos = min_pos.min(position);
                max_pos = max_pos.max(position);
                count += 1;
            }
        }
        (count > 0).then_some((min_pos, max_pos, count))
    }

    fn extract_rule(&mut self, rule: usize, dense: &mut DenseRule<'a>) {
        let rule_byte = rule as u8;
        let mut write = 0usize;
        let len = self.keys.len();
        for read in 0..len {
            let key = self.keys[read];
            let (entry_rule, position) = unpack_key(key);
            if entry_rule == rule {
                let placeholder = Memo::pending();
                let value = std::mem::replace(&mut self.values[read], placeholder);
                dense.slots[position - dense.start] = Some(value);
            } else {
                if write != read {
                    self.keys[write] = key;
                    self.values.swap(write, read);
                }
                write += 1;
            }
        }
        self.keys.truncate(write);
        self.values.truncate(write);
        if !self.buckets.is_empty() {
            self.rehash(self.buckets.len());
        }
        let mut keep = 0usize;
        let olen = self.overflow.len();
        for read in 0..olen {
            if self.overflow[read].0 == rule_byte {
                let position = self.overflow[read].1;
                let value = std::mem::replace(&mut self.overflow[read].2, Memo::pending());
                dense.slots[position - dense.start] = Some(value);
            } else {
                if keep != read {
                    self.overflow.swap(keep, read);
                }
                keep += 1;
            }
        }
        self.overflow.truncate(keep);
    }

    fn get(&self, rule: usize, position: usize) -> Option<&Memo<'a>> {
        let Some(key) = pack_key(rule, position) else {
            let rule_byte = rule as u8;
            return self
                .overflow
                .iter()
                .find(|(r, p, _)| *r == rule_byte && *p == position)
                .map(|(_, _, memo)| memo);
        };
        if self.buckets.is_empty() {
            let len = usize::from(self.inline_len);
            for i in 0..len {
                if self.inline_keys[i] == key {
                    return self.inline_values[i].as_ref();
                }
            }
            return None;
        }
        let mask = self.buckets.len() - 1;
        let mut slot = hash_packed(key) & mask;
        loop {
            let raw = self.buckets[slot];
            if raw == 0 {
                return None;
            }
            let index = (raw - 1) as usize;
            if self.keys[index] == key {
                return Some(&self.values[index]);
            }
            slot = (slot + 1) & mask;
        }
    }

    fn insert(&mut self, rule: usize, position: usize, memo: Memo<'a>) -> bool {
        debug_assert!(rule < MAX_RULES, "rule ID fits u8");
        let Some(key) = pack_key(rule, position) else {
            let rule_byte = rule as u8;
            if let Some((_, _, existing)) = self
                .overflow
                .iter_mut()
                .find(|(r, p, _)| *r == rule_byte && *p == position)
            {
                *existing = memo;
                return false;
            }
            self.overflow.push((rule_byte, position, memo));
            return true;
        };
        if self.buckets.is_empty() {
            let len = usize::from(self.inline_len);
            for i in 0..len {
                if self.inline_keys[i] == key {
                    self.inline_values[i] = Some(memo);
                    return false;
                }
            }
            if len < INLINE_OLDER_CAPACITY {
                self.inline_keys[len] = key;
                self.inline_values[len] = Some(memo);
                self.inline_len += 1;
                return true;
            }
            self.buckets.resize(INITIAL_BUCKETS, 0);
            self.keys.reserve(INITIAL_ENTRIES);
            self.values.reserve(INITIAL_ENTRIES);
            let mask = INITIAL_BUCKETS - 1;
            for i in 0..INLINE_OLDER_CAPACITY {
                let k = self.inline_keys[i];
                let v = self.inline_values[i].take().expect("inline slot filled");
                let mut s = hash_packed(k) & mask;
                while self.buckets[s] != 0 {
                    s = (s + 1) & mask;
                }
                self.keys.push(k);
                self.values.push(v);
                self.buckets[s] = (i + 1) as u32;
            }
            self.inline_len = 0;
        }
        let mut mask = self.buckets.len() - 1;
        let mut slot = hash_packed(key) & mask;
        loop {
            let raw = self.buckets[slot];
            if raw == 0 {
                if (self.keys.len() + 1) * 4 > self.buckets.len() * 3 {
                    self.rehash(self.buckets.len() * 2);
                    mask = self.buckets.len() - 1;
                    slot = hash_packed(key) & mask;
                    while self.buckets[slot] != 0 {
                        slot = (slot + 1) & mask;
                    }
                }
                let index = self.keys.len();
                debug_assert!(index < u32::MAX as usize);
                self.keys.push(key);
                self.values.push(memo);
                self.buckets[slot] = (index + 1) as u32;
                return true;
            }
            let index = (raw - 1) as usize;
            if self.keys[index] == key {
                self.values[index] = memo;
                return false;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn rehash(&mut self, new_capacity: usize) {
        debug_assert!(new_capacity.is_power_of_two());
        self.buckets.clear();
        self.buckets.resize(new_capacity, 0);
        let mask = new_capacity - 1;
        for (index, &key) in self.keys.iter().enumerate() {
            let mut slot = hash_packed(key) & mask;
            while self.buckets[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            self.buckets[slot] = (index + 1) as u32;
        }
    }
}

#[inline]
fn hash_packed(mut x: u64) -> usize {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    (x ^ (x >> 31)) as usize
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::super::MemoState;
    use super::*;

    #[test]
    fn forward_cache_preserves_pending_backwards_and_replaced_entries() {
        let mut table = MemoTable::new(2);
        table.insert(0, 1, Memo::pending());
        table.insert(0, 3, Memo::pending());
        table.insert(1, 2, Memo::failed(None));
        assert!(matches!(
            table.get(0, 1).map(Memo::value),
            Some(MemoState::Pending)
        ));
        assert!(matches!(
            table.get(0, 3).map(Memo::value),
            Some(MemoState::Pending)
        ));
        assert!(table.get(0, 4).is_none());
        assert!(table.get(0, 2).is_none());
        table.insert(0, 1, Memo::matched(2, 10, None));
        table.insert(0, 3, Memo::failed(None));
        assert_eq!(table.len(), 3);
        assert!(matches!(
            table.get(0, 1).map(Memo::value),
            Some(MemoState::Matched(2, 10, None))
        ));
        assert!(matches!(
            table.get(0, 3).map(Memo::value),
            Some(MemoState::Failed(None))
        ));
        table.insert(0, 2, Memo::failed(None));
        table.insert(0, 5, Memo::matched(6, 11, None));
        assert_eq!(table.len(), 5);
        assert!(matches!(
            table.get(0, 2).map(Memo::value),
            Some(MemoState::Failed(None))
        ));
        assert!(matches!(
            table.get(0, 3).map(Memo::value),
            Some(MemoState::Failed(None))
        ));
        assert!(matches!(
            table.get(0, 5).map(Memo::value),
            Some(MemoState::Matched(6, 11, None))
        ));
        assert!(matches!(
            table.get(1, 2).map(Memo::value),
            Some(MemoState::Failed(None))
        ));
    }

    #[test]
    fn adaptive_storage_matches_sparse_oracle_through_density_changes() {
        let dense: Vec<_> = (0..48).map(|i| i * 2).collect();
        let sparse: Vec<_> = (0..48).map(|i| i * 1000).collect();
        let mut gap = dense.clone();
        gap.extend([10000, 10002, 1, 3, 10001]);
        let mut earlier: Vec<_> = (100..148).collect();
        earlier.extend([1, 2, 3]);
        for positions in [dense, sparse, gap, earlier] {
            let mut table = MemoTable::new(2);
            let mut oracle = HashMap::new();
            for (index, position) in positions
                .iter()
                .chain(positions.iter().rev())
                .copied()
                .enumerate()
            {
                let rule = index % 2;
                table.insert(rule, position, Memo::matched(position + 1, index, None));
                oracle.insert((rule, position), index);
                assert_eq!(table.len(), oracle.len());
                for (&(rule, key), &value) in &oracle {
                    assert!(
                        matches!(table.get(rule, key).map(Memo::value), Some(MemoState::Matched(end, node, None)) if end == key + 1 && node == value)
                    );
                }
                assert!(table.get(rule, 1000000).is_none());
            }
        }
    }

    #[test]
    fn shared_table_handles_dense_promotion_demotion_overflow_and_exact_len() {
        let mut table = MemoTable::new(MAX_RULES);
        let mut oracle = HashMap::new();
        let rules = [0usize, 1, 63, 127, MAX_RULES - 1];
        let mut node_id = 0usize;

        fn record<'a>(
            table: &mut MemoTable<'a>,
            oracle: &mut HashMap<(usize, usize), (usize, usize)>,
            rule: usize,
            position: usize,
            memo: Memo<'a>,
            expected: (usize, usize),
        ) {
            table.insert(rule, position, memo);
            oracle.insert((rule, position), expected);
            assert_eq!(table.len(), oracle.len());
        }

        // Trigger inline spill, dense promotion, dense growth, then demotion
        // via gap and backwards inserts alongside packed-key overflow positions.
        for &rule in &rules {
            for pos in (0..80).map(|i| i * 2) {
                record(
                    &mut table,
                    &mut oracle,
                    rule,
                    pos,
                    Memo::matched(pos + 1, node_id, None),
                    (pos + 1, node_id),
                );
                node_id += 1;
            }
            for pos in [10_000, 10_002, 1, 3, usize::MAX - 1, usize::MAX] {
                record(
                    &mut table,
                    &mut oracle,
                    rule,
                    pos,
                    Memo::matched(pos, node_id, None),
                    (pos, node_id),
                );
                node_id += 1;
            }
            for pos in (0..40).map(|i| i * 100_003 + 7) {
                record(
                    &mut table,
                    &mut oracle,
                    rule,
                    pos,
                    Memo::matched(pos + 2, node_id, None),
                    (pos + 2, node_id),
                );
                node_id += 1;
            }
        }

        // Overwrite across latest, dense, hash-table, and overflow entries.
        let snapshot = oracle.clone();
        for (&(rule, pos), value) in snapshot.iter().step_by(3) {
            let next_node = value.1 + 10_000;
            record(
                &mut table,
                &mut oracle,
                rule,
                pos,
                Memo::matched(value.0, next_node, None),
                (value.0, next_node),
            );
        }

        for (&(rule, pos), &(end, node)) in &oracle {
            assert!(matches!(
                table.get(rule, pos).map(Memo::value),
                Some(MemoState::Matched(got_end, got_node, None)) if got_end == end && got_node == node
            ));
        }
        for &rule in &rules {
            assert!(table.get(rule, 999_999_937).is_none());
        }
        assert!(table.get(2, 0).is_none());

        // Exact len invariant when overwriting at promotion and rehash thresholds.
        let mut boundary_table = MemoTable::new(4);
        let mut boundary_oracle = HashMap::new();
        for pos in 0..80 {
            boundary_table.insert(0, pos, Memo::matched(pos, pos, None));
            boundary_oracle.insert((0usize, pos), pos);
            assert_eq!(boundary_table.len(), boundary_oracle.len());
            boundary_table.insert(0, pos, Memo::matched(pos, pos + 1, None));
            boundary_oracle.insert((0usize, pos), pos + 1);
            assert_eq!(boundary_table.len(), boundary_oracle.len());
        }
        for (&(_, pos), &node) in &boundary_oracle {
            assert!(matches!(
                boundary_table.get(0, pos).map(Memo::value),
                Some(MemoState::Matched(end, got, None)) if end == pos && got == node
            ));
        }

        // Guard skips dense promotion when `older` exceeds the scan bound.
        let mut large_table = MemoTable::new(2);
        for pos in 0..(MAX_OLDER_SCAN_FOR_PROMOTION + 20) {
            large_table.insert(0, pos * 10, Memo::matched(pos, pos, None));
        }
        for pos in 0..16 {
            large_table.insert(1, pos, Memo::matched(pos + 1, pos, None));
        }
        assert_eq!(large_table.len(), MAX_OLDER_SCAN_FOR_PROMOTION + 20 + 16);
        assert_eq!(large_table.dense_id[1], DENSE_PERMANENT_SPARSE);
        for pos in 0..16 {
            assert!(matches!(
                large_table.get(1, pos).map(Memo::value),
                Some(MemoState::Matched(end, got, None)) if end == pos + 1 && got == pos
            ));
        }

        // Mixing packed inline entries with overflow positions reaching the
        // promotion count must never orphan the inline entry.
        let mut mixed_table = MemoTable::new(2);
        mixed_table.insert(0, 0, Memo::matched(1, 100, None));
        for i in 0..9 {
            let pos = usize::MAX - 8 + i;
            mixed_table.insert(0, pos, Memo::matched(pos, 200 + i, None));
        }
        assert_eq!(mixed_table.len(), 10);
        assert_eq!(mixed_table.dense_id[0], DENSE_PERMANENT_SPARSE);
        assert!(matches!(
            mixed_table.get(0, 0).map(Memo::value),
            Some(MemoState::Matched(1, 100, None))
        ));
        for i in 0..9 {
            let pos = usize::MAX - 8 + i;
            assert!(matches!(
                mixed_table.get(0, pos).map(Memo::value),
                Some(MemoState::Matched(end, node, None)) if end == pos && node == 200 + i
            ));
        }
    }
}
