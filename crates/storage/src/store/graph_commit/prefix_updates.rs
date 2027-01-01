// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Bounded optimistic write intents for updates within a composite key.
//! Validation runs under the commit owner before replay against current rows.

use super::*;
use crate::relational::{
    BoundWritePlan, PendingRelationalWrite, RelationalKey, RelationalPrimaryKeyRange,
    RelationalScalarType, RelationalTableSchema, RelationalValue,
};
use std::ops::Bound::Included;

// Count both retained versions and live keys, plus one per seek (even empty).
// Fall back to the database barrier rather than trusting a truncated interval.
const MAX_VISITS: usize = 1024;

#[derive(Default)]
pub(super) struct PrefixUpdates {
    visits: usize,
    intents: BTreeMap<usize, Vec<VersionKey>>,
}

impl PrefixUpdates {
    pub(super) fn admit(
        &mut self,
        position: usize,
        state: &RelationalState,
        validation: Option<(&VersionIndex, u64)>,
        schema: &RelationalTableSchema,
        update: Update<'_>,
    ) -> bool {
        let Some((versions, epoch)) = validation else {
            return false;
        };
        let len = schema.primary_key.len();
        if !(2..=SMALL_PK_POSITIONS).contains(&len)
            || !state.materialized_rows_resident()
            || versions.history_reclaimed_after(epoch)
            || schema.name.len() > 256
            || !schema.primary_key.iter().all(|name| {
                schema
                    .column_position(name)
                    .is_some_and(|i| schema.columns[i].scalar_type == RelationalScalarType::BigInt)
            })
        {
            return false;
        }

        let mut slots = [None; SMALL_PK_POSITIONS];
        let values = &mut slots[..len];
        match update {
            Update::Owned(RelationalWrite::UpdateWhere { predicate, .. }) => {
                collect_relational_predicate_primary_key_values(schema, predicate, values);
            }
            Update::Bound(bound) => {
                let BoundWritePlan::UpdateWhere { predicate, .. } = bound.plan.as_ref() else {
                    return false;
                };
                collect_bound_predicate_primary_key_values(
                    schema,
                    predicate,
                    &bound.params,
                    values,
                );
            }
            _ => return false,
        }
        // Only the final BIGINT can be unconstrained. A partially collected
        // equality is still necessary under AND. Reject a full tuple here:
        // it could indicate a contradictory or malformed point predicate.
        if values[len - 1].is_some()
            || !values[..len - 1]
                .iter()
                .all(|v| matches!(v, Some(RelationalValue::BigInt(_))))
        {
            return false;
        }
        let endpoint = |suffix| {
            let mut key: Vec<_> = values[..len - 1]
                .iter()
                .flatten()
                .copied()
                .cloned()
                .collect();
            key.push(RelationalValue::BigInt(suffix));
            RelationalKey(key)
        };
        let lower = endpoint(i64::MIN);
        let upper = endpoint(i64::MAX);
        let table: Arc<str> = Arc::from(schema.name.as_str());
        let row = |key| VersionKey::RelationalRow {
            table: Arc::clone(&table),
            primary_key: key,
        };

        self.visits += 1;
        if self.visits > MAX_VISITS {
            return false;
        }
        // A scan of live rows alone would miss concurrent deletes and ABA.
        for (_, stamp) in versions.stamps_in_range(&row(lower.clone()), &row(upper.clone())) {
            self.visits += 1;
            if self.visits > MAX_VISITS || stamp.commit_epoch > epoch {
                return false;
            }
        }
        let range = RelationalPrimaryKeyRange {
            lower: Included(lower),
            upper: Included(upper),
        };
        let mut keys = Vec::new();
        for (key, _) in state.rows_in_range(&schema.name, &range) {
            self.visits += 1;
            if self.visits > MAX_VISITS {
                return false;
            }
            keys.push(row(key.clone()));
        }
        self.intents.insert(position, keys);
        true
    }

    pub(super) fn record(&mut self, position: usize, writes: &mut VersionWriteSet) -> Result<bool> {
        let Some(keys) = self.intents.remove(&position) else {
            return Ok(false);
        };
        for key in keys {
            // An earlier explicit insert/delete already protects this row,
            // including a private row absent from the committed view.
            if !writes.contains_key(&key) {
                record_live_version(writes, key)?;
            }
        }
        Ok(true)
    }
}

pub(super) enum Update<'a> {
    Owned(&'a RelationalWrite),
    Bound(&'a crate::relational::BoundRelationalWrite),
}

impl<'a> From<&'a PendingRelationalWrite> for Update<'a> {
    fn from(entry: &'a PendingRelationalWrite) -> Self {
        match entry {
            PendingRelationalWrite::Bound(bound) => Self::Bound(bound),
            PendingRelationalWrite::Write(write) => Self::Owned(write),
        }
    }
}
