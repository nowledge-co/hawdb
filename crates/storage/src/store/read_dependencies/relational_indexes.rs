// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Reuse complete staged captures, not WAL destination guesses. Index membership
//! alone omits payload-only updates; new row capture closes that gap.
use super::*;
use crate::relational::{
    RelationalIndexChangeCapture, RelationalRowChangeCapture, RelationalState, RelationalValue,
};
use crate::version::{
    relational_index_prefix_read_key, relational_index_prefix_read_key_bytes, PrimaryPrefixScope,
};

impl GraphStore {
    // Membership is the cheap common-case check. When it changes, only a
    // mutation at or before the selected key can change the ordered result.
    // The outer validator still checks schema, database and summary barriers.
    pub(super) fn validate_first_key(
        &self,
        epoch: u64,
        table: &str,
        prefix: &crate::relational::RelationalKey,
        first: i64,
        remaining: &mut usize,
    ) -> std::result::Result<(), GraphReadDependencyError> {
        let membership = VersionKey::ReadRelationalPrimaryPrefix {
            table: table.to_owned(),
            prefix: prefix.clone(),
            scope: PrimaryPrefixScope::Membership,
        };
        let Some(stamp) = self
            .version_index
            .stamp(&membership)
            .filter(|s| s.commit_epoch > epoch)
        else {
            return Ok(());
        };
        let changed = || {
            GraphReadDependencyError::Conflict(VersionConflict {
                key: membership,
                committed_epoch: stamp.commit_epoch,
            })
        };
        if self.version_index.history_reclaimed_after(epoch) || *remaining == 0 {
            return Err(changed());
        }
        let table: Arc<str> = Arc::from(table);
        let lower = VersionKey::RelationalRow {
            table: Arc::clone(&table),
            primary_key: prefix.clone(),
        };
        let mut end = prefix.clone();
        end.0.push(RelationalValue::BigInt(first));
        let upper = VersionKey::RelationalRow {
            table,
            primary_key: end,
        };
        // Include tombstones, even if the prefix looks unchanged after ABA.
        // Exhaustion restores the original whole-prefix conflict.
        for (_, row) in self.version_index.stamps_in_range(&lower, &upper) {
            if *remaining == 0 || row.commit_epoch > epoch {
                return Err(changed());
            }
            *remaining -= 1;
        }
        Ok(())
    }
}

const MAX_WORK: usize = 65536;
const MAX_METADATA_BYTES: usize = 64 * 1024;

struct Budget {
    work: usize,
    bytes: usize,
}
impl Budget {
    fn visit(&mut self) -> bool {
        self.work += 1;
        self.work <= MAX_WORK
    }
    // Emit at most one summary per point. A missing preimage, membership
    // change or multiple changed fields invalidates all projections.
    fn point_column(
        &mut self,
        before: &RelationalState,
        change: &crate::relational::RelationalRowChange,
        stamps: &mut VersionWriteSet,
    ) -> Result<bool> {
        let [RelationalValue::BigInt(key)] = change.primary_key.0.as_slice() else {
            return Ok(true);
        };
        let Some(schema) = before.table_schema(&change.table) else {
            return Ok(false);
        };
        if schema.columns.len() > crate::version::MAX_POINT_COLUMNS {
            return Ok(true);
        }
        let mut column = None;
        if let Some(after) = &change.row
            && before.materialized_rows_resident()
            && let Some(old) = before.row(&change.table, &change.primary_key)
            && old.values().len() == schema.columns.len()
            && after.values().len() == schema.columns.len()
        {
            for (index, field) in schema.columns.iter().enumerate() {
                if !self.visit() {
                    return Ok(false);
                }
                if field.scalar_type == crate::relational::RelationalScalarType::BigInt
                    && old.values()[index] != after.values()[index]
                {
                    if column.is_some() {
                        column = None;
                        break;
                    }
                    column = Some(index);
                }
            }
        }
        self.bytes = self
            .bytes
            .saturating_add(std::mem::size_of::<VersionKey>())
            .saturating_add(change.table.len());
        if self.bytes > MAX_METADATA_BYTES {
            return Ok(false);
        }
        record_stamp(
            stamps,
            VersionKey::ReadRelationalPointColumn {
                table: Arc::from(change.table.as_str()),
                key: *key,
                column,
            },
        )?;
        Ok(true)
    }

    fn primary_prefixes(
        &mut self,
        before: &RelationalState,
        change: &crate::relational::RelationalRowChange,
        stamps: &mut VersionWriteSet,
    ) -> Result<bool> {
        let key = &change.primary_key;
        if !(2..=32).contains(&key.0.len()) {
            return Ok(true);
        }
        // Compare with the committed source, never with the staged row.
        // A detached source cannot prove presence. Invalidate conservatively.
        let membership_changed = change.row.is_none()
            || !before.materialized_rows_resident()
            || before.row(&change.table, key).is_none();
        for end in 1..key.0.len() {
            let values = &key.0[..end];
            if !self.visit() || matches!(values[end - 1], RelationalValue::Overflow(_)) {
                return Ok(false);
            }
            // Admission is monotonic with prefix length and shared with
            // the reader. No longer tuple can be observed beyond this point.
            let Some(bytes) =
                relational_index_prefix_read_key_bytes(&change.table, "", values.iter())
            else {
                break;
            };
            for scope in [PrimaryPrefixScope::Rows, PrimaryPrefixScope::Membership] {
                if scope == PrimaryPrefixScope::Membership && !membership_changed {
                    continue;
                }
                let stamp = VersionKey::ReadRelationalPrimaryPrefix {
                    table: change.table.clone(),
                    prefix: crate::relational::RelationalKey(values.to_vec()),
                    scope,
                };
                if stamps.contains_key(&stamp) {
                    continue;
                }
                self.bytes = self.bytes.saturating_add(bytes);
                if self.bytes > MAX_METADATA_BYTES {
                    return Ok(false);
                }
                record_stamp(stamps, stamp)?;
            }
        }
        Ok(true)
    }

    fn prefix<'a>(
        &mut self,
        table: &str,
        index: &str,
        values: impl Iterator<Item = &'a RelationalValue> + Clone,
        stamps: &mut VersionWriteSet,
    ) -> Result<bool> {
        if !self.visit() {
            return Ok(false);
        }
        // A reference's actual equality value is unknown, even when the SQL
        // collector can spell its small hydrated value. Refuse that inference.
        if values
            .clone()
            .any(|v| matches!(v, RelationalValue::Overflow(_)))
        {
            return Ok(false);
        }
        let Some(bytes) = relational_index_prefix_read_key_bytes(table, index, values.clone())
        else {
            // Equality collectors cannot admit this prefix, but an admitted
            // range can still contain it. Preserve a bounded per-index barrier
            // rather than silently omitting its membership/payload change.
            self.bytes = self.bytes.saturating_add(
                std::mem::size_of::<VersionKey>()
                    .saturating_add(table.len())
                    .saturating_add(index.len()),
            );
            if self.bytes > MAX_METADATA_BYTES {
                return Ok(false);
            }
            record_stamp(
                stamps,
                VersionKey::ReadRelationalIndexPrefix {
                    table: table.into(),
                    index: index.into(),
                    prefix: crate::relational::RelationalKey(Vec::new()),
                },
            )?;
            return Ok(true);
        };
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes > MAX_METADATA_BYTES {
            return Ok(false);
        }
        record_stamp(
            stamps,
            relational_index_prefix_read_key(table, index, values)
                .expect("preflighted index prefix"),
        )?;
        Ok(true)
    }
}
impl GraphStore {
    pub(in crate::store) fn extend_relational_read_invalidation_stamps(
        &self,
        state: Option<&RelationalState>,
        indexes: Option<&RelationalIndexChangeCapture>,
        rows: Option<&RelationalRowChangeCapture>,
        stamps: &mut VersionWriteSet,
    ) -> Result<()> {
        if !self.tracks_read_dependencies()
            || state.is_none()
            || stamps.contains_key(&VersionKey::Database)
        {
            return Ok(());
        }
        let state = state.expect("checked staged state");
        let (
            Some(RelationalIndexChangeCapture::Captured {
                changes: indexes, ..
            }),
            Some(RelationalRowChangeCapture::Captured { changes: rows, .. }),
        ) = (indexes, rows)
        else {
            return record_stamp(stamps, VersionKey::ReadBarrier);
        };
        let mut budget = Budget { work: 0, bytes: 0 };
        for change in indexes {
            if !budget.visit() {
                return record_stamp(stamps, VersionKey::ReadBarrier);
            }
            let Some(schema) = state.table_schema(&change.table) else {
                return record_stamp(stamps, VersionKey::ReadBarrier);
            };
            // Constraint-support and primary indexes are not this read family.
            for index in &schema.indexes {
                if !budget.visit() {
                    return record_stamp(stamps, VersionKey::ReadBarrier);
                }
                if index.name != change.index {
                    continue;
                }
                let Some(physical_width) = index
                    .columns
                    .len()
                    .checked_add(index.included_columns.len())
                else {
                    return record_stamp(stamps, VersionKey::ReadBarrier);
                };
                if change.index_key.0.len() != physical_width || index.columns.len() > 32 {
                    return record_stamp(stamps, VersionKey::ReadBarrier);
                }
                // INCLUDE values are a physical leaf-key suffix, not part of
                // the index's searchable key space.  A payload-only update
                // still invalidates every logical key prefix through its
                // delete/insert capture, but must never publish a read token
                // whose prefix includes payload bytes.
                for end in 1..=index.columns.len() {
                    if !budget.prefix(
                        &change.table,
                        &index.name,
                        change.index_key.0[..end].iter(),
                        stamps,
                    )? {
                        return record_stamp(stamps, VersionKey::ReadBarrier);
                    }
                }
            }
        }
        let mut previous_table = None;
        for change in rows {
            if !budget.visit() {
                return record_stamp(stamps, VersionKey::ReadBarrier);
            }
            // Row capture includes tombstones. Stamp before skipping their
            // absent payload; index membership alone misses payload-only writes.
            // Only the last borrowed name is retained. Sorted/repeated rows
            // avoid another clone, but correctness does not require sorting.
            if previous_table != Some(change.table.as_str()) {
                budget.bytes = budget.bytes.saturating_add(
                    std::mem::size_of::<VersionKey>().saturating_add(change.table.len()),
                );
                if budget.bytes > MAX_METADATA_BYTES {
                    return record_stamp(stamps, VersionKey::ReadBarrier);
                }
                record_stamp(
                    stamps,
                    VersionKey::ReadRelationalTableDomain(change.table.clone()),
                )?;
                previous_table = Some(change.table.as_str());
            }
            if !budget.point_column(&self.relational_state, change, stamps)?
                || !budget.primary_prefixes(&self.relational_state, change, stamps)?
            {
                return record_stamp(stamps, VersionKey::ReadBarrier);
            }
            let Some(row) = &change.row else {
                continue;
            };
            let Some(schema) = state.table_schema(&change.table) else {
                return record_stamp(stamps, VersionKey::ReadBarrier);
            };
            for index in &schema.indexes {
                if !budget.visit() || index.columns.len() > 32 {
                    return record_stamp(stamps, VersionKey::ReadBarrier);
                }
                // Fixed borrowed directory; never clone unused body values.
                let mut prefix = [None; 32];
                for (ordinal, name) in index.columns.iter().enumerate() {
                    if !budget.visit() {
                        return record_stamp(stamps, VersionKey::ReadBarrier);
                    }
                    let mut position = None;
                    for (candidate, column) in schema.columns.iter().enumerate() {
                        if !budget.visit() {
                            return record_stamp(stamps, VersionKey::ReadBarrier);
                        }
                        if &column.name == name {
                            position = Some(candidate);
                            break;
                        }
                    }
                    let Some(position) = position else {
                        return record_stamp(stamps, VersionKey::ReadBarrier);
                    };
                    let Some(value) = row.values().get(position) else {
                        return record_stamp(stamps, VersionKey::ReadBarrier);
                    };
                    prefix[ordinal] = Some(value);
                }
                for end in 1..=index.columns.len() {
                    if !budget.prefix(
                        &change.table,
                        &index.name,
                        prefix[..end].iter().flatten().copied(),
                        stamps,
                    )? {
                        return record_stamp(stamps, VersionKey::ReadBarrier);
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutation::MutationLimits;
    use crate::relational::{
        RelationalColumnSchema, RelationalIndexSchema, RelationalInsertMode, RelationalKey,
        RelationalRow, RelationalScalarType, RelationalTableSchema, RelationalTransaction,
        RelationalWrite,
    };
    #[test]
    fn first_key_bounds_share_work_and_fall_back_on_exhaustion() {
        let mut store = GraphStore::default();
        let prefix = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let row = |suffix| VersionKey::RelationalRow {
            table: Arc::from("orders"),
            primary_key: RelationalKey(vec![
                RelationalValue::BigInt(1),
                RelationalValue::BigInt(suffix),
            ]),
        };
        let mut stamps = VersionWriteSet::default();
        stamps.record_tombstone(row(3)).unwrap();
        stamps.record_live(row(8)).unwrap();
        store.version_index = store.version_index.stage(&stamps, 1).unwrap();
        let mut appended = VersionWriteSet::default();
        appended.record_live(row(10)).unwrap();
        appended
            .record_live(VersionKey::ReadRelationalPrimaryPrefix {
                table: "orders".into(),
                prefix: prefix.clone(),
                scope: PrimaryPrefixScope::Membership,
            })
            .unwrap();
        store.version_index = store.version_index.stage(&appended, 2).unwrap();
        let mut remaining = 3;
        store
            .validate_first_key(1, "orders", &prefix, 8, &mut remaining)
            .unwrap();
        assert_eq!(remaining, 1);
        assert!(matches!(
            store.validate_first_key(1, "orders", &prefix, 8, &mut remaining),
            Err(GraphReadDependencyError::Conflict(_))
        ));
        assert_eq!(remaining, 0);
    }

    #[test]
    fn repeated_primary_prefixes_share_budget_and_exhaustion_is_reported() {
        let before = RelationalState::default();
        let mut change = crate::relational::RelationalRowChange {
            table: "district".into(),
            primary_key: RelationalKey(vec![
                RelationalValue::BigInt(1),
                RelationalValue::BigInt(1),
            ]),
            row: None,
        };
        let mut stamps = VersionWriteSet::default();
        let mut budget = Budget { work: 0, bytes: 0 };
        assert!(budget
            .primary_prefixes(&before, &change, &mut stamps)
            .unwrap());
        let used = budget.bytes;
        assert!(used > 0);
        change.primary_key.0[1] = RelationalValue::BigInt(2);
        assert!(budget
            .primary_prefixes(&before, &change, &mut stamps)
            .unwrap());
        assert_eq!(budget.bytes, used);
        assert_eq!(stamps.iter().count(), 2);
        budget.bytes = MAX_METADATA_BYTES;
        change.primary_key.0[0] = RelationalValue::BigInt(2);
        assert!(!budget
            .primary_prefixes(&before, &change, &mut stamps)
            .unwrap());
    }

    fn setup_with_included_columns(
        store: &mut GraphStore,
        catalog: &mut Catalog,
        included_columns: Vec<String>,
    ) {
        store
            .commit_relational_transaction(
                catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                        materialized_view: None,
                        name: "rows".into(),
                        columns: vec![
                            RelationalColumnSchema {
                                name: "id".into(),
                                scalar_type: RelationalScalarType::BigInt,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "group".into(),
                                scalar_type: RelationalScalarType::Text,
                                nullable: false,
                                default: None,
                            },
                            RelationalColumnSchema {
                                name: "body".into(),
                                scalar_type: RelationalScalarType::Text,
                                nullable: false,
                                default: None,
                            },
                        ],
                        primary_key: vec!["id".into()],
                        unique_constraints: vec![],
                        foreign_keys: vec![],
                        indexes: vec![RelationalIndexSchema {
                            name: "group_index".into(),
                            columns: vec!["group".into(), "id".into()],
                            included_columns,
                            unique: false,
                            predicate: None,
                        }],
                    })],
                },
            )
            .unwrap();
    }
    fn setup(store: &mut GraphStore, catalog: &mut Catalog) {
        setup_with_included_columns(store, catalog, Vec::new());
    }
    fn insert(ids: impl Iterator<Item = i64>, group: &str) -> RelationalTransaction {
        RelationalTransaction {
            writes: vec![RelationalWrite::Insert {
                table: "rows".into(),
                rows: ids
                    .map(|id| {
                        RelationalRow::new(vec![
                            RelationalValue::BigInt(id),
                            RelationalValue::Text(group.into()),
                            RelationalValue::Text("body".into()),
                        ])
                    })
                    .collect(),
                mode: RelationalInsertMode::Error,
            }],
        }
    }
    fn capture(store: &GraphStore, group: &str) -> GraphReadDependencies {
        let mut read = store.capture_read_dependencies(32, 8192).unwrap();
        read.record(
            relational_index_prefix_read_key(
                "rows",
                "group_index",
                [RelationalValue::Text(group.into())].iter(),
            )
            .unwrap(),
        )
        .unwrap();
        read
    }
    #[test]
    fn same_prefix_disjoint_writers_commit_without_shared_writer_intents() {
        let mut store = GraphStore::default();
        let mut catalog = Catalog::default();
        setup(&mut store, &mut catalog);
        let mut table = store.capture_read_dependencies(32, 8192).unwrap();
        table
            .record(VersionKey::ReadRelationalTableDomain("rows".into()))
            .unwrap();
        let matching = capture(&store, "g");
        let absent = capture(&store, "elsewhere");
        let first = store.begin_mutation_transaction(&catalog);
        let second = store.begin_mutation_transaction(&catalog);
        for (transaction, id) in [(first, 1), (second, 2)] {
            store
                .commit_mutation_transaction_and_relational(
                    &mut catalog,
                    transaction,
                    insert(std::iter::once(id), "g"),
                    MutationLimits::default(),
                )
                .unwrap();
        }
        assert_eq!(store.relational_state.row_count("rows"), 2);
        assert!(matches!(
            store.validate_read_dependencies(&matching),
            Err(GraphReadDependencyError::Conflict(VersionConflict {
                key: VersionKey::ReadRelationalIndexPrefix { .. },
                ..
            }))
        ));
        assert!(matches!(
            store.validate_read_dependencies(&table),
            Err(GraphReadDependencyError::Conflict(VersionConflict {
                key: VersionKey::ReadRelationalTableDomain(_),
                ..
            }))
        ));
        store.validate_read_dependencies(&absent).unwrap();
    }
    #[test]
    fn covering_payload_suffix_is_not_published_as_a_searchable_read_prefix() {
        let mut store = GraphStore::default();
        let mut catalog = Catalog::default();
        setup_with_included_columns(&mut store, &mut catalog, vec!["body".into()]);
        let logical = relational_index_prefix_read_key(
            "rows",
            "group_index",
            [
                RelationalValue::Text("g".into()),
                RelationalValue::BigInt(1),
            ]
            .iter(),
        )
        .unwrap();
        let payload = crate::relational::encode_relational_row_payload(&RelationalRow::new(vec![
            RelationalValue::Text("body".into()),
        ]))
        .unwrap();
        let physical = relational_index_prefix_read_key(
            "rows",
            "group_index",
            [
                RelationalValue::Text("g".into()),
                RelationalValue::BigInt(1),
                RelationalValue::Bytea(payload),
            ]
            .iter(),
        )
        .unwrap();
        let _read = capture(&store, "g");

        store
            .commit_relational_transaction(&mut catalog, insert(std::iter::once(1), "g"))
            .unwrap();

        assert!(store.version_index.stamp(&logical).is_some());
        assert!(store.version_index.stamp(&physical).is_none());
    }
    #[test]
    fn summary_admission_falls_back_without_invalidating_unrelated_point_tokens() {
        let mut store = GraphStore::default();
        let mut catalog = Catalog::default();
        setup(&mut store, &mut catalog);
        let mut table = store.capture_read_dependencies(32, 8192).unwrap();
        table
            .record(VersionKey::ReadRelationalTableDomain("rows".into()))
            .unwrap();
        let domain = capture(&store, "g");
        let mut point = store.capture_read_dependencies(32, 8192).unwrap();
        point
            .record(VersionKey::RelationalRow {
                table: "rows".into(),
                primary_key: RelationalKey(vec![RelationalValue::BigInt(0)]),
            })
            .unwrap();
        store
            .commit_relational_transaction(&mut catalog, insert(1..=1000, "other"))
            .unwrap();
        assert_eq!(store.relational_state.row_count("rows"), 1000);
        assert!(matches!(
            store.validate_read_dependencies(&domain),
            Err(GraphReadDependencyError::Conflict(VersionConflict {
                key: VersionKey::ReadBarrier,
                ..
            }))
        ));
        assert!(matches!(
            store.validate_read_dependencies(&table),
            Err(GraphReadDependencyError::Conflict(VersionConflict {
                key: VersionKey::ReadBarrier,
                ..
            }))
        ));
        store.validate_read_dependencies(&point).unwrap();
    }
    #[test]
    fn failed_wal_never_installs_live_prefix_summaries() {
        use crate::store::{set_wal_append_failpoint, WalAppendFailure};
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for failure in [
            WalAppendFailure::PartialWrite,
            WalAppendFailure::Rollback,
            WalAppendFailure::Sync,
        ] {
            let path = std::env::temp_dir().join(format!(
                "hawdb-rel-prefix-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&path, &mut catalog).unwrap();
            setup(&mut store, &mut catalog);
            let read = capture(&store, "g");
            let epoch = store.commit_epoch();
            let key = relational_index_prefix_read_key(
                "rows",
                "group_index",
                [RelationalValue::Text("g".into())].iter(),
            )
            .unwrap();
            let table_key = VersionKey::ReadRelationalTableDomain("rows".into());
            let table_stamp = store.version_index.stamp(&table_key);
            let stamp = store.version_index.stamp(&key);
            set_wal_append_failpoint(failure);
            assert!(store
                .commit_relational_transaction(&mut catalog, insert(std::iter::once(1), "g"))
                .is_err());
            assert_eq!(store.commit_epoch(), epoch);
            assert_eq!(store.version_index.stamp(&key), stamp);
            assert_eq!(store.version_index.stamp(&table_key), table_stamp);
            assert_eq!(store.relational_state.row_count("rows"), 0);
            drop(read);
            drop(store);
            let mut catalog = Catalog::default();
            match GraphStore::open(&path, &mut catalog) {
                Ok(recovered) => {
                    let count = recovered.relational_state.row_count("rows");
                    assert!(count <= 1);
                    assert_eq!(recovered.commit_epoch(), epoch + count as u64);
                    if count == 1 {
                        assert_eq!(
                            recovered
                                .relational_state
                                .row("rows", &RelationalKey(vec![RelationalValue::BigInt(1)]))
                                .unwrap()
                                .values(),
                            &[
                                RelationalValue::BigInt(1),
                                RelationalValue::Text("g".into()),
                                RelationalValue::Text("body".into())
                            ]
                        );
                    }
                }
                Err(error) => {
                    assert!(failure == WalAppendFailure::Rollback);
                    assert!(error
                        .to_string()
                        .contains("strict WAL recovery rejected torn tail"));
                }
            }
            std::fs::remove_dir_all(path).unwrap();
        }
    }
}
