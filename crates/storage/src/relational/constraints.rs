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

/// Exact persistent-index lookup used while staging authoritative relational
/// constraints. Implementations must represent one immutable visibility epoch,
/// emit ordered and duplicate-free primary keys, stop when the visitor returns
/// `false`, and fail closed on errors.
pub trait RelationalConstraintIndex {
    fn visit_exact_primary_keys(
        &self,
        table: &str,
        index: &str,
        key: &RelationalKey,
        visit: &mut dyn FnMut(&RelationalKey) -> bool,
    ) -> Result<(), RelationalError>;
}

type ConstraintOverlayPostings = BTreeMap<RelationalKey, RelationalIndexChangeKind>;
type ConstraintIndexOverlay = BTreeMap<RelationalKey, ConstraintOverlayPostings>;
type ConstraintTableOverlay = BTreeMap<String, ConstraintIndexOverlay>;

struct TransactionConstraintOverlay {
    postings: BTreeMap<String, ConstraintTableOverlay>,
    deleted_keys: BTreeMap<String, BTreeMap<String, BTreeSet<RelationalKey>>>,
}

/// Returns `(logical_columns, included_columns)` for `index_name` matching
/// `RelationalTableSchema::required_index_definitions()` without cloning the
/// table's index, constraint, or predicate definitions.
fn index_key_widths(schema: &RelationalTableSchema, index_name: &str) -> Option<(usize, usize)> {
    if !schema.primary_key.is_empty() && index_name == RELATIONAL_PRIMARY_INDEX_NAME {
        return Some((schema.primary_key.len(), 0));
    }
    if let Some(rest) = index_name.strip_prefix(RELATIONAL_UNIQUE_INDEX_PREFIX)
        && let Ok(ordinal) = rest.parse::<usize>()
        && relational_unique_index_name(ordinal) == index_name
        && let Some(columns) = schema.unique_constraints.get(ordinal)
    {
        return Some((columns.len(), 0));
    }
    if let Some(index) = schema.indexes.iter().find(|index| index.name == index_name) {
        return Some((index.columns.len(), index.included_columns.len()));
    }
    if let Some(rest) = index_name.strip_prefix(RELATIONAL_FOREIGN_KEY_INDEX_PREFIX)
        && let Ok(ordinal) = rest.parse::<usize>()
        && relational_foreign_key_index_name(ordinal) == index_name
        && let Some(foreign_key) = schema.foreign_keys.get(ordinal)
    {
        return Some((foreign_key.columns.len(), 0));
    }
    None
}

impl TransactionConstraintOverlay {
    fn new(
        state: &RelationalState,
        changes: &[RelationalIndexChange],
    ) -> Result<Self, RelationalError> {
        let mut postings = BTreeMap::<String, ConstraintTableOverlay>::new();
        let mut index_widths = std::collections::HashMap::<(&str, &str), (usize, usize)>::new();
        for change in changes {
            let (logical_len, included_len) = if let Some(&widths) =
                index_widths.get(&(change.table.as_str(), change.index.as_str()))
            {
                widths
            } else {
                let schema = state.table_schema(&change.table).ok_or_else(|| {
                    RelationalError::Corruption(format!(
                        "authoritative index change references unknown table {}",
                        change.table
                    ))
                })?;
                let widths = index_key_widths(schema, &change.index).ok_or_else(|| {
                    RelationalError::Corruption(format!(
                        "authoritative index change references unknown index {}.{}",
                        change.table, change.index
                    ))
                })?;
                index_widths.insert((change.table.as_str(), change.index.as_str()), widths);
                widths
            };
            if change.index_key.0.len() != logical_len.saturating_add(included_len) {
                return Err(RelationalError::Corruption(format!(
                    "authoritative index change {}.{} has an invalid physical key width",
                    change.table, change.index
                )));
            }
            let logical_key = RelationalKey(change.index_key.0[..logical_len].to_vec());
            let table_overlay = match postings.get_mut(&change.table) {
                Some(overlay) => overlay,
                None => postings.entry(change.table.clone()).or_default(),
            };
            let index_overlay = match table_overlay.get_mut(&change.index) {
                Some(overlay) => overlay,
                None => table_overlay.entry(change.index.clone()).or_default(),
            };
            let logical_postings = index_overlay.entry(logical_key).or_default();
            match logical_postings.entry(change.primary_key.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(change.kind);
                }
                std::collections::btree_map::Entry::Occupied(entry)
                    if included_len > 0
                        && *entry.get() == RelationalIndexChangeKind::Delete
                        && change.kind == RelationalIndexChangeKind::Insert =>
                {
                    // A payload-only update replaces the physical covering
                    // key, but leaves the logical posting visible. Constraint
                    // validation operates on logical keys, so the captured
                    // delete/insert pair has no net effect here.
                    entry.remove();
                }
                std::collections::btree_map::Entry::Occupied(_) => {
                    return Err(RelationalError::Corruption(format!(
                        "authoritative transaction overlay contains duplicate changes for {}.{}",
                        change.table, change.index
                    )));
                }
            }
        }
        let mut deleted_keys = BTreeMap::<String, BTreeMap<String, BTreeSet<RelationalKey>>>::new();
        for (table, indexes) in &postings {
            let mut deleted_indexes = BTreeMap::<String, BTreeSet<RelationalKey>>::new();
            for (index, keys) in indexes {
                let mut deleted_index_keys = BTreeSet::new();
                for (key, primary_keys) in keys {
                    if primary_keys
                        .values()
                        .any(|kind| *kind == RelationalIndexChangeKind::Delete)
                    {
                        deleted_index_keys.insert(key.clone());
                    }
                }
                if !deleted_index_keys.is_empty() {
                    deleted_indexes.insert(index.clone(), deleted_index_keys);
                }
            }
            if !deleted_indexes.is_empty() {
                deleted_keys.insert(table.clone(), deleted_indexes);
            }
        }
        Ok(Self {
            postings,
            deleted_keys,
        })
    }

    fn postings(
        &self,
        table: &str,
        index: &str,
        key: &RelationalKey,
    ) -> Option<&ConstraintOverlayPostings> {
        self.postings.get(table)?.get(index)?.get(key)
    }

    fn deleted_keys(&self, table: &str, index: &str) -> Option<&BTreeSet<RelationalKey>> {
        self.deleted_keys.get(table)?.get(index)
    }
}

pub(super) fn authoritative_conflict_primary_key(
    state: &RelationalState,
    table: &str,
    definition: &RelationalIndexDefinition,
    conflict_columns: &[String],
    conflict_key: &RelationalKey,
    changed_keys: &BTreeSet<RelationalKey>,
    context: RelationalConflictProbeContext<'_>,
) -> Result<Option<RelationalKey>, RelationalError> {
    let constraint_index = context
        .constraint_index
        .expect("authoritative conflict probe");
    let positions = column_positions_with_allocations(
        state.table_schema(table).expect("validated table"),
        conflict_columns,
        context.allocations,
    )?;
    let mut candidates = BTreeSet::new();
    let mut previous = None;
    let mut traversal_error = None;
    constraint_index.visit_exact_primary_keys(
        table,
        &definition.name,
        conflict_key,
        &mut |primary_key| {
            if previous
                .as_ref()
                .is_some_and(|previous| previous >= primary_key)
            {
                traversal_error = Some(RelationalError::Corruption(format!(
                    "authoritative index {table}.{} returned unordered or duplicate primary keys",
                    definition.name
                )));
                return false;
            }
            previous = match clone_key_with_allocations(primary_key, context.allocations) {
                Ok(key) => Some(key),
                Err(error) => {
                    traversal_error = Some(error);
                    return false;
                }
            };
            match state.row(table, primary_key) {
                Some(row) if row_matches_key(row, &positions, conflict_key) => {
                    if let Err(error) = insert_changed_key_with_allocations(
                        &mut candidates,
                        primary_key,
                        context.allocations,
                    ) {
                        traversal_error = Some(error);
                        return false;
                    }
                }
                Some(_) | None if !changed_keys.contains(primary_key) => {
                    traversal_error = Some(RelationalError::Corruption(format!(
                        "authoritative index {table}.{} returned a stale primary key",
                        definition.name
                    )));
                    return false;
                }
                Some(_) | None => {}
            }
            candidates.len() < 2
        },
    )?;
    if let Some(error) = traversal_error {
        return Err(error);
    }
    if candidates.len() > 1 {
        return Err(RelationalError::Corruption(format!(
            "authoritative unique index {} on table {table} has multiple visible rows",
            definition.name
        )));
    }
    Ok(candidates.into_iter().next())
}

pub(super) fn validate_authoritative_constraints(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    changes: &[RelationalIndexChange],
    constraint_index: &dyn RelationalConstraintIndex,
) -> Result<(), RelationalError> {
    let transaction_overlay = TransactionConstraintOverlay::new(next, changes)?;
    for (table, indexes) in &transaction_overlay.postings {
        let schema = next.schemas.get(table).ok_or_else(|| {
            RelationalError::Corruption(format!(
                "authoritative index change references unknown table {table}"
            ))
        })?;
        // Search index relations are engine-derived with no unique constraints
        // or foreign keys; primary-key uniqueness is upheld by construction.
        if schema.search_index().is_some() {
            continue;
        }
        let definitions = schema.required_index_definitions();
        for (index, keys) in indexes {
            let definition = definitions
                .iter()
                .find(|definition| definition.name == **index)
                .ok_or_else(|| {
                    RelationalError::Corruption(format!(
                        "authoritative index change references unknown index {table}.{index}"
                    ))
                })?;
            if definition.role.is_unique() {
                for key in keys.keys() {
                    let postings = bounded_authoritative_postings_after_changes(
                        constraint_index,
                        table,
                        index,
                        key,
                        &transaction_overlay,
                        2,
                    )?;
                    if postings.len() > 1 {
                        return Err(RelationalError::Constraint(format!(
                            "unique index {index} on table {table} has a duplicate key"
                        )));
                    }
                    validate_authoritative_postings(
                        next,
                        table,
                        &definition.columns,
                        key,
                        &postings,
                    )?;
                }
            }
        }
    }
    validate_authoritative_foreign_keys(
        previous,
        next,
        changed_keys,
        &transaction_overlay,
        constraint_index,
    )
}

fn validate_authoritative_foreign_keys(
    previous: &RelationalState,
    next: &RelationalState,
    changed_keys: &BTreeMap<String, BTreeSet<RelationalKey>>,
    transaction_overlay: &TransactionConstraintOverlay,
    constraint_index: &dyn RelationalConstraintIndex,
) -> Result<(), RelationalError> {
    for schema in next.table_schemas() {
        let Some(segment) = next.segments.get(schema.name.as_str()) else {
            continue;
        };
        for (ordinal, foreign_key) in schema.foreign_keys.iter().enumerate() {
            let local_positions = column_positions(schema, &foreign_key.columns)?;
            let referenced_schema =
                next.schemas
                    .get(&foreign_key.referenced_table)
                    .ok_or_else(|| {
                        RelationalError::Schema(format!(
                            "foreign key references unknown table {}",
                            foreign_key.referenced_table
                        ))
                    })?;
            let referenced_positions =
                column_positions(referenced_schema, &foreign_key.referenced_columns)?;
            validate_foreign_key_shape(
                &schema.name,
                schema,
                foreign_key,
                referenced_schema,
                &local_positions,
                &referenced_positions,
            )?;
            let referenced_definition = referenced_schema
                .unique_index_definition(&foreign_key.referenced_columns)
                .expect("validated foreign key target is unique");

            if let Some(local_changes) = changed_keys.get(&schema.name) {
                let mut target_keys = BTreeSet::new();
                for primary_key in local_changes {
                    let Some(row) = segment.rows.get(primary_key) else {
                        continue;
                    };
                    // Row-change capture and sparse constraint probing skip keys whose
                    // net row value did not change across the transaction; skip them
                    // here as well so sparse staging never probes an unhydrated parent.
                    if previous.row(&schema.name, primary_key) == Some(row) {
                        continue;
                    }
                    let key = row_key(row, &local_positions);
                    if key_contains_null(&key) {
                        continue;
                    }
                    target_keys.insert(key);
                }
                for key in target_keys {
                    let targets = bounded_authoritative_postings_after_changes(
                        constraint_index,
                        &foreign_key.referenced_table,
                        &referenced_definition.name,
                        &key,
                        transaction_overlay,
                        2,
                    )?;
                    if targets.len() > 1 {
                        return Err(RelationalError::Corruption(format!(
                            "authoritative foreign-key target index {}.{} has multiple visible rows",
                            foreign_key.referenced_table, referenced_definition.name
                        )));
                    }
                    if targets.is_empty() {
                        return Err(RelationalError::Constraint(format!(
                            "foreign key from {} to {} has no visible target",
                            schema.name, foreign_key.referenced_table
                        )));
                    }
                    validate_authoritative_postings(
                        next,
                        &foreign_key.referenced_table,
                        &referenced_definition.columns,
                        &key,
                        &targets,
                    )?;
                }
            }

            let local_index = relational_foreign_key_index_name(ordinal);
            let Some(removed_targets) = transaction_overlay
                .deleted_keys(&foreign_key.referenced_table, &referenced_definition.name)
            else {
                continue;
            };
            for target in removed_targets {
                if !bounded_authoritative_postings_after_changes(
                    constraint_index,
                    &foreign_key.referenced_table,
                    &referenced_definition.name,
                    target,
                    transaction_overlay,
                    1,
                )?
                .is_empty()
                {
                    continue;
                }
                if !bounded_authoritative_postings_after_changes(
                    constraint_index,
                    &schema.name,
                    &local_index,
                    target,
                    transaction_overlay,
                    1,
                )?
                .is_empty()
                {
                    return Err(RelationalError::Constraint(format!(
                        "foreign key from {} to {} prevents removing a visible target",
                        schema.name, foreign_key.referenced_table
                    )));
                }
            }
        }
    }
    Ok(())
}

fn bounded_authoritative_postings_after_changes(
    constraint_index: &dyn RelationalConstraintIndex,
    table: &str,
    index: &str,
    key: &RelationalKey,
    transaction_overlay: &TransactionConstraintOverlay,
    max_results: usize,
) -> Result<BTreeSet<RelationalKey>, RelationalError> {
    debug_assert!(max_results > 0);
    let empty_overlay = BTreeMap::new();
    let mut overlay = transaction_overlay
        .postings(table, index, key)
        .unwrap_or(&empty_overlay)
        .iter()
        .peekable();
    let mut postings = BTreeSet::new();
    let mut previous = None;
    let mut traversal_error = None;
    let mut stopped_early = false;
    constraint_index.visit_exact_primary_keys(table, index, key, &mut |primary_key| {
        if previous
            .as_ref()
            .is_some_and(|previous| previous >= primary_key)
        {
            traversal_error = Some(RelationalError::Corruption(format!(
                "authoritative index {table}.{index} returned unordered or duplicate primary keys"
            )));
            return false;
        }
        previous = Some(primary_key.clone());
        while let Some((overlay_primary_key, kind)) = overlay.peek().copied() {
            match (*overlay_primary_key).cmp(primary_key) {
                Ordering::Less => {
                    overlay.next();
                    match kind {
                        RelationalIndexChangeKind::Delete => {
                            traversal_error = Some(RelationalError::Corruption(format!(
                                "authoritative index {table}.{index} omitted a deleted posting"
                            )));
                            return false;
                        }
                        RelationalIndexChangeKind::Insert => {
                            postings.insert((*overlay_primary_key).clone());
                            if postings.len() >= max_results {
                                stopped_early = true;
                                return false;
                            }
                        }
                    }
                }
                Ordering::Equal => {
                    overlay.next();
                    return match kind {
                        RelationalIndexChangeKind::Delete => true,
                        RelationalIndexChangeKind::Insert => {
                            traversal_error = Some(RelationalError::Corruption(format!(
                                "authoritative transaction overlay inserts an existing posting for {table}.{index}"
                            )));
                            false
                        }
                    };
                }
                Ordering::Greater => break,
            }
        }
        postings.insert(primary_key.clone());
        if postings.len() >= max_results {
            stopped_early = true;
            return false;
        }
        true
    })?;
    if let Some(error) = traversal_error {
        return Err(error);
    }
    if stopped_early {
        return Ok(postings);
    }
    for (primary_key, kind) in overlay {
        match kind {
            RelationalIndexChangeKind::Delete => {
                return Err(RelationalError::Corruption(format!(
                    "authoritative index {table}.{index} omitted a deleted posting"
                )));
            }
            RelationalIndexChangeKind::Insert => {
                postings.insert((*primary_key).clone());
                if postings.len() >= max_results {
                    break;
                }
            }
        }
    }
    Ok(postings)
}

fn validate_authoritative_postings(
    state: &RelationalState,
    table: &str,
    columns: &[String],
    expected_key: &RelationalKey,
    postings: &BTreeSet<RelationalKey>,
) -> Result<(), RelationalError> {
    let schema = state
        .schemas
        .get(table)
        .ok_or_else(|| RelationalError::Corruption(format!("unknown indexed table {table}")))?;
    let positions = column_positions(schema, columns)?;
    for primary_key in postings {
        let row = state.row(table, primary_key).ok_or_else(|| {
            RelationalError::Corruption(format!(
                "authoritative index posting for {table} references a missing row"
            ))
        })?;
        if row_key(row, &positions) != *expected_key {
            return Err(RelationalError::Corruption(format!(
                "authoritative index posting for {table} references a row with a different key"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constraint_overlay_matches_index_widths_and_tracks_deletes() {
        let mut state = RelationalState::default();
        let schema = RelationalTableSchema {
            name: "items".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "tenant".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "code".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "payload".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: vec![vec!["tenant".to_string(), "code".to_string()]],
            foreign_keys: vec![RelationalForeignKeySchema {
                columns: vec!["tenant".to_string()],
                referenced_table: "tenants".to_string(),
                referenced_columns: vec!["id".to_string()],
                on_delete: RelationalReferentialAction::Restrict,
                on_update: RelationalReferentialAction::Restrict,
            }],
            indexes: vec![RelationalIndexSchema {
                name: "idx_code_cover".to_string(),
                columns: vec!["code".to_string()],
                included_columns: vec!["payload".to_string()],
                unique: false,
                predicate: None,
            }],
            materialized_view: None,
        };
        for def in schema.required_index_definitions() {
            assert_eq!(
                index_key_widths(&schema, &def.name),
                Some((def.columns.len(), def.included_columns.len()))
            );
        }
        assert_eq!(
            index_key_widths(&schema, &format!("{RELATIONAL_UNIQUE_INDEX_PREFIX}00")),
            None
        );
        assert_eq!(
            index_key_widths(&schema, &format!("{RELATIONAL_FOREIGN_KEY_INDEX_PREFIX}+0")),
            None
        );
        assert_eq!(index_key_widths(&schema, "missing"), None);

        state.schemas.insert(
            "items".to_string(),
            Arc::new(RelationalSchemaData::from(schema)),
        );

        let pk1 = RelationalKey(vec![RelationalValue::BigInt(1)]);
        let pk2 = RelationalKey(vec![RelationalValue::BigInt(2)]);
        let changes = vec![
            // Covering delete+insert on the same logical key cancel out.
            RelationalIndexChange {
                table: "items".to_string(),
                index: "idx_code_cover".to_string(),
                index_key: RelationalKey(vec![
                    RelationalValue::Text("c-1".to_string()),
                    RelationalValue::Text("old".to_string()),
                ]),
                primary_key: pk1.clone(),
                kind: RelationalIndexChangeKind::Delete,
            },
            RelationalIndexChange {
                table: "items".to_string(),
                index: "idx_code_cover".to_string(),
                index_key: RelationalKey(vec![
                    RelationalValue::Text("c-1".to_string()),
                    RelationalValue::Text("new".to_string()),
                ]),
                primary_key: pk1,
                kind: RelationalIndexChangeKind::Insert,
            },
            // Unpaired delete remains tracked in deleted_keys.
            RelationalIndexChange {
                table: "items".to_string(),
                index: "idx_code_cover".to_string(),
                index_key: RelationalKey(vec![
                    RelationalValue::Text("c-2".to_string()),
                    RelationalValue::Text("gone".to_string()),
                ]),
                primary_key: pk2,
                kind: RelationalIndexChangeKind::Delete,
            },
        ];

        let overlay = TransactionConstraintOverlay::new(&state, &changes).unwrap();
        let deleted = &overlay.deleted_keys["items"]["idx_code_cover"];
        assert_eq!(deleted.len(), 1);
        assert!(deleted.contains(&RelationalKey(vec![RelationalValue::Text(
            "c-2".to_string()
        )])));
    }
}
