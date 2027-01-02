// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Merge resident scalar postings without retaining a result-sized ID set.

use super::*;
use crate::graph_index::{NodeIdPostingList, PropertyPostingIter};
use crate::read_view::{AdmittedVec, GraphReadAdmission, GraphReadAllocation};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

struct PostingCursor<'a> {
    head: NodeId,
    remaining: PropertyPostingIter<'a, NodeId>,
    _iter_memory: Option<Box<dyn GraphReadAllocation>>,
}

impl PartialEq for PostingCursor<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.head == other.head
    }
}
impl Eq for PostingCursor<'_> {}
impl PartialOrd for PostingCursor<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for PostingCursor<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.head.cmp(&other.head)
    }
}

fn work(admission: &ProjectionAdmission<'_>) -> Result<()> {
    admission.work.check_work_limit()?;
    admission
        .checkpoint()
        .and_then(|()| admission.charge_work(1))
        .map_err(canonical_segment_error)
}

fn advance(
    postings: &mut PropertyPostingIter<'_, NodeId>,
    admission: &ProjectionAdmission<'_>,
) -> Result<Option<NodeId>> {
    // Charge attempts, including end-of-list, before touching the iterator.
    work(admission)?;
    Ok(postings.next())
}

impl GraphStore {
    /// Optional admitted resident-index access. The caller must establish a
    /// complete scalar index in the same catalog snapshot. None acquires no
    /// ownership or consumer output and requests the ordinary scan fallback.
    #[doc(hidden)]
    pub fn visit_indexed_projected_nodes_by_property_admitted(
        &self,
        label: LabelId,
        property: &str,
        values: &[Value],
        properties: &BTreeSet<String>,
        admit: &mut GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<GraphScanControl>,
    ) -> Result<Option<GraphScanControl>> {
        // A sparse canonical overlay cannot prove complete resident postings.
        if self.canonical_base.is_some() {
            return Ok(None);
        }
        // Empty lookups still propagate a prior refusal on this task.
        admit.work().check_work_limit()?;
        for value in values {
            admit.checkpoint()?;
            if !matches!(
                value,
                Value::Null
                    | Value::Bool(_)
                    | Value::Int(_)
                    | Value::Float(_)
                    | Value::String(_)
                    | Value::Binary(_)
                    | Value::Uuid(_)
                    | Value::Date(_)
                    | Value::LocalTime(_)
                    | Value::LocalDateTime(_)
                    | Value::DateTime(_)
                    | Value::Duration(_)
            ) {
                return Ok(None);
            }
        }
        let admission = ProjectionAdmission::new(admit);
        let result =
            self.visit_indexed_projection(label, property, values, &admission, &mut |id| {
                let Some(node) = self.nodes.get(&id) else {
                    return Ok(GraphScanControl::Continue);
                };
                // Recheck visible membership before owning selected properties.
                if !node.labels.contains(&label) || self.node_tombstones.contains(&id) {
                    return Ok(GraphScanControl::Continue);
                }
                let node = admission
                    .live_selection(node, Some(properties))
                    .map_err(canonical_segment_error)?;
                Ok(admission.consume(node, consumer))
            });
        let control = admission.finish(result)?;
        admission.work.check_work_limit()?;
        Ok(Some(control))
    }

    fn resident_postings<'a>(
        &'a self,
        label: LabelId,
        property: &str,
        value: &Value,
        admission: &ProjectionAdmission<'_>,
    ) -> Result<Option<&'a NodeIdPostingList>> {
        work(admission)?;
        let bytes = std::mem::size_of::<(LabelId, String, Value)>()
            .saturating_add(property.len())
            .saturating_add(hawdb_core::ids::projected_value_allocation_bytes(value));
        let _key = admission.scratch(bytes).map_err(canonical_segment_error)?;
        let Some(property_key) = self.property_name_interner.get(property) else {
            return Ok(None);
        };
        Ok(self
            .property_index
            .get(&(label, property_key, value.clone())))
    }

    fn visit_indexed_projection(
        &self,
        label: LabelId,
        property: &str,
        values: &[Value],
        admission: &ProjectionAdmission<'_>,
        consumer: &mut impl FnMut(NodeId) -> Result<GraphScanControl>,
    ) -> Result<GraphScanControl> {
        admission.checkpoint().map_err(canonical_segment_error)?;
        if let [value] = values {
            if let Some(postings) = self.resident_postings(label, property, value, admission)? {
                let iter_bytes = postings.iter_copied_heap_bytes();
                let _iter_memory = if iter_bytes > 0 {
                    Some(
                        admission
                            .scratch(iter_bytes)
                            .map_err(canonical_segment_error)?,
                    )
                } else {
                    None
                };
                let mut postings = postings.iter_copied();
                while let Some(id) = advance(&mut postings, admission)? {
                    if consumer(id)? == GraphScanControl::Stop {
                        return Ok(GraphScanControl::Stop);
                    }
                }
            }
            return Ok(GraphScanControl::Continue);
        }
        let mut allocate = |bytes| admission.scratch(bytes).map_err(canonical_segment_error);
        let mut cursors = AdmittedVec::new(&GraphReadAdmission::new(&mut allocate))?;
        for value in values {
            if let Some(postings) = self.resident_postings(label, property, value, admission)? {
                let iter_bytes = postings.iter_copied_heap_bytes();
                let iter_memory = if iter_bytes > 0 {
                    Some(
                        admission
                            .scratch(iter_bytes)
                            .map_err(canonical_segment_error)?,
                    )
                } else {
                    None
                };
                let mut remaining = postings.iter_copied();
                if let Some(head) = advance(&mut remaining, admission)? {
                    cursors.try_push(Reverse(PostingCursor {
                        head,
                        remaining,
                        _iter_memory: iter_memory,
                    }))?;
                }
            }
        }
        let (cursors, _memory) = cursors.into_parts();
        // Heap construction reuses the admitted Vec; space is O(query values).
        let mut cursors = BinaryHeap::from(cursors);
        let mut previous = None;
        while let Some(Reverse(mut cursor)) = cursors.pop() {
            admission.checkpoint().map_err(canonical_segment_error)?;
            if previous != Some(cursor.head) {
                previous = Some(cursor.head);
                if consumer(cursor.head)? == GraphScanControl::Stop {
                    return Ok(GraphScanControl::Stop);
                }
            }
            if let Some(head) = advance(&mut cursor.remaining, admission)? {
                cursor.head = head;
                cursors.push(Reverse(cursor));
            }
        }
        Ok(GraphScanControl::Continue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph_index::PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES;
    use std::cell::Cell;
    use std::rc::Rc;

    fn memory_budget_error(requested: usize, budget: usize) -> HawDBError {
        HawDBError::ResourceBudgetExceeded(Box::new(hawdb_core::ResourceBudgetError {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Query,
            owner: "test_indexed_projection_admission".to_string(),
            memory_class: Some(hawdb_core::MemoryClass::Scratch),
            requested: requested as u64,
            used: requested as u64,
            budget: budget as u64,
            budget_option: hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            message: format!("memory budget exceeded: {requested} > {budget}"),
            retryable: false,
        }))
    }

    struct TrackedAllocation {
        bytes: usize,
        cap: usize,
        live: Rc<Cell<usize>>,
        peak: Rc<Cell<usize>>,
    }

    impl Drop for TrackedAllocation {
        fn drop(&mut self) {
            self.live.set(self.live.get() - self.bytes);
        }
    }

    impl GraphReadAllocation for TrackedAllocation {
        fn bytes(&self) -> usize {
            self.bytes
        }

        fn grow(&mut self, additional: usize) -> Result<()> {
            let next = self.live.get().saturating_add(additional);
            if next > self.cap {
                return Err(memory_budget_error(next, self.cap));
            }
            self.live.set(next);
            if next > self.peak.get() {
                self.peak.set(next);
            }
            self.bytes = self.bytes.saturating_add(additional);
            Ok(())
        }
    }

    fn run_with_cap(
        store: &GraphStore,
        label: LabelId,
        values: &[Value],
        cap: usize,
        stop_after: Option<usize>,
    ) -> (Result<Option<GraphScanControl>>, Vec<NodeId>, usize, usize) {
        let live = Rc::new(Cell::new(0usize));
        let peak = Rc::new(Cell::new(0usize));
        let live_alloc = Rc::clone(&live);
        let peak_alloc = Rc::clone(&peak);
        let mut allocate = move |bytes: usize| -> Result<Box<dyn GraphReadAllocation>> {
            let next = live_alloc.get().saturating_add(bytes);
            if next > cap {
                return Err(memory_budget_error(next, cap));
            }
            live_alloc.set(next);
            if next > peak_alloc.get() {
                peak_alloc.set(next);
            }
            Ok(Box::new(TrackedAllocation {
                bytes,
                cap,
                live: Rc::clone(&live_alloc),
                peak: Rc::clone(&peak_alloc),
            }))
        };
        let mut allocator = GraphReadAllocator::new(&mut allocate, None);
        let props = BTreeSet::from(["space_id".to_string()]);
        let mut seen = Vec::new();
        let result = store.visit_indexed_projected_nodes_by_property_admitted(
            label,
            "space_id",
            values,
            &props,
            &mut allocator,
            &mut |node| {
                seen.push(node.id);
                if stop_after.is_some_and(|limit| seen.len() >= limit) {
                    Ok(GraphScanControl::Stop)
                } else {
                    Ok(GraphScanControl::Continue)
                }
            },
        );
        (result, seen, live.get(), peak.get())
    }

    #[test]
    fn admitted_indexed_projection_charges_inline_delta_cursors_for_single_and_in_queries() {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::default();
        store
            .create_property_index(&mut catalog, "Memory", "space_id")
            .unwrap();
        let label = catalog.label_id("Memory").unwrap();

        // Populate two high-cardinality buckets (>= 64 each), take a snapshot, then
        // apply > 64 mutations per bucket so each holds a shared pivot + sealed + active delta.
        let buckets = ["bucket_a", "bucket_b"];
        for bucket in buckets {
            for idx in 0..70i64 {
                store
                    .create_node(
                        &mut catalog,
                        "Memory",
                        BTreeMap::from([
                            ("space_id".to_string(), Value::String(bucket.to_string())),
                            ("seq".to_string(), Value::Int(idx)),
                        ]),
                    )
                    .unwrap();
            }
        }
        let snapshot = store.snapshot();
        for bucket in buckets {
            for idx in 70..(70 + PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES as i64 + 5) {
                store
                    .create_node(
                        &mut catalog,
                        "Memory",
                        BTreeMap::from([
                            ("space_id".to_string(), Value::String(bucket.to_string())),
                            ("seq".to_string(), Value::Int(idx)),
                        ]),
                    )
                    .unwrap();
            }
            let key = (
                label,
                Arc::<str>::from("space_id"),
                Value::String(bucket.to_string()),
            );
            let live_posting = store.property_index.get(&key).unwrap();
            assert!(live_posting.shares_pivot_with(snapshot.property_index.get(&key).unwrap()));
            assert!(live_posting.sealed_delta_count() >= 1);
            assert!(live_posting.mini_delta_len() > PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES);
        }

        let single = [Value::String("bucket_a".to_string())];
        let multi = [
            Value::String("bucket_a".to_string()),
            Value::String("bucket_b".to_string()),
        ];
        let key_a = (
            label,
            Arc::<str>::from("space_id"),
            Value::String("bucket_a".to_string()),
        );
        let delta_heap_bytes = store
            .property_index
            .get(&key_a)
            .unwrap()
            .iter_copied_heap_bytes();
        assert!(delta_heap_bytes > 0);

        // Tight cap below single delta iterator heap reservation refuses before emitting any row.
        let (res, seen, live, _) = run_with_cap(&store, label, &single, delta_heap_bytes - 1, None);
        assert!(matches!(res, Err(HawDBError::ResourceBudgetExceeded(_))));
        assert!(seen.is_empty());
        assert_eq!(live, 0);

        // Tight cap below two multi-value cursors + their delta iterator boxes refuses before emitting.
        let two_cursor_bytes =
            (std::mem::size_of::<Reverse<PostingCursor<'_>>>() + delta_heap_bytes) * 2;
        let (res, seen, live, _) = run_with_cap(&store, label, &multi, two_cursor_bytes - 1, None);
        assert!(matches!(res, Err(HawDBError::ResourceBudgetExceeded(_))));
        assert!(seen.is_empty());
        assert_eq!(live, 0);

        // Sufficient cap covers single-value full scan and early stop, releasing all scratch.
        let expected_per_bucket = 70 + PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES + 5;
        let (res, seen, live, peak) = run_with_cap(&store, label, &single, 64 * 1024, None);
        assert_eq!(res.unwrap(), Some(GraphScanControl::Continue));
        assert_eq!(seen.len(), expected_per_bucket);
        assert_eq!(live, 0);
        assert!(peak >= delta_heap_bytes);

        let (res, seen, live, _) = run_with_cap(&store, label, &single, 64 * 1024, Some(1));
        assert_eq!(res.unwrap(), Some(GraphScanControl::Stop));
        assert_eq!(seen.len(), 1);
        assert_eq!(live, 0);

        // Sufficient cap covers multi-value IN scan and early stop, with sorted deduped NodeIds.
        let (res, seen, live, peak) = run_with_cap(&store, label, &multi, 64 * 1024, None);
        assert_eq!(res.unwrap(), Some(GraphScanControl::Continue));
        assert_eq!(seen.len(), expected_per_bucket * 2);
        assert!(seen.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(live, 0);
        assert!(peak >= two_cursor_bytes);

        let (res, seen, live, _) = run_with_cap(&store, label, &multi, 64 * 1024, Some(3));
        assert_eq!(res.unwrap(), Some(GraphScanControl::Stop));
        assert_eq!(seen.len(), 3);
        assert_eq!(live, 0);
    }
}
