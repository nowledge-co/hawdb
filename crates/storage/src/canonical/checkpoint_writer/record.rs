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

//! Admit the complete canonical record before encoding. Inline values stream
//! directly into that owning buffer; spilled values retain their own inventory.

use super::*;
use crate::background::CheckpointBytes;

#[cfg(test)]
mod tests;

pub(in crate::canonical) fn node_with_preparation(
    node: &NodeRecord,
    spills: Option<&mut PropertySpillWriter>,
    dictionary: &mut PropertyKeyDictionary,
    config: CanonicalSegmentConfig,
    preparation: &mut Option<Planning>,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    let work = dictionary
        .checkpoint_work()
        .expect("checkpoint dictionary")
        .clone();
    let count = u32_len(node.labels.len(), "node labels")?;
    let mut prefix = varint_u32_len(count) as u64;
    for label in &node.labels {
        prefix = prefix.saturating_add(varint_u32_len(label.0) as u64);
    }
    length(
        prefix,
        &node.properties,
        spills.as_deref(),
        dictionary,
        &work,
        preparation,
    )?;
    let plan = preparation.as_mut().expect("completed record plan");
    admit_oversized(plan, "node", node.id.0, config, &work)?;
    let (count_buf, count_len) = encode_varint_u32_array(count);
    body::encode(
        plan,
        config,
        body::Source {
            header: &count_buf[..count_len],
            labels: Some(&node.labels),
            properties: &node.properties,
        },
        spills,
        dictionary,
        &work,
    )
}

pub(in crate::canonical) fn relationship_with_preparation(
    relationship: &RelRecord,
    spills: Option<&mut PropertySpillWriter>,
    dictionary: &mut PropertyKeyDictionary,
    config: CanonicalSegmentConfig,
    preparation: &mut Option<Planning>,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    let work = dictionary
        .checkpoint_work()
        .expect("checkpoint dictionary")
        .clone();
    let (source_buf, source_len) = encode_varint_u64_array(relationship.source.0);
    let (target_buf, target_len) = encode_varint_u64_array(relationship.target.0);
    let (rel_type_buf, rel_type_len) = encode_varint_u32_array(relationship.rel_type.0);
    let mut header = [0u8; 25];
    let mut header_len = 0;
    header[..source_len].copy_from_slice(&source_buf[..source_len]);
    header_len += source_len;
    header[header_len..header_len + target_len].copy_from_slice(&target_buf[..target_len]);
    header_len += target_len;
    header[header_len..header_len + rel_type_len].copy_from_slice(&rel_type_buf[..rel_type_len]);
    header_len += rel_type_len;
    let header = &header[..header_len];
    length(
        header.len() as u64,
        &relationship.properties,
        spills.as_deref(),
        dictionary,
        &work,
        preparation,
    )?;
    let plan = preparation.as_mut().expect("completed record plan");
    admit_oversized(plan, "relationship", relationship.id.0, config, &work)?;
    body::encode(
        plan,
        config,
        body::Source {
            header,
            labels: None,
            properties: &relationship.properties,
        },
        spills,
        dictionary,
        &work,
    )
}

/// Upper bound on reused per-key scratch text retained across properties/records.
pub(super) const MAX_REUSED_PROPERTY_KEY_BYTES: usize = 4 * 1024;
/// Upper bound on reused property-id vector entries retained across records.
pub(super) const MAX_REUSED_PROPERTY_IDS: usize = 256;
/// Upper bound on reused record-body scratch bytes retained across records.
pub(super) const MAX_REUSED_RECORD_BODY_BYTES: usize = 4 * 1024;

pub(in crate::canonical) struct Planning {
    source: usize,
    property_count: usize,
    prefix: u64,
    length: u64,
    current_id: Option<u32>,
    has_previous_property: bool,
    previous_property: Option<crate::background::CheckpointText>,
    current_property: Option<crate::background::CheckpointText>,
    ids: Vec<u32>,
    complete: bool,
    /// A record larger than one segment had its memory admitted (#2081).
    oversized_admitted: bool,
    body: body::Progress,
    /// Bounded admitted record-body buffer recycled across records (#2161).
    reused_output: Option<CheckpointBytes>,
    allocation: crate::background::CheckpointDecodeContext,
}

impl Planning {
    /// Recycles a completed record-body buffer when its capacity fits within
    /// [`MAX_REUSED_RECORD_BODY_BYTES`]; oversized buffers release immediately.
    pub(super) fn recycle_output(&mut self, mut bytes: CheckpointBytes) {
        if bytes.capacity() <= MAX_REUSED_RECORD_BODY_BYTES {
            bytes.clear();
            self.reused_output = Some(bytes);
        } else {
            drop(bytes);
        }
    }

    /// Drops any retained record-body buffer and its memory permit.
    pub(super) fn release_reused_output(&mut self) {
        self.reused_output = None;
    }

    /// Clears per-record cursor state while keeping bounded admitted scratch
    /// buffers (`previous_property`, `current_property`, `ids`, `reused_output`)
    /// for the next record. Oversized buffers release before their permit.
    pub(super) fn reset_for_next_record(&mut self) {
        self.source = 0;
        self.property_count = 0;
        self.prefix = 0;
        self.length = 0;
        self.current_id = None;
        self.has_previous_property = false;
        if let Some(text) = self.previous_property.as_mut() {
            text.release_if_larger_than(MAX_REUSED_PROPERTY_KEY_BYTES);
            text.clear();
        }
        if let Some(text) = self.current_property.as_mut() {
            text.release_if_larger_than(MAX_REUSED_PROPERTY_KEY_BYTES);
            text.clear();
        }
        if self.ids.capacity() > MAX_REUSED_PROPERTY_IDS {
            let ids = std::mem::take(&mut self.ids);
            drop(ids);
            self.allocation.memory = RefCell::default();
        } else {
            self.ids.clear();
        }
        self.complete = false;
        self.oversized_admitted = false;
        self.body = body::Progress::default();
    }
}

/// A record larger than the target segment is written alone into an empty
/// segment: its encoded payload and an exactly sized segment buffer. The
/// working-memory floor excludes it, so its memory is admitted here, before
/// the payload is encoded or buffered (#2081). A refusal is retryable when
/// the floor plus the extra memory fit the governor's capacity.
fn admit_oversized(
    plan: &mut Planning,
    kind: &'static str,
    id: u64,
    config: CanonicalSegmentConfig,
    work: &CheckpointWorkContext,
) -> Result<(), CanonicalSegmentError> {
    if plan.oversized_admitted {
        return Ok(());
    }
    let frame_header = (varint_u64_len(id)
        + varint_u32_len(u32::try_from(plan.length).unwrap_or(u32::MAX)))
        as u64;
    let record_bytes = plan.length.saturating_add(frame_header);
    let target = config.target_segment_bytes.get();
    if (crate::canonical::segment_header_len() as u64).saturating_add(record_bytes) > target
        && record_bytes <= config.max_record_bytes.get()
    {
        work.admit_oversized_record(crate::background::CheckpointOversizedRecord {
            kind,
            id,
            record_bytes,
            target_segment_bytes: target,
            needed_bytes: plan.length.saturating_add(record_bytes),
            admitted_bytes: 0,
            refusal: None,
        })
        .map_err(CanonicalSegmentError::Work)?;
    }
    plan.oversized_admitted = true;
    Ok(())
}

fn length(
    prefix: u64,
    properties: &BTreeMap<String, Value>,
    spills: Option<&PropertySpillWriter>,
    dictionary: &mut PropertyKeyDictionary,
    work: &CheckpointWorkContext,
    preparation: &mut Option<Planning>,
) -> Result<u64, CanonicalSegmentError> {
    let prop_count = u32_len(properties.len(), "property map")?;
    let source = properties as *const BTreeMap<String, Value> as usize;
    let state = preparation.get_or_insert_with(|| Planning {
        source: 0,
        property_count: 0,
        prefix: 0,
        length: 0,
        current_id: None,
        has_previous_property: false,
        previous_property: None,
        current_property: None,
        ids: Vec::new(),
        complete: false,
        oversized_admitted: false,
        body: body::Progress::default(),
        reused_output: None,
        allocation: crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: RefCell::default(),
        },
    });
    if state.source == 0 {
        state.source = source;
        state.property_count = properties.len();
        state.prefix = prefix;
        state.length = prefix + varint_u32_len(prop_count) as u64;
    } else if state.source != source
        || state.property_count != properties.len()
        || state.prefix != prefix
    {
        return Err(CanonicalSegmentError::Corrupt(
            "retained record property source changed".into(),
        ));
    }
    work.classify(|scoped| {
        state.allocation.work = scoped.clone();
        let result = (|| {
            if state.ids.is_empty() && state.ids.capacity() < properties.len() {
                let unit = scoped.start_unit()?;
                // Drop the old backing before releasing its admitted inventory.
                let old = std::mem::take(&mut state.ids);
                drop(old);
                state.allocation.memory = RefCell::default();
                state.ids = state
                    .allocation
                    .vector_capacity(properties.len())
                    .map_err(source_error)?;
                unit.finish();
            }
            while state.ids.len() < properties.len() {
                scoped.checkpoint()?;
                let selected = if state.has_previous_property {
                    let previous = state.previous_property.as_deref().unwrap_or("");
                    properties
                        .range::<str, _>((
                            std::ops::Bound::Excluded(previous),
                            std::ops::Bound::Unbounded,
                        ))
                        .next()
                } else {
                    properties.first_key_value()
                };
                let (key, value) = selected.ok_or_else(|| {
                    CanonicalSegmentError::Corrupt("captured record property disappeared".into())
                })?;
                let id = match state.current_id {
                    Some(id) => id,
                    None => {
                        let id = dictionary.intern(key)?;
                        state.current_id = Some(id);
                        id
                    }
                };
                let property = state
                    .current_property
                    .get_or_insert_with(crate::background::CheckpointText::new);
                while property.len() < key.len() {
                    let start = property.len();
                    let mut end = (start + 64 * 1024).min(key.len());
                    while !key.is_char_boundary(end) {
                        end -= 1;
                    }
                    property
                        .append(&key[start..end], scoped)
                        .map_err(source_error)?;
                }
                let value_bytes = value_size(value, scoped)?;
                let wire = if spills.is_some_and(|spills| spills.should_spill(value_bytes)) {
                    9
                } else {
                    value_bytes as u64
                };
                let length = state
                    .length
                    .checked_add(varint_u32_len(id) as u64)
                    .and_then(|length| length.checked_add(wire))
                    .ok_or_else(|| {
                        CanonicalSegmentError::Work(scoped.record_failure(
                            CheckpointWorkError::Allocation {
                                bytes: u64::MAX,
                                reason: "canonical record length overflows u64".into(),
                            },
                        ))
                    })?;
                let previous = state.ids.len();
                let result = state
                    .allocation
                    .push(&mut state.ids, id)
                    .map_err(source_error);
                // An append can complete before its cancellation is returned. Commit
                // its logical length once, so the next ordered lookup advances.
                if state.ids.len() > previous {
                    state.length = length;
                    state.current_id = None;
                    std::mem::swap(&mut state.previous_property, &mut state.current_property);
                    state.has_previous_property = true;
                    if let Some(reusable) = state.current_property.as_mut() {
                        reusable.release_if_larger_than(MAX_REUSED_PROPERTY_KEY_BYTES);
                        reusable.clear();
                    }
                }
                result?;
            }
            scoped.checkpoint()?;
            state.complete = true;
            Ok(state.length)
        })();
        // Detach the scoped failure handle before classify drops `scoped` so
        // the slot can be recycled on both success and retryable error paths.
        // Assign directly rather than calling `rebind` so same-context
        // restoration does not count as a cross-attempt rebind.
        state.allocation.work = work.clone();
        result
    })
    .map_err(|error| match error {
        crate::background::CheckpointOperationError::Work(error) => {
            CanonicalSegmentError::Work(error)
        }
        crate::background::CheckpointOperationError::Operation(error) => error,
    })
}

fn source_error(error: hawdb_core::HawDBError) -> CanonicalSegmentError {
    CanonicalSegmentError::Corrupt(error.to_string())
}

fn allocate_or_reuse(
    length: u64,
    config: CanonicalSegmentConfig,
    reused: Option<CheckpointBytes>,
    work: &CheckpointWorkContext,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    let record_bytes = length.saturating_add(12);
    if record_bytes > config.max_record_bytes.get() {
        drop(reused);
        return Err(CanonicalSegmentError::RecordTooLarge {
            record_bytes,
            max_bytes: config.max_record_bytes.get(),
        });
    }
    let Ok(capacity) = usize::try_from(length) else {
        drop(reused);
        return Err(CanonicalSegmentError::Work(work.record_failure(
            CheckpointWorkError::Allocation {
                bytes: length,
                reason: "canonical record capacity exceeds usize".into(),
            },
        )));
    };
    if let Some(mut bytes) = reused {
        if bytes.capacity() >= capacity {
            bytes.clear();
            return Ok(bytes);
        }
        // Release the smaller buffer and its permit before reserving the larger one.
        drop(bytes);
    }
    CheckpointBytes::new_retained(capacity, work).map_err(CanonicalSegmentError::Work)
}

fn value_size(value: &Value, work: &CheckpointWorkContext) -> Result<usize, CanonicalSegmentError> {
    let length = encoded_value_len_with_work(value, 1, Some(work))?;
    usize::try_from(length).map_err(|_| {
        CanonicalSegmentError::Work(work.record_failure(CheckpointWorkError::Allocation {
            bytes: length,
            reason: "canonical value capacity exceeds usize".into(),
        }))
    })
}

mod body;
