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

//! Retain the ordered label/property cursor and unfinished key-vector append.
//! Individual wide value hashing still uses the shared streaming codec.
use super::*;
use crate::background::{CheckpointText, CheckpointVectorPush};
use std::ops::Bound::{Excluded, Unbounded};

pub(super) struct Progress {
    id: NodeId,
    labels: usize,
    properties: usize,
    label: Option<LabelId>,
    previous_label: Option<LabelId>,
    has_previous_property: bool,
    previous_property: Option<CheckpointText>,
    property: Option<CheckpointText>,
    key: Option<CheckpointVectorPush<u64>>,
    phase: usize,
    label_recorded: bool,
    label_insert_at: usize,
    label_shift_from: usize,
}

pub(super) fn add(
    output: &mut Accumulator,
    node: &NodeRecord,
    work: &CheckpointWorkContext,
) -> Result<(), CanonicalSegmentError> {
    let _charge = crate::background::CheckpointChargeScope::enter(
        crate::background::CheckpointChargeSource::WriterKeys,
    );
    work.classify(|scoped| {
        let context = CheckpointDecodeContext {
            work: scoped.clone(),
            memory: RefCell::new(std::mem::take(&mut output.memory)),
        };
        let result = resume(output, node, &context);
        output.memory = context.memory.into_inner();
        result
    })
    .map_err(|error| match error {
        CheckpointOperationError::Work(error) => CanonicalSegmentError::Work(error),
        CheckpointOperationError::Operation(error) => error,
    })
}

// The caller retains the immutable captured node across attempts.
fn resume(
    output: &mut Accumulator,
    node: &NodeRecord,
    context: &CheckpointDecodeContext,
) -> Result<(), CanonicalSegmentError> {
    if let Some(state) = &output.pending_properties
        && (state.id != node.id
            || state.labels != node.labels.len()
            || state.properties != node.properties.len())
    {
        return Err(CanonicalSegmentError::Corrupt(
            "retained property source identity changed".into(),
        ));
    }
    if node.labels.is_empty() {
        context.checkpoint()?;
        return Ok(());
    }
    let state = output.pending_properties.get_or_insert_with(|| {
        let (previous_property, property) = std::mem::take(&mut output.property_scratch);
        Progress {
            id: node.id,
            labels: node.labels.len(),
            properties: node.properties.len(),
            label: None,
            previous_label: None,
            has_previous_property: false,
            previous_property,
            property,
            key: None,
            phase: 0,
            label_recorded: false,
            label_insert_at: 0,
            label_shift_from: 0,
        }
    });
    if state.id != node.id
        || state.labels != node.labels.len()
        || state.properties != node.properties.len()
    {
        return Err(CanonicalSegmentError::Corrupt(
            "retained property source identity changed".into(),
        ));
    }
    loop {
        if state.phase == 0 {
            let unit = context.start_unit()?;
            if state.label.is_none() {
                state.label = match state.previous_label {
                    Some(previous) => node
                        .labels
                        .range((Excluded(previous), Unbounded))
                        .next()
                        .copied(),
                    None => node.labels.first().copied(),
                };
            }
            if state.label.is_none() {
                state.phase = 5;
            } else if !state.label_recorded {
                let key = u64::from(state.label.expect("selected label").0);
                match output.segment.node_label_keys.binary_search(&key) {
                    Ok(_) => state.label_recorded = true,
                    Err(index) => {
                        state.label_insert_at = index;
                        state.key = Some(CheckpointVectorPush::new(key));
                        state.phase = 6;
                    }
                }
            } else if next_property(
                node,
                state
                    .has_previous_property
                    .then(|| state.previous_property.as_deref().unwrap_or("")),
            )
            .is_some()
            {
                if let Some(property) = state.property.as_mut() {
                    property.release_if_larger_than(
                        super::super::record::MAX_REUSED_PROPERTY_KEY_BYTES,
                    );
                    property.clear();
                } else {
                    state.property = Some(CheckpointText::new());
                }
                state.phase = 1;
            } else {
                state.previous_label = state.label.take();
                state.has_previous_property = false;
                if let Some(property) = state.previous_property.as_mut() {
                    property.release_if_larger_than(
                        super::super::record::MAX_REUSED_PROPERTY_KEY_BYTES,
                    );
                    property.clear();
                }
                state.label_recorded = false;
            }
            unit.finish();
        }
        if state.phase == 6 {
            context
                .resume_push(&mut output.segment.node_label_keys, &mut state.key)
                .map_err(source)?;
            state.label_shift_from = output.segment.node_label_keys.len() - 1;
            state.phase = 7;
        }
        if state.phase == 7 {
            // Shift the admitted appended key into sorted order in bounded
            // blocks. Cancellation retains the private insertion position.
            while state.label_shift_from > state.label_insert_at {
                let unit = context.start_unit()?;
                let start = state
                    .label_shift_from
                    .saturating_sub(256)
                    .max(state.label_insert_at);
                output.segment.node_label_keys[start..=state.label_shift_from].rotate_right(1);
                state.label_shift_from = start;
                unit.finish();
                context.checkpoint()?;
            }
            state.label_recorded = true;
            state.phase = 0;
            continue;
        }
        if state.phase == 1 {
            let unit = context.start_unit()?;
            let (key, _) = next_property(
                node,
                state
                    .has_previous_property
                    .then(|| state.previous_property.as_deref().unwrap_or("")),
            )
            .ok_or_else(|| {
                CanonicalSegmentError::Corrupt("captured property cursor disappeared".into())
            })?;
            unit.finish();
            let property = state.property.get_or_insert_with(CheckpointText::new);
            let start = property.len();
            property.append(&key[start..], context).map_err(source)?;
            state.phase = 2;
        }
        if state.phase == 2 {
            let unit = context.start_unit()?;
            let property = state.property.as_ref().expect("copied property");
            let value = node.properties.get(&**property).ok_or_else(|| {
                CanonicalSegmentError::Corrupt("captured property disappeared".into())
            })?;
            unit.finish();
            let key = checkpoint_bloom::key(
                state.label.expect("selected label"),
                property,
                value,
                Some(context),
            )?;
            state.key = Some(CheckpointVectorPush::new(key));
            state.phase = 3;
        }
        if state.phase == 3 {
            context
                .resume_push(&mut output.segment.node_property_keys, &mut state.key)
                .map_err(source)?;
            state.phase = 4;
        }
        if state.phase == 4 {
            std::mem::swap(&mut state.previous_property, &mut state.property);
            state.has_previous_property = true;
            if let Some(reusable) = state.property.as_mut() {
                reusable
                    .release_if_larger_than(super::super::record::MAX_REUSED_PROPERTY_KEY_BYTES);
                reusable.clear();
            }
            state.phase = 0;
        }
        if state.phase == 5 {
            context.checkpoint()?;
            if let Some(mut finished) = output.pending_properties.take() {
                if let Some(text) = finished.previous_property.as_mut() {
                    text.release_if_larger_than(
                        super::super::record::MAX_REUSED_PROPERTY_KEY_BYTES,
                    );
                    text.clear();
                }
                if let Some(text) = finished.property.as_mut() {
                    text.release_if_larger_than(
                        super::super::record::MAX_REUSED_PROPERTY_KEY_BYTES,
                    );
                    text.clear();
                }
                output.property_scratch = (finished.previous_property, finished.property);
            }
            return Ok(());
        }
    }
}

fn next_property<'a>(
    node: &'a NodeRecord,
    previous: Option<&str>,
) -> Option<(&'a String, &'a Value)> {
    match previous {
        Some(previous) => node
            .properties
            .range::<str, _>((Excluded(previous), Unbounded))
            .next(),
        None => node.properties.first_key_value(),
    }
}
