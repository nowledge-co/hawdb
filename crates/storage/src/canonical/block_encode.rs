// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Inline block records retain their allocation lease through accumulation.
use super::*;
use crate::background::CheckpointBytes;
use std::io::{self, Cursor, Write};

pub(super) fn node(
    node: &NodeRecord,
    max_record_bytes: u64,
    work: &CheckpointWorkContext,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    encode(
        block_node_payload_len(node, work)?,
        max_record_bytes,
        work,
        |output| {
            output.write_all(&u32_len(node.labels.len(), "node labels")?.to_le_bytes())?;
            for label in &node.labels {
                output.write_all(&label.0.to_le_bytes())?;
            }
            properties(output, &node.properties)
        },
    )
}

pub(super) fn relationship(
    relationship: &RelRecord,
    max_record_bytes: u64,
    work: &CheckpointWorkContext,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    encode(
        block_relationship_payload_len(relationship, work)?,
        max_record_bytes,
        work,
        |output| {
            output.write_all(&relationship.source.0.to_le_bytes())?;
            output.write_all(&relationship.target.0.to_le_bytes())?;
            output.write_all(&relationship.rel_type.0.to_le_bytes())?;
            properties(output, &relationship.properties)
        },
    )
}

fn properties(
    output: &mut Output<'_>,
    properties: &BTreeMap<String, Value>,
) -> Result<(), CanonicalSegmentError> {
    output.write_all(&u32_len(properties.len(), "property map")?.to_le_bytes())?;
    for (key, value) in properties {
        output.write_all(&u32_len(key.len(), "string")?.to_le_bytes())?;
        output.write_all(key.as_bytes())?;
        write_value_streaming(output, value, 1)?;
    }
    Ok(())
}

fn encode(
    length: u64,
    max_record_bytes: u64,
    work: &CheckpointWorkContext,
    emit: impl FnOnce(&mut Output<'_>) -> Result<(), CanonicalSegmentError>,
) -> Result<CheckpointBytes, CanonicalSegmentError> {
    let record_bytes = length.saturating_add(12);
    if record_bytes > max_record_bytes {
        return Err(CanonicalSegmentError::RecordTooLarge {
            record_bytes,
            max_bytes: max_record_bytes,
        });
    }
    let length = usize::try_from(length).map_err(|_| {
        CanonicalSegmentError::Corrupt("inline block record length exceeds usize".into())
    })?;
    let mut bytes = CheckpointBytes::zeroed(length, work)?;
    let mut output = Output {
        cursor: Cursor::new(bytes.as_mut_slice()),
        work,
        failure: None,
    };
    let result = emit(&mut output);
    if let Some(error) = output.failure.take() {
        return Err(CanonicalSegmentError::Work(error));
    }
    result?;
    if output.cursor.position() != length as u64 {
        return Err(CanonicalSegmentError::Corrupt(
            "inline block record length differs from its sizing pass".into(),
        ));
    }
    Ok(bytes)
}

struct Output<'a> {
    cursor: Cursor<&'a mut [u8]>,
    work: &'a CheckpointWorkContext,
    failure: Option<CheckpointWorkError>,
}

impl Output<'_> {
    fn stopped(&mut self, error: CheckpointWorkError) -> io::Error {
        self.failure = Some(error);
        io::ErrorKind::Other.into()
    }
}

impl Write for Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        for block in bytes.chunks(64 * 1024) {
            let unit = self
                .work
                .start_unit()
                .map_err(|error| self.stopped(error))?;
            self.cursor.write_all(block)?;
            unit.finish();
            self.work
                .checkpoint()
                .map_err(|error| self.stopped(error))?;
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_records_match_the_ordinary_codec_for_nested_values() {
        let work = CheckpointWorkContext::default();
        let properties = BTreeMap::from([(
            "nested".into(),
            Value::List(vec![
                Value::Null,
                Value::Bool(true),
                Value::Int(-7),
                Value::Float(1.25),
                Value::String("界🙂".into()),
                Value::Binary(vec![0, 1, 255]),
                Value::Map(BTreeMap::from([("empty".into(), Value::List(vec![]))])),
            ]),
        )]);
        let node = NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([crate::schema::LabelId(3), crate::schema::LabelId(7)]),
            properties: properties.clone(),
        };
        let expected = encode_node_payload_for_block(&node).unwrap();
        let encoded = super::node(&node, u64::MAX, &work).unwrap();
        assert_eq!(&*encoded, expected.as_slice());
        let relationship = RelRecord {
            id: RelId(2),
            source: NodeId(1),
            target: NodeId(3),
            rel_type: crate::schema::RelTypeId(5),
            properties,
        };
        let expected = encode_relationship_payload_for_block(&relationship).unwrap();
        let encoded = super::relationship(&relationship, u64::MAX, &work).unwrap();
        assert_eq!(&*encoded, expected.as_slice());
        assert!(matches!(
            super::relationship(&relationship, (expected.len() + 11) as u64, &work),
            Err(CanonicalSegmentError::RecordTooLarge { .. })
        ));
    }
}
