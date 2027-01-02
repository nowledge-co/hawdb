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

//! Borrowed JSON envelopes with admission before output allocation.

use crate::build_control::{checkpoint, CheckedWriter};
use crate::build_memory::BuildMemory;
use crate::build_memory::{checked_add as add, checked_mul as mul};
use crate::error::{HawDBError, Result};
use hawdb_core::RuntimeTaskContext;
use hawdb_executor::QueryMemoryLease;
use hawdb_integrity::Crc32cHasher;
use serde::Serialize;
use std::io::{self, Write};

#[derive(Serialize)]
struct Envelope<'a, T> {
    body: &'a T,
    checksum: u64,
}

#[cfg(test)]
pub(crate) fn encode(body: &impl Serialize, max_bytes: u64, name: &'static str) -> Result<Vec<u8>> {
    Ok(encode_inner(body, max_bytes, None, None, name)?.bytes)
}

#[derive(Debug)]
pub(crate) struct EncodedManifest {
    pub(crate) bytes: Vec<u8>,
    _memory: Option<QueryMemoryLease>,
}

pub(crate) fn encode_with_context(
    body: &impl Serialize,
    max_bytes: u64,
    memory: &BuildMemory,
    task: &RuntimeTaskContext,
    name: &'static str,
) -> Result<EncodedManifest> {
    encode_inner(body, max_bytes, Some(memory), Some(task), name)
}

fn encode_inner(
    body: &impl Serialize,
    max_bytes: u64,
    memory: Option<&BuildMemory>,
    task: Option<&RuntimeTaskContext>,
    name: &'static str,
) -> Result<EncodedManifest> {
    prepare(body, max_bytes, task, name)?.encode_inner(memory, task)
}

pub(crate) struct PreparedEnvelope<'a, T> {
    envelope: Envelope<'a, T>,
    length: usize,
    checksum: u64,
    name: &'static str,
}

pub(crate) fn prepare<'a, T: Serialize>(
    body: &'a T,
    max_bytes: u64,
    task: Option<&RuntimeTaskContext>,
    name: &'static str,
) -> Result<PreparedEnvelope<'a, T>> {
    task.map_or(Ok(()), checkpoint)?;
    let envelope = Envelope {
        body,
        checksum: checksum_with_context(body, task)?,
    };
    let mut measure = JsonMeasure {
        digest: Some(Crc32cHasher::new()),
        ..JsonMeasure::default()
    };
    write_json(&mut measure, &envelope, task)?;
    task.map_or(Ok(()), checkpoint)?;
    let length = measure.length;
    if length > max_bytes {
        return Err(crate::build_control::ConfiguredBudgetRefusal {
            resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
            scope: hawdb_core::ResourceBudgetScope::Operator,
            owner: name,
            requested: length,
            used: 0,
            budget: max_bytes,
            budget_option: hawdb_core::ResourceBudgetOption::MaxManifestBytes,
            message: format!("{name} requires {length} bytes, exceeding {max_bytes}"),
        }
        .into_error());
    }
    let length = usize::try_from(length)
        .map_err(|_| HawDBError::Storage(format!("{name} length exceeds usize")))?;
    Ok(PreparedEnvelope {
        envelope,
        length,
        checksum: measure
            .digest
            .expect("envelope measure has a digest")
            .finish(),
        name,
    })
}

impl<T: Serialize> PreparedEnvelope<'_, T> {
    pub(crate) fn len(&self) -> usize {
        self.length
    }

    pub(crate) fn checksum(&self) -> u64 {
        self.checksum
    }

    pub(crate) fn artifact_reference(
        &self,
        task: &RuntimeTaskContext,
    ) -> Result<hawdb_storage::immutable_object::ObjectReference> {
        use hawdb_storage::immutable_object::{ObjectKind, ObjectReferenceWriter};
        let mut writer =
            ObjectReferenceWriter::new(ObjectKind::CheckpointArtifact, 1, self.length as u64)
                .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))?;
        self.write_to(&mut writer, task)?;
        writer
            .finish()
            .map_err(|error| HawDBError::StorageIntegrity(error.to_string()))
    }

    pub(crate) fn write_to(
        &self,
        output: &mut impl Write,
        task: &RuntimeTaskContext,
    ) -> Result<()> {
        let mut checked = EnvelopeOutput {
            output,
            remaining: self.length,
            digest: Crc32cHasher::new(),
        };
        write_json(&mut checked, &self.envelope, Some(task))?;
        checkpoint(task)?;
        if checked.remaining != 0 || checked.digest.finish() != self.checksum {
            return Err(HawDBError::Storage(format!(
                "{} changed during streaming serialization",
                self.name
            )));
        }
        Ok(())
    }

    pub(crate) fn encode(
        self,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<EncodedManifest> {
        self.encode_inner(Some(memory), Some(task))
    }

    fn encode_inner(
        self,
        memory: Option<&BuildMemory>,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<EncodedManifest> {
        task.map_or(Ok(()), checkpoint)?;
        let Self {
            envelope,
            length,
            name,
            ..
        } = self;
        let lease = memory
            .map(|memory| memory.retained.reserve(length))
            .transpose()?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("{name} allocation failed: {error}"))
            })
        })?;
        // Both passes borrow the same immutable body. The fixed output boundary
        // also rejects serializers that change their length after preparation.
        if bytes.capacity() > length {
            return Err(HawDBError::Execution(format!(
                "{name} capacity exceeded admission"
            )));
        }
        let mut output = AdmittedOutput {
            bytes: &mut bytes,
            length,
            name,
        };
        write_json(&mut output, &envelope, task)?;
        task.map_or(Ok(()), checkpoint)?;
        if bytes.len() != length {
            return Err(HawDBError::Storage(format!(
                "{name} length changed after admission"
            )));
        }
        Ok(EncodedManifest {
            bytes,
            _memory: lease,
        })
    }
}

pub(crate) fn checksum_with_context(
    body: &impl Serialize,
    task: Option<&RuntimeTaskContext>,
) -> Result<u64> {
    task.map_or(Ok(()), checkpoint)?;
    let mut measure = JsonMeasure {
        digest: Some(Crc32cHasher::new()),
        ..JsonMeasure::default()
    };
    write_json(&mut measure, body, task)?;
    task.map_or(Ok(()), checkpoint)?;
    Ok(measure
        .digest
        .expect("checksum writer has a digest")
        .finish())
}

/// Preflight the fixed manifest schemas' owned strings, vectors and serde scratch.
/// Callers supply their trusted largest vector element and number of vectors.
pub(crate) fn decode_capacity(
    bytes: &[u8],
    element_bytes: usize,
    vector_count: usize,
    task: &RuntimeTaskContext,
) -> Result<usize> {
    let mut containers = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    let mut token_bytes = 0usize;
    let mut largest = 8usize;
    for chunk in bytes.chunks(8192) {
        checkpoint(task)?;
        for &byte in chunk {
            if quoted {
                token_bytes += 1;
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    quoted = false;
                    largest = largest.max(token_bytes);
                    token_bytes = 0;
                }
            } else if byte == b'"' {
                largest = largest.max(token_bytes);
                token_bytes = 0;
                quoted = true;
            } else if byte.is_ascii_digit() || matches!(byte, b'-' | b'+' | b'.' | b'e' | b'E') {
                token_bytes += 1;
            } else {
                largest = largest.max(token_bytes);
                token_bytes = 0;
                if matches!(byte, b'{' | b'[') {
                    containers += 1;
                }
            }
        }
    }
    checkpoint(task)?;
    largest = largest.max(token_bytes);
    // Each successfully decoded record opens a map or sequence; malformed input
    // cannot append a partially decoded record. Include each vector's four-slot
    // minimum and old/replacement capacity overlap under pinned serde/Rust.
    let slots = add(containers, mul(vector_count, 4)?)?;
    let vectors = mul(mul(slots, 3)?, element_bytes)?;
    // Decoded strings cannot exceed their complete source bytes. Escaped strings
    // and number parsing share reusable scratch with geometric growth/overlap.
    // Error diagnostics may quote an unknown field and the fixed schema fields.
    add(add(add(bytes.len(), vectors)?, mul(largest, 8)?)?, 4096)
}

fn write_json(
    output: &mut impl Write,
    value: &impl Serialize,
    task: Option<&RuntimeTaskContext>,
) -> Result<()> {
    let result = serde_json::to_writer(CheckedWriter::new(output, task), value);
    // A stopped CheckedWriter becomes serde's generic I/O error. Recheck the
    // operation before converting that error to a storage failure; every JSON
    // checksum, sizing and output pass must preserve known cancellation.
    task.map_or(Ok(()), checkpoint)?;
    result.map_err(|error| HawDBError::Storage(error.to_string()))
}

#[derive(Default)]
struct JsonMeasure {
    length: u64,
    digest: Option<Crc32cHasher>,
}

impl Write for JsonMeasure {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.length = self
            .length
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("search manifest length exceeds u64"))?;
        if let Some(digest) = &mut self.digest {
            digest.update(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct AdmittedOutput<'a> {
    bytes: &'a mut Vec<u8>,
    length: usize,
    name: &'static str,
}

impl Write for AdmittedOutput<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let length = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other(format!("{} length exceeds usize", self.name)))?;
        if length > self.length || length > self.bytes.capacity() {
            return Err(io::Error::other(format!(
                "{} exceeded its admitted output buffer",
                self.name
            )));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct EnvelopeOutput<'a, W> {
    output: &'a mut W,
    remaining: usize,
    digest: Crc32cHasher,
}
impl<W: Write> Write for EnvelopeOutput<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("JSON envelope exceeds admitted length"));
        }
        let count = self.output.write(bytes)?;
        self.remaining -= count;
        self.digest.update(&bytes[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

// Each serde read and identity hash is bounded; cancellation remains visible
// during parsing rather than only after a potentially large owned expansion.
pub(crate) fn decode_with_context<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    task: &RuntimeTaskContext,
) -> serde_json::Result<T> {
    struct Checked<'a> {
        bytes: &'a [u8],
        task: &'a RuntimeTaskContext,
        until_checkpoint: usize,
    }
    impl std::io::Read for Checked<'_> {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            if self.until_checkpoint == 0 {
                crate::build_control::checkpoint(self.task).map_err(std::io::Error::other)?;
                self.until_checkpoint = 8192;
            }
            let count = output
                .len()
                .min(self.bytes.len())
                .min(self.until_checkpoint);
            output[..count].copy_from_slice(&self.bytes[..count]);
            self.bytes = &self.bytes[count..];
            self.until_checkpoint -= count;
            Ok(count)
        }
    }
    serde_json::from_reader(Checked {
        bytes,
        task,
        until_checkpoint: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admitted_output_rejects_growth_without_changing_bytes_or_capacity() {
        let mut bytes = Vec::with_capacity(8);
        let capacity = bytes.capacity();
        let mut output = AdmittedOutput {
            bytes: &mut bytes,
            length: 4,
            name: "test manifest",
        };
        output.write_all(b"abcd").unwrap();
        assert!(output.write_all(b"x").is_err());
        assert_eq!(bytes, b"abcd");
        assert_eq!(bytes.capacity(), capacity);
    }

    #[test]
    fn checksum_cancellation_during_serialization_is_execution_failure() {
        struct CancelOnSerialize<'a>(&'a RuntimeTaskContext);
        impl Serialize for CancelOnSerialize<'_> {
            fn serialize<S: serde::Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                self.0.cancellation().cancel();
                serializer.serialize_u64(123)
            }
        }
        let task = RuntimeTaskContext::default();
        let error = checksum_with_context(&CancelOnSerialize(&task), Some(&task)).unwrap_err();
        assert!(
            matches!(error, HawDBError::RuntimeTaskStopped(_)),
            "{error:?}"
        );
    }

    #[test]
    fn cancellation_in_each_json_pass_preserves_execution_and_refunds_output() {
        struct CancelOnPass<'a> {
            task: &'a RuntimeTaskContext,
            pass: std::cell::Cell<usize>,
            cancel_at: usize,
        }
        impl Serialize for CancelOnPass<'_> {
            fn serialize<S: serde::Serializer>(
                &self,
                serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                let pass = self.pass.get() + 1;
                self.pass.set(pass);
                if pass == self.cancel_at {
                    self.task.cancellation().cancel();
                }
                serializer.serialize_str("immutable manifest")
            }
        }
        // Checksum, envelope sizing and retained output serialization all use
        // the same cancellation-preserving writer boundary.
        for cancel_at in 1..=3 {
            let task = RuntimeTaskContext::default();
            let memory = BuildMemory::new(&task).unwrap();
            drop(memory.retained.reserve(1).unwrap());
            let baseline = memory.ledger.snapshot().used_bytes;
            let body = CancelOnPass {
                task: &task,
                pass: Default::default(),
                cancel_at,
            };
            let error =
                encode_with_context(&body, 1 << 20, &memory, &task, "test manifest").unwrap_err();
            assert!(
                matches!(error, HawDBError::RuntimeTaskStopped(_)),
                "pass {cancel_at}: {error:?}"
            );
            assert_eq!(body.pass.get(), cancel_at);
            assert_eq!(memory.ledger.snapshot().used_bytes, baseline);
        }
        // Prepared streaming output has a separate caller, but the same rule.
        let task = RuntimeTaskContext::default();
        let body = CancelOnPass {
            task: &task,
            pass: Default::default(),
            cancel_at: 3,
        };
        let prepared = prepare(&body, 1 << 20, Some(&task), "test manifest").unwrap();
        let error = prepared.write_to(&mut Vec::new(), &task).unwrap_err();
        assert!(
            matches!(error, HawDBError::RuntimeTaskStopped(_)),
            "{error:?}"
        );
        assert_eq!(body.pass.get(), 3);
    }

    #[test]
    fn counting_overflow_rejects_without_advancing() {
        let mut measure = JsonMeasure {
            length: u64::MAX,
            digest: None,
        };
        assert!(measure.write(b"x").is_err());
        assert_eq!(measure.length, u64::MAX);
    }
}
