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

//! Owned lexical metadata admitted before decode; artifact verification streams.

use super::{
    build_manifest, BlockDescriptor, LexicalProjectionConfig, LexicalProjectionReader,
    ManifestBody, ARTIFACT_HEADER,
};
use crate::build_control::{checkpoint, json};
use crate::build_memory::{
    checked_add as add, checked_mul as mul, path::OwnedPath, read::ReadAdmission,
    reserved::native_path,
};
use crate::{HawDBError, Result};
use hawdb_storage::immutable_object::{verified_file_unchanged, ObjectReference};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Verified lexical artifact CRC32c checksums keyed by their cryptographic
/// SHA-256 `ObjectReference`, matching `VERIFIED_VECTOR_CHECKSUMS` so repeated
/// cleanup passes on unmodified inodes avoid re-reading entire lexical payloads.
/// Uses a fixed inline table so isolated heap-accounting tests observe zero
/// global allocator retention.
const MAX_VERIFIED_LEXICAL_CHECKSUMS: usize = 256;

struct VerifiedLexicalCache {
    entries: [Option<(ObjectReference, u64)>; MAX_VERIFIED_LEXICAL_CHECKSUMS],
    next_slot: usize,
}

static VERIFIED_LEXICAL_CHECKSUMS: Mutex<VerifiedLexicalCache> = Mutex::new(VerifiedLexicalCache {
    entries: [None; MAX_VERIFIED_LEXICAL_CHECKSUMS],
    next_slot: 0,
});

pub(super) fn known_verified_lexical_checksum(reference: ObjectReference) -> Option<u64> {
    let cache = VERIFIED_LEXICAL_CHECKSUMS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    cache
        .entries
        .iter()
        .flatten()
        .find_map(|(entry_ref, crc)| (*entry_ref == reference).then_some(*crc))
}

pub(super) fn remember_verified_lexical_checksum(reference: ObjectReference, checksum: u64) {
    let mut cache = VERIFIED_LEXICAL_CHECKSUMS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if let Some(slot) = cache
        .entries
        .iter_mut()
        .flatten()
        .find(|(entry_ref, _)| *entry_ref == reference)
    {
        slot.1 = checksum;
        return;
    }
    let slot = cache.next_slot;
    cache.entries[slot] = Some((reference, checksum));
    cache.next_slot = (slot + 1) % MAX_VERIFIED_LEXICAL_CHECKSUMS;
}

#[derive(Clone, Copy)]
pub(crate) struct Identity {
    pub(crate) source_epoch: Option<u64>,
    pub(crate) analyzer_digest: u64,
    pub(crate) documents_digest: u64,
}

pub(crate) struct OpenContext<'a, 'execution> {
    pub(crate) captured_file: Option<(u64, hawdb_storage::file_io::File)>,
    pub(crate) captured_object: Option<ObjectReference>,
    pub(crate) root: &'a Path,
    pub(crate) identity: Identity,
    pub(crate) config: LexicalProjectionConfig,
    pub(crate) admission: &'a ReadAdmission<'execution>,
    // Explicit per-artifact work boundary. A complete root constructor must
    // additionally account for cumulative physical work across its closure.
    pub(crate) max_artifact_read_bytes: u64,
    /// When true, validate only file length + 24-byte header at open time; block
    /// checksums and FST dictionary checksums are verified on demand reads.
    pub(crate) lazy_verify: bool,
    /// Immutable manifest source backing a bounded sparse posting directory (#1775).
    pub(crate) manifest_source: Option<super::ManifestDirectorySource<'a>>,
}

impl LexicalProjectionReader {
    /// Return the owned payload, so its caller can put it into the common
    /// Shared owner. A plain Arc<Self> would refund an in-payload guard before
    /// destroying the Arc control block covered by that same guard.
    pub(crate) fn load_admitted_manifest_bytes(
        context: OpenContext<'_, '_>,
        bytes: &[u8],
    ) -> Result<Option<Self>> {
        let OpenContext {
            captured_file,
            captured_object,
            root,
            identity,
            config,
            admission,
            max_artifact_read_bytes,
            lazy_verify,
            manifest_source,
        } = context;
        if admission.is_synchronous() && captured_file.is_none() {
            return Err(HawDBError::Execution(
                "synchronous decoding requires a source-held file".into(),
            ));
        }
        checkpoint(admission.task)?;
        if bytes.len() as u64 > config.max_manifest_bytes.get() {
            return Err(HawDBError::Storage(
                "lexical projection manifest exceeds its read budget".into(),
            ));
        }
        // This bounds arbitrary received bytes, not a trusted re-encoding of
        // a previously decoded body. Compact record arrays count as containers.
        let decode = json::decode_capacity(
            bytes,
            std::mem::size_of::<BlockDescriptor>(),
            2,
            admission.task,
        )?;
        let native = add(mul(native_path::bytes(root)?, 3)?, 4096)?;
        let retained =
            admission.retained(add(add(decode, build_manifest::reader_bytes())?, native)?)?;
        let decoded = ManifestBody::decode_with_context(bytes, Some(admission.task));
        checkpoint(admission.task)?;
        let mut manifest = decoded?;
        if manifest.source_graph_commit_epoch != identity.source_epoch
            || manifest.analyzer_digest != identity.analyzer_digest
            || manifest.documents_digest != identity.documents_digest
        {
            return Ok(None);
        }
        let required_term_bytes = manifest.required_term_bytes(Some(admission.task))?;
        super::admit_term_bytes(required_term_bytes, config.max_term_bytes)?;
        for block in &manifest.blocks {
            checkpoint(admission.task)?;
            if block.length > config.max_block_bytes.get() {
                return Err(HawDBError::Storage(
                    "lexical projection contains a block above the read admission limit".into(),
                ));
            }
        }
        let path = OwnedPath::join(
            root,
            Path::new(&manifest.artifact_file),
            admission.memory,
            admission.task,
        )?;
        let mut header = [0u8; 24];
        let mut prefix = 0;
        let mut visitor = |chunk: &[u8]| {
            let count = (header.len() - prefix).min(chunk.len());
            header[prefix..prefix + count].copy_from_slice(&chunk[..count]);
            prefix += count;
            Ok(())
        };
        let file = match captured_file {
            Some((generation, mut file)) => {
                if generation != manifest.generation {
                    return Err(HawDBError::StorageIntegrity(
                        "captured lexical generation differs from its producer reference".into(),
                    ));
                }
                if let Some(reference) = captured_object
                    && known_verified_lexical_checksum(reference)
                        == Some(manifest.artifact_checksum)
                    && verified_file_unchanged(reference, &file)
                {
                    file.seek(SeekFrom::Start(0))?;
                    admission.with_read_scope(
                        &file,
                        manifest.artifact_len,
                        max_artifact_read_bytes,
                        |reader| {
                            reader.read_exact(&mut header).map_err(|error| {
                                HawDBError::or_stop(&error, || {
                                    HawDBError::Storage(format!(
                                        "lexical projection artifact header read failed: {error}"
                                    ))
                                })
                            })
                        },
                    )?;
                    prefix = header.len();
                    file
                } else {
                    let verified = admission.visit_file_bound(
                        file,
                        manifest.artifact_len,
                        manifest.artifact_checksum,
                        max_artifact_read_bytes,
                        &mut visitor,
                    )?;
                    if let Some(reference) = captured_object
                        && verified_file_unchanged(reference, &verified)
                    {
                        remember_verified_lexical_checksum(reference, manifest.artifact_checksum);
                    }
                    verified
                }
            }
            None if lazy_verify => {
                let mut file = admission.open_bound_length(
                    &path,
                    manifest.artifact_len,
                    max_artifact_read_bytes,
                )?;
                file.seek(SeekFrom::Start(0))?;
                admission.with_read_scope(
                    &file,
                    manifest.artifact_len,
                    max_artifact_read_bytes,
                    |reader| {
                        reader.read_exact(&mut header).map_err(|error| {
                            HawDBError::or_stop(&error, || {
                                HawDBError::Storage(format!(
                                    "lexical projection artifact header read failed: {error}"
                                ))
                            })
                        })
                    },
                )?;
                prefix = header.len();
                file
            }
            None => admission.visit_bound(
                &path,
                manifest.artifact_len,
                manifest.artifact_checksum,
                max_artifact_read_bytes,
                &mut visitor,
            )?,
        };
        if prefix != header.len()
            || &header[..16] != ARTIFACT_HEADER
            || u64::from_le_bytes(header[16..24].try_into().expect("fixed header"))
                != manifest.generation
        {
            return Err(HawDBError::Storage(
                "lexical projection artifact header mismatch".into(),
            ));
        }
        let posting_directory = super::PostingBlockDirectory::build(
            &mut manifest.blocks,
            Some(bytes),
            manifest_source,
            config.max_block_bytes.get(),
        )?;
        let reader = Self {
            manifest,
            posting_directory,
            file: Arc::new(file),
            config,
            runtime_max_query_terms: std::sync::atomic::AtomicUsize::new(
                config.max_query_terms.get(),
            ),
            runtime_max_query_analyzed_terms: std::sync::atomic::AtomicUsize::new(
                config.max_query_analyzed_terms.get(),
            ),
            runtime_query_term_policy: std::sync::atomic::AtomicU8::new(
                config.query_term_policy.to_u8(),
            ),
            required_term_bytes,
            producer_references: None,
            verified_term_runs: super::VerifiedTermRuns::new(),
            _build_memory: None,
            _reader_memory: None,
        };
        let retained = if reader.posting_directory.is_paged() {
            let final_bytes = add(reader.retained_capacity_bytes(), native)?;
            if (final_bytes as u64) < hawdb_core::RuntimeMemoryPermit::bytes(&retained) {
                drop(retained);
                admission.retained(final_bytes)?
            } else {
                retained
            }
        } else {
            retained
        };
        let mut reader = reader;
        reader._reader_memory = Some(retained);
        Ok(Some(reader))
    }
}

#[cfg(test)]
mod tests;
