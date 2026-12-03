// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Retention-only decoding: bounded IO/hash steps and one record per step.
//! Callers must finish every retained manifest before removing any generation.
use super::*;
use crate::append_table::checkpoint::work_error;
use hawdb_integrity::IntegrityHasher;
use std::collections::BTreeSet;

pub(crate) enum AppendRetentionStep {
    Pending,
    Generation(u64),
    Complete,
}

pub(crate) struct AppendRetentionCursor {
    file: Option<File>,
    header: [u8; MANIFEST_HEADER_BYTES],
    payload: Vec<u8>,
    payload_len: usize,
    payload_hash: Option<IntegrityHasher>,
    manifest_hash: Option<IntegrityHasher>,
    offset: usize,
    schemas_left: usize,
    watermarks_left: usize,
    segments_left: usize,
    schemas: BTreeSet<String>,
    watermarks: BTreeSet<String>,
    previous_segment: Option<(u64, u64)>,
    config: AppendPublicationConfig,
}

fn corrupt(message: &str) -> AppendTableError {
    AppendTableError::Corruption(message.to_string())
}

impl AppendRetentionCursor {
    pub(crate) fn open(
        directory: &Path,
        generation: u64,
        config: AppendPublicationConfig,
    ) -> Result<Self, AppendTableError> {
        validate_config(config)?;
        let mut file = File::open(directory.join(append_generation_manifest_file(generation)))
            .map_err(durability("open append retention manifest"))?;
        let len = file
            .metadata()
            .map_err(durability("read append retention metadata"))?
            .len();
        if len > config.max_manifest_bytes as u64 {
            return Err(AppendTableError::Admission(
                "append retention manifest exceeds codec limit".to_string(),
            ));
        }
        let mut header = [0; MANIFEST_HEADER_BYTES];
        file.read_exact(&mut header)
            .map_err(durability("read append retention header"))?;
        if &header[..8] != MANIFEST_MAGIC
            || read_u16(&header, 8) != MANIFEST_VERSION
            || read_u16(&header, 10) != 0
            || read_u32(&header, 124) != 0
        {
            return Err(corrupt("append manifest header is invalid"));
        }
        let schemas_left = read_u32(&header, 36) as usize;
        let segments_left = read_u32(&header, 40) as usize;
        let watermarks_left = read_u32(&header, 120) as usize;
        let payload_len = to_usize(read_u64(&header, 44), "manifest payload length")?;
        let previous = read_u64(&header, 28);
        if generation == 0
            || read_u64(&header, 12) != generation
            || (read_u64(&header, 20) == 0 && (schemas_left != 0 || segments_left != 0))
            || schemas_left > config.max_schemas
            || watermarks_left > config.max_schemas
            || segments_left > config.max_segments
            || MANIFEST_HEADER_BYTES
                .checked_add(payload_len)
                .map(|n| n as u64)
                != Some(len)
            || (previous != 0 && previous >= generation)
        {
            return Err(corrupt(
                "append manifest identity, counts, or payload length is invalid",
            ));
        }
        let mut manifest_hash = IntegrityHasher::new();
        manifest_hash.update(&header[..MANIFEST_INTEGRITY_OFFSET]);
        manifest_hash.update(&header[MANIFEST_INTEGRITY_TRAILER_OFFSET..]);
        Ok(Self {
            file: Some(file),
            header,
            payload: Vec::with_capacity(payload_len),
            payload_len,
            payload_hash: Some(IntegrityHasher::new()),
            manifest_hash: Some(manifest_hash),
            offset: 0,
            schemas_left,
            watermarks_left,
            segments_left,
            schemas: BTreeSet::new(),
            watermarks: BTreeSet::new(),
            previous_segment: None,
            config,
        })
    }

    pub(crate) fn advance(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<AppendRetentionStep, AppendTableError> {
        work.checkpoint().map_err(work_error)?;
        if let Some(file) = &mut self.file {
            let count = (self.payload_len - self.payload.len()).min(64 * 1024);
            if count != 0 {
                let mut buffer = [0; 64 * 1024];
                file.read_exact(&mut buffer[..count])
                    .map_err(durability("read append retention payload"))?;
                self.payload_hash
                    .as_mut()
                    .expect("payload hash")
                    .update(&buffer[..count]);
                self.manifest_hash
                    .as_mut()
                    .expect("manifest hash")
                    .update(&buffer[..count]);
                self.payload.extend_from_slice(&buffer[..count]);
                work.checkpoint().map_err(work_error)?;
                return Ok(AppendRetentionStep::Pending);
            }
            if file
                .metadata()
                .map_err(durability("recheck append retention metadata"))?
                .len()
                != (MANIFEST_HEADER_BYTES + self.payload_len) as u64
            {
                return Err(corrupt("append manifest length changed"));
            }
            let payload_digest = self.payload_hash.take().expect("payload hash").finish();
            let manifest_digest = self.manifest_hash.take().expect("manifest hash").finish();
            if payload_digest.sha256.as_bytes() != &self.header[52..84]
                || manifest_digest.crc32c.get() != read_u32(&self.header, 84)
                || manifest_digest.sha256.as_bytes() != &self.header[88..120]
            {
                return Err(corrupt("append manifest checksum mismatch"));
            }
            self.file = None;
            return Ok(AppendRetentionStep::Pending);
        }
        let mut decoder = Decoder::new(&self.payload[self.offset..]);
        let result = if self.schemas_left != 0 {
            let record = decoder.bytes(self.config.max_schema_bytes, "append schema")?;
            let batch = decode_append_wal_batch(record, AppendDecodeLimits::wal())?;
            let [AppendWrite::CreateTable { schema }] = batch.transaction.writes.as_slice() else {
                return Err(corrupt(
                    "append manifest schema record has an invalid shape",
                ));
            };
            if batch.epoch != 0 || !self.schemas.insert(schema.name.clone()) {
                return Err(corrupt(
                    "append manifest schema record has a non-zero epoch or duplicate name",
                ));
            }
            self.schemas_left -= 1;
            AppendRetentionStep::Pending
        } else if self.watermarks_left != 0 {
            let table =
                decoder.string(self.config.max_schema_bytes, "append generated-order table")?;
            decoder.take(8, "append generated-order watermark")?;
            if !self.watermarks.insert(table) {
                return Err(corrupt(
                    "append manifest contains duplicate generated-order watermarks",
                ));
            }
            self.watermarks_left -= 1;
            AppendRetentionStep::Pending
        } else if self.segments_left != 0 {
            let generation = decoder.u64()?;
            let epoch = decoder.u64()?;
            decode_artifact(&mut decoder)?;
            if generation > read_u64(&self.header, 12)
                || epoch > read_u64(&self.header, 20)
                || self
                    .previous_segment
                    .is_some_and(|(g, e)| g >= generation || e > epoch)
            {
                return Err(corrupt(
                    "append manifest segment bindings are unordered or newer than the generation",
                ));
            }
            self.previous_segment = Some((generation, epoch));
            self.segments_left -= 1;
            AppendRetentionStep::Generation(generation)
        } else {
            decoder.finish("append manifest")?;
            return Ok(AppendRetentionStep::Complete);
        };
        self.offset += decoder.consumed_bytes();
        work.checkpoint().map_err(work_error)?;
        Ok(result)
    }
}
