// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Retained row-manifest authentication/decoding for automatic reclamation.
//! No complete-manifest decoder or validator is called at the final boundary.
use super::super::reader::RelationalRowPageRootReader;
use super::*;
use crate::background::CheckpointWorkContext;

enum Phase {
    Read,
    Tables,
    TableHash,
    Occupancy,
    Finish,
    Reader,
}

pub(crate) struct RowPageRetentionCursor {
    directory: std::path::PathBuf,
    file: Option<File>,
    header: [u8; MANIFEST_HEADER_BYTES],
    payload: Vec<u8>,
    payload_len: usize,
    integrity: Option<IntegrityHasher>,
    root_hash: Option<IntegrityHasher>,
    manifest: Option<RelationalRowPageRootManifest>,
    layout: IndexSchemaLayout,
    config: RelationalRowPagePublicationConfig,
    table_count: usize,
    tables_end: usize,
    trailer: usize,
    offset: usize,
    expected_descriptor: u64,
    canonical: Vec<u8>,
    hash_offset: usize,
    occupancy: OccupancyValidation,
    phase: Phase,
}

impl RowPageRetentionCursor {
    pub(crate) fn open(
        directory: &Path,
        generation: u64,
        config: RelationalRowPagePublicationConfig,
    ) -> Result<Self, RelationalRowPagePublicationError> {
        let mut file = File::open(directory.join(
            super::super::relational_row_page_manifest_generation_file(generation),
        ))
        .map_err(durability("open retained row-page manifest"))?;
        let len = file
            .metadata()
            .map_err(durability("read retained row-page manifest metadata"))?
            .len();
        if len > config.max_manifest_bytes.get() as u64 {
            return Err(RelationalRowPagePublicationError::Admission(
                "row-page manifest exceeds codec byte limit".into(),
            ));
        }
        let mut header = [0; MANIFEST_HEADER_BYTES];
        file.read_exact(&mut header)
            .map_err(durability("read retained row-page manifest header"))?;
        let (manifest, layout, table_count, payload_len) =
            decode_header(&header, len as usize, config, None)?;
        if manifest.generation != generation {
            return Err(RelationalRowPagePublicationError::Corrupt(
                "row-page generation manifest identity mismatch".into(),
            ));
        }
        let mut integrity = IntegrityHasher::new();
        integrity.update(&header[..MANIFEST_INTEGRITY_OFFSET]);
        Ok(Self {
            directory: directory.into(),
            file: Some(file),
            header,
            payload: Vec::with_capacity(payload_len),
            payload_len,
            integrity: Some(integrity),
            root_hash: Some(IntegrityHasher::new()),
            manifest: Some(manifest),
            layout,
            config,
            table_count,
            tables_end: 0,
            trailer: 0,
            offset: 0,
            expected_descriptor: 0,
            canonical: Vec::new(),
            hash_offset: 0,
            occupancy: OccupancyValidation::default(),
            phase: Phase::Read,
        })
    }

    // Remaining payload bytes and remaining table records. This is observation,
    // not a work budget; neither progress nor a caller task context is reset.
    pub(crate) fn progress(&self) -> (usize, usize) {
        (
            self.payload_len - self.payload.len(),
            self.table_count
                - self
                    .manifest
                    .as_ref()
                    .map_or(self.table_count, |m| m.tables.len()),
        )
    }

    pub(crate) fn advance(
        &mut self,
        work: &CheckpointWorkContext,
    ) -> Result<Option<RelationalRowPageRootReader>, RelationalRowPagePublicationError> {
        finish_work(Some(work))?;
        match self.phase {
            Phase::Read => {
                let count = (self.payload_len - self.payload.len()).min(64 * 1024);
                let file = self.file.as_mut().expect("reading manifest");
                if count != 0 {
                    let mut buffer = [0; 64 * 1024];
                    file.read_exact(&mut buffer[..count])
                        .map_err(durability("read retained row-page payload"))?;
                    self.integrity
                        .as_mut()
                        .expect("manifest integrity")
                        .update(&buffer[..count]);
                    self.payload.extend_from_slice(&buffer[..count]);
                } else {
                    if file
                        .metadata()
                        .map_err(durability("recheck retained row-page manifest"))?
                        .len()
                        != (MANIFEST_HEADER_BYTES + self.payload_len) as u64
                    {
                        return Err(RelationalRowPagePublicationError::Corrupt(
                            "row-page manifest length changed".into(),
                        ));
                    }
                    let digest = self.integrity.take().expect("manifest integrity").finish();
                    if digest.crc32c.get() != read_u32(&self.header[280..284])
                        || digest.sha256.as_bytes() != &self.header[284..316]
                    {
                        return Err(RelationalRowPagePublicationError::Corrupt(
                            "row-page manifest checksum mismatch".into(),
                        ));
                    }
                    self.file = None;
                    self.trailer = self
                        .payload_len
                        .checked_sub(OCCUPANCY_TRAILER_BYTES)
                        .ok_or_else(|| {
                            RelationalRowPagePublicationError::Corrupt(
                                "row-page manifest lacks its occupancy trailer".into(),
                            )
                        })?;
                    let count = read_u32(&self.payload[self.trailer + 8..]) as usize;
                    self.tables_end = count
                        .checked_mul(PHYSICAL_GENERATION_BYTES)
                        .and_then(|n| self.trailer.checked_sub(n))
                        .ok_or_else(|| {
                            RelationalRowPagePublicationError::Corrupt(
                                "row-page physical-generation count exceeds payload".into(),
                            )
                        })?;
                    self.manifest
                        .as_mut()
                        .expect("manifest")
                        .relocated_page_count =
                        read_u64(&self.payload[self.trailer..self.trailer + 8]);
                    self.phase = Phase::Tables;
                }
            }
            Phase::Tables => {
                let manifest = self.manifest.as_mut().expect("manifest");
                if manifest.tables.len() == self.table_count {
                    if self.offset != self.tables_end {
                        return Err(RelationalRowPagePublicationError::Corrupt(
                            "row-page manifest contains trailing table bytes".into(),
                        ));
                    }
                    self.phase = Phase::Occupancy;
                } else {
                    let table = decode_table(
                        &self.payload[..self.tables_end],
                        &mut self.offset,
                        self.config,
                        Some(work),
                        self.layout,
                    )?;
                    validate_table(
                        &table,
                        self.config,
                        ErrorClass::Corrupt,
                        Some(work),
                        &mut self.expected_descriptor,
                        manifest.tables.last().map(|t| t.table.as_str()),
                    )?;
                    // Preserve canonical root-set authentication (including older
                    // schema layouts), rather than trusting the raw payload hash.
                    self.canonical =
                        encode_tables(std::slice::from_ref(&table), Some(work), self.layout)?;
                    self.hash_offset = 0;
                    manifest.tables.push(table);
                    self.phase = Phase::TableHash;
                }
            }
            Phase::TableHash => {
                let end = self
                    .hash_offset
                    .saturating_add(64 * 1024)
                    .min(self.canonical.len());
                self.root_hash
                    .as_mut()
                    .expect("root integrity")
                    .update(&self.canonical[self.hash_offset..end]);
                self.hash_offset = end;
                if end == self.canonical.len() {
                    self.phase = Phase::Tables;
                }
            }
            Phase::Occupancy => {
                let manifest = self.manifest.as_mut().expect("manifest");
                if self.offset == self.trailer {
                    self.phase = Phase::Finish;
                } else {
                    let entry = &self.payload[self.offset..self.offset + PHYSICAL_GENERATION_BYTES];
                    let entry = RelationalRowPagePhysicalGeneration {
                        generation: read_u64(&entry[..8]),
                        allocated_pages: read_u64(&entry[8..16]),
                        allocated_bytes: read_u64(&entry[16..24]),
                        live_pages: read_u64(&entry[24..32]),
                        live_bytes: read_u64(&entry[32..40]),
                    };
                    self.occupancy.push(
                        &entry,
                        manifest,
                        self.config,
                        ErrorClass::Corrupt,
                        Some(work),
                    )?;
                    manifest.physical_generations.push(entry);
                    self.offset += PHYSICAL_GENERATION_BYTES;
                }
            }
            Phase::Finish => {
                let manifest = self.manifest.as_ref().expect("manifest");
                validate_manifest_scalars(manifest, self.config, ErrorClass::Corrupt, Some(work))?;
                self.occupancy
                    .finish(manifest, ErrorClass::Corrupt, Some(work))?;
                if self.expected_descriptor != manifest.root_page_count
                    || self
                        .root_hash
                        .take()
                        .expect("root integrity")
                        .finish()
                        .sha256
                        != manifest.root_set_digest
                {
                    return Err(RelationalRowPagePublicationError::Corrupt(
                        "row-page root-set digest or descriptor coverage mismatch".into(),
                    ));
                }
                self.phase = Phase::Reader;
            }
            Phase::Reader => {
                return RelationalRowPageRootReader::from_manifest(
                    &self.directory,
                    self.manifest.take().expect("complete manifest"),
                    self.config,
                )
                .map(Some);
            }
        }
        finish_work(Some(work))?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_manifest_preserves_all_supported_schema_layouts() {
        let directory = std::env::temp_dir().join(format!(
            "hawdb-row-retention-layouts-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&directory).unwrap();
        let config = RelationalRowPagePublicationConfig::default();
        let schema = crate::relational::row_page::test_row_page_schema("documents", 2);
        let tables = vec![RelationalRowPageTableRoot {
            last_row_id: 0,
            table: "documents".into(),
            schema_digest: crate::relational::row_page::test_row_page_schema_digest("documents", 2),
            schema,
            column_count: NonZeroU32::new(2).unwrap(),
            row_count: 0,
            next_page_id: NonZeroU64::new(1).unwrap(),
            first_descriptor: 0,
            page_count: 0,
            lower_bound: vec![],
            upper_bound: vec![],
        }];
        let empty = RelationalRowPageArtifactMetadata {
            encoded_len: 0,
            encoded_crc32c: integrity_digest(&[]).crc32c.get(),
            encoded_sha256: integrity_digest(&[]).sha256,
        };
        let manifest = RelationalRowPageRootManifest {
            generation: 7,
            source_commit_epoch: 11,
            previous_generation: Some(6),
            target_page_bytes: config.target_page_bytes.get() as u64,
            max_page_bytes: config.page_limits.max_page_bytes.get() as u64,
            dirty_page_count: 0,
            relocated_page_count: 0,
            root_page_count: 0,
            page_artifact: empty,
            root_descriptor_artifact: empty,
            root_key_artifact: empty,
            root_set_digest: root_set_digest(&tables).unwrap(),
            overflow_root: None,
            tables,
            physical_generations: vec![],
        };
        for name in [
            super::super::super::relational_row_page_artifact_file(7),
            super::super::super::relational_row_page_root_descriptor_file(7),
            super::super::super::relational_row_page_root_key_file(7),
        ] {
            fs::write(directory.join(name), []).unwrap();
        }
        let baseline = encode_manifest(&manifest, config).unwrap();
        let path =
            directory.join(super::super::super::relational_row_page_manifest_generation_file(7));
        for (version, layout) in [
            (2, IndexSchemaLayout::Full),
            (3, IndexSchemaLayout::Predicate),
            (4, IndexSchemaLayout::Include),
            (5, IndexSchemaLayout::Combined),
        ] {
            let tables = encode_tables(&manifest.tables, None, layout).unwrap();
            let mut encoded = baseline[..MANIFEST_HEADER_BYTES].to_vec();
            encoded[..8].copy_from_slice(format!("SKRPGM{version:02}").as_bytes());
            encoded[200..232].copy_from_slice(integrity_digest(&tables).sha256.as_bytes());
            encoded[64..68]
                .copy_from_slice(&((tables.len() + OCCUPANCY_TRAILER_BYTES) as u32).to_le_bytes());
            encoded.extend_from_slice(&tables);
            encoded.extend_from_slice(&[0; OCCUPANCY_TRAILER_BYTES]);
            let mut hasher = IntegrityHasher::new();
            hasher.update(&encoded[..280]);
            hasher.update(&encoded[316..]);
            let digest = hasher.finish();
            encoded[280..284].copy_from_slice(&digest.crc32c.get().to_le_bytes());
            encoded[284..316].copy_from_slice(digest.sha256.as_bytes());
            fs::write(&path, encoded).unwrap();
            let expected =
                RelationalRowPageRootReader::open_generation(&directory, 7, config).unwrap();
            let mut cursor = RowPageRetentionCursor::open(&directory, 7, config).unwrap();
            let mut result = None;
            for _ in 0..100 {
                if let Some(reader) = cursor.advance(&Default::default()).unwrap() {
                    result = Some(reader);
                    break;
                }
            }
            assert_eq!(
                result.expect("cursor completed").manifest(),
                expected.manifest(),
                "layout {version}"
            );
        }
        fs::remove_dir_all(directory).unwrap();
    }
}
