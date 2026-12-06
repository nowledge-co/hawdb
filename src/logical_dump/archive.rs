// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Portable single-buffer framing for logical dump archives.
//!
//! Used when an embedding host (such as a browser Worker persisting into OPFS)
//! has no POSIX filesystem directory tree for [`super::Database::export_logical_dump`]
//! and instead stores a self-contained checksummed archive of the exact same
//! logical dump format 1 files (`manifest.json`, `schema.json`, `data/*`).

use std::collections::BTreeMap;

use super::files::validate_entry_path;
use super::value::malformed;
use crate::{HawDBError, Result};

const ARCHIVE_MAGIC: &[u8; 8] = b"HWDUMP01";
const ARCHIVE_MAGIC_PREFIX: &[u8; 6] = b"HWDUMP";
const ARCHIVE_FORMAT_VERSION: u16 = 1;
const MAX_ARCHIVE_FILES: usize = 65_536;

pub(super) fn encode_archive(files: &BTreeMap<String, Vec<u8>>) -> Result<Vec<u8>> {
    let count = u32::try_from(files.len()).map_err(|_| {
        HawDBError::Storage("logical dump archive exceeds maximum file count".into())
    })?;
    let mut capacity = ARCHIVE_MAGIC.len() + 4 + 4;
    for (path, data) in files {
        capacity = capacity
            .saturating_add(4)
            .saturating_add(path.len())
            .saturating_add(8)
            .saturating_add(data.len());
    }
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(ARCHIVE_MAGIC);
    out.extend_from_slice(&count.to_le_bytes());
    for (path, data) in files {
        validate_entry_path(path)?;
        let path_len = u32::try_from(path.len()).map_err(|_| {
            HawDBError::Storage(format!(
                "logical dump archive entry path {path:?} exceeds u32 length"
            ))
        })?;
        let data_len = u64::try_from(data.len()).map_err(|_| {
            HawDBError::Storage(format!(
                "logical dump archive entry {path:?} exceeds u64 length"
            ))
        })?;
        out.extend_from_slice(&path_len.to_le_bytes());
        out.extend_from_slice(path.as_bytes());
        out.extend_from_slice(&data_len.to_le_bytes());
        out.extend_from_slice(data);
    }
    let crc = hawdb_integrity::crc32c(&out).get();
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

pub(super) fn decode_archive(bytes: &[u8]) -> Result<BTreeMap<String, Vec<u8>>> {
    if bytes.len() < ARCHIVE_MAGIC.len() + 4 + 4 {
        return Err(malformed("logical dump archive is truncated"));
    }
    let magic = &bytes[..ARCHIVE_MAGIC.len()];
    if magic != ARCHIVE_MAGIC {
        if let Some(version_bytes) = magic.strip_prefix(ARCHIVE_MAGIC_PREFIX)
            && version_bytes.len() == 2
            && version_bytes.iter().all(u8::is_ascii_digit)
        {
            let found =
                u16::from(version_bytes[0] - b'0') * 10 + u16::from(version_bytes[1] - b'0');
            return Err(HawDBError::UnsupportedStorageFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    format: hawdb_core::LOGICAL_DUMP_FORMAT,
                    found,
                    supported: ARCHIVE_FORMAT_VERSION,
                },
            ));
        }
        return Err(malformed("logical dump archive has an unrecognized header"));
    }
    let payload_end = bytes.len() - 4;
    let stored_crc = u32::from_le_bytes(bytes[payload_end..].try_into().expect("4-byte CRC32C"));
    let actual_crc = hawdb_integrity::crc32c(&bytes[..payload_end]).get();
    if stored_crc != actual_crc {
        return Err(malformed(
            "logical dump archive CRC32C checksum mismatch; the archive is damaged or incomplete",
        ));
    }

    let mut cursor = ARCHIVE_MAGIC.len();
    let count = read_u32(bytes, &mut cursor, payload_end)? as usize;
    if count > MAX_ARCHIVE_FILES {
        return Err(malformed(format!(
            "logical dump archive declares {count} files, above the {MAX_ARCHIVE_FILES}-file limit"
        )));
    }
    let mut files = BTreeMap::new();
    for _ in 0..count {
        let path_len = read_u32(bytes, &mut cursor, payload_end)? as usize;
        let path_bytes = read_slice(bytes, &mut cursor, payload_end, path_len)?;
        let path = std::str::from_utf8(path_bytes)
            .map_err(|error| malformed(format!("archive entry path is not valid UTF-8: {error}")))?
            .to_string();
        validate_entry_path(&path)?;
        let data_len = read_u64(bytes, &mut cursor, payload_end)?;
        let data_len = usize::try_from(data_len)
            .map_err(|_| malformed(format!("archive entry {path:?} length overflows usize")))?;
        let data = read_slice(bytes, &mut cursor, payload_end, data_len)?;
        if files.insert(path.clone(), data.to_vec()).is_some() {
            return Err(malformed(format!(
                "logical dump archive contains duplicate entry {path:?}"
            )));
        }
    }
    if cursor != payload_end {
        return Err(malformed(
            "logical dump archive contains trailing bytes after the declared entries",
        ));
    }
    Ok(files)
}

fn read_u32(bytes: &[u8], cursor: &mut usize, limit: usize) -> Result<u32> {
    let slice = read_slice(bytes, cursor, limit, 4)?;
    Ok(u32::from_le_bytes(slice.try_into().expect("4 bytes")))
}

fn read_u64(bytes: &[u8], cursor: &mut usize, limit: usize) -> Result<u64> {
    let slice = read_slice(bytes, cursor, limit, 8)?;
    Ok(u64::from_le_bytes(slice.try_into().expect("8 bytes")))
}

fn read_slice<'a>(
    bytes: &'a [u8],
    cursor: &mut usize,
    limit: usize,
    len: usize,
) -> Result<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .filter(|&end| end <= limit)
        .ok_or_else(|| malformed("logical dump archive entry is truncated"))?;
    let slice = &bytes[*cursor..end];
    *cursor = end;
    Ok(slice)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Database, DatabaseConfig};
    use crate::logical_dump::verify_logical_dump_archive;
    use crate::Value;

    fn append_crc(mut body: Vec<u8>) -> Vec<u8> {
        let crc = hawdb_integrity::crc32c(&body).get();
        body.extend_from_slice(&crc.to_le_bytes());
        body
    }

    #[test]
    fn archive_round_trips_graph_and_relational_state_without_filesystem() {
        let mut source = Database::new();
        source
            .query("CREATE (:Memory {id: 9223372036854775807, title: 'OPFS'})-[:MENTIONS {weight: 7}]->(:Entity {name: 'HawDB'})")
            .unwrap();
        source
            .query_sql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        source
            .query_sql("INSERT INTO notes (id, body) VALUES (1, 'hello'), (2, 'browser')")
            .unwrap();

        let (archive, export_report) = source.export_logical_dump_archive().unwrap();
        assert!(archive.starts_with(b"HWDUMP01"));
        assert_eq!(export_report.node_count, 2);
        assert_eq!(export_report.relationship_count, 1);

        let verify_report = verify_logical_dump_archive(&archive).unwrap();
        assert_eq!(verify_report.manifest_sha256, export_report.manifest_sha256);
        assert_eq!(verify_report.node_count, 2);
        assert_eq!(verify_report.relationship_count, 1);

        let config = DatabaseConfig {
            max_read_result_rows: Some(256),
            max_read_result_payload_bytes: Some(1024 * 1024),
            ..DatabaseConfig::default()
        };
        let (mut restored, import_report) =
            Database::import_logical_dump_archive_with_config(&archive, config).unwrap();
        assert_eq!(import_report.manifest_sha256, export_report.manifest_sha256);
        assert_eq!(import_report.node_count, 2);
        assert_eq!(import_report.relationship_count, 1);

        let graph = restored
            .query("MATCH (m:Memory)-[r:MENTIONS]->(e:Entity) RETURN m.id AS id, r.weight AS w, e.name AS name")
            .unwrap();
        assert_eq!(graph.rows.len(), 1);
        assert_eq!(graph.rows[0].get("id"), Some(&Value::Int(i64::MAX)));
        assert_eq!(graph.rows[0].get("w"), Some(&Value::Int(7)));
        assert_eq!(
            graph.rows[0].get("name"),
            Some(&Value::String("HawDB".into()))
        );

        let sql = restored
            .query_sql("SELECT id, body FROM notes ORDER BY id ASC")
            .unwrap();
        assert_eq!(sql.rows.len(), 2);
        assert_eq!(
            sql.rows[0].get("body"),
            Some(&Value::String("hello".into()))
        );
        assert_eq!(
            sql.rows[1].get("body"),
            Some(&Value::String("browser".into()))
        );
    }

    #[test]
    fn archive_round_trips_empty_database() {
        let source = Database::new();
        let (archive, export_report) = source.export_logical_dump_archive().unwrap();
        assert_eq!(export_report.node_count, 0);
        assert_eq!(export_report.relationship_count, 0);
        let (mut restored, import_report) =
            Database::import_logical_dump_archive_with_config(&archive, DatabaseConfig::default())
                .unwrap();
        assert_eq!(import_report.node_count, 0);
        assert_eq!(restored.query("MATCH (n) RETURN n").unwrap().rows.len(), 0);
    }

    #[test]
    fn archive_rejects_corruption_truncation_trailing_duplicates_traversal_and_future_version() {
        let mut source = Database::new();
        source.query("CREATE (:Note {id: 1})").unwrap();
        let (archive, _) = source.export_logical_dump_archive().unwrap();

        let mut flipped = archive.clone();
        let mid = flipped.len() / 2;
        flipped[mid] ^= 0x01;
        assert!(matches!(
            verify_logical_dump_archive(&flipped),
            Err(HawDBError::StorageIntegrity(_))
        ));

        assert!(matches!(
            verify_logical_dump_archive(&archive[..archive.len() - 1]),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert!(matches!(
            verify_logical_dump_archive(&archive[..8]),
            Err(HawDBError::StorageIntegrity(_))
        ));

        let mut future = archive.clone();
        future[..8].copy_from_slice(b"HWDUMP99");
        assert!(matches!(
            verify_logical_dump_archive(&future),
            Err(HawDBError::UnsupportedStorageFormat(
                hawdb_core::StorageFormatError::UnsupportedVersion {
                    found: 99,
                    supported: 1,
                    ..
                }
            ))
        ));

        // Trailing bytes after declared entries (with a freshly computed CRC32C).
        let mut trailing_body = archive[..archive.len() - 4].to_vec();
        trailing_body.push(0xAA);
        assert!(matches!(
            decode_archive(&append_crc(trailing_body)),
            Err(HawDBError::StorageIntegrity(_))
        ));

        // Duplicate entries with valid CRC32C.
        let mut dup = Vec::new();
        dup.extend_from_slice(ARCHIVE_MAGIC);
        dup.extend_from_slice(&2u32.to_le_bytes());
        for _ in 0..2 {
            let path = b"schema.json";
            dup.extend_from_slice(&(path.len() as u32).to_le_bytes());
            dup.extend_from_slice(path);
            dup.extend_from_slice(&2u64.to_le_bytes());
            dup.extend_from_slice(b"{}");
        }
        assert!(matches!(
            decode_archive(&append_crc(dup)),
            Err(HawDBError::StorageIntegrity(_))
        ));

        // Path traversal rejected both on encode and on decode.
        let bad_map = BTreeMap::from([("../escape".to_string(), b"x".to_vec())]);
        assert!(matches!(
            encode_archive(&bad_map),
            Err(HawDBError::StorageIntegrity(_))
        ));
        let mut traversal = Vec::new();
        traversal.extend_from_slice(ARCHIVE_MAGIC);
        traversal.extend_from_slice(&1u32.to_le_bytes());
        let bad_path = b"../escape";
        traversal.extend_from_slice(&(bad_path.len() as u32).to_le_bytes());
        traversal.extend_from_slice(bad_path);
        traversal.extend_from_slice(&1u64.to_le_bytes());
        traversal.extend_from_slice(b"x");
        assert!(matches!(
            decode_archive(&append_crc(traversal)),
            Err(HawDBError::StorageIntegrity(_))
        ));
    }
}
