// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Reader-version gate for the search projection selector manifest (#1763).
//!
//! The selector (`search_projection_manifest.hawdb`) is decoded strictly
//! (`deny_unknown_fields`), so a field written by a newer HawDB used to fail
//! an older reader as `HawDBError::Storage`, which hosts treat as corruption.
//! Selectors that need more than the base reader now carry
//! `min_reader_version`. A reader first checks that field without decoding
//! the rest of the body and refuses a newer selector with the typed
//! `HawDBError::UnsupportedStorageFormat`. Only then does it decode strictly.
//!
//! The selector gates its whole closure: the resident snapshot, layouts,
//! lexical manifests and mutation runs are all reached through it. The bump
//! policy is documented in `docs/SEARCH_PROJECTION_MANIFEST_VERSION.md`.

use crate::checksum_bytes;
use crate::error::{HawDBError, Result};
use hawdb_core::{StorageFormatError, SEARCH_PROJECTION_MANIFEST_FORMAT};
use serde::Deserialize;

/// Version 1: every selector field written before #1763. Selectors at this
/// version omit both version fields, so they stay byte-identical to, and
/// readable by, releases that predate the version fields.
pub(super) const BASE_VERSION: u16 = 1;

/// Version 2 adds `content_source_graph_commit_epoch` (#1756), written only by
/// a metadata-only epoch advance, together with the version fields.
pub(super) const CONTENT_EPOCH_VERSION: u16 = 2;

/// Version 3 adds `content_encoding: "blocks1"` on a content segment entry
/// (#1917): its payload artifact frames each descriptor segment as
/// independently compressed and checksummed blocks behind an index.
pub(super) const CONTENT_BLOCKS_VERSION: u16 = 3;

/// Version 4 adds a segment's `descriptor_version`, written when the segment
/// descriptor uses the V4 grammar that can omit a field's value set (#1746).
/// Older readers reject that descriptor, so the selector refuses them first.
pub(super) const VALUE_SUMMARY_VERSION: u16 = 4;

/// Version 5 adds `metadata_encoding: "blocks1"` on a content segment entry:
/// its metadata sidecar frames binary records in independently checksummed
/// `HDMBLK01` blocks with compact `HDPOST03` postings.
pub(super) const METADATA_BLOCKS_VERSION: u16 = 5;

/// Version 6 adds `vector_storage: "deduplicated"` on a content segment entry:
/// `HDCBLK01` omits duplicate raw embeddings (`FLAG_EXTERNAL_EMBEDDINGS`) and
/// `HDVSEG03` stores only the ordinal-to-ID head when `HDANN002` holds the
/// canonical raw vectors.
pub(super) const COMPACT_VECTOR_STORAGE_VERSION: u16 = 6;

/// Version 7 adds `vector_quantization: "float16_diskann_rabitq"` on the
/// selector manifest and segments: `HDANN003` stores separated DiskANN graph
/// adjacency, an embedded 4-bit `SKRQBF01` section (mapped prefix), and
/// unmapped IEEE-754 `f16` raw vectors read on demand via `pread`.
pub(super) const QUANTIZED_F16_DISKANN_RABITQ_VERSION: u16 = 7;

/// Version 8 adds `vector_quantization: "rabitq_4bit_only"` on the selector
/// manifest and segments: 4-bit `SKRQBF01` carries the sole vector index
/// without raw `f32`/`f16` vectors (`HDVSEG03` ID-only).
pub(super) const QUANTIZED_RABITQ_4BIT_ONLY_VERSION: u16 = 8;

/// Version 9 adds `lexical_analyzer_mode: "unicode_fold"` on the selector
/// manifest, selecting the v4 Unicode diacritic/ligature folding analyzer.
pub(crate) const UNICODE_FOLD_ANALYZER_VERSION: u16 = 9;

/// Version 10 adds optional V5 segment descriptors (`HAWDB_SEARCH_SEGMENTS_V5`,
/// `descriptor_version: 5`) carrying exact `i64` / timestamp-millis typed
/// metadata synopses for opt-in interval and bitemporal segment pruning.
pub(crate) const TYPED_METADATA_SYNOPSIS_VERSION: u16 = 10;

/// Version 11 adds `analyzer_language` on the selector manifest, selecting an
/// opt-in per-language Snowball analyzer (v5 digest prefix; requires
/// `lexical_analyzer_mode: "unicode_fold"`).
pub(crate) const LEGACY_LANGUAGE_ANALYZER_VERSION: u16 = 11;

/// Version 12 uses a single stem per word and SQL-compatible CJK terms.
pub(crate) const LANGUAGE_ANALYZER_VERSION: u16 = 12;

/// Version 13 adds optional `compound_splitting: true` on the selector manifest
/// for deterministic opt-in German/Dutch/Swedish compound splitting (#2532).
pub(crate) const COMPOUND_SPLITTING_VERSION: u16 = 13;

/// Version 14 gates opt-in CJK language analyzers (`"chinese"`, `"japanese"`,
/// `"korean"`) on the selector manifest (#2532). European language analyzers
/// stay at version 12 and compound-splitting analyzers stay at version 13.
pub(crate) const CJK_LANGUAGE_ANALYZER_VERSION: u16 = 14;

/// Version 15 gates opt-in Indic language analyzers (`"malayalam"`, `"tamil"`)
/// on the selector manifest (#2826). European language analyzers stay at
/// version 12, compound-splitting analyzers stay at version 13, and CJK
/// analyzers stay at version 14.
pub(crate) const INDIC_LANGUAGE_ANALYZER_VERSION: u16 = 15;

/// Version 16 gates the opt-in Hindi (Devanagari) language analyzer (`"hindi"`)
/// on the selector manifest (#2826). Malayalam and Tamil analyzers stay at
/// version 15, CJK analyzers at version 14, compound-splitting analyzers at
/// version 13, and European language analyzers at version 12.
pub(crate) const HINDI_LANGUAGE_ANALYZER_VERSION: u16 = 16;

/// The highest selector version this reader decodes. It is also the
/// `format_version` this writer stamps on a selector above the base version.
pub(super) const READER_VERSION: u16 = HINDI_LANGUAGE_ANALYZER_VERSION;

/// Returns the minimum selector version required for `language`.
pub(crate) const fn analyzer_language_min_version(language: crate::SearchLanguage) -> u16 {
    match language {
        crate::SearchLanguage::Hindi => HINDI_LANGUAGE_ANALYZER_VERSION,
        crate::SearchLanguage::Malayalam | crate::SearchLanguage::Tamil => {
            INDIC_LANGUAGE_ANALYZER_VERSION
        }
        _ if language.is_cjk() => CJK_LANGUAGE_ANALYZER_VERSION,
        _ => LANGUAGE_ANALYZER_VERSION,
    }
}

pub(super) const fn base_version() -> u16 {
    BASE_VERSION
}

pub(super) fn is_base_version(version: &u16) -> bool {
    *version == BASE_VERSION
}

/// Every top-level envelope field except `body` is fixed by
/// `SearchOutOfCoreManifestEnvelope`; the writer is `serde_json`'s compact
/// serializer, so the body is the bytes between these markers.
const BODY_PREFIX: &[u8] = b"{\"body\":";
const CHECKSUM_MARKER: &[u8] = b",\"checksum\":";

/// Only the version fields. No `deny_unknown_fields`: a newer writer's other
/// fields are ignored here and rejected by the strict decode that follows.
#[derive(Deserialize)]
struct VersionProbe {
    #[serde(default)]
    min_reader_version: Option<u64>,
}

/// Refuse a selector that requires a newer reader, before its fields are
/// decoded. The refusal is reported only for an intact envelope whose
/// checksum matches; anything else is left to the strict decode, which keeps
/// reporting malformed or damaged selectors as storage failures.
pub(crate) fn check_reader_version(bytes: &[u8], supported: u16) -> Result<()> {
    check_reader_version_with_context(bytes, supported, None)
}

pub(super) fn check_reader_version_with_context(
    bytes: &[u8],
    supported: u16,
    task: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<()> {
    task.map_or(Ok(()), crate::build_control::checkpoint)?;
    let envelope = match task {
        Some(task) => split_envelope_with_context(bytes, task)?,
        None => split_envelope(bytes),
    };
    let Some((body, checksum)) = envelope else {
        return Ok(());
    };
    let digest = if let Some(task) = task {
        let mut digest = hawdb_integrity::Crc32cHasher::new();
        for chunk in body.chunks(8192) {
            crate::build_control::checkpoint(task)?;
            digest.update(chunk);
        }
        digest.finish()
    } else {
        checksum_bytes(body)
    };
    if digest != checksum {
        return Ok(());
    }
    let probe = match task {
        Some(task) => crate::build_control::json::decode_with_context::<VersionProbe>(body, task),
        None => serde_json::from_slice::<VersionProbe>(body),
    };
    task.map_or(Ok(()), crate::build_control::checkpoint)?;
    let Ok(probe) = probe else {
        return Ok(());
    };
    let required = probe.min_reader_version.unwrap_or(u64::from(BASE_VERSION));
    if required > u64::from(supported) {
        return Err(HawDBError::UnsupportedStorageFormat(
            StorageFormatError::UnsupportedVersion {
                format: SEARCH_PROJECTION_MANIFEST_FORMAT,
                found: u16::try_from(required).unwrap_or(u16::MAX),
                supported,
            },
        ));
    }
    Ok(())
}

/// The body bytes and the envelope checksum, or `None` when the bytes are not
/// a canonical selector envelope. The checksum is the last top-level member,
/// so the last marker is the envelope's even when nested records (mutation
/// runs) carry a `checksum` of their own.
fn split_envelope(bytes: &[u8]) -> Option<(&[u8], u64)> {
    let rest = bytes.strip_prefix(BODY_PREFIX)?;
    let marker = rest
        .windows(CHECKSUM_MARKER.len())
        .rposition(|window| window == CHECKSUM_MARKER)?;
    let digits = rest[marker + CHECKSUM_MARKER.len()..].strip_suffix(b"}")?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let checksum = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some((&rest[..marker], checksum))
}

fn split_envelope_with_context<'a>(
    bytes: &'a [u8],
    task: &hawdb_core::RuntimeTaskContext,
) -> Result<Option<(&'a [u8], u64)>> {
    crate::build_control::checkpoint(task)?;
    let Some(rest) = bytes.strip_prefix(BODY_PREFIX) else {
        return Ok(None);
    };
    let Some(positions) = rest
        .len()
        .checked_sub(CHECKSUM_MARKER.len())
        .and_then(|n| n.checked_add(1))
    else {
        return Ok(None);
    };
    let mut marker = None;
    for start in (0..positions).step_by(8192).rev() {
        crate::build_control::checkpoint(task)?;
        let end = start.saturating_add(8192).min(positions);
        if let Some(position) = (start..end)
            .rev()
            .find(|&position| &rest[position..position + CHECKSUM_MARKER.len()] == CHECKSUM_MARKER)
        {
            marker = Some(position);
            break;
        }
    }
    let Some(marker) = marker else {
        return Ok(None);
    };
    let Some(digits) = rest[marker + CHECKSUM_MARKER.len()..].strip_suffix(b"}") else {
        return Ok(None);
    };
    if digits.is_empty() {
        return Ok(None);
    }
    let mut checksum = 0_u64;
    for chunk in digits.chunks(8192) {
        crate::build_control::checkpoint(task)?;
        for byte in chunk {
            if !byte.is_ascii_digit() {
                return Ok(None);
            }
            let Some(next) = checksum
                .checked_mul(10)
                .and_then(|n| n.checked_add(u64::from(byte - b'0')))
            else {
                return Ok(None);
            };
            checksum = next;
        }
    }
    Ok(Some((&rest[..marker], checksum)))
}

#[cfg(test)]
mod tests;
