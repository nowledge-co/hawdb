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

use super::*;
use std::collections::BTreeMap;

mod fixtures;
use fixtures::{INITIAL, PUBLISHED};

fn digest(value: u8) -> Sha256Digest {
    Sha256Digest::from_bytes([value; 32])
}

fn published() -> DurableManifest {
    DurableManifest {
        graph_artifact_generation: None,
        graph_artifact_source_commit_epoch: None,
        checkpoint_generation: Some(7),
        checkpoint_encoded_len: Some(101),
        checkpoint_encoded_checksum: Some(102),
        checkpoint_encoded_sha256: Some(digest(1)),
        canonical_manifest_encoded_len: Some(201),
        canonical_manifest_encoded_checksum: Some(202),
        canonical_manifest_encoded_sha256: Some(digest(2)),
        checkpoint_block_manifest_format_version: None,
        checkpoint_block_manifest_encoded_len: None,
        checkpoint_block_manifest_encoded_sha256: None,
        canonical_adjacency_generation_artifacts: Some(CanonicalAdjacencyGenerationArtifacts {
            generation: 7,
            source_commit_epoch: 42,
            relationship_count: 3,
            entry_count: 6,
            adjacency_artifact: CanonicalAdjacencyArtifactMetadata {
                encoded_len: 301,
                encoded_crc32c: 302,
                encoded_sha256: digest(3),
            },
            descriptor_root_artifact: GraphDescriptorTreeArtifactMetadata {
                encoded_len: 303,
                encoded_crc32c: 304,
                encoded_sha256: digest(4),
            },
        }),
        property_spill_manifest_encoded_len: Some(401),
        property_spill_manifest_encoded_checksum: Some(402),
        property_spill_manifest_encoded_sha256: Some(digest(5)),
        property_projection_generation: None,
        property_projection_source_commit_epoch: None,
        property_projection_manifest_encoded_len: Some(501),
        property_projection_manifest_encoded_checksum: Some(502),
        property_projection_manifest_encoded_sha256: Some(digest(6)),
        relational_row_generation_artifacts: Some(RelationalRowPageGenerationArtifacts {
            generation: 7,
            source_commit_epoch: 42,
            root_set_digest: digest(8),
            manifest_artifact: RelationalRowPageArtifactMetadata {
                encoded_len: 601,
                encoded_crc32c: 602,
                encoded_sha256: digest(7),
            },
        }),
        relational_overflow_generation_artifacts: Some(RelationalOverflowGenerationArtifacts {
            generation: 7,
            source_commit_epoch: 42,
            root_set_digest: digest(10),
            manifest_artifact: RelationalOverflowArtifactMetadata {
                encoded_len: 701,
                encoded_crc32c: 702,
                encoded_sha256: digest(9),
            },
        }),
        relational_index_generation_artifacts: Some(RelationalIndexGenerationArtifacts {
            generation: 7,
            source_commit_epoch: 42,
            catalog_schema_digest: digest(14),
            root_set_digest: digest(13),
            page_artifact: RelationalIndexArtifactMetadata {
                encoded_len: 801,
                encoded_crc32c: 802,
                encoded_sha256: digest(11),
            },
            manifest_artifact: RelationalIndexArtifactMetadata {
                encoded_len: 803,
                encoded_crc32c: 804,
                encoded_sha256: digest(12),
            },
        }),
        append_generation_artifacts: Some(AppendGenerationArtifacts {
            generation: 7,
            source_commit_epoch: 42,
            root_set_digest: digest(16),
            manifest_artifact: AppendSegmentArtifactMetadata {
                encoded_len: 901,
                encoded_crc32c: 902,
                encoded_sha256: digest(15),
            },
        }),
        wal_generation: 7,
        checkpoint_epoch: 7,
        checkpoint_commit_epoch: 42,
        oldest_reader_commit_epoch: Some(41),
        safe_reclaim_commit_epoch: 40,
        wal_replay_start_lsn: 40,
        next_lsn: 45,
        source_scan_commit_epoch: Some(39),
        source_scan_descriptor_checksum: Some(1001),
    }
}

#[test]
fn manifest_artifact_inputs_are_explicit_and_non_scanning() {
    let error = published()
        .manifest_artifact_inputs(Path::new("/checkpoint-root"))
        .unwrap_err();
    assert!(error.to_string().contains("read manifest-bound artifact"));
}

fn fields(text: &str) -> Vec<(String, String)> {
    text.lines()
        .skip(1)
        .filter_map(|line| {
            let (key, value) = line.split_once('\t')?;
            (key != "checksum").then(|| (key.to_string(), value.to_string()))
        })
        .collect()
}

fn frame(fields: &[(String, String)]) -> String {
    let mut body = "HAWDB_MANIFEST_V1\n".to_string();
    for (key, value) in fields {
        body.push_str(&format!("{key}\t{value}\n"));
    }
    seal(&body)
}

fn seal(body: &str) -> String {
    format!(
        "{body}checksum\t{}\n",
        hawdb_integrity::checksum_u64(body.as_bytes())
    )
}

fn replace(fields: &mut [(String, String)], key: &str, value: impl ToString) {
    fields.iter_mut().find(|(name, _)| name == key).unwrap().1 = value.to_string();
}

fn rejected(text: &str) -> String {
    let result = std::panic::catch_unwind(|| DurableManifest::decode(text));
    let error = result
        .expect("manifest decoder panicked")
        .expect_err("invalid manifest admitted");
    assert!(matches!(&error, HawDBError::Storage(_)), "{error:?}");
    error.to_string()
}

// Preserve the frozen v1 field oracle while the current writer upgrades the
// outer manifest. Payload fields must remain byte-for-byte identical.
fn legacy_fields(text: &str) -> Vec<(String, String)> {
    let mut entries = fields(text);
    entries.retain(|(key, _)| {
        !key.starts_with("graph_artifact_")
            && !matches!(
                key.as_str(),
                "property_projection_generation" | "property_projection_source_commit_epoch"
            )
    });
    replace(&mut entries, "version", STORAGE_VERSION);
    entries
}

#[test]
fn frozen_v1_bytes_preserve_all_binding_fields_and_paths() {
    for (expected, bytes) in [
        (DurableManifest::default(), INITIAL),
        (published(), PUBLISHED),
    ] {
        expected.validate().unwrap();
        assert_eq!(legacy_fields(&expected.encode()), fields(bytes));
        let decoded = DurableManifest::decode(bytes).unwrap();
        // Retain the original model's trait surface while comparing every field.
        assert_eq!(format!("{decoded:?}"), format!("{expected:?}"));
        assert_eq!(legacy_fields(&decoded.encode()), fields(bytes));
    }
    assert_eq!(
        published().checkpoint_path(Path::new("root")),
        Path::new("root").join("checkpoint.7.hawdb")
    );
    assert_eq!(
        published().wal_path(Path::new("root")),
        Path::new("root").join("wal.7.hawdb")
    );
}

#[test]
fn published_v2_requires_explicit_graph_values_even_without_carry() {
    let encoded = published().encode();
    let decoded = DurableManifest::decode(&encoded).unwrap();
    assert_eq!(decoded.graph_artifact_generation, Some(7));
    assert_eq!(decoded.graph_artifact_source_commit_epoch, Some(42));
    let mut missing = fields(&encoded);
    for field in [
        "graph_artifact_generation",
        "graph_artifact_source_commit_epoch",
    ] {
        replace(&mut missing, field, "none");
    }
    assert!(rejected(&frame(&missing)).contains("explicit graph bundle"));

    let initial = DurableManifest::decode(&DurableManifest::default().encode()).unwrap();
    assert_eq!(initial.checkpoint_generation, None);
    assert_eq!(initial.graph_artifact_generation, None);
    assert_eq!(initial.graph_artifact_source_commit_epoch, None);
    let legacy = DurableManifest::decode(PUBLISHED).unwrap();
    assert_eq!(legacy.graph_artifact_generation, None);
    assert_eq!(legacy.graph_generation(), Some(7));
    assert_eq!(legacy.graph_source_commit_epoch(), 42);
}

#[test]
fn versioned_graph_binding_round_trip_and_old_reader_refusal() {
    let mut carried = published();
    carried.graph_artifact_generation = Some(3);
    carried.graph_artifact_source_commit_epoch = Some(20);
    carried.property_projection_generation = Some(3);
    carried.property_projection_source_commit_epoch = Some(20);
    let adjacency = carried
        .canonical_adjacency_generation_artifacts
        .as_mut()
        .unwrap();
    adjacency.generation = 3;
    adjacency.source_commit_epoch = 20;
    carried.validate().unwrap();
    let encoded = carried.encode();
    assert_eq!(encoded.lines().nth(1), Some("version\thawdb-storage-v4"));
    // The old v1 validator rejects this version before any v2-only field.
    assert!(matches!(
        validate_storage_version(MANIFEST_STORAGE_VERSION),
        Err(HawDBError::UnsupportedStorageFormat(_))
    ));
    let decoded = DurableManifest::decode(&encoded).unwrap();
    assert_eq!(format!("{decoded:?}"), format!("{carried:?}"));
    assert_eq!(decoded.graph_generation(), Some(3));
    assert_eq!(decoded.graph_source_commit_epoch(), 20);
    assert_eq!(
        decoded.checkpoint_path(Path::new("root")),
        Path::new("root/checkpoint.7.hawdb")
    );

    for field in [
        "graph_artifact_generation",
        "graph_artifact_source_commit_epoch",
    ] {
        let mut missing = fields(&encoded);
        missing.retain(|(key, _)| key != field);
        rejected(&frame(&missing));
        let mut partial = fields(&encoded);
        replace(&mut partial, field, "none");
        rejected(&frame(&partial));
    }
    for (field, value) in [
        ("graph_artifact_generation", "0"),
        ("graph_artifact_generation", "8"),
        ("graph_artifact_source_commit_epoch", "43"),
        ("canonical_adjacency_generation", "7"),
        ("canonical_adjacency_source_commit_epoch", "42"),
    ] {
        let mut invalid = fields(&encoded);
        replace(&mut invalid, field, value);
        rejected(&frame(&invalid));
    }
    let mut legacy_with_new_fields = fields(&encoded);
    replace(&mut legacy_with_new_fields, "version", STORAGE_VERSION);
    rejected(&frame(&legacy_with_new_fields));
    let mut future = fields(&encoded);
    replace(&mut future, "version", "hawdb-storage-v5");
    assert!(matches!(
        DurableManifest::decode(&frame(&future)),
        Err(HawDBError::UnsupportedStorageFormat(
            hawdb_core::StorageFormatError::UnsupportedVersion {
                found: 5,
                supported: 4,
                ..
            }
        ))
    ));
}

#[test]
fn field_inventory_and_partial_bindings_fail_closed() {
    let mut cases = 0;
    for text in [INITIAL, PUBLISHED] {
        let original = fields(text);
        assert_eq!(original.len(), 61);
        for (index, (key, _)) in original.iter().enumerate() {
            let mut changed = original.clone();
            changed.remove(index);
            if text == INITIAL && key.starts_with("append_") {
                assert!(DurableManifest::decode(&frame(&changed))
                    .unwrap()
                    .append_generation_artifacts
                    .is_none());
            } else {
                rejected(&frame(&changed));
            }
            changed = original.clone();
            changed.push(original[index].clone());
            assert!(rejected(&frame(&changed)).contains(&format!("duplicate field: {key}")));
            changed = original.clone();
            changed[index].1 = "invalid-\u{2603}".to_string();
            rejected(&frame(&changed));
            cases += 3;
        }
    }
    let original = fields(PUBLISHED);
    for prefix in [
        "canonical_adjacency_",
        "relational_row_",
        "relational_overflow_",
        "relational_index_",
        "append_",
        "checkpoint_encoded_",
        "canonical_manifest_encoded_",
        "property_spill_manifest_encoded_",
        "property_projection_manifest_encoded_",
    ] {
        let group = original
            .iter()
            .enumerate()
            .filter(|(_, (key, _))| key.starts_with(prefix))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        assert!(!group.is_empty());
        // Enumerate every non-empty incomplete binding, not only one missing field.
        for mask in 1..(1usize << group.len()) - 1 {
            let mut changed = original.clone();
            for (bit, &index) in group.iter().enumerate() {
                if mask & (1 << bit) == 0 {
                    changed[index].1 = "none".to_string();
                }
            }
            rejected(&frame(&changed));
            cases += 1;
        }
    }
    assert_eq!(cases, 2620);
    eprintln!("durable-manifest-field-matrix-v1 cases={cases}");
}

#[test]
fn generation_lsn_and_artifact_ranges_preserve_validation() {
    for (key, value) in [
        ("wal_replay_start_lsn", "0"),
        ("next_lsn", "0"),
        ("next_lsn", "39"),
        ("wal_generation", "8"),
        ("checkpoint_generation", "8"),
        ("checkpoint_generation", "none"),
        ("checkpoint_commit_epoch", "43"),
        (
            "canonical_adjacency_relationship_count",
            "18446744073709551615",
        ),
        ("canonical_adjacency_entry_count", "5"),
        ("canonical_adjacency_artifact_encoded_len", "0"),
        ("canonical_adjacency_descriptor_root_encoded_len", "0"),
        ("relational_row_manifest_encoded_len", "0"),
        ("relational_overflow_manifest_encoded_len", "0"),
        ("relational_index_manifest_encoded_len", "0"),
        ("append_manifest_encoded_len", "0"),
        (
            "canonical_adjacency_descriptor_root_encoded_crc32c",
            "4294967296",
        ),
        ("relational_row_manifest_encoded_checksum", "4294967296"),
        (
            "relational_overflow_manifest_encoded_checksum",
            "4294967296",
        ),
        ("append_manifest_encoded_checksum", "4294967296"),
    ] {
        let mut changed = fields(PUBLISHED);
        replace(&mut changed, key, value);
        rejected(&frame(&changed));
    }
    for prefix in [
        "canonical_adjacency",
        "relational_row",
        "relational_overflow",
        "relational_index",
        "append",
    ] {
        for (suffix, value) in [
            ("generation", 0),
            ("generation", 8),
            ("source_commit_epoch", 43),
        ] {
            let mut changed = fields(PUBLISHED);
            replace(&mut changed, &format!("{prefix}_{suffix}"), value);
            rejected(&frame(&changed));
        }
    }
    // These three existing fields have a u64 wire/domain type, unlike the four
    // u32 fields above. Extraction must not silently tighten their admission.
    for key in [
        "canonical_adjacency_artifact_encoded_crc32c",
        "relational_index_page_encoded_checksum",
        "relational_index_manifest_encoded_checksum",
    ] {
        let mut changed = fields(PUBLISHED);
        replace(&mut changed, key, u64::MAX);
        assert_eq!(
            legacy_fields(&DurableManifest::decode(&frame(&changed)).unwrap().encode()),
            fields(&frame(&changed))
        );
    }
}

#[test]
fn compatibility_defaults_and_checksum_guards_remain_exact() {
    let mut no_append = fields(PUBLISHED);
    no_append.retain(|(key, _)| !key.starts_with("append_"));
    assert!(DurableManifest::decode(&frame(&no_append))
        .unwrap()
        .append_generation_artifacts
        .is_none());
    for oldest in [None, Some(0), Some(1), Some(41), Some(u64::MAX)] {
        let mut changed = fields(PUBLISHED);
        replace(&mut changed, "safe_reclaim_commit_epoch", 0);
        replace(
            &mut changed,
            "oldest_reader_commit_epoch",
            oldest.map_or_else(|| "none".to_string(), |v| v.to_string()),
        );
        let decoded = DurableManifest::decode(&frame(&changed)).unwrap();
        let expected = match oldest {
            None => 42,
            Some(0) => 0,
            Some(value) => value - 1,
        };
        assert_eq!(decoded.safe_reclaim_commit_epoch, expected);
    }
    let corrupt_payload = PUBLISHED.replace("next_lsn\t45\n", "next_lsn\t46\n");
    assert!(rejected(&corrupt_payload).contains("checksum mismatch"));
    let mut corrupt = PUBLISHED.to_string();
    corrupt.insert(0, '\n');
    assert!(rejected(&corrupt).contains("checksum mismatch"));
    let (body, _) = PUBLISHED.rsplit_once("checksum\t").unwrap();
    // The existing parser also recognizes the suffix of encoded-checksum keys.
    // Removing only the footer therefore reaches checksum validation first.
    assert!(rejected(body).contains("checksum mismatch"));
    assert!(rejected("HAWDB_MANIFEST_V1\nversion\thawdb-storage-v1\n").contains("checksum footer"));
    assert!(rejected(&seal(&body.replacen(
        "HAWDB_MANIFEST_V1",
        "INVALID_HEADER",
        1
    )))
    .contains("V1 format header"));
    assert!(DurableManifest::decode(PUBLISHED.trim_end()).is_ok());
    let mut unsupported = fields(PUBLISHED);
    replace(&mut unsupported, "version", "hawdb-storage-v0");
    assert_eq!(
        DurableManifest::decode(&frame(&unsupported)).unwrap_err(),
        HawDBError::UnsupportedStorageFormat(hawdb_core::StorageFormatError::UnsupportedVersion {
            format: "storage manifest",
            found: 0,
            supported: 4,
        })
    );
    let mut malformed = fields(PUBLISHED);
    replace(&mut malformed, "version", "hawdb-storage-next");
    assert!(rejected(&frame(&malformed)).contains("unsupported storage version"));
}

#[test]
fn durable_manifest_differential_smoke() {
    assert_eq!(campaign(4, 16), 260);
}

#[test]
#[ignore = "explicit local durable manifest mutation campaign"]
fn durable_manifest_differential_campaign() {
    assert_eq!(campaign(128, 64), 32896);
}

fn campaign(seeds: u64, cases_per_seed: usize) -> usize {
    let mut cases = 0;
    for seed in 0..seeds {
        let mut rng = Generator(seed + 1);
        let mut valid = fields(PUBLISHED);
        let generation = 1 + rng.below(u64::MAX - 1);
        let commit = 1 + rng.below(u64::MAX - 1);
        for key in [
            "checkpoint_generation",
            "checkpoint_epoch",
            "wal_generation",
            "canonical_adjacency_generation",
            "relational_row_generation",
            "relational_overflow_generation",
            "relational_index_generation",
            "append_generation",
        ] {
            replace(&mut valid, key, generation);
        }
        for key in [
            "checkpoint_commit_epoch",
            "canonical_adjacency_source_commit_epoch",
            "relational_row_source_commit_epoch",
            "relational_overflow_source_commit_epoch",
            "relational_index_source_commit_epoch",
            "append_source_commit_epoch",
        ] {
            replace(&mut valid, key, commit);
        }
        let expected = valid.iter().cloned().collect::<BTreeMap<_, _>>();
        // A field-table oracle also admits reordering, while the writer must
        // still emit its frozen canonical order and preserve every payload.
        for index in (1..valid.len()).rev() {
            let other = rng.below((index + 1) as u64) as usize;
            valid.swap(index, other);
        }
        let decoded = DurableManifest::decode(&frame(&valid)).unwrap();
        assert_eq!(
            legacy_fields(&decoded.encode())
                .into_iter()
                .collect::<BTreeMap<_, _>>(),
            expected
        );
        assert_eq!(decoded.checkpoint_epoch, generation);
        assert_eq!(decoded.checkpoint_commit_epoch, commit);
        cases += 1;
        for _ in 0..cases_per_seed {
            let index = rng.below(valid.len() as u64) as usize;
            for mutation in 0..4 {
                let mut changed = valid.clone();
                match mutation {
                    0 => {
                        changed.remove(index);
                    }
                    1 => changed.push(changed[index].clone()),
                    2 => changed[index].1 = "\0invalid-\u{2603}".to_string(),
                    _ => changed.push((format!("unknown_{}", rng.below(100)), "1".to_string())),
                }
                rejected(&frame(&changed));
                cases += 1;
            }
        }
    }
    eprintln!("durable-manifest-mutation-v1 seeds={seeds} cases={cases}");
    cases
}

#[test]
fn file_round_trip_and_failed_publication_preserve_selected_bytes() {
    let directory = TestDirectory::new();
    let path = directory.0.join("manifest.hawdb");
    DurableManifest::default().write(&path).unwrap();
    assert_eq!(
        fs::read_to_string(&path).unwrap(),
        DurableManifest::default().encode()
    );
    published().write(&path).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), published().encode());
    assert_eq!(
        DurableManifest::load(&path).unwrap().encode(),
        published().encode()
    );
    let tmp = path.with_extension("hawdb.tmp");
    assert!(!tmp.exists());
    fs::create_dir(&tmp).unwrap();
    assert!(DurableManifest::default().write(&path).is_err());
    assert_eq!(fs::read_to_string(&path).unwrap(), published().encode());
    fs::remove_dir(&tmp).unwrap();
    fs::write(&path, [0xff, 0xfe]).unwrap();
    assert!(DurableManifest::load(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), [0xff, 0xfe]);
    assert!(!tmp.exists());
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "hawdb-durable-manifest-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Generator(u64);

impl Generator {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

#[test]
fn independent_adjacency_origin_keeps_checkpoint_replay_boundary() {
    let mut manifest = published();
    manifest.graph_artifact_generation = Some(7);
    manifest.graph_artifact_source_commit_epoch = Some(42);
    let adjacency = manifest
        .canonical_adjacency_generation_artifacts
        .as_mut()
        .unwrap();
    adjacency.generation = 3;
    adjacency.source_commit_epoch = 20;
    let decoded = DurableManifest::decode(&manifest.encode()).unwrap();
    assert_eq!(
        decoded.canonical_adjacency_generation_artifacts,
        manifest.canonical_adjacency_generation_artifacts
    );
    assert_eq!(decoded.checkpoint_commit_epoch, 42);
    assert_eq!(decoded.wal_replay_start_lsn, manifest.wal_replay_start_lsn);
    for version in [STORAGE_VERSION, "hawdb-storage-v2"] {
        let mut legacy = fields(&manifest.encode());
        replace(&mut legacy, "version", version);
        rejected(&frame(&legacy));
    }
    // An older uniform v2 or v3 bundle remains readable when newer-revision fields are omitted.
    let mut uniform_v3 = fields(&published().encode());
    replace(&mut uniform_v3, "version", "hawdb-storage-v3");
    uniform_v3.retain(|(key, _)| {
        !matches!(
            key.as_str(),
            "property_projection_generation" | "property_projection_source_commit_epoch"
        )
    });
    DurableManifest::decode(&frame(&uniform_v3)).unwrap();
    let uniform = frame(&uniform_v3).replace("hawdb-storage-v3", "hawdb-storage-v2");
    let body = uniform.rsplit_once("checksum\t").unwrap().0;
    let uniform = format!("{body}checksum\t{}\n", checksum_bytes(body.as_bytes()));
    DurableManifest::decode(&uniform).unwrap();
}

#[test]
fn round_trips_optional_checkpoint_block_manifest_binding() {
    let mut manifest = published();
    manifest.checkpoint_block_manifest_format_version = Some(BLOCK_MANIFEST_FORMAT_VERSION);
    manifest.checkpoint_block_manifest_encoded_len =
        Some((BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES) as u64);
    manifest.checkpoint_block_manifest_encoded_sha256 = Some(digest(9));
    let encoded = manifest.encode();
    assert!(encoded.contains("checkpoint_block_manifest_format_version"));
    let decoded = DurableManifest::decode(&encoded).unwrap();
    assert_eq!(
        decoded.checkpoint_block_manifest_format_version,
        Some(BLOCK_MANIFEST_FORMAT_VERSION)
    );
    assert_eq!(
        decoded.checkpoint_block_manifest_encoded_len,
        manifest.checkpoint_block_manifest_encoded_len
    );
    assert_eq!(
        decoded.checkpoint_block_manifest_encoded_sha256,
        Some(digest(9))
    );

    let legacy = published().encode();
    let decoded = DurableManifest::decode(&legacy).unwrap();
    assert_eq!(decoded.checkpoint_block_manifest_format_version, None);
    assert_eq!(decoded.checkpoint_block_manifest_encoded_len, None);
    assert_eq!(decoded.checkpoint_block_manifest_encoded_sha256, None);
}

#[test]
fn rejects_incomplete_or_invalid_block_manifest_bindings() {
    let mut partial = published();
    partial.checkpoint_block_manifest_format_version = Some(BLOCK_MANIFEST_FORMAT_VERSION);
    assert!(partial.validate().is_err());

    let mut wrong_version = published();
    wrong_version.checkpoint_block_manifest_format_version =
        Some(BLOCK_MANIFEST_FORMAT_VERSION + 1);
    wrong_version.checkpoint_block_manifest_encoded_len =
        Some((BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES) as u64);
    wrong_version.checkpoint_block_manifest_encoded_sha256 = Some(digest(9));
    assert!(wrong_version.validate().is_err());

    let mut short = published();
    short.checkpoint_block_manifest_format_version = Some(BLOCK_MANIFEST_FORMAT_VERSION);
    short.checkpoint_block_manifest_encoded_len = Some(BLOCK_MANIFEST_HEADER_BYTES as u64);
    short.checkpoint_block_manifest_encoded_sha256 = Some(digest(9));
    assert!(short.validate().is_err());

    let mut zero_digest = published();
    zero_digest.checkpoint_block_manifest_format_version = Some(BLOCK_MANIFEST_FORMAT_VERSION);
    zero_digest.checkpoint_block_manifest_encoded_len =
        Some((BLOCK_MANIFEST_HEADER_BYTES + BLOCK_MANIFEST_DIGEST_BYTES) as u64);
    zero_digest.checkpoint_block_manifest_encoded_sha256 = Some(digest(0));
    assert!(zero_digest.validate().is_err());
}

#[test]
fn independent_property_projection_origin_round_trips_and_validates_bounds() {
    let mut manifest = published();
    manifest.graph_artifact_generation = Some(3);
    manifest.graph_artifact_source_commit_epoch = Some(20);
    let adjacency = manifest
        .canonical_adjacency_generation_artifacts
        .as_mut()
        .unwrap();
    adjacency.generation = 2;
    adjacency.source_commit_epoch = 15;
    manifest.property_projection_generation = Some(5);
    manifest.property_projection_source_commit_epoch = Some(30);
    manifest.validate().unwrap();
    let encoded = manifest.encode();
    let decoded = DurableManifest::decode(&encoded).unwrap();
    assert_eq!(decoded.graph_generation(), Some(3));
    assert_eq!(decoded.graph_source_commit_epoch(), 20);
    assert_eq!(
        decoded
            .canonical_adjacency_generation_artifacts
            .unwrap()
            .generation,
        2
    );
    assert_eq!(decoded.property_projection_generation(), Some(5));
    assert_eq!(decoded.property_projection_source_commit_epoch(), 30);
    assert_eq!(decoded.checkpoint_epoch, 7);
    assert_eq!(decoded.checkpoint_commit_epoch, 42);

    // Out-of-bounds, incomplete, or mismatched-version bindings must fail closed.
    for (field, value) in [
        ("property_projection_generation", "0"),
        ("property_projection_generation", "2"),
        ("property_projection_generation", "8"),
        ("property_projection_source_commit_epoch", "19"),
        ("property_projection_source_commit_epoch", "43"),
        ("property_projection_generation", "none"),
        ("property_projection_source_commit_epoch", "none"),
    ] {
        let mut invalid = fields(&encoded);
        replace(&mut invalid, field, value);
        rejected(&frame(&invalid));
    }
    for version in [STORAGE_VERSION, "hawdb-storage-v2", "hawdb-storage-v3"] {
        let mut legacy = fields(&encoded);
        replace(&mut legacy, "version", version);
        rejected(&frame(&legacy));
    }
    // Intact v3 manifests without v4 fields remain readable and default to the graph bundle origin.
    let mut v3 = fields(&published().encode());
    replace(&mut v3, "version", "hawdb-storage-v3");
    replace(&mut v3, "graph_artifact_generation", "3");
    replace(&mut v3, "graph_artifact_source_commit_epoch", "20");
    replace(&mut v3, "canonical_adjacency_generation", "2");
    replace(&mut v3, "canonical_adjacency_source_commit_epoch", "15");
    v3.retain(|(key, _)| {
        !matches!(
            key.as_str(),
            "property_projection_generation" | "property_projection_source_commit_epoch"
        )
    });
    let decoded_v3 = DurableManifest::decode(&frame(&v3)).unwrap();
    assert_eq!(decoded_v3.property_projection_generation(), Some(3));
    assert_eq!(decoded_v3.property_projection_source_commit_epoch(), 20);
}
