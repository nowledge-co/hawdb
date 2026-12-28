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

//! LDBC SNB Interactive v1 Datagen CSV directory preset.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use hawdb_core::{HawDBError, Result};

use super::{
    BulkImportOptions, BulkImportPlan, CsvHeaderFormat, NodeCsvSource, RelationshipCsvSource,
};

struct LdbcNodeSpec {
    prefix: &'static str,
    label: &'static str,
    group: &'static str,
    list_columns: &'static [&'static str],
}

struct LdbcRelSpec {
    prefix: &'static str,
    rel_type: &'static str,
    source_group: &'static str,
    target_group: &'static str,
}

const NODE_SPECS: &[LdbcNodeSpec] = &[
    LdbcNodeSpec {
        prefix: "place",
        label: "Place",
        group: "Place",
        list_columns: &[],
    },
    LdbcNodeSpec {
        prefix: "organisation",
        label: "Organisation",
        group: "Organisation",
        list_columns: &[],
    },
    LdbcNodeSpec {
        prefix: "tagclass",
        label: "TagClass",
        group: "TagClass",
        list_columns: &[],
    },
    LdbcNodeSpec {
        prefix: "tag",
        label: "Tag",
        group: "Tag",
        list_columns: &[],
    },
    LdbcNodeSpec {
        prefix: "person",
        label: "Person",
        group: "Person",
        list_columns: &["language", "email"],
    },
    LdbcNodeSpec {
        prefix: "forum",
        label: "Forum",
        group: "Forum",
        list_columns: &[],
    },
    LdbcNodeSpec {
        prefix: "post",
        label: "Post",
        group: "Post",
        list_columns: &[],
    },
    LdbcNodeSpec {
        prefix: "comment",
        label: "Comment",
        group: "Comment",
        list_columns: &[],
    },
];

const REL_SPECS: &[LdbcRelSpec] = &[
    LdbcRelSpec {
        prefix: "organisation_isLocatedIn_place",
        rel_type: "IS_LOCATED_IN",
        source_group: "Organisation",
        target_group: "Place",
    },
    LdbcRelSpec {
        prefix: "place_isPartOf_place",
        rel_type: "IS_PART_OF",
        source_group: "Place",
        target_group: "Place",
    },
    LdbcRelSpec {
        prefix: "tag_hasType_tagclass",
        rel_type: "HAS_TYPE",
        source_group: "Tag",
        target_group: "TagClass",
    },
    LdbcRelSpec {
        prefix: "tagclass_isSubclassOf_tagclass",
        rel_type: "IS_SUBCLASS_OF",
        source_group: "TagClass",
        target_group: "TagClass",
    },
    LdbcRelSpec {
        prefix: "person_isLocatedIn_place",
        rel_type: "IS_LOCATED_IN",
        source_group: "Person",
        target_group: "Place",
    },
    LdbcRelSpec {
        prefix: "person_hasInterest_tag",
        rel_type: "HAS_INTEREST",
        source_group: "Person",
        target_group: "Tag",
    },
    LdbcRelSpec {
        prefix: "person_knows_person",
        rel_type: "KNOWS",
        source_group: "Person",
        target_group: "Person",
    },
    LdbcRelSpec {
        prefix: "person_likes_comment",
        rel_type: "LIKES",
        source_group: "Person",
        target_group: "Comment",
    },
    LdbcRelSpec {
        prefix: "person_likes_post",
        rel_type: "LIKES",
        source_group: "Person",
        target_group: "Post",
    },
    LdbcRelSpec {
        prefix: "person_studyAt_organisation",
        rel_type: "STUDY_AT",
        source_group: "Person",
        target_group: "Organisation",
    },
    LdbcRelSpec {
        prefix: "person_workAt_organisation",
        rel_type: "WORK_AT",
        source_group: "Person",
        target_group: "Organisation",
    },
    LdbcRelSpec {
        prefix: "forum_hasModerator_person",
        rel_type: "HAS_MODERATOR",
        source_group: "Forum",
        target_group: "Person",
    },
    LdbcRelSpec {
        prefix: "forum_hasTag_tag",
        rel_type: "HAS_TAG",
        source_group: "Forum",
        target_group: "Tag",
    },
    LdbcRelSpec {
        prefix: "forum_containerOf_post",
        rel_type: "CONTAINER_OF",
        source_group: "Forum",
        target_group: "Post",
    },
    LdbcRelSpec {
        prefix: "forum_hasMember_person",
        rel_type: "HAS_MEMBER",
        source_group: "Forum",
        target_group: "Person",
    },
    LdbcRelSpec {
        prefix: "comment_hasCreator_person",
        rel_type: "HAS_CREATOR",
        source_group: "Comment",
        target_group: "Person",
    },
    LdbcRelSpec {
        prefix: "comment_isLocatedIn_place",
        rel_type: "IS_LOCATED_IN",
        source_group: "Comment",
        target_group: "Place",
    },
    LdbcRelSpec {
        prefix: "comment_replyOf_comment",
        rel_type: "REPLY_OF",
        source_group: "Comment",
        target_group: "Comment",
    },
    LdbcRelSpec {
        prefix: "comment_replyOf_post",
        rel_type: "REPLY_OF",
        source_group: "Comment",
        target_group: "Post",
    },
    LdbcRelSpec {
        prefix: "comment_hasTag_tag",
        rel_type: "HAS_TAG",
        source_group: "Comment",
        target_group: "Tag",
    },
    LdbcRelSpec {
        prefix: "post_hasCreator_person",
        rel_type: "HAS_CREATOR",
        source_group: "Post",
        target_group: "Person",
    },
    LdbcRelSpec {
        prefix: "post_isLocatedIn_place",
        rel_type: "IS_LOCATED_IN",
        source_group: "Post",
        target_group: "Place",
    },
    LdbcRelSpec {
        prefix: "post_hasTag_tag",
        rel_type: "HAS_TAG",
        source_group: "Post",
        target_group: "Tag",
    },
];

/// Builds a [`BulkImportPlan`] from an LDBC SNB Interactive v1 Datagen output
/// directory (scanning `data_dir` plus optional `static/` and `dynamic/`
/// subdirectories).
///
/// LDBC SNB Datagen uses `|` as the field delimiter and `;` for multi-valued
/// list columns (`Person.language`, `Person.email`). All matching shard files
/// (`<prefix>_<part>_<shard>.csv` or `<prefix>.csv`) are collected in sorted
/// order.
pub fn ldbc_snb_interactive_v1_plan(
    data_dir: impl AsRef<Path>,
    mut options: BulkImportOptions,
) -> Result<BulkImportPlan> {
    let root = data_dir.as_ref();
    if !root.is_dir() {
        return Err(HawDBError::Semantic(format!(
            "bulk import LDBC data directory '{}' does not exist or is not a directory",
            root.display()
        )));
    }
    options.delimiter = b'|';
    options.array_delimiter = ';';

    let mut csv_files = Vec::new();
    for subdir in [
        root.to_path_buf(),
        root.join("static"),
        root.join("dynamic"),
    ] {
        if !subdir.is_dir() {
            continue;
        }
        let entries = fs::read_dir(&subdir).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "bulk import: read directory '{}': {error}",
                    subdir.display()
                ))
            })
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!(
                        "bulk import: read entry in '{}': {error}",
                        subdir.display()
                    ))
                })
            })?;
            let path = entry.path();
            if path.is_file() && path.extension().is_some_and(|ext| ext == "csv") {
                csv_files.push(path);
            }
        }
    }
    csv_files.sort();

    let mut nodes = Vec::new();
    for spec in NODE_SPECS {
        for path in matching_files(&csv_files, spec.prefix) {
            let mut source = NodeCsvSource::plain(path, spec.label);
            source.id_group = Some(spec.group.to_string());
            source.format = CsvHeaderFormat::Plain;
            source.delimiter = Some(b'|');
            source.array_delimiter = Some(';');
            source.list_columns = spec
                .list_columns
                .iter()
                .map(|name| (*name).to_string())
                .collect::<BTreeSet<_>>();
            nodes.push(source);
        }
    }

    if nodes.is_empty() {
        return Err(HawDBError::Semantic(format!(
            "bulk import LDBC data directory '{}' contains no recognized node CSV files",
            root.display()
        )));
    }

    let mut relationships = Vec::new();
    for spec in REL_SPECS {
        for path in matching_files(&csv_files, spec.prefix) {
            let mut source = RelationshipCsvSource::plain(
                path,
                spec.rel_type,
                spec.source_group,
                spec.target_group,
            );
            source.delimiter = Some(b'|');
            source.array_delimiter = Some(';');
            relationships.push(source);
        }
    }

    Ok(BulkImportPlan {
        nodes,
        relationships,
        options,
    })
}

fn matching_files(files: &[PathBuf], prefix: &str) -> Vec<PathBuf> {
    files
        .iter()
        .filter(|path| {
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                return false;
            };
            matches_ldbc_stem(stem, prefix)
        })
        .cloned()
        .collect()
}

/// Matches `<prefix>` or `<prefix>_<digits>_<digits>` (LDBC Datagen shards).
fn matches_ldbc_stem(stem: &str, prefix: &str) -> bool {
    if stem == prefix {
        return true;
    }
    let Some(suffix) = stem.strip_prefix(prefix) else {
        return false;
    };
    let Some(rest) = suffix.strip_prefix('_') else {
        return false;
    };
    let Some((part, shard)) = rest.split_once('_') else {
        return false;
    };
    !part.is_empty()
        && !shard.is_empty()
        && part.bytes().all(|b| b.is_ascii_digit())
        && shard.bytes().all(|b| b.is_ascii_digit())
}
