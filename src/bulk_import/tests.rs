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

use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use hawdb_core::Value;

use super::{
    bulk_import, bulk_import_ldbc_snb_interactive_v1, bulk_import_neo4j_admin, BulkImportOptions,
    BulkImportPlan, ForeignKeySpec, NodeCsvSource, RelationshipCsvSource,
};
use crate::api::Database;

fn unique_temp_dir(label: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "hawdb_bulk_import_{label}_{}_{nanos}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_file(dir: &Path, name: &str, contents: &str) -> PathBuf {
    let path = dir.join(name);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&path, contents).unwrap();
    path
}

#[test]
fn neo4j_admin_import_reopen_and_query_all_types() {
    let root = unique_temp_dir("neo4j_admin");
    let persons = write_file(
        &root,
        "persons.csv",
        "personId:ID(Person),name:string,age:int,score:double,active:boolean,tags:string[],nums:int[],note:IGNORE,:LABEL\n\
         p1,Alice,30,9.5,true,rust;graph,1;2;3,ignored-a,Person\n\
         p2,Bob,25,8.25,false,db,4;5,ignored-b,Person\n",
    );
    let knows = write_file(
        &root,
        "knows.csv",
        ":START_ID(Person),:END_ID(Person),:TYPE,since:long,weight:float\n\
         p1,p2,KNOWS,2020,0.75\n",
    );
    let target = root.join("db");
    let options = BulkImportOptions {
        post_import_cypher: vec!["CREATE INDEX ON :Person(name)".to_string()],
        ..BulkImportOptions::default()
    };

    let report = bulk_import_neo4j_admin(
        &target,
        [NodeCsvSource::neo4j_admin(persons)],
        [RelationshipCsvSource::neo4j_admin(knows)],
        options,
    )
    .expect("neo4j-admin bulk import");

    assert_eq!(report.nodes_imported, 2);
    assert_eq!(report.relationships_imported, 1);
    assert_eq!(report.foreign_key_relationships_imported, 0);
    assert_eq!(report.labels, vec!["Person"]);
    assert_eq!(report.relationship_types, vec!["KNOWS"]);
    assert_eq!(report.post_import_statements_executed, 1);
    assert_eq!(report.checkpoints, 1);

    // Ensure post-import CREATE INDEX did not retain an obsolete pre-index
    // property-index generation alongside the indexed generation.
    let mut property_index_files = Vec::new();
    let branches_dir = target.join("branches");
    for entry in fs::read_dir(&branches_dir)
        .expect("read branches dir")
        .flatten()
    {
        let data_dir = entry.path().join("data");
        if data_dir.is_dir() {
            for file in fs::read_dir(&data_dir).expect("read data dir").flatten() {
                if let Some(name) = file.file_name().to_str()
                    && name.starts_with("property-index.")
                    && name.ends_with(".hawdb")
                    && !name.ends_with(".manifest.hawdb")
                {
                    property_index_files.push(name.to_string());
                }
            }
        }
    }
    assert!(
        property_index_files.len() <= 1,
        "expected at most one property-index generation, found {property_index_files:?}"
    );

    // Reopen and verify all imported types and relationships via Cypher.
    let mut db = Database::open(&target).expect("reopen imported db");
    let out = db
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) \
             RETURN a.age AS age, a.score AS score, a.active AS active, \
                    a.tags AS tags, a.nums AS nums, r.since AS since, \
                    r.weight AS weight, b.name AS friend",
        )
        .expect("query imported graph");
    assert_eq!(out.rows.len(), 1);
    let row = &out.rows[0];
    assert_eq!(row["age"], Value::Int(30));
    assert_eq!(row["score"], Value::Float(9.5));
    assert_eq!(row["active"], Value::Bool(true));
    assert_eq!(
        row["tags"],
        Value::List(vec![
            Value::String("rust".into()),
            Value::String("graph".into())
        ])
    );
    assert_eq!(
        row["nums"],
        Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)])
    );
    assert_eq!(row["since"], Value::Int(2020));
    assert_eq!(row["weight"], Value::Float(0.75));
    assert_eq!(row["friend"], Value::String("Bob".into()));
    drop(db);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn ldbc_snb_interactive_v1_preset_with_shards_lists_and_type_inference() {
    let root = unique_temp_dir("ldbc");
    let data = root.join("datagen");
    write_file(
        &data,
        "static/place_0_0.csv",
        "id|name|url|type\n\
         1|China|http://example/cn|country\n\
         2|Beijing|http://example/bj|city\n",
    );
    write_file(
        &data,
        "dynamic/person_0_0.csv",
        "id|firstName|rating|language|email\n\
         10|Alice|4.5|zh;en|a@example.com;alice@work.example\n",
    );
    write_file(
        &data,
        "dynamic/person_0_1.csv",
        "id|firstName|rating|language|email\n\
         20|Bob|3|en|b@example.com\n",
    );
    write_file(
        &data,
        "static/place_isPartOf_place_0_0.csv",
        "Place.id|Place.id\n\
         2|1\n",
    );
    write_file(
        &data,
        "dynamic/person_isLocatedIn_place_0_0.csv",
        "Person.id|Place.id\n\
         10|2\n\
         20|1\n",
    );
    write_file(
        &data,
        "dynamic/person_knows_person_0_0.csv",
        "Person.id|Person.id|creationDate\n\
         10|20|20210101\n",
    );

    let target = root.join("db");
    let options = BulkImportOptions {
        batch_size: NonZeroUsize::new(1).unwrap(),
        ..BulkImportOptions::default()
    };
    let report =
        bulk_import_ldbc_snb_interactive_v1(&data, &target, options).expect("ldbc snb v1 import");
    assert_eq!(report.nodes_imported, 4);
    assert_eq!(report.relationships_imported, 4);
    assert_eq!(report.labels, vec!["Person", "Place"]);
    assert_eq!(
        report.relationship_types,
        vec!["IS_LOCATED_IN", "IS_PART_OF", "KNOWS"]
    );

    let mut db = Database::open(&target).expect("reopen ldbc db");
    let out = db
        .query(
            "MATCH (a:Person {id: 10})-[:KNOWS]->(b:Person {id: 20}) \
             RETURN a.firstName AS first, a.rating AS rating, a.language AS langs, \
                    b.rating AS b_rating",
        )
        .expect("query ldbc");
    assert_eq!(out.rows.len(), 1);
    assert_eq!(out.rows[0]["first"], Value::String("Alice".into()));
    assert_eq!(out.rows[0]["rating"], Value::Float(4.5));
    assert_eq!(
        out.rows[0]["langs"],
        Value::List(vec![Value::String("zh".into()), Value::String("en".into())])
    );
    assert_eq!(out.rows[0]["b_rating"], Value::Int(3));
    let located = db
        .query(
            "MATCH (:Person {id: 10})-[:IS_LOCATED_IN]->(c:Place)-[:IS_PART_OF]->(co:Place) \
             RETURN c.name AS city, co.name AS country",
        )
        .expect("query place hierarchy");
    assert_eq!(located.rows[0]["city"], Value::String("Beijing".into()));
    assert_eq!(located.rows[0]["country"], Value::String("China".into()));
    drop(db);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn plain_foreign_key_expansion_into_empty_existing_directory() {
    let root = unique_temp_dir("fk");
    let places = write_file(&root, "places.csv", "id|name\n1|Earth\n2|Mars\n");
    let people = write_file(
        &root,
        "people.csv",
        "id|name|homePlaceId\n100|Alice|1\n101|Bob|2\n",
    );
    let target = root.join("empty_db");
    fs::create_dir(&target).unwrap();

    let mut place_src = NodeCsvSource::plain(places, "Place");
    place_src.id_group = Some("Place".into());
    let mut person_src = NodeCsvSource::plain(people, "Person");
    person_src.id_group = Some("Person".into());
    person_src.foreign_keys.push(ForeignKeySpec {
        column: "homePlaceId".into(),
        target_group: "Place".into(),
        rel_type: "LIVES_ON".into(),
        drop_property: true,
    });

    let options = BulkImportOptions {
        delimiter: b'|',
        ..BulkImportOptions::default()
    };
    let report = bulk_import(
        &target,
        &BulkImportPlan {
            nodes: vec![place_src, person_src],
            relationships: Vec::new(),
            options,
        },
    )
    .expect("fk import");
    assert_eq!(report.nodes_imported, 4);
    assert_eq!(report.relationships_imported, 2);
    assert_eq!(report.foreign_key_relationships_imported, 2);

    let mut db = Database::open(&target).unwrap();
    let out = db
        .query("MATCH (p:Person {name: 'Bob'})-[:LIVES_ON]->(pl:Place) RETURN pl.name AS planet, p.homePlaceId AS fk")
        .unwrap();
    assert_eq!(out.rows[0]["planet"], Value::String("Mars".into()));
    assert_eq!(out.rows[0]["fk"], Value::Null);
    drop(db);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn fail_closed_on_non_empty_target_duplicates_dangling_and_bad_inputs() {
    let root = unique_temp_dir("errors");
    let good_nodes = write_file(&root, "good_nodes.csv", "id:ID(P),:LABEL\n1,Person\n");

    // 1. Non-empty target directory is refused.
    let non_empty = root.join("non_empty");
    fs::create_dir(&non_empty).unwrap();
    fs::write(non_empty.join("marker.txt"), "keep").unwrap();
    let err = bulk_import_neo4j_admin(
        &non_empty,
        [NodeCsvSource::neo4j_admin(&good_nodes)],
        [],
        BulkImportOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("not empty"), "{err}");

    // 2. Duplicate ID within the same group leaves no target directory.
    let dup_nodes = write_file(&root, "dup.csv", "id:ID(P),:LABEL\n1,Person\n1,Person\n");
    let dup_target = root.join("dup_db");
    let err = bulk_import_neo4j_admin(
        &dup_target,
        [NodeCsvSource::neo4j_admin(dup_nodes)],
        [],
        BulkImportOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("duplicate node ID"), "{err}");
    assert!(!dup_target.exists());

    // 3. Dangling relationship endpoint fails closed and leaves existing empty dir empty.
    let dangling_rels = write_file(
        &root,
        "dangling.csv",
        ":START_ID(P),:END_ID(P),:TYPE\n1,999,KNOWS\n",
    );
    let empty_target = root.join("empty_after_err");
    fs::create_dir(&empty_target).unwrap();
    let err = bulk_import_neo4j_admin(
        &empty_target,
        [NodeCsvSource::neo4j_admin(&good_nodes)],
        [RelationshipCsvSource::neo4j_admin(dangling_rels)],
        BulkImportOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("missing target node"), "{err}");
    assert!(fs::read_dir(&empty_target).unwrap().next().is_none());

    // 4. Invalid typed value fails closed.
    let bad_type = write_file(
        &root,
        "bad_type.csv",
        "id:ID,age:int,:LABEL\n1,nope,Person\n",
    );
    let bad_target = root.join("bad_type_db");
    let err = bulk_import_neo4j_admin(
        &bad_target,
        [NodeCsvSource::neo4j_admin(bad_type)],
        [],
        BulkImportOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("expected integer"), "{err}");
    assert!(!bad_target.exists());

    // 5. Empty CSV file fails closed.
    let empty_csv = write_file(&root, "empty.csv", "");
    let empty_csv_target = root.join("empty_csv_db");
    let err = bulk_import_neo4j_admin(
        &empty_csv_target,
        [NodeCsvSource::neo4j_admin(empty_csv)],
        [],
        BulkImportOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("empty"), "{err}");
    assert!(!empty_csv_target.exists());

    // 6. Multi-label :LABEL fails closed rather than silently dropping labels.
    let multi_label = write_file(&root, "multi.csv", "id:ID,:LABEL\n1,Person;Admin\n");
    let multi_target = root.join("multi_db");
    let err = bulk_import_neo4j_admin(
        &multi_target,
        [NodeCsvSource::neo4j_admin(multi_label)],
        [],
        BulkImportOptions::default(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("multiple labels"), "{err}");
    assert!(!multi_target.exists());

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn streaming_multi_batch_mixed_ids_canonical_int_distinctness_and_deferred_fks() {
    let root = unique_temp_dir("streaming_mixed");
    // People reference places declared in a LATER CSV source (testing deferred FK
    // resolution across streaming node batches and checkpoints).
    let mut people_csv = String::from("id|name|homePlaceId\n");
    // Mix canonical integers (including i64::MIN) with non-canonical numeric
    // strings ("01", "+1", "-0", i64::MAX + 1) and string keys; all must stay
    // distinct from "1" and "0".
    let ids = [
        "0",
        "-0",
        "1",
        "01",
        "+1",
        "-1",
        "-9223372036854775808",
        "9223372036854775808",
        "p-alpha",
        "p-beta",
    ];
    for (idx, id) in ids.iter().enumerate() {
        let place_id = (idx % 3) + 1;
        people_csv.push_str(&format!("{id}|person_{idx}|{place_id}\n"));
    }
    for i in 2..40 {
        let place_id = (i % 10) + 1;
        people_csv.push_str(&format!("{i}|person_num_{i}|{place_id}\n"));
    }
    let people = write_file(&root, "people.csv", &people_csv);

    let mut places_csv = String::from("id|name\n");
    for i in 1..=10 {
        places_csv.push_str(&format!("{i}|place_{i}\n"));
    }
    let places = write_file(&root, "places.csv", &places_csv);

    let mut knows_csv = String::from("src|dst|since\n");
    knows_csv.push_str("0|-0|2020\n");
    knows_csv.push_str("1|01|2021\n");
    knows_csv.push_str("01|+1|2022\n");
    knows_csv.push_str("-9223372036854775808|9223372036854775808|2022\n");
    knows_csv.push_str("p-alpha|p-beta|2023\n");
    for i in 2..39 {
        knows_csv.push_str(&format!("{i}|{}|{}\n", i + 1, 2000 + i));
    }
    let knows = write_file(&root, "knows.csv", &knows_csv);

    let mut person_src = NodeCsvSource::plain(people, "Person");
    person_src.id_group = Some("Person".into());
    person_src.foreign_keys.push(ForeignKeySpec {
        column: "homePlaceId".into(),
        target_group: "Place".into(),
        rel_type: "LIVES_IN".into(),
        drop_property: true,
    });
    let mut place_src = NodeCsvSource::plain(places, "Place");
    place_src.id_group = Some("Place".into());
    let rel_src = RelationshipCsvSource::plain(knows, "KNOWS", "Person", "Person");

    let target = root.join("db");
    let options = BulkImportOptions {
        delimiter: b'|',
        batch_size: NonZeroUsize::new(4).unwrap(),
        checkpoint_interval: NonZeroUsize::new(17).unwrap(),
        post_import_cypher: vec!["CREATE INDEX ON :Person(name)".to_string()],
        ..BulkImportOptions::default()
    };
    let report = bulk_import(
        &target,
        &BulkImportPlan {
            nodes: vec![person_src, place_src],
            relationships: vec![rel_src],
            options,
        },
    )
    .expect("streaming multi-batch import");

    assert_eq!(report.nodes_imported, 48 + 10);
    assert_eq!(report.foreign_key_relationships_imported, 48);
    assert_eq!(report.relationships_imported, 42 + 48);
    assert_eq!(report.labels, vec!["Person", "Place"]);
    assert_eq!(report.relationship_types, vec!["KNOWS", "LIVES_IN"]);
    assert_eq!(report.post_import_statements_executed, 1);
    assert!(report.checkpoints >= 8, "got {}", report.checkpoints);

    let mut db = Database::open(&target).expect("reopen streamed db");
    let count = db
        .query("MATCH (p:Person) RETURN count(p) AS c")
        .expect("count persons");
    assert_eq!(count.rows[0]["c"], Value::Int(48));
    let non_canon = db
        .query("MATCH (a:Person {name: 'person_2'})-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN b.name AS mid, c.name AS end")
        .expect("query distinct non-canonical ids");
    assert_eq!(non_canon.rows.len(), 1);
    assert_eq!(non_canon.rows[0]["mid"], Value::String("person_3".into()));
    assert_eq!(non_canon.rows[0]["end"], Value::String("person_4".into()));
    let fk_check = db
        .query(
            "MATCH (p:Person {name: 'person_0'})-[:LIVES_IN]->(pl:Place) RETURN pl.name AS place",
        )
        .expect("query deferred fk");
    assert_eq!(fk_check.rows[0]["place"], Value::String("place_1".into()));
    drop(db);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn streaming_mid_batch_errors_leave_target_clean() {
    let root = unique_temp_dir("streaming_rollback");
    // Error in a later batch (after earlier batches were already flushed & checkpointed).
    let mut bad_nodes_csv = String::from("id:ID(P),age:int,:LABEL\n");
    for i in 1..=20 {
        bad_nodes_csv.push_str(&format!("{i},{i},Person\n"));
    }
    bad_nodes_csv.push_str("21,not_an_int,Person\n");
    let bad_nodes = write_file(&root, "bad_nodes.csv", &bad_nodes_csv);

    let new_target = root.join("new_after_err");
    let options = BulkImportOptions {
        batch_size: NonZeroUsize::new(3).unwrap(),
        checkpoint_interval: NonZeroUsize::new(5).unwrap(),
        ..BulkImportOptions::default()
    };
    let err = bulk_import_neo4j_admin(
        &new_target,
        [NodeCsvSource::neo4j_admin(bad_nodes)],
        [],
        options.clone(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("expected integer"), "{err}");
    assert!(!new_target.exists());

    // Dangling FK resolved after multiple node batches leaves existing empty dir empty.
    let mut people_csv = String::from("id|name|homePlaceId\n");
    for i in 1..=15 {
        people_csv.push_str(&format!("{i}|p_{i}|{}\n", if i == 14 { 999 } else { 1 }));
    }
    let people = write_file(&root, "people_bad_fk.csv", &people_csv);
    let places = write_file(&root, "places_one.csv", "id|name\n1|Earth\n");
    let mut person_src = NodeCsvSource::plain(people, "Person");
    person_src.id_group = Some("Person".into());
    person_src.foreign_keys.push(ForeignKeySpec {
        column: "homePlaceId".into(),
        target_group: "Place".into(),
        rel_type: "LIVES_IN".into(),
        drop_property: true,
    });
    let mut place_src = NodeCsvSource::plain(places, "Place");
    place_src.id_group = Some("Place".into());

    let empty_target = root.join("empty_after_fk_err");
    fs::create_dir(&empty_target).unwrap();
    let err = bulk_import(
        &empty_target,
        &BulkImportPlan {
            nodes: vec![place_src, person_src],
            relationships: Vec::new(),
            options: BulkImportOptions {
                delimiter: b'|',
                ..options
            },
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("missing target node"), "{err}");
    assert!(fs::read_dir(&empty_target).unwrap().next().is_none());

    let _ = fs::remove_dir_all(&root);
}
