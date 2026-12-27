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
    assert!(report.checkpoints >= 2);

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
