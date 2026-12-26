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

use crate::{parse, ClauseKind, Statement};

#[test]
fn quantified_edge_rejects_unsupported_group_semantics() {
    for group in [
        "(()-[:R]->()){2,1}",
        "(()-[:R]->()){0}",
        "(()-[:R]->()){1,257}",
        "(()-[:R]->()){1,}",
        "(()-[]->()){1,2}",
        "(()-[:R {k:1}]->()){1,2}",
        "(()-[:R WHERE true]->()){1,2}",
        "(()-[r:R]->()){2}",
        "((x)-[:R]->()){2}",
        "(()-[:R*2]->()){2}",
        "(()-[:R]->()){1.5}",
        "(()-[:R]->()){1,18446744073709551616}",
    ] {
        let q = format!("MATCH (a) {group} (b) RETURN b");
        assert!(crate::parse(&q).is_err(), "{q}");
    }
    assert!(crate::parse("CREATE (a) (()-[:R]->()){1} (b)").is_err());
    for q in [
        "MATCH (a) (()-[:R]->()){1} (b) DELETE b",
        "MATCH (a) (()-[:R]->()){1} (b) DETACH DELETE b",
        "MATCH p = shortestPath((a) (()-[:R]->()){1,2} (b)) RETURN p",
        "OPTIONAL MATCH (a) (()-[:R]->()){1,2} (b) RETURN b",
    ] {
        assert!(crate::parse(q).is_err(), "{q}");
    }
    assert!(crate::parse("MATCH (a)-[:R]->(b) DETACH DELETE b").is_ok());
}

#[test]
fn public_match_parser_retains_ordered_clauses_and_original_spans() {
    let cases = [
        (
            "MATCH (m:Memory {id: $id}) RETURN m.id",
            vec!["MATCH", "RETURN"],
        ),
        (
            "MATCH (m:Memory) WITH m RETURN m.id",
            vec!["MATCH", "WITH", "RETURN"],
        ),
        (
            "MATCH (m:Memory) WITH m WITH m RETURN m.id",
            vec!["MATCH", "WITH", "WITH", "RETURN"],
        ),
        (
            "MATCH (m:Memory {id: $id}) SET m.title = $title RETURN m.title",
            vec!["MATCH", "SET", "RETURN"],
        ),
        (
            "MATCH (m:Memory {id: $id}) DETACH DELETE m",
            vec!["MATCH", "DETACH DELETE"],
        ),
        (
            "MATCH (a:Memory {id: $a}), (b:Memory {id: $b}) CREATE (a)-[:EVOLVES]->(b)",
            vec!["MATCH", "CREATE"],
        ),
        (
            "MATCH (a:Memory {id: $a}), (b:Memory {id: $b}) MERGE (a)-[:EVOLVES]->(b)",
            vec!["MATCH", "MERGE"],
        ),
    ];
    for (source, expected) in cases {
        let Statement::Pipeline(query) = parse(source).unwrap() else {
            panic!("public MATCH parser must use the clause pipeline: {source}");
        };
        assert_eq!(query.span.unwrap().text(source), Some(source));
        assert_eq!(query.clauses.len(), expected.len(), "{source}");
        let mut previous_end = 0;
        for (clause, expected) in query.clauses.iter().zip(expected) {
            let keyword = match clause.kind {
                ClauseKind::Match {
                    optional: false, ..
                } => "MATCH",
                ClauseKind::With(_) => "WITH",
                ClauseKind::Return(_) => "RETURN",
                ClauseKind::Create(_) => "CREATE",
                ClauseKind::Merge { .. } => "MERGE",
                ClauseKind::Set(_) => "SET",
                ClauseKind::Delete { detach: true, .. } => "DETACH DELETE",
                _ => panic!("unexpected clause: {clause:?}"),
            };
            assert_eq!(keyword, expected, "{source}");
            let span = clause.span.expect("parsed clauses require source ranges");
            assert!(
                span.start >= previous_end,
                "clause ranges must preserve lexical order: {source}"
            );
            assert!(span.text(source).unwrap().starts_with(expected), "{source}");
            previous_end = span.end;
        }
    }
}

#[test]
fn public_query_wrappers_preserve_the_pipeline_body() {
    for source in [
        "EXPLAIN MATCH (m:Memory {id: $id}) RETURN m.id",
        "CYPHER SYSTEM.execution = 'auto' MATCH (m:Memory {id: $id}) RETURN m.id",
    ] {
        let statement = parse(source).unwrap();
        let body = match &statement {
            Statement::Explain(explain) => &explain.statement,
            Statement::CypherQuery(query) => &query.statement,
            _ => panic!("expected a query wrapper"),
        };
        let Statement::Pipeline(pipeline) = body else {
            panic!("query wrappers must preserve the clause pipeline: {source}");
        };
        let span = pipeline.span.unwrap();
        assert_eq!(
            span.text(source),
            Some("MATCH (m:Memory {id: $id}) RETURN m.id")
        );
    }
}

#[test]
fn public_multi_with_parser_retains_bounded_optional_admission() {
    let body = "MATCH (a:Node {id: $id}) WITH a WITH a OPTIONAL MATCH (a)-[:LINK*1..2]->(b:Node) RETURN b.id";
    for source in [
        body.to_string(),
        format!("EXPLAIN {body}"),
        format!("CYPHER SYSTEM.execution = 'auto' {body}"),
    ] {
        let statement = parse(&source).unwrap();
        let statement = match &statement {
            Statement::Explain(explain) => &explain.statement,
            Statement::CypherQuery(query) => &query.statement,
            statement => statement,
        };
        let Statement::Pipeline(pipeline) = statement else {
            panic!("previously admitted multi-WITH reads require the pipeline");
        };
        let ClauseKind::Match {
            optional, patterns, ..
        } = &pipeline.clauses[3].kind
        else {
            panic!("expected OPTIONAL MATCH");
        };
        assert!(*optional);
        assert_eq!(patterns[0].steps[0].relationship.min_hops, 1);
        assert_eq!(patterns[0].steps[0].relationship.max_hops, 2);
    }
    for prefix in ["", "WITH a "] {
        let source =
            format!("MATCH (a:Node) {prefix}OPTIONAL MATCH (a)-[:LINK*1..2]->(b:Node) RETURN b.id");
        assert!(parse(&source).is_err(), "{source}");
    }
}

#[test]
fn row_bound_pattern_properties_preserve_value_kinds_and_spans() {
    use crate::ValueExpressionKind;
    for prefix in ["MATCH", "OPTIONAL MATCH"] {
        let source = format!(
            "UNWIND $ids AS candidate_id WITH candidate_id {prefix} \
             (n:Item {{id: candidate_id, parent: candidate.id, fixed: $fixed, literal: 'x'}}) \
             RETURN candidate_id, n.id"
        );
        let Statement::Pipeline(query) = parse(&source).unwrap() else {
            panic!("expected a read pipeline");
        };
        let ClauseKind::Match {
            patterns, optional, ..
        } = &query.clauses[2].kind
        else {
            panic!("expected MATCH");
        };
        assert_eq!(*optional, prefix == "OPTIONAL MATCH");
        let properties = &patterns[0].first.properties;
        assert_eq!(
            properties["id"].kind,
            ValueExpressionKind::Binding("candidate_id".into())
        );
        assert_eq!(
            properties["id"].span.unwrap().text(&source),
            Some("candidate_id")
        );
        assert_eq!(
            properties["parent"].kind,
            ValueExpressionKind::BindingProperty {
                variable: "candidate".into(),
                property: "id".into(),
            }
        );
        assert!(matches!(
            properties["fixed"].kind,
            ValueExpressionKind::Parameter(_)
        ));
        assert!(matches!(
            properties["literal"].kind,
            ValueExpressionKind::Literal(_)
        ));
    }
    for query in [
        "UNWIND $ids AS id MATCH (n:Item {id: id.}) RETURN n",
        "UNWIND $ids AS id MATCH (n:Item {id: }) RETURN n",
    ] {
        assert!(parse(query).is_err(), "{query}");
    }
    assert!(matches!(
        parse("UNWIND $rows AS row CREATE (:Item {id: row.id})").unwrap(),
        Statement::UnwindMutation(_)
    ));
}

#[test]
fn cypher_union_all_preserves_branch_spans_and_quoted_data() {
    let input = "EXPLAIN ANALYZE MATCH (n:Item {id:'UNION ALL'}) RETURN n.id AS x uNiOn AlL UNWIND [1] AS v RETURN v AS x";
    let Statement::Explain(explain) = parse(input).unwrap() else {
        panic!()
    };
    assert!(explain.analyze);
    let Statement::UnionAll(branches) = explain.statement else {
        panic!()
    };
    assert_eq!(branches.len(), 2);
    assert_eq!(
        branches[1].clauses[0].span.unwrap().text(input),
        Some("UNWIND [1] AS v")
    );
    assert!(matches!(
        parse("MATCH (n:Item) RETURN n.id AS `UNION ALL`").unwrap(),
        Statement::Pipeline(_)
    ));
    for invalid in [
        "UNION ALL MATCH (n:Item) RETURN n",
        "MATCH (n:Item) RETURN n; UNION ALL MATCH (n:Item) RETURN n",
        "MATCH (n:Item) RETURN n UNION MATCH (n:Item) RETURN n",
    ] {
        assert!(parse(invalid).is_err(), "{invalid}");
    }
    let branch = "UNWIND [1] AS v RETURN v";
    assert!(parse(&[branch; crate::MAX_UNION_BRANCHES].join(" UNION ALL ")).is_ok());
    assert!(parse(&[branch; crate::MAX_UNION_BRANCHES + 1].join(" UNION ALL ")).is_err());
}
