// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::parse_pipeline;

#[test]
fn backtick_identifiers_parse_across_properties_maps_patterns_and_aliases() {
    let queries = [
        "MATCH (m:Memory {id: $id}) SET m.`content` = $v",
        "MATCH (m:Memory {`id`: $id}) SET m.`content` = $v RETURN m.`content` AS `out`",
        "CREATE (m:Memory {`content`: $v, `match`: 1, `order`: 'asc'}) RETURN m.`content`",
        "MERGE (m:Memory {`id`: $id}) ON CREATE SET m.`content` = $v ON MATCH SET m.`return` = $w RETURN m.`id`",
        "MATCH (m:`Memory`) WHERE m.`where` = 1 WITH m.`content` AS `body` ORDER BY `body` DESC RETURN `body`",
        "MATCH (m:Memory)-[r:`REL-TYPE` {`weight`: 1}]->(n:Memory) RETURN type(r) AS `rel`, m.`a``b` AS `esc`",
        "MATCH (m:Memory) RETURN count(m.`content`) AS `cnt`, collect(m.`order`) AS `orders`",
        "MATCH (m:Memory) RETURN {`content`: m.`content`, `true`: true, `a``b`: 1} AS `payload`",
        "MATCH (`match`:Memory) WHERE `match`.`order` = 1 RETURN `match`.`return` AS `val`",
        "MATCH (m:Memory) WHERE `true`.`flag` = 1 RETURN m.id",
        "MATCH (m:Memory) WHERE `case`.`name` = 'x' RETURN m.id",
        "CREATE NODE TABLE `My Table` (`id` STRING PRIMARY KEY, `content` STRING, `order` INT64)",
    ];
    for query in queries {
        parse(query).unwrap_or_else(|error| panic!("parse failed for {query}: {error}"));
    }
    // Pipeline entry point matches statement entry point for read/write forms.
    for query in [
        "MATCH (m:Memory {`id`: $id}) SET m.`content` = $v RETURN m.`content` AS `out`",
        "MATCH (m:Memory) RETURN {`content`: m.`content`} AS `payload`",
        "MATCH (m:Memory) RETURN count(m.`content`) AS `cnt`",
    ] {
        parse_pipeline(query)
            .unwrap_or_else(|error| panic!("parse_pipeline failed for {query}: {error}"));
    }
}

#[test]
fn backtick_identifiers_unescape_double_backticks_and_strip_outer_delimiters() {
    let parsed = parse(
        "MATCH (`m`:`Memory` {`id`: $id}) SET `m`.`a``b` = $v RETURN `m`.`content` AS `my col`",
    )
    .expect("parse backtick query");
    let Statement::Pipeline(pipeline) = parsed else {
        panic!("expected query pipeline, got {parsed:?}");
    };
    let pattern = pipeline_pattern(&pipeline);
    assert_eq!(pattern.first.variable, "m");
    assert_eq!(pattern.first.label, "Memory");
    assert!(pattern.first.properties.contains_key("id"));

    let set_clause = pipeline
        .clauses
        .iter()
        .find_map(|clause| match &clause.kind {
            ClauseKind::Set(items) => Some(items),
            _ => None,
        })
        .expect("expected SET clause");
    assert_eq!(set_clause[0].variable, "m");
    assert_eq!(set_clause[0].property, "a`b");

    let ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind else {
        panic!("expected RETURN clause");
    };
    assert_eq!(projection.items[0].alias.as_deref(), Some("my col"));
    let ReturnExpressionKind::Value(expr) = &projection.items[0].expression.kind else {
        panic!("expected value return expression");
    };
    let ScalarExpressionKind::Property { variable, property } = &expr.kind else {
        panic!("expected property read, got {expr:?}");
    };
    assert_eq!(variable, "m");
    assert_eq!(property, "content");
}

#[test]
fn backtick_identifier_keywords_are_not_treated_as_literals_or_clauses() {
    let parsed = parse("MATCH (`true`:Memory) RETURN `true`.`null` AS `false`")
        .expect("quoted keywords must parse as identifiers");
    let Statement::Pipeline(pipeline) = parsed else {
        panic!("expected query pipeline");
    };
    let pattern = pipeline_pattern(&pipeline);
    assert_eq!(pattern.first.variable, "true");
    let ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind else {
        panic!("expected RETURN clause");
    };
    assert_eq!(projection.items[0].alias.as_deref(), Some("false"));
    let ReturnExpressionKind::Value(expr) = &projection.items[0].expression.kind else {
        panic!("expected value expression");
    };
    assert!(matches!(
        &expr.kind,
        ScalarExpressionKind::Property { variable, property }
            if variable == "true" && property == "null"
    ));
}

#[test]
fn backtick_map_keys_detect_duplicates_with_unquoted_keys() {
    let error = parse("MATCH (m:Memory) RETURN {`a`: 1, a: 2} AS x")
        .expect_err("duplicate map key must be rejected");
    assert!(
        error.to_string().contains("duplicate"),
        "unexpected error {error}"
    );
    // Node/relationship property maps keep the existing last-write-wins contract
    // while normalizing backtick-quoted and unquoted keys to the same name.
    let Statement::CreateNode(node) = parse("CREATE (:Memory {`a`: 1, a: 2})").unwrap() else {
        panic!("expected CreateNode");
    };
    assert_eq!(node.properties.len(), 1);
    assert!(matches!(
        node.properties.get("a").map(|expr| &expr.kind),
        Some(ValueExpressionKind::Literal(Value::Int(2)))
    ));
}

#[test]
fn empty_and_unterminated_backtick_identifiers_are_rejected() {
    for query in [
        "MATCH (m:Memory) SET m.`` = 1",
        "MATCH (m:Memory) SET m.`content = 1",
        "MATCH (m:Memory) RETURN m.`",
        "MATCH (m:Memory) RETURN m.`a``",
        "CREATE (m:Memory {``: 1})",
    ] {
        let error = parse(query).expect_err("invalid backtick identifier must be rejected");
        assert!(
            matches!(error, hawdb_core::HawDBError::Parse(_)),
            "{query}: expected Parse error, got {error:?}"
        );
    }
}
