// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Metamorphic and algebraic SQL fuzzing relations over `UNION ALL` and compound queries.

use super::extended::{query, Definition, Relation};
use super::*;

pub(super) const ORACLE_NAMES: &[&str] = &[
    "union_all_tlp",
    "union_all_commutativity",
    "union_all_filter_distributivity",
    "union_distinct_equivalence",
    "union_all_global_aggregate",
    "union_all_grouped_aggregate",
    "union_all_ordered_limit",
    "union_all_join_distributivity",
    "union_all_left_join_distributivity",
    "union_all_cte_self_join",
    "union_all_empty_limit_offset",
    "union_all_in_subquery",
    "union_all_not_in_subquery",
    "union_all_tuple_in_subquery",
    "union_all_correlated_in_subquery",
    "union_all_exists_subquery",
    "union_all_branch_subquery",
    "union_all_branch_distinct_tlp",
];

fn shift_positional_parameters(sql: &str, offset: usize) -> String {
    if offset == 0 {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    let mut copied_until = 0;
    while index < bytes.len() {
        if bytes[index] != b'$' || index + 1 == bytes.len() || !bytes[index + 1].is_ascii_digit() {
            index += 1;
            continue;
        }
        output.push_str(&sql[copied_until..index]);
        let start = index + 1;
        let mut end = start;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        let position = sql[start..end]
            .parse::<usize>()
            .expect("generated SQL parameter positions are numeric");
        output.push('$');
        output.push_str(&(position + offset).to_string());
        index = end;
        copied_until = end;
    }
    output.push_str(&sql[copied_until..]);
    output
}

fn concat_union_all(branches: &[&SqlQueryInvocation]) -> SqlQueryInvocation {
    let mut sql_parts = Vec::with_capacity(branches.len());
    let mut parameters = Vec::new();
    for branch in branches {
        let shifted = shift_positional_parameters(&branch.sql, parameters.len());
        sql_parts.push(shifted);
        parameters.extend(branch.parameters.iter().cloned());
    }
    query(sql_parts.join(" UNION ALL "), parameters)
}

pub(super) fn definitions(case: &SqlFuzzCase) -> Vec<Definition> {
    let low = Value::Int((case.seed % 9) as i64);
    let high = Value::Int(((case.seed % 9) + 4) as i64);
    let bucket_cut = Value::Int((case.seed % 4) as i64);
    let tag_pick = Value::String(if case.seed & 1 == 0 { "alpha" } else { "beta" }.into());
    let group_cut = Value::Int((case.seed % 5) as i64);
    let account_cut = Value::Int(((case.seed / 3) % 5) as i64);
    let priority_cut = Value::Int(((case.seed % 3) * 10) as i64);
    let tier_cut = Value::Int(((case.seed % 4) * 5) as i64);

    // 1. Single-query SQL TLP via UNION ALL over all 8 generated SQL shapes.
    let tlp_union = concat_union_all(&[
        &case.row_tlp.predicate_true,
        &case.row_tlp.predicate_false,
        &case.row_tlp.predicate_null,
    ]);
    let tlp_cte = query(
        format!("WITH tlp AS ({}) SELECT * FROM tlp", tlp_union.sql),
        tlp_union.parameters.clone(),
    );

    // 2. UNION ALL commutativity + left/right empty-branch identity (with join/NULL rows on odd seeds).
    let (comm_from, comm_proj) = if case.seed & 1 == 0 {
        (
            "sql_fuzz_rows AS r",
            "r.bucket AS bucket, r.score AS score, r.tag AS tag",
        )
    } else {
        (
            "sql_fuzz_rows AS r LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id",
            "r.bucket AS bucket, g.priority AS score, r.tag AS tag",
        )
    };
    let comm_q1 =
        format!("SELECT {comm_proj} FROM {comm_from} WHERE r.score >= $1 OR r.score IS NULL");
    let comm_q2 = format!("SELECT {comm_proj} FROM {comm_from} WHERE r.score <= $2 OR r.tag = $3");
    let comm_q2_first =
        format!("SELECT {comm_proj} FROM {comm_from} WHERE r.score <= $1 OR r.tag = $2");
    let comm_q1_second =
        format!("SELECT {comm_proj} FROM {comm_from} WHERE r.score >= $3 OR r.score IS NULL");
    let comm_empty = format!("SELECT {comm_proj} FROM {comm_from} WHERE 1 = 0");
    let comm_params = vec![low.clone(), high.clone(), tag_pick.clone()];
    let comm_swapped_params = vec![high.clone(), tag_pick.clone(), low.clone()];

    // 3. Filter distributivity / predicate pushdown over UNION ALL (derived table, CTE, pushed branches).
    let (outer_pred, branch_pred, dist_params) = match case.seed % 3 {
        0 => (
            "score >= $3 OR tag IS NULL",
            "r.score >= $3 OR r.tag IS NULL",
            vec![low.clone(), high.clone(), bucket_cut.clone()],
        ),
        1 => (
            "NOT (score < $3) AND bucket >= $4",
            "NOT (r.score < $3) AND r.bucket >= $4",
            vec![low.clone(), high.clone(), low.clone(), bucket_cut.clone()],
        ),
        _ => (
            "score IS NULL OR bucket = $3",
            "r.score IS NULL OR r.bucket = $3",
            vec![low.clone(), high.clone(), bucket_cut.clone()],
        ),
    };
    let dist_b1 = "SELECT r.bucket AS bucket, r.score AS score, r.tag AS tag FROM sql_fuzz_rows AS r WHERE r.score >= $1 OR r.score IS NULL";
    let dist_b2 = "SELECT r.bucket AS bucket, r.score AS score, r.tag AS tag FROM sql_fuzz_rows AS r WHERE r.score <= $2 OR r.tag IS NULL";
    let dist_b1_pushed = format!(
        "SELECT r.bucket AS bucket, r.score AS score, r.tag AS tag FROM sql_fuzz_rows AS r WHERE (r.score >= $1 OR r.score IS NULL) AND ({branch_pred})"
    );
    let dist_b2_pushed = format!(
        "SELECT r.bucket AS bucket, r.score AS score, r.tag AS tag FROM sql_fuzz_rows AS r WHERE (r.score <= $2 OR r.tag IS NULL) AND ({branch_pred})"
    );

    // 5. UNION vs SELECT DISTINCT over UNION ALL (multi-column nullable/duplicate tuples).
    let distinct_b1 = "SELECT r.bucket AS bucket, r.score AS score, r.tag AS tag FROM sql_fuzz_rows AS r WHERE r.score >= $1 OR r.tag IS NULL";
    let distinct_b2 = "SELECT r.bucket AS bucket, r.score AS score, r.tag AS tag FROM sql_fuzz_rows AS r WHERE r.score <= $2 OR r.score IS NULL";
    let distinct_params = vec![low.clone(), high.clone()];

    // 6 & 7. Global & grouped aggregates over a 3-way TLP UNION ALL derived table.
    let agg_union_source = "\
        SELECT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
        UNION ALL \
        SELECT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r WHERE NOT (r.score >= $1) \
        UNION ALL \
        SELECT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score IS NULL";

    // 7. Ordered UNION ALL with total deterministic ordering + LIMIT/OFFSET slice.
    let offset = (case.seed % 5) as usize;
    let limit = (case.seed % 6 + 1) as usize;
    let ordered_union = "\
        SELECT r.id AS id, r.bucket AS bucket, r.score AS score, 0 AS branch \
        FROM sql_fuzz_rows AS r WHERE r.score >= $1 OR r.score IS NULL \
        UNION ALL \
        SELECT r.id AS id, r.bucket AS bucket, r.score AS score, 1 AS branch \
        FROM sql_fuzz_rows AS r WHERE r.score <= $2 OR r.tag IS NULL \
        ORDER BY score ASC NULLS FIRST, bucket DESC, id ASC, branch ASC";
    let ordered_params = vec![low.clone(), high.clone()];

    // 9, 10, 11. UNION ALL inside IN / NOT IN / EXISTS subqueries (3VL + duplicates + empty branches).
    let in_params = vec![group_cut.clone(), account_cut.clone()];
    let exists_params = vec![priority_cut, tier_cut];

    vec![
        Definition {
            name: "sql_union_all_tlp",
            relation: Relation::Equivalent,
            queries: vec![case.row_tlp.original.clone(), tlp_union, tlp_cte],
        },
        Definition {
            name: "sql_union_all_commutativity",
            relation: Relation::Equivalent,
            queries: vec![
                query(format!("{comm_q1} UNION ALL {comm_q2}"), comm_params.clone()),
                query(
                    format!("{comm_q2_first} UNION ALL {comm_q1_second}"),
                    comm_swapped_params,
                ),
                query(
                    format!("{comm_empty} UNION ALL {comm_q1} UNION ALL {comm_q2}"),
                    comm_params.clone(),
                ),
                query(
                    format!("{comm_q1} UNION ALL {comm_q2} UNION ALL {comm_empty}"),
                    comm_params,
                ),
            ],
        },
        Definition {
            name: "sql_union_all_filter_distributivity",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    format!(
                        "SELECT u.bucket AS bucket, u.score AS score, u.tag AS tag \
                         FROM ({dist_b1} UNION ALL {dist_b2}) AS u WHERE {outer_pred}"
                    ),
                    dist_params.clone(),
                ),
                query(
                    format!(
                        "WITH u(bucket, score, tag) AS ({dist_b1} UNION ALL {dist_b2}) \
                         SELECT bucket, score, tag FROM u WHERE {outer_pred}"
                    ),
                    dist_params.clone(),
                ),
                query(
                    format!("{dist_b1_pushed} UNION ALL {dist_b2_pushed}"),
                    dist_params,
                ),
            ],
        },
        Definition {
            name: "sql_union_distinct_equivalence",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    format!("{distinct_b1} UNION {distinct_b2}"),
                    distinct_params.clone(),
                ),
                query(
                    format!(
                        "SELECT DISTINCT u.bucket AS bucket, u.score AS score, u.tag AS tag \
                         FROM ({distinct_b1} UNION ALL {distinct_b2}) AS u"
                    ),
                    distinct_params.clone(),
                ),
                query(
                    format!(
                        "WITH u(bucket, score, tag) AS ({distinct_b1} UNION ALL {distinct_b2}) \
                         SELECT DISTINCT bucket, score, tag FROM u"
                    ),
                    distinct_params,
                ),
            ],
        },
        Definition {
            name: "sql_union_all_global_aggregate",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT COUNT(*) AS cnt, COUNT(r.score) AS non_null_cnt, \
                     COUNT(DISTINCT r.score) AS distinct_scores, SUM(r.score) AS total, \
                     MIN(r.score) AS minimum, MAX(r.score) AS maximum \
                     FROM sql_fuzz_rows AS r",
                    vec![],
                ),
                query(
                    format!(
                        "SELECT COUNT(*) AS cnt, COUNT(u.score) AS non_null_cnt, \
                         COUNT(DISTINCT u.score) AS distinct_scores, SUM(u.score) AS total, \
                         MIN(u.score) AS minimum, MAX(u.score) AS maximum \
                         FROM ({agg_union_source}) AS u"
                    ),
                    vec![low.clone()],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_grouped_aggregate",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.bucket AS bucket, COUNT(*) AS cnt, \
                     COUNT(DISTINCT r.score) AS distinct_scores, SUM(r.score) AS total, \
                     MIN(r.score) AS minimum, MAX(r.score) AS maximum \
                     FROM sql_fuzz_rows AS r GROUP BY r.bucket",
                    vec![],
                ),
                query(
                    format!(
                        "SELECT u.bucket AS bucket, COUNT(*) AS cnt, \
                         COUNT(DISTINCT u.score) AS distinct_scores, SUM(u.score) AS total, \
                         MIN(u.score) AS minimum, MAX(u.score) AS maximum \
                         FROM ({agg_union_source}) AS u GROUP BY u.bucket"
                    ),
                    vec![low.clone()],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_ordered_limit",
            relation: Relation::OrderedSlice { offset, limit },
            queries: vec![
                query(
                    format!("{ordered_union} LIMIT {limit} OFFSET {offset}"),
                    ordered_params.clone(),
                ),
                query(ordered_union, ordered_params),
            ],
        },
        Definition {
            name: "sql_union_all_join_distributivity",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT u.id AS id, u.bucket AS bucket, g.priority AS priority \
                     FROM (\
                         SELECT r.id AS id, r.group_id AS group_id, r.bucket AS bucket \
                         FROM sql_fuzz_rows AS r WHERE r.score >= $1 OR r.score IS NULL \
                         UNION ALL \
                         SELECT r.id AS id, r.group_id AS group_id, r.bucket AS bucket \
                         FROM sql_fuzz_rows AS r WHERE r.score <= $2 OR r.tag IS NULL\
                     ) AS u \
                     INNER JOIN sql_fuzz_groups AS g ON g.id = u.group_id",
                    vec![low.clone(), high.clone()],
                ),
                query(
                    "WITH u(id, group_id, bucket) AS (\
                         SELECT r.id, r.group_id, r.bucket \
                         FROM sql_fuzz_rows AS r WHERE r.score >= $1 OR r.score IS NULL \
                         UNION ALL \
                         SELECT r.id, r.group_id, r.bucket \
                         FROM sql_fuzz_rows AS r WHERE r.score <= $2 OR r.tag IS NULL\
                     ) \
                     SELECT u.id AS id, u.bucket AS bucket, g.priority AS priority \
                     FROM u INNER JOIN sql_fuzz_groups AS g ON g.id = u.group_id",
                    vec![low.clone(), high.clone()],
                ),
                query(
                    "SELECT r.id AS id, r.bucket AS bucket, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     INNER JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.score >= $1 OR r.score IS NULL \
                     UNION ALL \
                     SELECT r.id AS id, r.bucket AS bucket, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     INNER JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.score <= $2 OR r.tag IS NULL",
                    vec![low.clone(), high.clone()],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_left_join_distributivity",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT u.id AS id, u.bucket AS bucket, g.priority AS priority \
                     FROM (\
                         SELECT r.id AS id, r.group_id AS group_id, r.bucket AS bucket \
                         FROM sql_fuzz_rows AS r WHERE r.score >= $1 OR r.score IS NULL \
                         UNION ALL \
                         SELECT r.id AS id, r.group_id AS group_id, r.bucket AS bucket \
                         FROM sql_fuzz_rows AS r WHERE r.score <= $2 OR r.tag IS NULL\
                     ) AS u \
                     LEFT JOIN sql_fuzz_groups AS g ON g.id = u.group_id",
                    vec![low.clone(), high.clone()],
                ),
                query(
                    "SELECT r.id AS id, r.bucket AS bucket, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.score >= $1 OR r.score IS NULL \
                     UNION ALL \
                     SELECT r.id AS id, r.bucket AS bucket, g.priority AS priority \
                     FROM sql_fuzz_rows AS r \
                     LEFT JOIN sql_fuzz_groups AS g ON g.id = r.group_id \
                     WHERE r.score <= $2 OR r.tag IS NULL",
                    vec![low.clone(), high.clone()],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_cte_self_join",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "WITH u(id, bucket, score) AS (\
                         SELECT r.id, r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                         UNION ALL \
                         SELECT r.id, r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score IS NULL\
                     ) \
                     SELECT a.id AS a_id, b.id AS b_id, a.score AS score \
                     FROM u AS a INNER JOIN u AS b ON a.bucket = b.bucket AND a.id <= b.id",
                    vec![low.clone()],
                ),
                query(
                    "SELECT a.id AS a_id, b.id AS b_id, a.score AS score \
                     FROM (\
                         SELECT r.id AS id, r.bucket AS bucket, r.score AS score \
                         FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                         UNION ALL \
                         SELECT r.id AS id, r.bucket AS bucket, r.score AS score \
                         FROM sql_fuzz_rows AS r WHERE r.score IS NULL\
                     ) AS a \
                     INNER JOIN (\
                         SELECT r.id AS id, r.bucket AS bucket, r.score AS score \
                         FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                         UNION ALL \
                         SELECT r.id AS id, r.bucket AS bucket, r.score AS score \
                         FROM sql_fuzz_rows AS r WHERE r.score IS NULL\
                     ) AS b ON a.bucket = b.bucket AND a.id <= b.id",
                    vec![low.clone()],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_empty_limit_offset",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE 1 = 0",
                    vec![],
                ),
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                     UNION ALL \
                     SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score IS NULL \
                     ORDER BY score ASC NULLS FIRST, id ASC LIMIT 0",
                    vec![low.clone()],
                ),
                query(
                    "SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                     UNION ALL \
                     SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score IS NULL \
                     ORDER BY score ASC NULLS FIRST, id ASC LIMIT 5 OFFSET 10000",
                    vec![low],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_in_subquery",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score IN (\
                         SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id >= $1 \
                         UNION ALL \
                         SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id >= $2\
                     )",
                    in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score IN (\
                         SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id >= $1 \
                         UNION \
                         SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id >= $2\
                     )",
                    in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score IN (SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id >= $1) \
                        OR r.score IN (SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id >= $2)",
                    in_params.clone(),
                ),
            ],
        },
        Definition {
            name: "sql_union_all_not_in_subquery",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score NOT IN (\
                         SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id >= $1 \
                         UNION ALL \
                         SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id >= $2\
                     )",
                    in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score NOT IN (\
                         SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id >= $1 \
                         UNION \
                         SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id >= $2\
                     )",
                    in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score NOT IN (SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id >= $1) \
                       AND r.score NOT IN (SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id >= $2)",
                    in_params.clone(),
                ),
            ],
        },
        Definition {
            name: "sql_union_all_tuple_in_subquery",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE (r.bucket, r.score) IN (\
                         SELECT r2.bucket, r2.score FROM sql_fuzz_rows AS r2 WHERE r2.id < $1 \
                         UNION ALL \
                         SELECT r3.bucket, r3.score FROM sql_fuzz_rows AS r3 WHERE r3.id >= $2\
                     )",
                    in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE (r.bucket, r.score) IN (\
                         SELECT r2.bucket, r2.score FROM sql_fuzz_rows AS r2 WHERE r2.id < $1 \
                         UNION \
                         SELECT r3.bucket, r3.score FROM sql_fuzz_rows AS r3 WHERE r3.id >= $2\
                     )",
                    in_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE (r.bucket, r.score) IN (SELECT r2.bucket, r2.score FROM sql_fuzz_rows AS r2 WHERE r2.id < $1) \
                        OR (r.bucket, r.score) IN (SELECT r3.bucket, r3.score FROM sql_fuzz_rows AS r3 WHERE r3.id >= $2)",
                    in_params,
                ),
            ],
        },
        Definition {
            name: "sql_union_all_correlated_in_subquery",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score IN (\
                         SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id = r.group_id \
                         UNION ALL \
                         SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id = r.account_id\
                     )",
                    vec![],
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.score IN (SELECT g.priority FROM sql_fuzz_groups AS g WHERE g.id = r.group_id) \
                        OR r.score IN (SELECT a.tier FROM sql_fuzz_accounts AS a WHERE a.id = r.account_id)",
                    vec![],
                ),
            ],
        },
        Definition {
            name: "sql_union_all_exists_subquery",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE EXISTS (\
                         SELECT 1 FROM sql_fuzz_groups AS g WHERE g.id = r.group_id AND g.priority >= $1 \
                         UNION ALL \
                         SELECT 1 FROM sql_fuzz_accounts AS a WHERE a.id = r.account_id AND a.tier >= $2\
                     )",
                    exists_params.clone(),
                ),
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE EXISTS (SELECT 1 FROM sql_fuzz_groups AS g WHERE g.id = r.group_id AND g.priority >= $1) \
                        OR EXISTS (SELECT 1 FROM sql_fuzz_accounts AS a WHERE a.id = r.account_id AND a.tier >= $2)",
                    exists_params.clone(),
                ),
            ],
        },
        Definition {
            name: "sql_union_all_branch_subquery",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE r.group_id IN (SELECT g.id FROM sql_fuzz_groups AS g WHERE g.priority >= $1) \
                     UNION ALL \
                     SELECT r.id AS id FROM sql_fuzz_rows AS r \
                     WHERE EXISTS (SELECT 1 FROM sql_fuzz_accounts AS a WHERE a.id = r.account_id AND a.tier >= $2)",
                    exists_params.clone(),
                ),
                query(
                    "WITH left_sub(id) AS (\
                         SELECT r.id FROM sql_fuzz_rows AS r \
                         WHERE r.group_id IN (SELECT g.id FROM sql_fuzz_groups AS g WHERE g.priority >= $1)\
                     ), right_sub(id) AS (\
                         SELECT r.id FROM sql_fuzz_rows AS r \
                         WHERE EXISTS (SELECT 1 FROM sql_fuzz_accounts AS a WHERE a.id = r.account_id AND a.tier >= $2)\
                     ) \
                     SELECT id FROM left_sub UNION ALL SELECT id FROM right_sub",
                    exists_params,
                ),
            ],
        },
        Definition {
            name: "sql_union_all_branch_distinct_tlp",
            relation: Relation::Equivalent,
            queries: vec![
                query(
                    "SELECT DISTINCT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r",
                    vec![],
                ),
                query(
                    "SELECT DISTINCT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                     UNION ALL \
                     SELECT DISTINCT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r WHERE NOT (r.score >= $1) \
                     UNION ALL \
                     SELECT DISTINCT r.bucket AS bucket, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score IS NULL",
                    vec![high],
                ),
            ],
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_parameter_shifting_preserves_multidigit_and_non_param_tokens() {
        assert_eq!(
            shift_positional_parameters("WHERE a = $1 AND b = $10 AND c = '$x'", 3),
            "WHERE a = $4 AND b = $13 AND c = '$x'"
        );
        assert_eq!(
            shift_positional_parameters("WHERE a = $1", 0),
            "WHERE a = $1"
        );
    }

    #[test]
    fn union_all_operator_oracles_cover_all_generated_sql_shapes() {
        for index in 0..16 {
            let case =
                generator::generate_sql_case(503 + index as u64, index, index.is_multiple_of(2));
            let report = extended::evaluate(&case);
            assert_eq!(report["success"], true, "{report:#}");
            let cases = report["cases"].as_array().unwrap();
            for name in ORACLE_NAMES {
                let full_name = format!("sql_{name}");
                let entry = cases
                    .iter()
                    .find(|entry| entry["oracle"] == full_name)
                    .unwrap_or_else(|| panic!("missing oracle {full_name}"));
                assert_eq!(
                    entry["success"], true,
                    "oracle {full_name} failed: {entry:#}"
                );
            }
            let tlp_entry = cases
                .iter()
                .find(|entry| entry["oracle"] == "sql_union_all_tlp")
                .unwrap();
            let operators = tlp_entry["observations"][1]["operators"]
                .as_array()
                .unwrap();
            assert!(
                operators.iter().any(|op| op["value"] == "SetOperationExec"),
                "expected SetOperationExec in UNION ALL TLP plan: {operators:?}"
            );
        }
    }

    #[test]
    fn union_all_duplicate_loss_is_detected_and_reduced() {
        let case = generator::generate_sql_case(503, 0, false);
        let mut defs = definitions(&case);
        let tlp = defs
            .iter_mut()
            .find(|def| def.name == "sql_union_all_tlp")
            .unwrap();
        // Corrupt UNION ALL -> UNION so duplicate rows collapse and bag equality must fail.
        tlp.queries[1].sql = tlp.queries[1].sql.replace(" UNION ALL ", " UNION ");
        let (snapshot, epoch) = prepare_sql_case(&case).unwrap();
        let verdict = extended::check(&snapshot, epoch, tlp);
        assert_eq!(
            verdict.signature.as_deref(),
            Some("sql_union_all_tlp_result_mismatch")
        );
        let reduced = extended::reduce(&case, tlp, "sql_union_all_tlp_result_mismatch");
        assert!(reduced["attempts"].as_u64().unwrap() > 0);
        assert!(
            reduced["reduced_setup_count"].as_u64().unwrap()
                < reduced["original_setup_count"].as_u64().unwrap()
        );
    }

    #[test]
    #[ignore = "reproduces #2348 (derived/CTE non-projected ORDER BY) and #2349 (parenthesized EXPLAIN / branch-local ORDER BY); un-ignore when fixes land"]
    fn union_all_parenthesized_and_derived_order_by_reproducers_2348_2349() {
        let case = generator::generate_sql_case(503, 0, false);
        let (snapshot, epoch) = prepare_sql_case(&case).unwrap();
        let low = Value::Int(1);
        let high = Value::Int(5);
        let defs = [
            Definition {
                name: "sql_union_all_associativity",
                relation: Relation::Equivalent,
                queries: vec![
                    query(
                        "((SELECT r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score >= $1) \
                          UNION ALL \
                          (SELECT r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score <= $2)) \
                         UNION ALL \
                         (SELECT r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score IS NULL)",
                        vec![low.clone(), high.clone()],
                    ),
                    query(
                        "(SELECT r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score >= $1) \
                         UNION ALL \
                         ((SELECT r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score <= $2) \
                          UNION ALL \
                          (SELECT r.bucket, r.score FROM sql_fuzz_rows AS r WHERE r.score IS NULL))",
                        vec![low.clone(), high],
                    ),
                ],
            },
            Definition {
                name: "sql_union_all_derived_order_by",
                relation: Relation::Equivalent,
                queries: vec![
                    query(
                        "SELECT u.id AS id FROM (\
                             SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                             UNION ALL \
                             SELECT r.id AS id, r.score AS score FROM sql_fuzz_rows AS r WHERE r.score IS NULL\
                         ) AS u ORDER BY u.score ASC NULLS FIRST, u.id ASC LIMIT 3",
                        vec![low.clone()],
                    ),
                    query(
                        "WITH u(id, score) AS (\
                             SELECT r.id, r.score FROM sql_fuzz_rows AS r WHERE r.score >= $1 \
                             UNION ALL \
                             SELECT r.id, r.score FROM sql_fuzz_rows AS r WHERE r.score IS NULL\
                         ) SELECT u.id AS id FROM u ORDER BY u.score ASC NULLS FIRST, u.id ASC LIMIT 3",
                        vec![low.clone()],
                    ),
                ],
            },
            Definition {
                name: "sql_union_all_branch_top_n",
                relation: Relation::Equivalent,
                queries: vec![
                    query(
                        "(SELECT r.id, r.score FROM sql_fuzz_rows AS r WHERE r.score >= $1 ORDER BY r.score DESC NULLS LAST, r.id ASC LIMIT 2) \
                         UNION ALL \
                         (SELECT r.id, r.score FROM sql_fuzz_rows AS r WHERE r.score IS NULL ORDER BY r.id DESC LIMIT 2)",
                        vec![low.clone()],
                    ),
                    query(
                        "WITH a AS (SELECT r.id, r.score FROM sql_fuzz_rows AS r WHERE r.score >= $1 ORDER BY r.score DESC NULLS LAST, r.id ASC LIMIT 2), \
                              b AS (SELECT r.id, r.score FROM sql_fuzz_rows AS r WHERE r.score IS NULL ORDER BY r.id DESC LIMIT 2) \
                         SELECT id, score FROM a UNION ALL SELECT id, score FROM b",
                        vec![low],
                    ),
                ],
            },
        ];
        for def in &defs {
            let verdict = extended::check(&snapshot, epoch, def);
            assert!(
                verdict.signature.is_none(),
                "{} failed: {:?} ({:?})",
                def.name,
                verdict.signature,
                verdict.reason
            );
        }
    }
}
