// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::cmp::Ordering;
use std::collections::VecDeque;

#[derive(Clone, Copy)]
enum SetOperation {
    Union,
    Intersect,
    Except,
}

impl SetOperation {
    fn keyword(self) -> &'static str {
        match self {
            Self::Union => "UNION",
            Self::Intersect => "INTERSECT",
            Self::Except => "EXCEPT",
        }
    }

    fn multiplicity(self, left: usize, right: usize, all: bool) -> usize {
        if all {
            match self {
                Self::Union => left + right,
                Self::Intersect => left.min(right),
                Self::Except => left.saturating_sub(right),
            }
        } else {
            usize::from(match self {
                Self::Union => left != 0 || right != 0,
                Self::Intersect => left != 0 && right != 0,
                Self::Except => left != 0 && right == 0,
            })
        }
    }
}

type PairKey = (Option<String>, Option<i64>);
type PairBag = BTreeMap<PairKey, usize>;

fn bag_apply(left: &PairBag, right: &PairBag, op: SetOperation, all: bool) -> PairBag {
    let mut keys = BTreeSet::new();
    keys.extend(left.keys().cloned());
    keys.extend(right.keys().cloned());
    let mut out = PairBag::new();
    for key in keys {
        let count = op.multiplicity(
            left.get(&key).copied().unwrap_or(0),
            right.get(&key).copied().unwrap_or(0),
            all,
        );
        if count > 0 {
            out.insert(key, count);
        }
    }
    out
}

fn pair_row(tag: &Option<String>, value: Option<i64>) -> Row {
    row(&[
        ("tag", tag.as_ref().map_or(Value::Null, |t| text(t.clone()))),
        ("value", value.map_or(Value::Null, Value::Int)),
    ])
}

fn pair_bag_rows(bag: &PairBag) -> Vec<Row> {
    bag.iter()
        .flat_map(|((tag, value), &count)| std::iter::repeat_n(pair_row(tag, *value), count))
        .collect()
}

fn cmp_opt_asc<T: Ord>(a: &Option<T>, b: &Option<T>, nulls_first: bool) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => x.cmp(y),
    }
}

fn cmp_opt_desc<T: Ord>(a: &Option<T>, b: &Option<T>, nulls_first: bool) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => y.cmp(x),
    }
}

fn set_operations(
    case: &Case,
    db: &mut Database,
    run: &mut Run,
) -> Result<BTreeMap<Option<i64>, [usize; 2]>> {
    run.sql(
        db,
        "compound_schema",
        "CREATE TABLE operands (side BIGINT NOT NULL, value BIGINT)",
        &[],
    )?;
    let mut counts = BTreeMap::<Option<i64>, [usize; 2]>::new();
    let left = (case.variant % 5) as i64;
    let right = ((case.variant / 5) % 5) as i64;
    for number in &case.values {
        let value = (number.rem_euclid(5) != 0).then_some(number.rem_euclid(3));
        for (side, cutoff) in [left, right].into_iter().enumerate() {
            let selection = if side == 0 { *number } else { -*number };
            if selection.rem_euclid(5) >= cutoff {
                continue;
            }
            counts.entry(value).or_default()[side] += 1;
            run.sql(
                db,
                "compound_insert",
                "INSERT INTO operands VALUES ($1, $2)",
                &[
                    Value::Int(side as i64),
                    value.map_or(Value::Null, Value::Int),
                ],
            )?;
        }
    }
    for op in [
        SetOperation::Union,
        SetOperation::Intersect,
        SetOperation::Except,
    ] {
        for all in [false, true] {
            let keyword = op.keyword();
            let quantifier = if all { " ALL" } else { "" };
            let phase = format!(
                "compound_{}{}",
                keyword.to_ascii_lowercase(),
                if all { "_all" } else { "" }
            );
            let sql = format!("SELECT value FROM operands WHERE side = $1 {keyword}{quantifier} SELECT value FROM operands WHERE side = $2");
            let actual = run.sql(db, &phase, &sql, &[Value::Int(0), Value::Int(1)])?;
            let expected = counts
                .iter()
                .flat_map(|(key, &[left, right])| {
                    std::iter::repeat_n(
                        row(&[("value", key.map_or(Value::Null, Value::Int))]),
                        op.multiplicity(left, right, all),
                    )
                })
                .collect::<Vec<_>>();
            run.equal(&phase, &actual, &expected, false)?;
        }
    }
    Ok(counts)
}

fn numeric_coercion(
    counts: &BTreeMap<Option<i64>, [usize; 2]>,
    db: &mut Database,
    run: &mut Run,
) -> Result<()> {
    // UNION between BIGINT and DOUBLE PRECISION deduplicates numerically equal values as Float.
    // Note: `CAST(value AS DOUBLE PRECISION) + 0.5` with an empty branch and `VALUES (CAST(1 AS DOUBLE PRECISION) + 0.5)`
    // are tracked in #2347 (`numeric_widening_and_values_coercion_reproducer_2347`).
    let actual = run.sql(
        db,
        "compound_numeric_union",
        "SELECT value FROM operands WHERE side = 0 \
         UNION \
         SELECT CAST(value AS DOUBLE PRECISION) FROM operands WHERE side = 1",
        &[],
    )?;
    let expected = counts
        .iter()
        .filter(|&(_, &[left, right])| left > 0 || right > 0)
        .map(|(key, _)| row(&[("value", key.map_or(Value::Null, |v| Value::Float(v as f64)))]))
        .collect::<Vec<_>>();
    run.equal("compound_numeric_union", &actual, &expected, false)?;

    // BIGINT + DECIMAL(10, 2) widens to DECIMAL(38, 2) even if the DECIMAL branch is empty.
    let actual = run.sql(
        db,
        "compound_decimal_union_all",
        "SELECT value FROM operands WHERE side = 0 \
         UNION ALL \
         SELECT CAST(value AS DECIMAL(10, 2)) FROM operands WHERE side = 1",
        &[],
    )?;
    let dec = |v: i64| Value::Decimal(format!("{v}.00").parse().unwrap());
    let mut expected_dec = Vec::new();
    for (key, &[left, right]) in counts {
        let val = key.map_or(Value::Null, dec);
        expected_dec.extend(std::iter::repeat_n(row(&[("value", val)]), left + right));
    }
    run.equal("compound_decimal_union_all", &actual, &expected_dec, false)?;

    // DECIMAL(10, 1) UNION DECIMAL(10, 2) deduplicates equal values at the wider scale.
    let actual = run.sql(
        db,
        "compound_decimal_union",
        "SELECT CAST(value AS DECIMAL(10, 1)) AS value FROM operands WHERE side = 0 \
         UNION \
         SELECT CAST(value AS DECIMAL(10, 2)) AS value FROM operands WHERE side = 1",
        &[],
    )?;
    let expected_dec_union = counts
        .iter()
        .filter(|&(_, &[left, right])| left > 0 || right > 0)
        .map(|(key, _)| row(&[("value", key.map_or(Value::Null, dec))]))
        .collect::<Vec<_>>();
    run.equal(
        "compound_decimal_union",
        &actual,
        &expected_dec_union,
        false,
    )
}

fn multi_column_compound(case: &Case, db: &mut Database, run: &mut Run) -> Result<()> {
    run.sql(
        db,
        "compound_multi_schema",
        "CREATE TABLE triples (side BIGINT NOT NULL, tag TEXT, value BIGINT)",
        &[],
    )?;
    let mut bags = [PairBag::new(), PairBag::new(), PairBag::new()];
    let mut lists = [
        Vec::<PairKey>::new(),
        Vec::<PairKey>::new(),
        Vec::<PairKey>::new(),
    ];
    let cutoffs = [
        (case.variant % 5) as i64,
        ((case.variant / 5) % 5) as i64,
        ((case.variant / 25) % 5) as i64,
    ];
    for (idx, number) in case.values.iter().copied().enumerate() {
        let tag = match number.rem_euclid(3) {
            0 => None,
            1 => Some("a".to_string()),
            _ => Some("b".to_string()),
        };
        let value = (number.rem_euclid(4) != 0).then_some(number.rem_euclid(3) - 1);
        for (side, cutoff) in cutoffs.into_iter().enumerate() {
            let selector = match side {
                0 => number,
                1 => -number,
                _ => number.wrapping_add(idx as i64),
            };
            if selector.rem_euclid(5) >= cutoff {
                continue;
            }
            let key = (tag.clone(), value);
            *bags[side].entry(key.clone()).or_default() += 1;
            lists[side].push(key);
            run.sql(
                db,
                "compound_multi_insert",
                "INSERT INTO triples VALUES ($1, $2, $3)",
                &[
                    Value::Int(side as i64),
                    tag.as_ref().map_or(Value::Null, |t| text(t.clone())),
                    value.map_or(Value::Null, Value::Int),
                ],
            )?;
        }
    }

    // 1. 3-way multi-column UNION ALL.
    let s01 = bag_apply(&bags[0], &bags[1], SetOperation::Union, true);
    let s012 = bag_apply(&s01, &bags[2], SetOperation::Union, true);
    let actual = run.sql(
        db,
        "compound_multi_union_all_3way",
        "SELECT tag, value FROM triples WHERE side = 0 \
         UNION ALL \
         SELECT tag, value FROM triples WHERE side = 1 \
         UNION ALL \
         SELECT tag, value FROM triples WHERE side = 2",
        &[],
    )?;
    run.equal(
        "compound_multi_union_all_3way",
        &actual,
        &pair_bag_rows(&s012),
        false,
    )?;

    // 2. Mixed precedence: S0 UNION ALL S1 INTERSECT S2 == S0 UNION ALL (S1 INTERSECT S2).
    let s1_inter_s2 = bag_apply(&bags[1], &bags[2], SetOperation::Intersect, false);
    let unparen = bag_apply(&bags[0], &s1_inter_s2, SetOperation::Union, true);
    let actual = run.sql(
        db,
        "compound_multi_precedence_unparen",
        "SELECT tag, value FROM triples WHERE side = 0 \
         UNION ALL \
         SELECT tag, value FROM triples WHERE side = 1 \
         INTERSECT \
         SELECT tag, value FROM triples WHERE side = 2",
        &[],
    )?;
    run.equal(
        "compound_multi_precedence_unparen",
        &actual,
        &pair_bag_rows(&unparen),
        false,
    )?;

    // 3. Explicit parentheses: (S0 UNION ALL S1) INTERSECT S2.
    let paren = bag_apply(&s01, &bags[2], SetOperation::Intersect, false);
    let actual = run.sql(
        db,
        "compound_multi_precedence_paren",
        "(SELECT tag, value FROM triples WHERE side = 0 \
          UNION ALL \
          SELECT tag, value FROM triples WHERE side = 1) \
         INTERSECT \
         SELECT tag, value FROM triples WHERE side = 2",
        &[],
    )?;
    run.equal(
        "compound_multi_precedence_paren",
        &actual,
        &pair_bag_rows(&paren),
        false,
    )?;

    // 4. Right-parenthesized EXCEPT ALL over UNION ALL: S0 EXCEPT ALL (S1 UNION ALL S2).
    let s12 = bag_apply(&bags[1], &bags[2], SetOperation::Union, true);
    let except_right = bag_apply(&bags[0], &s12, SetOperation::Except, true);
    let actual = run.sql(
        db,
        "compound_multi_except_right_paren",
        "SELECT tag, value FROM triples WHERE side = 0 \
         EXCEPT ALL \
         (SELECT tag, value FROM triples WHERE side = 1 \
          UNION ALL \
          SELECT tag, value FROM triples WHERE side = 2)",
        &[],
    )?;
    run.equal(
        "compound_multi_except_right_paren",
        &actual,
        &pair_bag_rows(&except_right),
        false,
    )?;

    // 5. Self UNION ALL doubles exact bag multiplicities.
    let doubled = bag_apply(&bags[0], &bags[0], SetOperation::Union, true);
    let actual = run.sql(
        db,
        "compound_multi_self_union_all",
        "SELECT tag, value FROM triples WHERE side = 0 \
         UNION ALL \
         SELECT tag, value FROM triples WHERE side = 0",
        &[],
    )?;
    run.equal(
        "compound_multi_self_union_all",
        &actual,
        &pair_bag_rows(&doubled),
        false,
    )?;

    // 6. UNION ALL with parameterized VALUES rows (including NULLs).
    let val_tag = if case.variant.is_multiple_of(2) {
        Some("a".to_string())
    } else {
        None
    };
    let val_num = (case.variant % 4) as i64 - 1;
    let mut with_values = bags[0].clone();
    *with_values
        .entry((val_tag.clone(), Some(val_num)))
        .or_default() += 1;
    *with_values.entry((None, Some(0))).or_default() += 1;
    let actual = run.sql(
        db,
        "compound_multi_union_all_values",
        "SELECT tag, value FROM triples WHERE side = 0 \
         UNION ALL \
         VALUES (CAST($1 AS TEXT), $2), (CAST(NULL AS TEXT), $3)",
        &[
            val_tag.as_ref().map_or(Value::Null, |t| text(t.clone())),
            Value::Int(val_num),
            Value::Int(0),
        ],
    )?;
    run.equal(
        "compound_multi_union_all_values",
        &actual,
        &pair_bag_rows(&with_values),
        false,
    )?;

    // 7. Scoped CTEs with the same name in each parenthesized UNION ALL branch.
    let actual = run.sql(
        db,
        "compound_multi_scoped_cte_union_all",
        "WITH scoped(tag, value) AS (SELECT tag, value FROM triples WHERE side = 0) \
         SELECT tag, value FROM scoped \
         UNION ALL \
         (WITH scoped(tag, value) AS (SELECT tag, value FROM triples WHERE side = 1) \
          SELECT tag, value FROM scoped)",
        &[],
    )?;
    run.equal(
        "compound_multi_scoped_cte_union_all",
        &actual,
        &pair_bag_rows(&s01),
        false,
    )?;

    // 8. GROUP BY and aggregates over a UNION ALL derived table.
    let mut grouped = BTreeMap::<Option<String>, (i64, Option<i64>)>::new();
    for ((tag, value), &count) in &s01 {
        let entry = grouped.entry(tag.clone()).or_insert((0, None));
        entry.0 += count as i64;
        if let Some(v) = value {
            entry.1 = Some(entry.1.unwrap_or(0) + (*v) * (count as i64));
        }
    }
    let expected_grouped = grouped
        .into_iter()
        .map(|(tag, (cnt, total))| {
            row(&[
                ("tag", tag.map_or(Value::Null, text)),
                ("cnt", Value::Int(cnt)),
                ("total", total.map_or(Value::Null, Value::Int)),
            ])
        })
        .collect::<Vec<_>>();
    let actual = run.sql(
        db,
        "compound_multi_grouped_over_union_all",
        "SELECT u.tag AS tag, COUNT(*) AS cnt, SUM(u.value) AS total \
         FROM (SELECT tag, value FROM triples WHERE side = 0 \
               UNION ALL \
               SELECT tag, value FROM triples WHERE side = 1) AS u \
         GROUP BY u.tag",
        &[],
    )?;
    run.equal(
        "compound_multi_grouped_over_union_all",
        &actual,
        &expected_grouped,
        false,
    )?;

    // 9. Branch-local ORDER BY/LIMIT + outer ORDER BY/NULLS FIRST/LAST + LIMIT/OFFSET.
    let left_lim = (case.variant % 4) as usize + 1;
    let right_lim = ((case.variant / 4) % 4) as usize + 1;
    let outer_lim = ((case.variant / 16) % 5) as usize + 1;
    let outer_off = ((case.variant / 64) % 3) as usize;
    let mut left_sorted = lists[0].clone();
    left_sorted
        .sort_by(|a, b| cmp_opt_asc(&a.1, &b.1, true).then_with(|| cmp_opt_asc(&a.0, &b.0, false)));
    left_sorted.truncate(left_lim);
    let mut right_sorted = lists[1].clone();
    right_sorted.sort_by(|a, b| {
        cmp_opt_desc(&a.1, &b.1, false).then_with(|| cmp_opt_desc(&a.0, &b.0, true))
    });
    right_sorted.truncate(right_lim);
    let mut combined = left_sorted;
    combined.extend(right_sorted);
    combined
        .sort_by(|a, b| cmp_opt_asc(&a.1, &b.1, true).then_with(|| cmp_opt_asc(&a.0, &b.0, false)));
    let expected_ordered = combined
        .into_iter()
        .skip(outer_off)
        .take(outer_lim)
        .map(|(tag, value)| pair_row(&tag, value))
        .collect::<Vec<_>>();
    let actual = run.sql(
        db,
        "compound_multi_branch_ordered_union_all",
        &format!(
            "(SELECT tag, value FROM triples WHERE side = 0 \
              ORDER BY value ASC NULLS FIRST, tag ASC NULLS LAST LIMIT {left_lim}) \
             UNION ALL \
             (SELECT tag, value FROM triples WHERE side = 1 \
              ORDER BY value DESC NULLS LAST, tag DESC NULLS FIRST LIMIT {right_lim}) \
             ORDER BY value ASC NULLS FIRST, tag ASC NULLS LAST \
             LIMIT {outer_lim} OFFSET {outer_off}"
        ),
        &[],
    )?;
    run.equal(
        "compound_multi_branch_ordered_union_all",
        &actual,
        &expected_ordered,
        true,
    )?;

    // 10. Typed refusals on malformed UNION ALL shapes.
    run.refusal(
        db,
        "compound_arity_refusal",
        "SELECT value FROM operands UNION ALL SELECT side, value FROM operands",
        &[],
        "arity 1 and 2",
    )?;
    run.refusal(
        db,
        "compound_type_refusal",
        "SELECT value FROM operands UNION ALL SELECT tag FROM triples",
        &[],
        "incompatible types",
    )?;
    run.refusal(
        db,
        "compound_empty_function_type_refusal",
        "SELECT value FROM operands UNION ALL SELECT COALESCE(tag, 'x') FROM triples WHERE 1 = 0",
        &[],
        "incompatible types",
    )
}

fn recursive(case: &Case, db: &mut Database, run: &mut Run) -> Result<()> {
    run.sql(
        db,
        "recursive_schema",
        "CREATE TABLE edges (id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL)",
        &[],
    )?;
    let mut edges = Vec::new();
    for (id, number) in case.values.iter().copied().enumerate() {
        let (src, dst) = (number.rem_euclid(4), number.div_euclid(4).rem_euclid(4));
        run.sql(
            db,
            "recursive_insert",
            "INSERT INTO edges VALUES ($1, $2, $3)",
            &[Value::Int(id as i64), Value::Int(src), Value::Int(dst)],
        )?;
        edges.push((src, dst));
    }
    let root_id = case.variant as usize % (edges.len() + 1);
    let root = edges.get(root_id).map(|(src, _)| *src);
    let children = |node| {
        edges
            .iter()
            .filter(move |(src, _)| *src == node)
            .map(|&(_, dst)| dst)
    };
    let mut seen = BTreeSet::new();
    let mut queue = VecDeque::from_iter(root);
    while let Some(node) = queue.pop_front() {
        if seen.insert(node) {
            queue.extend(children(node));
        }
    }
    let actual = run.sql(
        db,
        "recursive_union",
        "WITH RECURSIVE reach(node) AS (SELECT src FROM edges WHERE id = $1 \
         UNION SELECT edges.dst FROM edges JOIN reach ON edges.src = reach.node) \
         SELECT node FROM reach ORDER BY node",
        &[Value::Int(root_id as i64)],
    )?;
    let ordered = seen
        .into_iter()
        .map(|node| row(&[("node", Value::Int(node))]))
        .collect::<Vec<_>>();
    run.equal("recursive_union", &actual, &ordered, true)?;

    let max_depth = (case.variant % 4) as i64;
    let mut frontier = root.into_iter().collect::<Vec<_>>();
    let mut walks = Vec::new();
    let mut nullable_walks = Vec::new();
    for depth in 0..=max_depth {
        walks.extend(
            frontier
                .iter()
                .map(|&node| row(&[("node", Value::Int(node)), ("depth", Value::Int(depth))])),
        );
        nullable_walks.extend(frontier.iter().map(|&node| {
            row(&[
                ("node", Value::Int(node)),
                (
                    "parent",
                    if depth == 0 {
                        Value::Null
                    } else {
                        Value::Int(depth - 1)
                    },
                ),
                ("depth", Value::Int(depth)),
            ])
        }));
        if depth < max_depth {
            frontier = frontier.into_iter().flat_map(children).collect();
        }
    }
    let actual = run.sql(
        db,
        "recursive_union_all",
        "WITH RECURSIVE walk(node, depth) AS (SELECT src, 0 FROM edges WHERE id = $1 \
         UNION ALL SELECT edges.dst, walk.depth + 1 FROM edges JOIN walk ON edges.src = walk.node \
         WHERE walk.depth < $2) SELECT node, depth FROM walk",
        &[Value::Int(root_id as i64), Value::Int(max_depth)],
    )?;
    run.equal("recursive_union_all", &actual, &walks, false)?;

    // Nullable payload column carried through WITH RECURSIVE ... UNION ALL.
    let actual = run.sql(
        db,
        "recursive_union_all_nullable",
        "WITH RECURSIVE trace(node, parent, depth) AS (\
             SELECT src, CAST(NULL AS BIGINT), 0 FROM edges WHERE id = $1 \
             UNION ALL \
             SELECT edges.dst, trace.depth, trace.depth + 1 \
             FROM edges JOIN trace ON edges.src = trace.node \
             WHERE trace.depth < $2\
         ) SELECT node, parent, depth FROM trace",
        &[Value::Int(root_id as i64), Value::Int(max_depth)],
    )?;
    run.equal(
        "recursive_union_all_nullable",
        &actual,
        &nullable_walks,
        false,
    )
}

pub(super) fn check(case: &Case, run: &mut Run) -> Result<()> {
    let mut db = Database::new();
    let counts = set_operations(case, &mut db, run)?;
    numeric_coercion(&counts, &mut db, run)?;
    multi_column_compound(case, &mut db, run)?;
    recursive(case, &mut db, run)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compound_query_models_cover_bags_nulls_cycles_and_empty_anchors() {
        assert_eq!(SetOperation::Except.multiplicity(3, 1, true), 2);
        assert_eq!(SetOperation::Except.multiplicity(3, 1, false), 0);
        for values in [
            vec![],
            vec![0, 0, 1, 1, 4, 4, 5, 5, 10, -1],
            vec![-3, -2, -1, 0, 1, 2, 3, 6, 9, 12],
        ] {
            for variant in [0, 3, 10, 19, 24, 73, 129, 255] {
                let case = Case {
                    seed: 7,
                    family: 4,
                    variant,
                    values: values.clone(),
                };
                let mut run = Run::default();
                check(&case, &mut run).unwrap();
                for phase in [
                    "compound_union_all",
                    "compound_intersect_all",
                    "compound_except_all",
                    "compound_numeric_union",
                    "compound_decimal_union_all",
                    "compound_decimal_union",
                    "compound_multi_union_all_3way",
                    "compound_multi_precedence_unparen",
                    "compound_multi_precedence_paren",
                    "compound_multi_except_right_paren",
                    "compound_multi_self_union_all",
                    "compound_multi_union_all_values",
                    "compound_multi_scoped_cte_union_all",
                    "compound_multi_grouped_over_union_all",
                    "compound_multi_branch_ordered_union_all",
                    "compound_arity_refusal",
                    "compound_type_refusal",
                    "recursive_union",
                    "recursive_union_all",
                    "recursive_union_all_nullable",
                ] {
                    assert!(
                        run.verified.contains(phase),
                        "missing verified phase {phase}"
                    );
                }
            }
        }
    }

    #[test]
    #[ignore = "reproduces #2347 (UNION ALL DOUBLE PRECISION widening on empty branch and VALUES arithmetic coercion); un-ignore when #2347 lands"]
    fn numeric_widening_and_values_coercion_reproducer_2347() {
        let mut db = Database::new();
        db.query_sql("CREATE TABLE operands (side BIGINT NOT NULL, value BIGINT)")
            .expect("create table");
        db.query_sql("INSERT INTO operands VALUES (0, 10)")
            .expect("insert");

        let rows = db
            .query_sql(
                "SELECT value FROM operands WHERE side = 0 \
                 UNION ALL \
                 SELECT CAST(value AS DOUBLE PRECISION) + 0.5 FROM operands WHERE side = 1",
            )
            .expect("empty DOUBLE PRECISION branch UNION ALL")
            .rows
            .into_rows();
        assert_eq!(rows, vec![row(&[("value", Value::Float(10.0))])]);

        let rows = db
            .query_sql(
                "SELECT value FROM operands WHERE side = 0 \
                 UNION ALL \
                 VALUES (CAST(1 AS DOUBLE PRECISION) + 0.5)",
            )
            .expect("VALUES arithmetic UNION ALL")
            .rows
            .into_rows();
        assert_eq!(
            rows,
            vec![
                row(&[("value", Value::Float(10.0))]),
                row(&[("value", Value::Float(1.5))]),
            ]
        );
    }
}
