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

//! Capture the public projection before optimizations can erase empty inputs.

pub use hawdb_plan_cypher::logical_output_columns;

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_core::Value;
    use hawdb_cypher as cypher;
    use hawdb_plan_cypher as planner;
    use hawdb_plan_cypher::LogicalPlan;
    use std::collections::BTreeMap;

    #[test]
    fn public_procedure_projections_always_declare_output_columns() {
        let parameters = BTreeMap::from([
            (
                "embedding".into(),
                Value::List(vec![Value::Float(1.0), Value::Float(0.0)]),
            ),
            (
                "vector".into(),
                Value::Vector(hawdb_core::Vector::new(&[1.0, 0.0]).unwrap()),
            ),
            ("text".into(), Value::String("memory".into())),
        ]);
        let cases: &[(&str, &[&str])] = &[
            ("CALL vector_search($embedding) RETURN id, score", &["id", "score"]),
            ("CALL vector_search($embedding) YIELD id, score MATCH (n:Memory) RETURN score, id, n.id", &["score", "id", "n.id"]),
            ("CALL text_search($text) RETURN id, score", &["id", "score"]),
            ("CALL text_search($text) YIELD id AS hit, score AS rank MATCH (n:Memory) RETURN rank, hit, n.id", &["rank", "hit", "n.id"]),
            ("CALL graph_seed_search($text, label := 'Memory') YIELD node, score RETURN score, node.id", &["score", "node.id"]),
            ("CALL vector_index_search('docs', $vector, candidates := 8, topK := 2) YIELD node, distance RETURN distance, node.id", &["distance", "node.id"]),
            ("CALL page_rank('graph') RETURN node, pagerank_score", &["node", "pagerank_score"]),
            ("CALL louvain('graph') RETURN node, level, louvain_id", &["node", "level", "louvain_id"]),
        ];
        for &(query, expected) in cases {
            let statement = cypher::parse(query).unwrap_or_else(|error| panic!("{query}: {error}"));
            let plan = planner::plan_with_params(&statement, &parameters)
                .unwrap_or_else(|error| panic!("{query}: {error}"));
            // Legacy CALL syntax does not accept LIMIT. Exercise the schema
            // wrapper directly without broadening those parser contracts.
            for plan in [
                plan.clone(),
                LogicalPlan::Limit {
                    offset: 0,
                    limit: Some(0),
                    input: Box::new(plan),
                },
            ] {
                assert_eq!(
                    logical_output_columns(&plan, false).as_deref(),
                    Some(
                        expected
                            .iter()
                            .map(|name| (*name).to_owned())
                            .collect::<Vec<_>>()
                            .as_slice()
                    ),
                    "{query}: {plan:?}",
                );
            }
        }
    }
}
