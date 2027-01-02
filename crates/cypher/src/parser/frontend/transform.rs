// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use hawdb_core::Result;
use hawdb_sql_syntax::peg::NodeId;

use super::Transformer;
use crate::*;

impl Transformer<'_> {
    pub(super) fn statement(&mut self, node: NodeId, depth: usize) -> Result<Statement> {
        self.check_depth(node, depth, 0)?;
        let selected = self.tree.children(node)[0];
        match self.tree.node(selected).name.expect("named statement rule") {
            "explain" => {
                let analyze = self.tokens[self.tree.node(selected).start + 1]
                    .is_keyword(self.input, "ANALYZE");
                let child = self.tree.required(selected, rule_id!("statement"));
                let statement = self.statement(child, depth + 1)?;
                let body = explain_statement_body(&statement);
                if control_statement(body) {
                    return Err(
                        self.error(selected, "EXPLAIN requires a query or mutation statement")
                    );
                }
                Ok(Statement::Explain(Box::new(Explain { analyze, statement })))
            }
            "cypher" => {
                let children = self.tree.children(selected).iter().copied();
                let mut system_variables = Vec::new();
                for child in children {
                    if self.tree.rule_id(child) == rule_id!("hint") {
                        system_variables.push(self.system_assignment(child, depth)?);
                    }
                }
                let child = self.tree.required(selected, rule_id!("statement"));
                let statement = self.statement(child, depth + 1)?;
                if control_statement(&statement) {
                    return Err(self.error(
                        selected,
                        "CYPHER system hints require a query or mutation statement",
                    ));
                }
                Ok(Statement::CypherQuery(Box::new(CypherQuery {
                    system_variables,
                    statement,
                })))
            }
            name @ ("multi_stage" | "match" | "unwind") => {
                let pipeline = self.tree.required(selected, rule_id!("pipeline"));
                let pipeline = self.pipeline(pipeline, depth, &mut 0)?;
                if name == "match" {
                    admit_optional(&pipeline).map_err(|message| self.error(selected, message))?;
                }
                if name == "unwind" {
                    Ok(Box::new(pipeline).into_unwind_statement())
                } else {
                    Ok(Statement::Pipeline(Box::new(pipeline)))
                }
            }
            "begin" => Ok(Statement::BeginTransaction),
            "checkpoint" => Ok(Statement::Checkpoint),
            "commit" => Ok(Statement::Commit),
            "rollback" => Ok(Statement::Rollback),
            "alter" => {
                self.schema_statement(self.tree.required(selected, rule_id!("schema_alter")))
            }
            "create"
                if self
                    .tree
                    .child(selected, rule_id!("schema_create"))
                    .is_some() =>
            {
                self.schema_statement(self.tree.required(selected, rule_id!("schema_create")))
            }
            "create" => self.data_statement(
                self.tree.required(selected, rule_id!("d_create_data")),
                false,
                depth,
            ),
            "merge" => self.data_statement(
                self.tree.required(selected, rule_id!("d_merge_data")),
                true,
                depth,
            ),
            "set" => self
                .system_assignment(selected, depth)
                .map(Statement::SetSystemVariable),
            "call" => self.call_statement(selected, depth),
            _ => unreachable!("known statement grammar rule"),
        }
    }

    pub(super) fn pipeline(
        &mut self,
        node: NodeId,
        depth: usize,
        anonymous: &mut usize,
    ) -> Result<QueryPipeline> {
        let mut nodes = Vec::new();
        self.clause_nodes(node, &mut nodes);
        if nodes.iter().any(|&node| {
            matches!(
                self.tree.node(node).name,
                Some(
                    "create_clause"
                        | "merge_clause"
                        | "delete_clause"
                        | "detach_clause"
                        | "set_clause"
                )
            )
        }) && nodes.iter().any(|&node| self.has_quantified_edge(node))
        {
            return Err(self.error(node, "quantified edges require a read-only pipeline"));
        }
        let mut clauses = Vec::with_capacity(nodes.len());
        for child in nodes {
            let name = self.tree.node(child).name.expect("clause rule");
            if name == "call_clause" {
                if let [import, pattern, projection] = self.tree.children(child)
                    && self.tokens[self.tree.node(child).start + 1].kind
                        == super::lexer::TokenKind::LeftParen
                {
                    let (import, pattern, projection) = (*import, *pattern, *projection);
                    let import = self.ident(import).into_owned();
                    let matched = self.graph_clause(pattern, depth, anonymous)?;
                    let ClauseKind::Match {
                        optional: false,
                        mut patterns,
                        predicate: None,
                    } = matched.kind
                    else {
                        return Err(self.error(child, "CALL requires a simple MATCH without WHERE"));
                    };
                    if patterns.len() != 1
                        || patterns[0].first.variable != import
                        || patterns[0].first.anonymous
                    {
                        return Err(
                            self.error(child, "CALL pattern must start at its imported node")
                        );
                    }
                    let returned = self.projection_clause(projection, depth, anonymous)?;
                    let ClauseKind::Return(projection) = returned.kind else {
                        return Err(self.error(child, "CALL requires RETURN"));
                    };
                    clauses.push(self.source(
                        child,
                        ClauseKind::CorrelatedCall {
                            import,
                            pattern: Box::new(patterns.remove(0)),
                            projection: Box::new(projection),
                        },
                    ));
                } else {
                    clauses.push(self.procedure_clause(child, depth)?);
                }
                continue;
            }
            if matches!(name, "with_clause" | "return_clause") {
                clauses.push(self.projection_clause(child, depth, anonymous)?);
            } else {
                clauses.push(self.graph_clause(child, depth, anonymous)?);
            }
        }
        if clauses
            .iter()
            .any(|c| matches!(c.kind, ClauseKind::CorrelatedCall { .. }))
            && clauses.iter().any(|c| {
                !matches!(
                    c.kind,
                    ClauseKind::Match { .. }
                        | ClauseKind::With(_)
                        | ClauseKind::Return(_)
                        | ClauseKind::CorrelatedCall { .. }
                        | ClauseKind::Unwind { .. }
                        | ClauseKind::UnwindExpression { .. }
                )
            })
        {
            return Err(self.error(node, "correlated CALL requires a read-only pipeline"));
        }
        if !matches!(
            clauses.last().map(|clause| &clause.kind),
            Some(
                ClauseKind::Return(_)
                    | ClauseKind::Call { .. }
                    | ClauseKind::Create(_)
                    | ClauseKind::Merge { .. }
                    | ClauseKind::Set(_)
                    | ClauseKind::Delete { .. }
            )
        ) {
            return Err(self.error(node, "query requires RETURN or a concluding mutation"));
        }
        let positioned = |clause: &Clause| matches!(clause.kind, ClauseKind::For { .. });
        if clauses.iter().skip(1).any(positioned)
            || (clauses.first().is_some_and(positioned)
                && clauses.iter().skip(1).any(|c| {
                    !matches!(
                        c.kind,
                        ClauseKind::Match { .. }
                            | ClauseKind::With(_)
                            | ClauseKind::Return(_)
                            | ClauseKind::Unwind { .. }
                            | ClauseKind::UnwindExpression { .. }
                    )
                }))
        {
            return Err(self.error(node, "FOR must start a read-only pipeline"));
        }
        Ok(AstNode::from_source(
            QueryPipelineKind { clauses },
            SourceSpan {
                start: self.tree.span(node, self.tokens).start,
                end: self.tree.span(node, self.tokens).end,
            },
        ))
    }

    fn has_quantified_edge(&self, node: NodeId) -> bool {
        // Only MATCH accepts groups. Avoid walking unrelated expressions or
        // large mutation payloads to enforce the read-only restriction.
        if self.tree.node(node).name != Some("match_clause") {
            return false;
        }
        let patterns = self.tree.required(node, rule_id!("p_patterns"));
        self.iter_named_children(patterns, rule_id!("p_pattern"))
            .any(|pattern| {
                let chain = self.tree.required(pattern, rule_id!("p_chain"));
                self.iter_named_children(chain, rule_id!("p_step"))
                    .any(|step| self.tree.child(step, rule_id!("p_min")).is_some())
            })
    }

    fn clause_nodes(&self, node: NodeId, output: &mut Vec<NodeId>) {
        if self
            .tree
            .node(node)
            .name
            .is_some_and(|name| name.ends_with("_clause"))
        {
            output.push(node);
        } else {
            for child in self.tree.children(node) {
                self.clause_nodes(*child, output);
            }
        }
    }
}

fn control_statement(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::BeginTransaction
            | Statement::Checkpoint
            | Statement::Commit
            | Statement::CypherQuery(_)
            | Statement::Explain(_)
            | Statement::Rollback
            | Statement::SetSystemVariable(_)
    )
}

pub(super) fn admit_optional(pipeline: &QueryPipeline) -> std::result::Result<(), &'static str> {
    if pipeline
        .clauses
        .iter()
        .filter(|clause| matches!(clause.kind, ClauseKind::With(_)))
        .count()
        < 2
        && pipeline.clauses.iter().any(|clause| {
            matches!(&clause.kind,
            ClauseKind::Match { optional: true, patterns, .. } if patterns.iter().any(|pattern|
                pattern.steps.iter().any(|step| !step.relationship.search.is_shortest()
                    && (step.relationship.min_hops != 1 || step.relationship.max_hops != 1))))
        })
    {
        return Err("OPTIONAL MATCH supports only one-hop relationships");
    }
    Ok(())
}

fn explain_statement_body(statement: &Statement) -> &Statement {
    match statement {
        Statement::CypherQuery(query) => &query.statement,
        _ => statement,
    }
}
