// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Procedure argument grammar and typed semantic lowering, without reparsing.
use super::lexer::TokenKind as T;
use hawdb_core::{Result, Value, VectorIndexQueryMode};
use hawdb_sql_syntax::peg::NodeId;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{Hash, Hasher};

#[derive(Clone, Copy)]
struct AsciiCaseInsensitive<'a>(&'a str);

impl PartialEq for AsciiCaseInsensitive<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(other.0)
    }
}

impl Eq for AsciiCaseInsensitive<'_> {}

impl Hash for AsciiCaseInsensitive<'_> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for byte in self.0.bytes() {
            byte.to_ascii_lowercase().hash(state);
        }
    }
}

use super::Transformer;
use crate::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProcedureKind {
    VectorSearch,
    TextSearch,
    GraphSeedSearch,
    VectorIndexSearch,
    PageRank,
    Louvain,
    ProjectGraph,
    Unknown,
}

impl ProcedureKind {
    fn parse(name: &str) -> Self {
        match name.len() {
            7 if name.eq_ignore_ascii_case("louvain") => Self::Louvain,
            8 if name.eq_ignore_ascii_case("pagerank") => Self::PageRank,
            9 if name.eq_ignore_ascii_case("page_rank") => Self::PageRank,
            11 if name.eq_ignore_ascii_case("text_search") => Self::TextSearch,
            13 if name.eq_ignore_ascii_case("project_graph") => Self::ProjectGraph,
            13 if name.eq_ignore_ascii_case("vector_search") => Self::VectorSearch,
            17 if name.eq_ignore_ascii_case("graph_seed_search") => Self::GraphSeedSearch,
            19 if name.eq_ignore_ascii_case("vector_index_search") => Self::VectorIndexSearch,
            _ => Self::Unknown,
        }
    }

    const fn positional_args(self) -> usize {
        match self {
            Self::VectorIndexSearch => 2,
            Self::ProjectGraph => 3,
            _ => 1,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum OptionKey {
    TopK = 0,
    Complete = 1,
    MaxCandidates = 2,
    Label = 3,
    Candidates = 4,
    Mode = 5,
    Eligible = 6,
    MaxWork = 7,
    Damping = 8,
    Iterations = 9,
    Levels = 10,
    Phases = 11,
    Tolerance = 12,
    NormalizeInitial = 13,
    Resolution = 14,
}

impl OptionKey {
    const COUNT: usize = 15;

    #[inline]
    const fn index(self) -> usize {
        self as usize
    }

    fn parse(procedure: ProcedureKind, raw: &str) -> Option<Self> {
        let len = raw.len();
        let key = match procedure {
            ProcedureKind::VectorSearch => match len {
                4 if raw.eq_ignore_ascii_case("topk") => Self::TopK,
                5 if raw.eq_ignore_ascii_case("limit") => Self::TopK,
                _ => return None,
            },
            ProcedureKind::TextSearch => match len {
                4 if raw.eq_ignore_ascii_case("topk") => Self::TopK,
                5 if raw.eq_ignore_ascii_case("limit") => Self::TopK,
                8 if raw.eq_ignore_ascii_case("complete") => Self::Complete,
                13 if raw.eq_ignore_ascii_case("maxcandidates") => Self::MaxCandidates,
                _ => return None,
            },
            ProcedureKind::GraphSeedSearch => match len {
                4 if raw.eq_ignore_ascii_case("topk") => Self::TopK,
                5 if raw.eq_ignore_ascii_case("limit") => Self::TopK,
                5 if raw.eq_ignore_ascii_case("label") => Self::Label,
                _ => return None,
            },
            ProcedureKind::VectorIndexSearch => match len {
                4 if raw.eq_ignore_ascii_case("topk") => Self::TopK,
                4 if raw.eq_ignore_ascii_case("mode") => Self::Mode,
                7 if raw.eq_ignore_ascii_case("maxwork") => Self::MaxWork,
                8 if raw.eq_ignore_ascii_case("eligible") => Self::Eligible,
                10 if raw.eq_ignore_ascii_case("candidates") => Self::Candidates,
                _ => return None,
            },
            ProcedureKind::PageRank | ProcedureKind::Louvain => match len {
                6 if raw.eq_ignore_ascii_case("levels") => Self::Levels,
                6 if raw.eq_ignore_ascii_case("phases") => Self::Phases,
                7 if raw.eq_ignore_ascii_case("damping") => Self::Damping,
                9 if raw.eq_ignore_ascii_case("maxlevels") => Self::Levels,
                9 if raw.eq_ignore_ascii_case("maxphases") => Self::Phases,
                9 if raw.eq_ignore_ascii_case("tolerance") => Self::Tolerance,
                10 if raw.eq_ignore_ascii_case("iterations") => Self::Iterations,
                10 if raw.eq_ignore_ascii_case("resolution") => Self::Resolution,
                13 if raw.eq_ignore_ascii_case("dampingfactor") => Self::Damping,
                13 if raw.eq_ignore_ascii_case("maxiterations") => Self::Iterations,
                16 if raw.eq_ignore_ascii_case("normalizeinitial") => Self::NormalizeInitial,
                _ => return None,
            },
            ProcedureKind::ProjectGraph | ProcedureKind::Unknown => return None,
        };
        Some(key)
    }
}

impl Transformer<'_> {
    fn procedure_value(&mut self, option: NodeId, depth: usize) -> Result<ValueExpression> {
        let node = self.tree.required(option, rule_id!("v_value"));
        self.value(node, depth)
    }
    fn required_procedure_value(
        &mut self,
        option: NodeId,
        depth: usize,
    ) -> Result<ValueExpression> {
        if self.tree.child(option, rule_id!("v_value")).is_none() {
            return Err(self.error(option, "expected value"));
        }
        self.procedure_value(option, depth)
    }
    fn string_value(&mut self, option: NodeId, depth: usize) -> Result<String> {
        let value = self.required_procedure_value(option, depth)?;
        if let ValueExpressionKind::Literal(Value::String(value)) = value.kind {
            Ok(value)
        } else {
            Err(self.error(option, "expected string"))
        }
    }
    fn projected_labels(
        &mut self,
        option: NodeId,
        relationships: bool,
        depth: usize,
    ) -> Result<(Vec<String>, BTreeMap<String, PropertyPredicate>)> {
        let mut labels = Vec::new();
        let mut predicates = BTreeMap::new();
        if let Some(map) = self.tree.child(option, rule_id!("u_map")) {
            let entries = self
                .tree
                .children(self.tree.required(map, rule_id!("u_map_contents")))
                .iter()
                .copied();
            let mut seen = BTreeSet::new();
            for entry in entries {
                let key = self.tree.required(entry, rule_id!("u_key"));
                let Some(key) = self.tree.child(key, rule_id!("v_string")) else {
                    return Err(self.error(entry, "expected string"));
                };
                let label = self.decode_string(key)?;
                if !seen.insert(label.clone()) {
                    return Err(self.error(
                        entry,
                        if relationships {
                            "duplicate projected relationship type map key"
                        } else {
                            "duplicate projected node label map key"
                        },
                    ));
                }
                let filter =
                    self.string_value(self.tree.required(entry, rule_id!("u_option")), depth)?;
                if !filter.trim().is_empty() {
                    if !relationships {
                        return Err(
                            self.error(entry, "projected node predicates are not supported")
                        );
                    }
                    predicates.insert(
                        label.clone(),
                        super::super::projected::parse_projected_relationship_predicate(&filter)?,
                    );
                }
                labels.push(label);
            }
        } else {
            let value = self.required_procedure_value(option, depth)?;
            let ValueExpressionKind::List(values) = value.kind else {
                return Err(self.error(option, "expected a string list or map"));
            };
            for value in values {
                let ValueExpressionKind::Literal(Value::String(value)) = value.kind else {
                    return Err(self.error(option, "expected string"));
                };
                labels.push(value);
            }
        }
        Ok((labels, predicates))
    }
    fn ignored_procedure_option(&mut self, node: NodeId, depth: usize) -> Result<()> {
        self.check_depth(node, depth, 1)?;
        if let Some(map) = self.tree.child(node, rule_id!("u_map")) {
            for entry in self
                .tree
                .children(self.tree.required(map, rule_id!("u_map_contents")))
                .iter()
                .copied()
            {
                let key = self.tree.required(entry, rule_id!("u_key"));
                if let Some(string) = self.tree.child(key, rule_id!("v_string")) {
                    self.decode_string(string)?;
                }
                self.ignored_procedure_option(
                    self.tree.required(entry, rule_id!("u_option")),
                    depth + 1,
                )?;
            }
        } else if let Some(value) = self.tree.child(node, rule_id!("v_value")) {
            let selected = self.tree.children(value)[0];
            match self.tree.node(selected).name {
                Some("v_number") => {
                    self.text(selected)
                        .parse::<f64>()
                        .map_err(|_| self.error(selected, "invalid float"))?;
                }
                Some("v_list") => {
                    self.projected_labels(node, false, depth)?;
                }
                Some("v_parameter" | "v_string" | "v_boolean" | "v_null") => {
                    self.value(value, depth)?;
                }
                _ => return Err(self.error(node, "unsupported procedure option value")),
            }
        }
        Ok(())
    }
    pub(super) fn procedure_clause(&mut self, node: NodeId, depth: usize) -> Result<Clause> {
        let procedure = self.tree.required(node, rule_id!("u_procedure"));
        let procedure_kind = ProcedureKind::parse(
            self.text(self.tree.required(procedure, rule_id!("v_identifier"))),
        );
        let args = self.named_children(procedure, rule_id!("u_arg"));
        let positional = procedure_kind.positional_args();
        if args.len() < positional {
            return Err(self.error(procedure, "missing procedure arguments"));
        }
        let mut positions = [procedure; 3];
        for (slot, arg) in positions[..positional].iter_mut().zip(&args[..positional]) {
            let Some(value) = self.tree.child(*arg, rule_id!("u_option")) else {
                return Err(self.error(*arg, "expected positional argument"));
            };
            *slot = value;
        }
        let kind = if procedure_kind == ProcedureKind::ProjectGraph {
            let name = self.string_value(positions[0], depth)?;
            let (node_labels, _) = self.projected_labels(positions[1], false, depth)?;
            let (rel_types, relationship_predicates) =
                self.projected_labels(positions[2], true, depth)?;
            for arg in &args[3..] {
                let Some(option) = self.tree.child(*arg, rule_id!("u_option")) else {
                    return Err(self.error(*arg, "expected procedure option value"));
                };
                self.ignored_procedure_option(option, depth)?;
            }
            ProcedureCallKind::ProjectGraph {
                name,
                node_labels,
                rel_types,
                relationship_predicates,
            }
        } else {
            let duplicate_error = if procedure_kind == ProcedureKind::VectorIndexSearch {
                "duplicate vector index search option"
            } else {
                "duplicate procedure option"
            };
            let mut option_slots: [Option<NodeId>; OptionKey::COUNT] = [None; OptionKey::COUNT];
            let mut unknown_keys: Option<HashSet<AsciiCaseInsensitive<'_>>> = None;
            for arg in &args[positional..] {
                let Some(named) = self.tree.child(*arg, rule_id!("u_named")) else {
                    return Err(self.error(*arg, "expected named procedure option"));
                };
                let raw = self.text(self.tree.required(named, rule_id!("v_identifier")));
                let option_node = self.tree.required(named, rule_id!("u_option"));
                if let Some(key) = OptionKey::parse(procedure_kind, raw) {
                    let slot = &mut option_slots[key.index()];
                    if slot.is_some() {
                        return Err(self.error(named, duplicate_error));
                    }
                    *slot = Some(option_node);
                } else if !unknown_keys
                    .get_or_insert_with(HashSet::new)
                    .insert(AsciiCaseInsensitive(raw))
                {
                    return Err(self.error(named, duplicate_error));
                }
            }
            if procedure_kind == ProcedureKind::Unknown {
                return Err(self.error(procedure, "unsupported procedure"));
            }
            if unknown_keys.is_some() {
                return Err(self.error(
                    procedure,
                    match procedure_kind {
                        ProcedureKind::VectorIndexSearch => {
                            "unsupported vector index search option"
                        }
                        ProcedureKind::PageRank | ProcedureKind::Louvain => {
                            "unsupported graph algorithm option"
                        }
                        _ => "unsupported procedure option",
                    },
                ));
            }
            let mut value = |key: OptionKey| {
                option_slots[key.index()]
                    .map(|id| self.required_procedure_value(id, depth))
                    .transpose()
            };
            match procedure_kind {
                ProcedureKind::VectorSearch => {
                    let top_k = value(OptionKey::TopK)?;
                    ProcedureCallKind::VectorSearch(VectorSearch {
                        embedding: self.required_procedure_value(positions[0], depth)?,
                        top_k,
                    })
                }
                ProcedureKind::TextSearch => {
                    let top_k = value(OptionKey::TopK)?;
                    let complete = value(OptionKey::Complete)?;
                    let max_candidates = value(OptionKey::MaxCandidates)?;
                    ProcedureCallKind::TextSearch(TextSearch {
                        query: self.required_procedure_value(positions[0], depth)?,
                        top_k,
                        complete,
                        max_candidates,
                    })
                }
                ProcedureKind::GraphSeedSearch => {
                    let label = value(OptionKey::Label)?;
                    let top_k = value(OptionKey::TopK)?;
                    let label = label
                        .ok_or_else(|| self.error(procedure, "graph seed search requires label"))?;
                    ProcedureCallKind::GraphSeedSearch(GraphSeedSearch {
                        query: self.required_procedure_value(positions[0], depth)?,
                        label,
                        top_k,
                    })
                }
                ProcedureKind::VectorIndexSearch => {
                    let candidates = value(OptionKey::Candidates)?;
                    let top_k = value(OptionKey::TopK)?;
                    let max_work = value(OptionKey::MaxWork)?;
                    let mode = match value(OptionKey::Mode)? {
                        None => VectorIndexQueryMode::AnnWindow,
                        Some(ValueExpression {
                            kind: ValueExpressionKind::Literal(Value::String(mode)),
                            ..
                        }) => VectorIndexQueryMode::parse(&mode)?,
                        _ => {
                            return Err(
                                self.error(procedure, "vector index mode must be a string literal")
                            )
                        }
                    };
                    let eligible = if let Some(id) = option_slots[OptionKey::Eligible.index()] {
                        let selected = self.tree.children(id)[0];
                        let span = &self.tree.node(selected);
                        if span.end != span.start + 1 || self.tokens[span.start].kind != T::Word {
                            return Err(self.error(selected, "expected identifier"));
                        }
                        Some(self.text(selected).to_owned())
                    } else {
                        None
                    };
                    match mode {
                        VectorIndexQueryMode::AnnWindow => {
                            if candidates.is_none() { return Err(self.error(procedure, "vector index search requires candidates")); }
                            if eligible.is_some() { return Err(self.error(procedure, "ann_window does not accept an eligible input")); }
                        }
                        VectorIndexQueryMode::Exact if candidates.is_some() || eligible.is_none() => return Err(self.error(procedure, "exact vector search requires eligible and does not accept candidates")),
                        VectorIndexQueryMode::FilteredAnn if candidates.is_none() || eligible.is_none() => return Err(self.error(procedure, "filtered_ann vector search requires eligible and candidates")),
                        _ => {}
                    }
                    if mode.requires_eligible_domain() != max_work.is_some() {
                        return Err(self.error(
                            procedure,
                            "maxWork is required for exact and filtered_ann vector search only",
                        ));
                    }
                    let top_k = top_k.ok_or_else(|| {
                        self.error(procedure, "vector index search requires topK")
                    })?;
                    ProcedureCallKind::VectorIndexSearch(VectorIndexSearch {
                        index: self.required_procedure_value(positions[0], depth)?,
                        embedding: self.required_procedure_value(positions[1], depth)?,
                        mode,
                        eligible,
                        max_work,
                        candidates,
                        top_k,
                    })
                }
                _ => {
                    let damping = value(OptionKey::Damping)?;
                    let max_iterations = value(OptionKey::Iterations)?;
                    let max_levels = value(OptionKey::Levels)?;
                    let max_phases = value(OptionKey::Phases)?;
                    let tolerance = value(OptionKey::Tolerance)?;
                    let normalize_initial = value(OptionKey::NormalizeInitial)?;
                    let resolution = value(OptionKey::Resolution)?;
                    if max_levels.is_some() && max_phases.is_some() {
                        return Err(self.error(
                            procedure,
                            "duplicate graph algorithm option: maxLevels and maxPhases",
                        ));
                    }
                    ProcedureCallKind::GraphAlgorithm {
                        algorithm: if procedure_kind == ProcedureKind::Louvain {
                            GraphAlgorithmKind::Louvain
                        } else {
                            GraphAlgorithmKind::PageRank
                        },
                        graph_name: self.string_value(positions[0], depth)?,
                        options: Box::new(GraphAlgorithmOptions {
                            damping,
                            max_iterations,
                            max_levels,
                            max_phases,
                            tolerance,
                            normalize_initial,
                            resolution,
                        }),
                    }
                }
            }
        };
        let mut yields = Vec::new();
        if let Some(items) = self.tree.child(node, rule_id!("u_yields")) {
            for item in self.tree.children(items) {
                let name = self
                    .ident(self.tree.required(*item, rule_id!("v_identifier")))
                    .into_owned();
                let alias = self.tree.child(*item, rule_id!("u_yield_alias")).map(|id| {
                    self.ident(self.tree.required(id, rule_id!("v_identifier")))
                        .into_owned()
                });
                yields.push(self.source(*item, YieldItemKind { name, alias }));
            }
        }
        let procedure = self.source(procedure, kind);
        Ok(self.source(node, ClauseKind::Call { procedure, yields }))
    }
    pub(super) fn call_statement(&mut self, node: NodeId, depth: usize) -> Result<Statement> {
        let mut trailing_comma = None;
        let pipeline = if let Some(legacy) = self.tree.child(node, rule_id!("u_legacy_call")) {
            let mut call = self.procedure_clause(legacy, depth)?;
            let ClauseKind::Call { procedure, .. } = &call.kind else {
                unreachable!()
            };
            call.span.as_mut().expect("source call").end =
                procedure.span.expect("source procedure").end;
            let mut clauses = vec![call];
            if let Some(returned) = self.tree.child(legacy, rule_id!("u_legacy_return")) {
                trailing_comma = self
                    .tree
                    .child(returned, rule_id!("u_legacy_trailing_comma"));
                let items = self
                    .named_children(returned, rule_id!("v_identifier"))
                    .into_iter()
                    .map(|id| {
                        let expression = self.source(
                            id,
                            ScalarExpressionKind::Variable(self.ident(id).into_owned()),
                        );
                        let expression = self.source(id, ReturnExpressionKind::Value(expression));
                        self.source(
                            id,
                            ReturnItemKind {
                                expression,
                                alias: None,
                            },
                        )
                    })
                    .collect();
                clauses.push(self.source(
                    returned,
                    ClauseKind::Return(ProjectionClause {
                        distinct: false,
                        items,
                        predicate: None,
                        order_by: Vec::new(),
                        offset: None,
                        limit: None,
                    }),
                ));
            }
            self.source(legacy, QueryPipelineKind { clauses })
        } else {
            let pipeline_node = self.tree.required(node, rule_id!("pipeline"));
            self.pipeline(pipeline_node, depth, &mut 0)?
        };
        let ClauseKind::Call { procedure, yields } = &pipeline.clauses[0].kind else {
            unreachable!("CALL prefix")
        };
        match &procedure.kind {
            ProcedureCallKind::ProjectGraph {
                name,
                node_labels,
                rel_types,
                relationship_predicates,
            } => {
                if pipeline.clauses.len() != 1 || !yields.is_empty() {
                    return Err(self.error(node, "unexpected trailing input"));
                }
                Ok(Statement::ProjectGraph(ProjectGraph {
                    name: name.clone(),
                    node_labels: node_labels.clone(),
                    rel_types: rel_types.clone(),
                    relationship_predicates: relationship_predicates.clone(),
                }))
            }
            ProcedureCallKind::VectorSearch(search) => {
                if !yields.is_empty() {
                    if yields.len() != 2
                        || !yields[0].name.eq_ignore_ascii_case("id")
                        || !yields[1].name.eq_ignore_ascii_case("score")
                        || yields.iter().any(|item| item.alias.is_some())
                        || !matches!(
                            pipeline.clauses.get(1).map(|c| &c.kind),
                            Some(ClauseKind::Match {
                                optional: false,
                                ..
                            })
                        )
                        || !matches!(
                            pipeline.clauses.last().map(|c| &c.kind),
                            Some(ClauseKind::Return(_))
                        )
                        || pipeline.clauses[1..].iter().any(|c| {
                            !matches!(
                                c.kind,
                                ClauseKind::Match { .. }
                                    | ClauseKind::With(_)
                                    | ClauseKind::Return(_)
                            )
                        })
                    {
                        return Err(
                            self.error(node, "vector search YIELD must feed a MATCH read query")
                        );
                    }
                    super::transform::admit_optional(&pipeline)
                        .map_err(|message| self.error(node, message))?;
                    return Ok(Statement::Pipeline(Box::new(pipeline)));
                }
                if pipeline.clauses.len() > 1 {
                    let [_, Clause {
                        kind: ClauseKind::Return(projection),
                        ..
                    }] = pipeline.clauses.as_slice()
                    else {
                        return Err(self.error(node, "vector search RETURN must be id, score"));
                    };
                    if let [item] = projection.items.as_slice() {
                        // The matched projection is missing the second required
                        // column. Locate the first lexical name inside its span
                        // to retain the public missing-comma/identifier anchor.
                        let start = item.span.expect("matched vector return item").start;
                        let index = self
                            .tokens
                            .partition_point(|token| token.span().start < start);
                        if self.tokens[index].kind != T::Word {
                            return Err(self.error_at(start, "expected identifier"));
                        }
                        let following = self.tokens[index + 1];
                        if following.kind == T::Comma {
                            return Err(self.error_at(
                                self.tokens[index + 2].span().start,
                                "expected identifier",
                            ));
                        }
                        let position = following.span().start;
                        let after = position
                            + self.input[position..]
                                .chars()
                                .next()
                                .map_or(0, char::len_utf8);
                        return Err(self.error_at(after, "expected ','"));
                    }
                    if !is_vector_search_return(projection) {
                        // The public two-column contract is decided after the second
                        // matched identifier, before any additional return columns.
                        let position = projection
                            .items
                            .get(1)
                            .or_else(|| projection.items.first())
                            .and_then(|item| item.span)
                            .expect("matched vector return column")
                            .end;
                        return Err(
                            self.error_at(position, "vector search RETURN must be id, score")
                        );
                    }
                }
                Ok(Statement::VectorSearch(search.clone()))
            }
            ProcedureCallKind::GraphAlgorithm {
                algorithm,
                graph_name,
                options,
            } => {
                if yields.is_empty() {
                    let projection = match pipeline.clauses.as_slice() {
                        [_] => None,
                        [_, Clause {
                            kind: ClauseKind::Return(projection),
                            ..
                        }] => Some(projection),
                        _ => return Ok(Statement::Pipeline(Box::new(pipeline))),
                    };
                    if trailing_comma.is_some()
                        || projection
                            .is_none_or(|p| !self.algorithm_projection_is_pipeline(p, *algorithm))
                    {
                        let default = if *algorithm == GraphAlgorithmKind::PageRank {
                            "pagerank_score"
                        } else {
                            "louvain_id"
                        };
                        let (score_column, return_node_identity) = if let Some(projection) =
                            projection
                        {
                            let columns = plain_columns(projection).ok_or_else(|| {
                                self.error(node, "unexpected procedure RETURN column")
                            })?;
                            let mut index = 0;
                            let identifier_end = |index: usize| {
                                projection
                                    .items
                                    .get(index)
                                    .and_then(|item| item.span)
                                    .map(|span| span.end)
                                    .unwrap_or_else(|| {
                                        trailing_comma
                                            .map(|id| self.tree.span(id, self.tokens).end)
                                            .unwrap_or(self.input.len())
                                    })
                            };
                            let next_token = |position| {
                                self.tokens[self
                                    .tokens
                                    .partition_point(|token| token.span().start < position)]
                                .span()
                                .start
                            };
                            if !columns[0].eq_ignore_ascii_case("node") {
                                return Err(self.error_at(
                                    identifier_end(0),
                                    "expected node in procedure RETURN",
                                ));
                            }
                            index += 1;
                            let return_node_identity = columns
                                .get(index)
                                .is_some_and(|s| s.eq_ignore_ascii_case("node_id"));
                            if return_node_identity {
                                index += 1;
                                let label = columns.get(index).ok_or_else(|| {
                                    self.error_at(
                                        next_token(identifier_end(index - 1)),
                                        "expected identifier",
                                    )
                                })?;
                                if !label.eq_ignore_ascii_case("node_label") {
                                    return Err(self.error_at(
                                        identifier_end(index),
                                        "expected node_label after node_id",
                                    ));
                                }
                                index += 1;
                            }
                            if *algorithm == GraphAlgorithmKind::Louvain
                                && columns
                                    .get(index)
                                    .is_some_and(|s| s.eq_ignore_ascii_case("level"))
                                && (index + 1 < columns.len() || trailing_comma.is_some())
                            {
                                index += 1;
                            }
                            let score = columns.get(index).ok_or_else(|| {
                                self.error_at(
                                    trailing_comma
                                        .map(|id| self.tokens[self.tree.node(id).end].span().start)
                                        .unwrap_or(self.input.len()),
                                    "expected identifier",
                                )
                            })?;
                            if !score.eq_ignore_ascii_case(default)
                                && !(*algorithm == GraphAlgorithmKind::PageRank
                                    && score.eq_ignore_ascii_case("rank"))
                            {
                                return Err(self.error_at(
                                    next_token(identifier_end(index)),
                                    "unexpected procedure RETURN column",
                                ));
                            }
                            if index + 1 < columns.len() || trailing_comma.is_some() {
                                return Err(self.error_at(
                                    next_token(identifier_end(index)),
                                    "unexpected trailing input",
                                ));
                            }
                            ((*score).to_owned(), return_node_identity)
                        } else {
                            (default.to_owned(), false)
                        };
                        return Ok(Statement::GraphAlgorithm(GraphAlgorithm {
                            algorithm: *algorithm,
                            graph_name: graph_name.clone(),
                            options: options.clone(),
                            score_column,
                            return_node_identity,
                        }));
                    }
                }
                Ok(Statement::Pipeline(Box::new(pipeline)))
            }
            _ => {
                super::transform::admit_optional(&pipeline)
                    .map_err(|message| self.error(node, message))?;
                Ok(Statement::Pipeline(Box::new(pipeline)))
            }
        }
    }
    fn algorithm_projection_is_pipeline(
        &self,
        projection: &ProjectionClause,
        algorithm: GraphAlgorithmKind,
    ) -> bool {
        if projection.distinct {
            return true;
        }
        let mut columns = [""; 5];
        let mut column_len = 0usize;
        for item in &projection.items {
            let span = item.span.expect("source return item");
            let start = self
                .tokens
                .partition_point(|token| token.span().start < span.start);
            let first = self.tokens[start];
            if matches!(
                first.kind,
                T::Number
                    | T::String
                    | T::Parameter
                    | T::LeftBracket
                    | T::LeftParen
                    | T::Plus
                    | T::Minus
            ) || first.is_keyword(self.input, "CASE")
            {
                return true;
            }
            let name = first.text(self.input);
            let category = match name.len() {
                4 if name.eq_ignore_ascii_case("node") => "node",
                4 if algorithm == GraphAlgorithmKind::PageRank
                    && name.eq_ignore_ascii_case("rank") =>
                {
                    "score"
                }
                5 if algorithm == GraphAlgorithmKind::Louvain
                    && name.eq_ignore_ascii_case("level") =>
                {
                    "level"
                }
                7 if name.eq_ignore_ascii_case("node_id") => "node_id",
                10 if name.eq_ignore_ascii_case("node_label") => "node_label",
                10 if algorithm == GraphAlgorithmKind::Louvain
                    && name.eq_ignore_ascii_case("louvain_id") =>
                {
                    "score"
                }
                11 if name.eq_ignore_ascii_case("node_labels") => "node_labels",
                14 if algorithm == GraphAlgorithmKind::PageRank
                    && name.eq_ignore_ascii_case("pagerank_score") =>
                {
                    "score"
                }
                _ => return self.tokens[start + 1].kind == T::LeftParen,
            };
            if column_len == columns.len() {
                return true;
            }
            columns[column_len] = category;
            column_len += 1;
            if item.alias.is_some()
                || !matches!(
                    item.expression.kind,
                    ReturnExpressionKind::Value(ScalarExpression {
                        kind: ScalarExpressionKind::Variable(_),
                        ..
                    })
                )
            {
                return true;
            }
        }
        if !projection.order_by.is_empty()
            || projection.offset.is_some()
            || projection.limit.is_some()
        {
            return true;
        }
        !matches!(
            &columns[..column_len],
            ["node", "score"]
                | ["node", "node_id", "node_label", "score"]
                | ["node", "level", "score"]
                | ["node", "node_id", "node_label", "level", "score"]
        )
    }
}
fn plain_column_name(item: &ReturnItem) -> Option<&str> {
    if item.alias.is_some() {
        return None;
    }
    match &item.expression.kind {
        ReturnExpressionKind::Value(ScalarExpression {
            kind: ScalarExpressionKind::Variable(name),
            ..
        }) => Some(name.as_str()),
        _ => None,
    }
}

fn is_plain_projection(projection: &ProjectionClause) -> bool {
    !projection.distinct
        && projection.predicate.is_none()
        && projection.order_by.is_empty()
        && projection.offset.is_none()
        && projection.limit.is_none()
}

fn is_vector_search_return(projection: &ProjectionClause) -> bool {
    if !is_plain_projection(projection) {
        return false;
    }
    let [id, score] = projection.items.as_slice() else {
        return false;
    };
    matches!(
        (plain_column_name(id), plain_column_name(score)),
        (Some(id), Some(score))
            if id.eq_ignore_ascii_case("id") && score.eq_ignore_ascii_case("score")
    )
}

fn plain_columns(projection: &ProjectionClause) -> Option<Vec<&str>> {
    if !is_plain_projection(projection) {
        return None;
    }
    projection.items.iter().map(plain_column_name).collect()
}

#[cfg(test)]
mod procedures_zero_alloc_tests {
    use super::*;

    #[test]
    fn procedure_lowering_preserves_case_insensitive_options_returns_and_errors() {
        // 1. Mixed-case vector_search + limit alias + mixed-case RETURN id, score.
        let vs = parse("CALL Vector_Search([1.0, 2.0], Limit := 5) RETURN ID, Score").unwrap();
        let Statement::VectorSearch(search) = vs else {
            panic!("expected VectorSearch");
        };
        assert!(search.top_k.is_some());

        // 2. vector_search RETURN error keeps exact message and anchor position.
        let bad_vs = parse("CALL vector_search([1.0, 2.0]) RETURN id, extra").unwrap_err();
        assert!(bad_vs
            .to_string()
            .contains("vector search RETURN must be id, score"));
        let bad_vs_3 = parse("CALL vector_search([1.0, 2.0]) RETURN id, score, extra").unwrap_err();
        assert!(bad_vs_3
            .to_string()
            .contains("vector search RETURN must be id, score"));

        // 3. Mixed-case page_rank with dampingFactor & maxIterations aliases.
        let pr = parse(
            "CALL Page_Rank('g', DampingFactor := 0.85, MaxIterations := 10) RETURN NODE, PageRank_Score",
        )
        .unwrap();
        let Statement::GraphAlgorithm(algo) = pr else {
            panic!("expected GraphAlgorithm");
        };
        assert_eq!(algo.algorithm, GraphAlgorithmKind::PageRank);
        assert!(algo.options.damping.is_some());
        assert!(algo.options.max_iterations.is_some());
        assert_eq!(algo.score_column, "PageRank_Score");

        // 4. Duplicate canonical alias option (dampingFactor + damping) rejected.
        let dup_pr =
            parse("CALL page_rank('g', dampingFactor := 0.85, Damping := 0.9)").unwrap_err();
        assert!(dup_pr.to_string().contains("duplicate procedure option"));

        // 5. Unknown option rejected with category-specific message; duplicate unknown first.
        let unk_pr = parse("CALL page_rank('g', bogus := 1)").unwrap_err();
        assert!(unk_pr
            .to_string()
            .contains("unsupported graph algorithm option"));
        let dup_unk = parse("CALL page_rank('g', bogus := 1, BOGUS := 2)").unwrap_err();
        assert!(dup_unk.to_string().contains("duplicate procedure option"));

        // 6. Unknown procedure checks duplicate option before unsupported procedure.
        let unk_proc = parse("CALL mystery_proc('g', opt := 1)").unwrap_err();
        assert!(unk_proc.to_string().contains("unsupported procedure"));
        let dup_unk_proc = parse("CALL mystery_proc('g', opt := 1, OPT := 2)").unwrap_err();
        assert!(dup_unk_proc
            .to_string()
            .contains("duplicate procedure option"));

        // 7. vector_index_search does NOT alias `limit` to `topK`.
        let vis_limit =
            parse("CALL vector_index_search('idx', [1.0], limit := 5, candidates := 10)")
                .unwrap_err();
        assert!(vis_limit
            .to_string()
            .contains("unsupported vector index search option"));

        // 8. maxLevels + maxPhases rejected after allowed-options check.
        let both_lp = parse("CALL louvain('g', maxLevels := 2, maxPhases := 3)").unwrap_err();
        assert!(both_lp
            .to_string()
            .contains("duplicate graph algorithm option: maxLevels and maxPhases"));

        // 9. project_graph positional stack array [NodeId; 3] parity.
        let pg = parse("CALL Project_Graph('g', ['Person'], ['KNOWS'])").unwrap();
        let Statement::ProjectGraph(project) = pg else {
            panic!("expected ProjectGraph");
        };
        assert_eq!(project.name, "g");
        assert_eq!(project.node_labels, vec!["Person"]);
        assert_eq!(project.rel_types, vec!["KNOWS"]);
    }

    #[test]
    fn unknown_procedure_options_scale_linearly_and_preserve_duplicate_precedence() {
        use std::fmt::Write as _;

        let build_query = |header: &str, count: usize, trailing_dup: Option<&str>| {
            let mut query = String::with_capacity(header.len() + count * 19 + 32);
            query.push_str(header);
            for i in 0..count {
                let _ = write!(&mut query, ", unknown{i:05} := 1");
            }
            if let Some(dup) = trailing_dup {
                let _ = write!(&mut query, ", {dup} := 2");
            }
            query.push(')');
            query
        };

        // 8,000 unique unknown options (~152 KiB) must reject cleanly in linear
        // time without quadratic duplicate-name scans.
        let many_unique = build_query("CALL page_rank('g'", 8_000, None);
        let err = parse(&many_unique).unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported graph algorithm option"),
            "unexpected error: {err}"
        );

        // Trailing mixed-case duplicate after thousands of unique unknown names
        // must still report duplicate-option precedence.
        let many_with_dup = build_query("CALL page_rank('g'", 8_000, Some("UNKNOWN00042"));
        let dup_err = parse(&many_with_dup).unwrap_err();
        assert!(
            dup_err.to_string().contains("duplicate procedure option"),
            "unexpected error: {dup_err}"
        );

        // Same duplicate precedence for vector_index_search and unknown procedures.
        let vis_dup = build_query(
            "CALL vector_index_search('idx', [1.0]",
            2_000,
            Some("UnKnOwN01234"),
        );
        let vis_err = parse(&vis_dup).unwrap_err();
        assert!(
            vis_err
                .to_string()
                .contains("duplicate vector index search option"),
            "unexpected error: {vis_err}"
        );

        let unknown_proc_dup = build_query("CALL mystery_proc('g'", 2_000, Some("UNKNOWN00999"));
        let unknown_proc_err = parse(&unknown_proc_dup).unwrap_err();
        assert!(
            unknown_proc_err
                .to_string()
                .contains("duplicate procedure option"),
            "unexpected error: {unknown_proc_err}"
        );
    }
}
