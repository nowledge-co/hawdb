// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub type QueryPipeline = AstNode<QueryPipelineKind>;
pub type Clause = AstNode<ClauseKind>;
pub type MatchPattern = AstNode<MatchPatternKind>;
pub type NodePattern = AstNode<NodePatternKind>;
pub type RelationshipPattern = AstNode<RelationshipPatternKind>;
pub type PatternStep = AstNode<PatternStepKind>;
pub type PredicateExpression = AstNode<PropertyPredicate>;
pub type ProcedureCall = AstNode<ProcedureCallKind>;
pub type YieldItem = AstNode<YieldItemKind>;

/// Position of the item in the input list, assigned before filtering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPosition {
    pub variable: String,
    pub one_based: bool,
}
hawdb_core::impl_retained_heap_for_struct!(ListPosition {
    variable,
    one_based
});

/// Clauses retain their lexical order; binding determines their scopes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPipelineKind {
    pub clauses: Vec<Clause>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClauseKind {
    For {
        variable: String,
        source: ValueExpression,
        position: ListPosition,
    },
    Unwind {
        source: ValueExpression,
        variable: String,
    },
    /// Computed read-side list expression, evaluated once per incoming row.
    UnwindExpression {
        source: ScalarExpression,
        variable: String,
    },
    /// `LOAD CSV [WITH HEADERS] FROM <source> AS <variable> [FIELDTERMINATOR <c>]`.
    LoadCsv(LoadCsvClause),
    Match {
        optional: bool,
        patterns: Vec<MatchPattern>,
        predicate: Option<PredicateExpression>,
    },
    With(ProjectionClause),
    Return(ProjectionClause),
    Call {
        procedure: ProcedureCall,
        yields: Vec<YieldItem>,
    },
    CorrelatedCall {
        import: String,
        pattern: Box<MatchPattern>,
        projection: Box<ProjectionClause>,
    },
    Create(Vec<MatchPattern>),
    Merge {
        pattern: MatchPattern,
        on_create: Vec<SetProperty>,
        on_match: Vec<SetProperty>,
    },
    Set(Vec<SetProperty>),
    Delete {
        detach: bool,
        variables: Vec<String>,
    },
}

/// A CSV row source. Each record binds `variable` to a list of strings, or to
/// a map keyed by the header record when `with_headers` is set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadCsvClause {
    pub with_headers: bool,
    /// A string literal or `$parameter` naming a local file.
    pub source: ValueExpression,
    pub variable: String,
    /// A single ASCII field separator; `,` unless `FIELDTERMINATOR` is given.
    pub field_terminator: char,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcedureCallKind {
    VectorSearch(VectorSearch),
    VectorIndexSearch(VectorIndexSearch),
    TextSearch(TextSearch),
    GraphSeedSearch(GraphSeedSearch),
    GraphAlgorithm {
        algorithm: GraphAlgorithmKind,
        graph_name: String,
        options: Box<GraphAlgorithmOptions>,
    },
    ProjectGraph {
        name: String,
        node_labels: Vec<String>,
        rel_types: Vec<String>,
        relationship_predicates: BTreeMap<String, PropertyPredicate>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YieldItemKind {
    pub name: String,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionClause {
    pub distinct: bool,
    pub items: Vec<ReturnItem>,
    pub predicate: Option<PredicateExpression>,
    pub order_by: Vec<OrderItem>,
    pub offset: Option<ValueExpression>,
    pub limit: Option<ValueExpression>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchPatternKind {
    pub variable: Option<String>,
    pub first: NodePattern,
    pub steps: Vec<PatternStep>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatternStepKind {
    pub relationship: RelationshipPattern,
    pub target: NodePattern,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodePatternKind {
    pub variable: String,
    pub anonymous: bool,
    pub label: String,
    pub properties: BTreeMap<String, ValueExpression>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RelationshipPatternKind {
    pub variable: Option<String>,
    /// The single type, or the first type of a disjunction; empty for an
    /// untyped pattern.
    pub rel_type: String,
    /// Every type of a disjunction `[:A|B]`, in source order and without
    /// duplicates; empty unless the pattern names two or more types.
    pub rel_type_disjunction: Vec<String>,
    pub properties: BTreeMap<String, ValueExpression>,
    pub direction: RelationshipDirection,
    pub min_hops: usize,
    pub max_hops: usize,
    pub search: PathSearch,
    /// Optional inline per-hop `WHERE` predicate inside `[...]`.
    pub predicate: Option<Box<PredicateExpression>>,
}

// Written by hand so a pattern without a disjunction keeps the derived output:
// frozen parser corpora digest the AST's `Debug` text.
impl std::fmt::Debug for RelationshipPatternKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("RelationshipPatternKind");
        debug
            .field("variable", &self.variable)
            .field("rel_type", &self.rel_type);
        if !self.rel_type_disjunction.is_empty() {
            debug.field("rel_type_disjunction", &self.rel_type_disjunction);
        }
        debug
            .field("properties", &self.properties)
            .field("direction", &self.direction)
            .field("min_hops", &self.min_hops)
            .field("max_hops", &self.max_hops)
            .field("search", &self.search);
        if let Some(predicate) = &self.predicate {
            debug.field("predicate", predicate);
        }
        debug.finish()
    }
}

/// Path-selection mode of a relationship pattern.
///
/// `AnyShortest` is written `shortestPath(...)` or `* ANY SHORTEST`, and
/// `AllShortest` is written `allShortestPaths(...)` or `* ALL SHORTEST`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathSearch {
    All,
    AnyShortest,
    AllShortest,
}

impl PathSearch {
    pub fn is_shortest(self) -> bool {
        matches!(self, Self::AnyShortest | Self::AllShortest)
    }
}

/// `max_hops` of a shortest-path pattern written without an upper bound, such
/// as `[:KNOWS*]` or `[:KNOWS*1..]`. Only shortest-path patterns may be
/// unbounded; the binder replaces it with an explicit execution hop cap.
pub const UNBOUNDED_MAX_HOPS: usize = usize::MAX;

impl QueryPipeline {
    pub(crate) fn into_unwind_statement(self: Box<QueryPipeline>) -> Statement {
        if self.clauses.iter().any(|clause| {
            matches!(
                clause.kind,
                ClauseKind::Create(_)
                    | ClauseKind::Merge { .. }
                    | ClauseKind::Set(_)
                    | ClauseKind::Delete { .. }
            )
        }) {
            Statement::UnwindMutation(self)
        } else {
            Statement::Pipeline(self)
        }
    }
}
