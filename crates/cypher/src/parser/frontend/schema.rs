// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Cypher schema syntax is matched completely before constructing schema ASTs.
use hawdb_core::{Result, VectorDimension};
use hawdb_sql_syntax::peg::NodeId;

use super::Transformer;
use crate::*;

impl Transformer<'_> {
    fn schema_text(&self, node: NodeId) -> &str {
        self.tokens[self.tree.node(node).start].text(self.input)
    }
    fn schema_ident(&self, node: NodeId) -> std::borrow::Cow<'_, str> {
        super::lexer::unquote_identifier(self.schema_text(node))
    }
    fn schema_ids(&self, node: NodeId) -> Vec<String> {
        self.tree
            .children(node)
            .iter()
            .filter(|id| self.tree.rule_id(**id) == rule_id!("schema_identifier"))
            .map(|id| self.schema_ident(*id).into_owned())
            .collect()
    }
    fn schema_kind(&self, node: NodeId) -> SchemaTableKind {
        if self
            .schema_text(self.tree.required(node, rule_id!("schema_kind")))
            .eq_ignore_ascii_case("NODE")
        {
            SchemaTableKind::Node
        } else {
            SchemaTableKind::Relationship
        }
    }
    /// A property default: a constant literal (bool, number, string, or a
    /// list of those) or `current_timestamp()`. Everything else, including
    /// NULL, parameters and other functions, is rejected here.
    fn schema_default(&mut self, value_node: NodeId) -> Result<hawdb_core::PropertyDefault> {
        let value = self.value(value_node, 1)?;
        if let ValueExpressionKind::CurrentTimestamp = value.kind {
            return Ok(hawdb_core::PropertyDefault::CurrentTimestamp);
        }
        fn constant(value: &ValueExpression) -> Option<hawdb_core::Value> {
            match &value.kind {
                ValueExpressionKind::Literal(hawdb_core::Value::Null) => None,
                ValueExpressionKind::Literal(value) => Some(value.clone()),
                ValueExpressionKind::List(values) => values
                    .iter()
                    .map(constant)
                    .collect::<Option<Vec<_>>>()
                    .map(hawdb_core::Value::List),
                _ => None,
            }
        }
        constant(&value)
            .map(hawdb_core::PropertyDefault::Value)
            .ok_or_else(|| {
                self.error(
                    value_node,
                    "property DEFAULT must be a non-NULL literal (bool, number, string, or list of those) or current_timestamp()",
                )
            })
    }

    pub(super) fn schema_statement(&mut self, root: NodeId) -> Result<Statement> {
        let node = self.tree.children(root)[0];
        let child = |name| self.tree.required(node, name);
        Ok(match self.tree.node(node).name.expect("schema rule") {
            "schema_table" => self.parse_schema_table(node)?,
            "schema_index" => {
                let label = self
                    .schema_text(child(rule_id!("schema_identifier")))
                    .to_owned();
                let mut properties = self.schema_ids(child(rule_id!("schema_index_keys")));
                let range = self.tree.child(node, rule_id!("schema_range")).is_some();
                let fulltext = self.tree.child(node, rule_id!("schema_fulltext")).is_some();
                if properties.len() > 1 {
                    if range {
                        return Err(self.error_at(
                            self.tree.span(node, self.tokens).end,
                            "range index expects one property",
                        ));
                    }
                    if fulltext {
                        let keys = self.tree.node(child(rule_id!("schema_index_keys")));
                        let comma = self.tokens[keys.start..keys.end]
                            .iter()
                            .find(|token| token.kind == super::lexer::TokenKind::Comma)
                            .expect("matched multiple index keys");
                        return Err(
                            self.error_at(comma.span().end, "fulltext index expects one property")
                        );
                    }
                    return Ok(Statement::CreateCompositeIndex(CreateCompositeIndex {
                        label,
                        properties,
                    }));
                }
                let index = CreateIndex {
                    label,
                    property: properties.remove(0),
                };
                if range {
                    Statement::CreateRangeIndex(index)
                } else if fulltext {
                    Statement::CreateFullTextIndex(index)
                } else {
                    Statement::CreateIndex(index)
                }
            }
            "schema_constraint" => {
                let rel = self
                    .tree
                    .child(node, rule_id!("schema_relationship_constraint"));
                let shape = rel.unwrap_or_else(|| child(rule_id!("schema_node_constraint")));
                let ids =
                    self.schema_ids(self.tree.required(shape, rule_id!("schema_constraint_key")));
                let index = CreateIndex {
                    label: ids[0].clone(),
                    property: ids[1].clone(),
                };
                let unique = self
                    .schema_text(child(rule_id!("schema_assertion")))
                    .eq_ignore_ascii_case("UNIQUE");
                match (rel.is_some(), unique) {
                    (false, true) => Statement::CreateUniqueConstraint(index),
                    (false, false) => Statement::CreateNodePropertyExistsConstraint(index),
                    (true, true) => Statement::CreateRelationshipUniqueConstraint(index),
                    (true, false) => Statement::CreateRelationshipPropertyExistsConstraint(index),
                }
            }
            "schema_property" => {
                let path = child(rule_id!("schema_property_path"));
                let ids = self.schema_ids(path);
                let type_node = child(rule_id!("schema_type"));
                let value_type = match self.schema_text(type_node).to_ascii_uppercase().as_str() {
                    "ANY" => SchemaPropertyType::Any,
                    "BOOL" | "BOOLEAN" => SchemaPropertyType::Bool,
                    "INT" | "INTEGER" | "INT64" => SchemaPropertyType::Int,
                    "FLOAT" | "DOUBLE" => SchemaPropertyType::Float,
                    "STRING" | "VARCHAR" | "CHARACTER" => SchemaPropertyType::String,
                    "TEXT" => SchemaPropertyType::Text,
                    "LIST" => SchemaPropertyType::List,
                    "VECTOR" => {
                        let dim = self.tree.required(type_node, rule_id!("schema_dimension"));
                        let dimension = self
                            .schema_text(dim)
                            .parse::<u32>()
                            .ok()
                            .and_then(VectorDimension::new)
                            .ok_or_else(|| {
                                self.error(dim, "VECTOR dimension must be a positive u32")
                            })?;
                        SchemaPropertyType::Vector(dimension)
                    }
                    _ => unreachable!("matched property type"),
                };
                let default = match self.tree.child(node, rule_id!("v_value")) {
                    Some(default) => Some(self.schema_default(default)?),
                    None => None,
                };
                Statement::CreateProperty(CreateProperty {
                    table_kind: self.schema_kind(path),
                    table: ids[0].clone(),
                    property: ids[1].clone(),
                    value_type,
                    nullable: self.tree.child(node, rule_id!("schema_not_null")).is_none(),
                    default,
                })
            }
            "schema_alter_property" => {
                let path = child(rule_id!("schema_property_path"));
                let ids = self.schema_ids(path);
                if let Some(value) = self.tree.child(node, rule_id!("v_value")) {
                    let default = self.schema_default(value)?;
                    Statement::AlterPropertyDefault(AlterPropertyDefault {
                        table_kind: self.schema_kind(path),
                        table: ids[0].clone(),
                        property: ids[1].clone(),
                        default,
                    })
                } else {
                    let state = self.tree.required(
                        child(rule_id!("schema_state_clause")),
                        rule_id!("schema_state"),
                    );
                    let state = match self.schema_text(state).to_ascii_uppercase().as_str() {
                        "DELETE_ONLY" => SchemaObjectState::DeleteOnly,
                        "WRITE_ONLY" => SchemaObjectState::WriteOnly,
                        "BACKFILL" => SchemaObjectState::Backfill,
                        "VALIDATING" => SchemaObjectState::Validating,
                        "PUBLIC" => SchemaObjectState::Public,
                        "GC" => SchemaObjectState::Gc,
                        _ => unreachable!("matched schema state"),
                    };
                    Statement::AlterPropertyState(AlterPropertyState {
                        table_kind: self.schema_kind(path),
                        table: ids[0].clone(),
                        property: ids[1].clone(),
                        state,
                    })
                }
            }
            "schema_alter_table" => {
                let state = self.tree.required(
                    child(rule_id!("schema_state_clause")),
                    rule_id!("schema_state"),
                );
                let state = match self.schema_text(state).to_ascii_uppercase().as_str() {
                    "DELETE_ONLY" => SchemaObjectState::DeleteOnly,
                    "WRITE_ONLY" => SchemaObjectState::WriteOnly,
                    "BACKFILL" => SchemaObjectState::Backfill,
                    "VALIDATING" => SchemaObjectState::Validating,
                    "PUBLIC" => SchemaObjectState::Public,
                    "GC" => SchemaObjectState::Gc,
                    _ => unreachable!("matched schema state"),
                };
                Statement::AlterTableState(AlterTableState {
                    table_kind: self.schema_kind(node),
                    table: self
                        .schema_text(child(rule_id!("schema_identifier")))
                        .to_owned(),
                    state,
                })
            }
            _ => unreachable!("matched schema statement"),
        })
    }

    fn parse_schema_table(&mut self, node: NodeId) -> Result<Statement> {
        let child = |name| self.tree.required(node, name);
        let kind = self.schema_kind(node);
        let object = self.schema_text(child(rule_id!("schema_object_kind")));
        let name_node = child(rule_id!("schema_identifier"));
        let name = self.schema_text(name_node).to_owned();
        let view = self.tree.node(node);
        let tokens = &self.tokens[view.start..view.end];
        let name_idx = self.tree.node(name_node).start - view.start;
        let if_not_exists = name_idx > 2;
        let has_body = name_idx + 1 < tokens.len();

        match (kind, object.to_ascii_uppercase().as_str()) {
            (SchemaTableKind::Node, "TABLE") => {
                if !if_not_exists && !has_body {
                    return Ok(Statement::CreateNodeTable(name));
                }
                let (columns, primary_key) = if has_body {
                    self.parse_node_table_body(name_node, &tokens[name_idx + 1..])?
                } else {
                    (Vec::new(), None)
                };
                Ok(Statement::CreateNodeTableWithSchema(CreateNodeTable {
                    name,
                    if_not_exists,
                    columns,
                    primary_key,
                }))
            }
            (SchemaTableKind::Node, "LABEL") if !if_not_exists && !has_body => {
                Ok(Statement::CreateNodeLabel(name))
            }
            (SchemaTableKind::Relationship, "TABLE") if !if_not_exists && !has_body => {
                Ok(Statement::CreateRelationshipTable(name))
            }
            (SchemaTableKind::Relationship, "TYPE") if !if_not_exists && !has_body => {
                Ok(Statement::CreateRelationshipType(name))
            }
            _ => Err(self.error(
                node,
                "IF NOT EXISTS and column definitions are only supported on CREATE NODE TABLE",
            )),
        }
    }

    fn parse_node_table_body(
        &self,
        name_node: NodeId,
        body_tokens: &[super::lexer::Token],
    ) -> Result<(Vec<NodeTableColumn>, Option<String>)> {
        use super::lexer::TokenKind;
        let body_start = body_tokens
            .first()
            .map(|token| token.span().start)
            .unwrap_or_else(|| self.tree.span(name_node, self.tokens).end);
        if body_tokens.len() < 2
            || body_tokens.first().map(|t| t.kind) != Some(TokenKind::LeftParen)
            || body_tokens.last().map(|t| t.kind) != Some(TokenKind::RightParen)
        {
            return Err(self.error_at(body_start, "expected parenthesized table definition"));
        }
        let inner = &body_tokens[1..body_tokens.len() - 1];
        if inner.is_empty() {
            return Err(self.error_at(body_start, "CREATE NODE TABLE column list cannot be empty"));
        }
        // Split top-level comma-separated clauses inside `(...)`.
        let mut clauses: Vec<&[super::lexer::Token]> = Vec::new();
        let mut depth = 0usize;
        let mut start = 0usize;
        for (idx, token) in inner.iter().enumerate() {
            match token.kind {
                TokenKind::LeftParen | TokenKind::LeftBracket | TokenKind::LeftBrace => depth += 1,
                TokenKind::RightParen | TokenKind::RightBracket | TokenKind::RightBrace => {
                    depth = depth.saturating_sub(1);
                }
                TokenKind::Comma if depth == 0 => {
                    clauses.push(&inner[start..idx]);
                    start = idx + 1;
                }
                _ => {}
            }
        }
        clauses.push(&inner[start..]);

        let mut columns: Vec<NodeTableColumn> = Vec::new();
        let mut seen_columns = std::collections::BTreeSet::<String>::new();
        let mut primary_key: Option<String> = None;

        for clause in clauses {
            if clause.is_empty() {
                return Err(
                    self.error_at(body_start, "empty entry in CREATE NODE TABLE definition")
                );
            }
            let pos = clause[0].span().start;
            if clause[0].is_keyword(self.input, "PRIMARY") {
                if clause.len() != 5
                    || !clause[1].is_keyword(self.input, "KEY")
                    || clause[2].kind != TokenKind::LeftParen
                    || clause[4].kind != TokenKind::RightParen
                    || !matches!(
                        clause[3].kind,
                        TokenKind::Word | TokenKind::QuotedIdentifier
                    )
                {
                    let has_comma = clause.iter().any(|t| t.kind == TokenKind::Comma);
                    let message = if has_comma {
                        "composite PRIMARY KEY is not supported; declare a single primary key column"
                    } else {
                        "expected PRIMARY KEY(column)"
                    };
                    return Err(self.error_at(pos, message));
                }
                if primary_key.is_some() {
                    return Err(
                        self.error_at(pos, "multiple PRIMARY KEY declarations are not supported")
                    );
                }
                primary_key =
                    Some(super::lexer::unquote_identifier(clause[3].text(self.input)).into_owned());
                continue;
            }
            if clause[0].is_keyword(self.input, "CONSTRAINT")
                || clause[0].is_keyword(self.input, "FOREIGN")
                || clause[0].is_keyword(self.input, "UNIQUE")
            {
                return Err(self.error_at(
                    pos,
                    "table-level constraints other than PRIMARY KEY(column) are not supported in CREATE NODE TABLE",
                ));
            }
            if !matches!(
                clause[0].kind,
                TokenKind::Word | TokenKind::QuotedIdentifier
            ) || clause.len() < 2
            {
                return Err(self.error_at(pos, "expected column name and type"));
            }
            let col_name =
                super::lexer::unquote_identifier(clause[0].text(self.input)).into_owned();
            if !seen_columns.insert(col_name.clone()) {
                return Err(self.error_at(
                    pos,
                    &format!("duplicate column '{col_name}' in CREATE NODE TABLE"),
                ));
            }
            let (value_type, mut cursor) = self.parse_column_type(&clause[1..])?;
            let mut nullable = true;
            let mut default: Option<hawdb_core::PropertyDefault> = None;
            let mut is_inline_pk = false;
            while cursor < clause[1..].len() {
                let rest = &clause[1 + cursor..];
                let opt_pos = rest[0].span().start;
                if rest[0].is_keyword(self.input, "NOT") {
                    if rest.len() < 2 || !rest[1].is_keyword(self.input, "NULL") {
                        return Err(self.error_at(opt_pos, "expected NULL after NOT"));
                    }
                    nullable = false;
                    cursor += 2;
                } else if rest[0].is_keyword(self.input, "NULL") {
                    nullable = true;
                    cursor += 1;
                } else if rest[0].is_keyword(self.input, "PRIMARY") {
                    if rest.len() < 2 || !rest[1].is_keyword(self.input, "KEY") {
                        return Err(self.error_at(opt_pos, "expected KEY after PRIMARY"));
                    }
                    if primary_key.is_some() {
                        return Err(self.error_at(
                            opt_pos,
                            "multiple PRIMARY KEY declarations are not supported",
                        ));
                    }
                    is_inline_pk = true;
                    primary_key = Some(col_name.clone());
                    cursor += 2;
                } else if rest[0].is_keyword(self.input, "DEFAULT") {
                    if default.is_some() {
                        return Err(self.error_at(opt_pos, "duplicate DEFAULT clause"));
                    }
                    if rest.len() < 2 {
                        return Err(self.error_at(opt_pos, "expected expression after DEFAULT"));
                    }
                    let (parsed_default, consumed) = self.parse_column_default(&rest[1..])?;
                    default = Some(parsed_default);
                    cursor += 1 + consumed;
                } else {
                    return Err(self.error_at(
                        opt_pos,
                        &format!(
                            "unsupported column constraint or modifier '{}' in CREATE NODE TABLE",
                            rest[0].text(self.input)
                        ),
                    ));
                }
            }
            if is_inline_pk {
                nullable = false;
            }
            columns.push(NodeTableColumn {
                name: col_name,
                value_type,
                nullable,
                default,
            });
        }

        if let Some(ref pk) = primary_key {
            if !seen_columns.contains(pk) {
                return Err(self.error_at(
                    body_start,
                    &format!("PRIMARY KEY references unknown column '{pk}'"),
                ));
            }
            if let Some(col) = columns.iter_mut().find(|c| &c.name == pk) {
                col.nullable = false;
            }
        }
        Ok((columns, primary_key))
    }

    fn parse_column_type(
        &self,
        tokens: &[super::lexer::Token],
    ) -> Result<(SchemaPropertyType, usize)> {
        use super::lexer::TokenKind;
        let first = tokens[0];
        let pos = first.span().start;
        if first.kind != TokenKind::Word {
            return Err(self.error_at(pos, "expected column type"));
        }
        let upper = first.text(self.input).to_ascii_uppercase();
        let (value_type, consumed) = match upper.as_str() {
            "ANY" => (SchemaPropertyType::Any, 1),
            "BOOL" | "BOOLEAN" => (SchemaPropertyType::Bool, 1),
            "INT" | "INTEGER" | "INT64" => (SchemaPropertyType::Int, 1),
            "FLOAT" | "DOUBLE" => (SchemaPropertyType::Float, 1),
            "STRING" | "VARCHAR" => (SchemaPropertyType::String, 1),
            "TEXT" => (SchemaPropertyType::Text, 1),
            "LIST" => (SchemaPropertyType::List, 1),
            "CHARACTER" => {
                if tokens.len() < 2 || !tokens[1].is_keyword(self.input, "VARYING") {
                    return Err(self.error_at(pos, "expected VARYING after CHARACTER"));
                }
                (SchemaPropertyType::String, 2)
            }
            "VECTOR" => {
                if tokens.len() < 4
                    || tokens[1].kind != TokenKind::LeftParen
                    || tokens[2].kind != TokenKind::Number
                    || tokens[3].kind != TokenKind::RightParen
                {
                    return Err(self.error_at(pos, "expected VECTOR(dimension)"));
                }
                let dim_text = tokens[2].text(self.input);
                let dimension = dim_text
                    .parse::<u32>()
                    .ok()
                    .and_then(VectorDimension::new)
                    .ok_or_else(|| {
                        self.error_at(
                            tokens[2].span().start,
                            "VECTOR dimension must be a positive u32",
                        )
                    })?;
                (SchemaPropertyType::Vector(dimension), 4)
            }
            other => {
                return Err(self.error_at(
                    pos,
                    &format!(
                        "unsupported column type '{other}' in CREATE NODE TABLE; supported types are ANY, BOOL/BOOLEAN, INT/INTEGER/INT64, FLOAT/DOUBLE, STRING/VARCHAR/CHARACTER VARYING, TEXT, LIST, VECTOR(n)"
                    ),
                ));
            }
        };
        Ok((value_type, consumed))
    }

    fn parse_column_default(
        &self,
        tokens: &[super::lexer::Token],
    ) -> Result<(hawdb_core::PropertyDefault, usize)> {
        use super::lexer::TokenKind;
        let first = tokens[0];
        let pos = first.span().start;
        if first.is_keyword(self.input, "CURRENT_TIMESTAMP") {
            if tokens.len() >= 3
                && tokens[1].kind == TokenKind::LeftParen
                && tokens[2].kind == TokenKind::RightParen
            {
                return Ok((hawdb_core::PropertyDefault::CurrentTimestamp, 3));
            }
            return Err(self.error_at(pos, "expected current_timestamp()"));
        }
        let (value, consumed) = self.parse_default_constant(tokens)?;
        if value == hawdb_core::Value::Null {
            return Err(self.error_at(
                pos,
                "property DEFAULT must be a non-NULL literal (bool, number, string, or list of those) or current_timestamp()",
            ));
        }
        Ok((hawdb_core::PropertyDefault::Value(value), consumed))
    }

    fn parse_default_constant(
        &self,
        tokens: &[super::lexer::Token],
    ) -> Result<(hawdb_core::Value, usize)> {
        use super::lexer::TokenKind;
        if tokens.is_empty() {
            return Err(self.error_at(self.input.len(), "expected default literal"));
        }
        let first = tokens[0];
        let pos = first.span().start;
        match first.kind {
            TokenKind::String => {
                let raw = first.text(self.input);
                let inner = raw
                    .get(1..raw.len().saturating_sub(1))
                    .ok_or_else(|| self.error_at(pos, "invalid string literal in DEFAULT"))?;
                let mut decoded = String::with_capacity(inner.len());
                let mut chars = inner.chars();
                while let Some(ch) = chars.next() {
                    if ch == '\\' {
                        let next = chars.next().ok_or_else(|| {
                            self.error_at(pos, "unterminated escape sequence in DEFAULT")
                        })?;
                        let esc = super::lexer::decode_escape(next).ok_or_else(|| {
                            self.error_at(pos, "unsupported escape sequence in DEFAULT")
                        })?;
                        decoded.push(esc);
                    } else {
                        decoded.push(ch);
                    }
                }
                Ok((hawdb_core::Value::String(decoded), 1))
            }
            TokenKind::Minus if tokens.len() >= 2 && tokens[1].kind == TokenKind::Number => {
                let (text, used, is_float) = if tokens.len() >= 4
                    && tokens[2].kind == TokenKind::Dot
                    && tokens[3].kind == TokenKind::Number
                {
                    (
                        format!("-{}.{}", tokens[1].text(self.input), tokens[3].text(self.input)),
                        4,
                        true,
                    )
                } else {
                    let s = format!("-{}", tokens[1].text(self.input));
                    let f = s.contains('.') || s.contains('e') || s.contains('E');
                    (s, 2, f)
                };
                let val = if is_float {
                    text.parse::<f64>()
                        .map(hawdb_core::Value::Float)
                        .map_err(|_| self.error_at(pos, "invalid float literal in DEFAULT"))?
                } else {
                    text.parse::<i64>()
                        .map(hawdb_core::Value::Int)
                        .map_err(|_| self.error_at(pos, "invalid integer literal in DEFAULT"))?
                };
                Ok((val, used))
            }
            TokenKind::Number => {
                let (text, used, is_float) = if tokens.len() >= 3
                    && tokens[1].kind == TokenKind::Dot
                    && tokens[2].kind == TokenKind::Number
                {
                    (
                        format!("{}.{}", first.text(self.input), tokens[2].text(self.input)),
                        3,
                        true,
                    )
                } else {
                    let s = first.text(self.input).to_owned();
                    let f = s.contains('.') || s.contains('e') || s.contains('E');
                    (s, 1, f)
                };
                let val = if is_float {
                    text.parse::<f64>()
                        .map(hawdb_core::Value::Float)
                        .map_err(|_| self.error_at(pos, "invalid float literal in DEFAULT"))?
                } else {
                    text.parse::<i64>()
                        .map(hawdb_core::Value::Int)
                        .map_err(|_| self.error_at(pos, "invalid integer literal in DEFAULT"))?
                };
                Ok((val, used))
            }
            TokenKind::Word if first.is_keyword(self.input, "TRUE") => {
                Ok((hawdb_core::Value::Bool(true), 1))
            }
            TokenKind::Word if first.is_keyword(self.input, "FALSE") => {
                Ok((hawdb_core::Value::Bool(false), 1))
            }
            TokenKind::LeftBracket => {
                let mut cursor = 1usize;
                let mut items = Vec::new();
                while cursor < tokens.len() && tokens[cursor].kind != TokenKind::RightBracket {
                    let (item, used) = self.parse_default_constant(&tokens[cursor..])?;
                    if item == hawdb_core::Value::Null {
                        return Err(self.error_at(
                            tokens[cursor].span().start,
                            "property DEFAULT list elements must be non-NULL literals",
                        ));
                    }
                    items.push(item);
                    cursor += used;
                    if cursor < tokens.len() && tokens[cursor].kind == TokenKind::Comma {
                        cursor += 1;
                    } else {
                        break;
                    }
                }
                if cursor >= tokens.len() || tokens[cursor].kind != TokenKind::RightBracket {
                    return Err(self.error_at(pos, "unterminated list literal in DEFAULT"));
                }
                Ok((hawdb_core::Value::List(items), cursor + 1))
            }
            _ => Err(self.error_at(
                pos,
                "property DEFAULT must be a non-NULL literal (bool, number, string, or list of those) or current_timestamp()",
            )),
        }
    }
}
