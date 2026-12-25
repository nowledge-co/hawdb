// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Compiled Cypher PEG with typed AST lowering. Failed branches release
//! captures while preserving logical resource accounting and diagnostics.

use hawdb_core::{HawDBError, Result};
use hawdb_sql_syntax::peg::{Limits, NodeId};
use hawdb_sql_syntax::{SyntaxError, SyntaxErrorCode};
use lexer::Token;

use super::{MAX_CYPHER_INPUT_BYTES, MAX_CYPHER_PARSER_DEPTH};
use crate::*;

// Resolve grammar metadata at compile time; named-child walks compare bytes.
macro_rules! rule_id {
    ($name:literal) => {
        const { $crate::parser::frontend::tree::rule_id($name) }
    };
}

mod data;
mod expressions;
mod lexer;
mod patterns;
mod predicates;
mod procedures;
mod projection;
mod rust_peg;
mod tree;
use tree::ParseTree;
mod schema;
mod temporal;
#[cfg(test)]
mod tests;
mod transform;
mod values;

fn check_input(input: &str) -> Result<()> {
    if input.len() > MAX_CYPHER_INPUT_BYTES {
        return Err(HawDBError::Parse(format!(
            "Cypher input exceeds maximum length of {MAX_CYPHER_INPUT_BYTES} bytes"
        )));
    }
    Ok(())
}

pub(super) fn parse(input: &str) -> Result<Statement> {
    check_input(input)?;
    let mut tokens = lexer::tokenize(input)?;
    // Reuse the dispatch pass for compound queries. String literals, parameters
    // and quoted identifiers never count as keywords. Nested syntax belongs to
    // the branch grammar.
    let mut start = 0;
    let mut branches = Vec::new();
    let mut nesting = 0usize;
    let mut with_count = 0;
    let mut explain = None;
    for i in 0..tokens.len() - 1 {
        use lexer::TokenKind::*;
        match tokens[i].kind {
            LeftParen | LeftBracket | LeftBrace => nesting += 1,
            RightParen | RightBracket | RightBrace => nesting = nesting.saturating_sub(1),
            Word if tokens[i].is_keyword(input, "WITH") => with_count += 1,
            Word if nesting == 0
                && tokens[i].is_keyword(input, "UNION")
                && tokens[i + 1].is_keyword(input, "ALL") =>
            {
                if branches.len() >= MAX_UNION_BRANCHES - 1 {
                    return Err(parse_error(
                        input,
                        tokens[i].span().start,
                        "too many UNION ALL branches",
                    ));
                }
                if start == 0 && tokens[0].is_keyword(input, "EXPLAIN") {
                    let analyze = tokens[1].is_keyword(input, "ANALYZE");
                    start = 1 + usize::from(analyze);
                    explain = Some(analyze);
                }
                // Keep byte offsets in the original input for errors and AST spans.
                let end = tokens[i].span().start;
                tokens[i] = Token::new(End, hawdb_sql_syntax::Span::new(end, end));
                let branch = &tokens[start..=i];
                if branch.iter().any(|t| t.kind == Semicolon) {
                    return Err(parse_error(
                        input,
                        end,
                        "unexpected semicolon before UNION ALL",
                    ));
                }
                branches.push(read_branch(parse_tokens(input, branch, with_count >= 2)?)?);
                start = i + 2;
                with_count = 0;
            }
            _ => {}
        }
    }
    let last = parse_tokens(input, &tokens[start..], with_count >= 2)?;
    if branches.is_empty() {
        return Ok(last);
    }
    branches.push(read_branch(last)?);
    let statement = Statement::UnionAll(branches);
    Ok(match explain {
        Some(analyze) => Statement::Explain(Box::new(Explain { analyze, statement })),
        None => statement,
    })
}

fn read_branch(statement: Statement) -> Result<QueryPipeline> {
    match statement {
        Statement::Pipeline(pipeline) => Ok(*pipeline),
        _ => Err(HawDBError::Parse(
            "UNION ALL requires read pipelines".into(),
        )),
    }
}

fn parse_tokens(input: &str, tokens: &[Token], multi_stage: bool) -> Result<Statement> {
    let tree =
        recognize(input, tokens, "root", multi_stage).map_err(|error| render(input, error))?;
    let root = tree.required(tree.root, rule_id!("statement"));
    Transformer {
        tree: &tree,
        input,
        tokens,
        peak_depth: 0,
    }
    .statement(root, 1)
}

pub(super) fn parse_pipeline(input: &str) -> Result<QueryPipeline> {
    check_input(input)?;
    let tokens = lexer::tokenize(input)?;
    let tree =
        recognize(input, &tokens, "pipeline_root", false).map_err(|error| render(input, error))?;
    let root = tree.required(tree.root, rule_id!("pipeline"));
    Transformer {
        tree: &tree,
        input,
        tokens: &tokens,
        peak_depth: 0,
    }
    .pipeline(root, 0, &mut 0)
}

pub(super) fn parse_predicate(input: &str, columns: bool) -> Result<PropertyPredicate> {
    check_input(input)?;
    let tokens = lexer::tokenize(input)?;
    let tree = recognize(input, &tokens, "w_input", false).map_err(|error| render(input, error))?;
    let root = tree.required(tree.root, rule_id!("w_or"));
    Transformer {
        tree: &tree,
        input,
        tokens: &tokens,
        peak_depth: 0,
    }
    .where_or(root, 0, &mut 0, columns)
}

#[derive(Clone, Copy)]
enum DiagnosticMessage<'a> {
    Plain(&'a str),
    Expected(&'a str),
}

impl DiagnosticMessage<'_> {
    fn byte_len(self) -> usize {
        match self {
            Self::Plain(message) => message.len(),
            Self::Expected(expected) => "expected ".len() + expected.len(),
        }
    }
}

impl std::fmt::Display for DiagnosticMessage<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain(message) => formatter.write_str(message),
            Self::Expected(expected) => write!(formatter, "expected {expected}"),
        }
    }
}

struct NearFragment<'a>(&'a str);

impl std::fmt::Display for NearFragment<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for ch in self.0.chars().take(24) {
            write!(formatter, "{}", ch.escape_default())?;
        }
        Ok(())
    }
}

fn parse_error(input: &str, position: usize, message: &str) -> HawDBError {
    parse_diagnostic(input, position, DiagnosticMessage::Plain(message))
}

fn parse_diagnostic(input: &str, position: usize, message: DiagnosticMessage<'_>) -> HawDBError {
    use std::fmt::Write as _;

    let mut line = 1;
    let mut column = 1;
    for ch in input[..position].chars() {
        if ch == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    let tail = &input[position..];
    let escaped_bytes: usize = tail
        .chars()
        .take(24)
        .map(|ch| ch.escape_default().count())
        .sum();
    let digits = |value: usize| {
        if value == 0 {
            1
        } else {
            value.ilog10() as usize + 1
        }
    };
    const SEPARATORS: usize =
        " at byte ".len() + " line ".len() + " column ".len() + " near `".len() + "`".len();
    let capacity = message.byte_len()
        + SEPARATORS
        + digits(position)
        + digits(line)
        + digits(column)
        + escaped_bytes;
    let near = NearFragment(tail);
    let mut output = String::with_capacity(capacity);
    write!(
        output,
        "{message} at byte {position} line {line} column {column} near `{near}`"
    )
    .expect("writing a diagnostic to a String cannot fail");
    debug_assert_eq!(output.len(), capacity);
    HawDBError::Parse(output)
}

fn render(input: &str, error: SyntaxError) -> HawDBError {
    let mut position = error.span.start;
    if error.code == SyntaxErrorCode::ParserLimitExceeded {
        return parse_error(
            input,
            position,
            "Cypher parser nesting exceeds limit or PEG resource budget",
        );
    }
    let expected = error.expected.unwrap_or("a Cypher statement");
    // Keep the matcher's distinct speculative value-token label for failure
    // precedence, while presenting the established public value expectation.
    let expected = if expected == "a Cypher value token" {
        "value"
    } else {
        expected
    };
    // Legacy fixed-character diagnostics point after the unexpected character.
    if matches!(
        expected,
        "'('"
            | "')'"
            | "'['"
            | "']'"
            | "'{'"
            | "'}'"
            | "':'"
            | "','"
            | "'.'"
            | "'='"
            | "'+'"
            | "'-'"
            | "'*'"
            | "'/'"
            | "'%'"
            | "'<'"
            | "'>'"
            | "'!'"
            | "'|'"
            | "'^'"
    ) && let Some(ch) = input[position..].chars().next()
    {
        position += ch.len_utf8();
    }
    if matches!(
        expected,
        "unexpected trailing input"
            | "unterminated string"
            | "FIELDTERMINATOR requires a string literal"
            | "LOAD CSV FROM accepts only a string literal or parameter source"
    ) {
        parse_error(input, position, expected)
    } else if position == 0 {
        parse_error(input, position, "expected BEGIN, CREATE, ALTER, CYPHER, EXPLAIN, UNWIND, LOAD, MERGE, MATCH, SET, CALL, CHECKPOINT, COMMIT, or ROLLBACK")
    } else {
        parse_diagnostic(input, position, DiagnosticMessage::Expected(expected))
    }
}

struct Transformer<'a> {
    tree: &'a ParseTree,
    input: &'a str,
    tokens: &'a [Token],
    peak_depth: usize,
}

impl Transformer<'_> {
    fn error_at(&self, position: usize, message: &str) -> HawDBError {
        parse_error(self.input, position, message)
    }

    fn error(&self, node: NodeId, message: &str) -> HawDBError {
        self.error_at(self.tree.span(node, self.tokens).start, message)
    }

    fn check_depth(&mut self, node: NodeId, active: usize, language: usize) -> Result<()> {
        self.peak_depth = self.peak_depth.max(language);
        if active + language > MAX_CYPHER_PARSER_DEPTH {
            return Err(self.error(node, "Cypher parser nesting exceeds limit of 32"));
        }
        Ok(())
    }
}

fn recognize(
    input: &str,
    tokens: &[Token],
    entry: &'static str,
    multi_stage: bool,
) -> std::result::Result<ParseTree, SyntaxError> {
    rust_peg::recognize(input, tokens, entry, multi_stage)
}
