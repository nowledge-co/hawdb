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

//! Zero-dependency, depth-bounded RFC 8259 JSON validation and extraction with
//! PostgreSQL 18.0 operator (`->`, `->>`) and function (`json_extract_path`,
//! `json_extract_path_text`, `json_typeof`, `json_array_length`) semantics.

use hawdb_core::{HawDBError, LogicalType, Result};
use hawdb_sql::{Expr, SqlFunctionArgument};
use hawdb_storage::relational::{RelationalScalarType, RelationalValue, RelationalValueRef};

const MAX_JSON_DEPTH: usize = 128;
const MAX_PATH_SEGMENTS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonFunctionKind {
    ExtractPath,
    ExtractPathText,
    Typeof,
    ArrayLength,
}

impl JsonFunctionKind {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "json_extract_path" => Some(Self::ExtractPath),
            "json_extract_path_text" => Some(Self::ExtractPathText),
            "json_typeof" => Some(Self::Typeof),
            "json_array_length" => Some(Self::ArrayLength),
            _ => None,
        }
    }

    pub(crate) fn sql_name(self) -> &'static str {
        match self {
            Self::ExtractPath => "json_extract_path",
            Self::ExtractPathText => "json_extract_path_text",
            Self::Typeof => "json_typeof",
            Self::ArrayLength => "json_array_length",
        }
    }

    pub(crate) fn return_scalar_type(self) -> RelationalScalarType {
        match self {
            Self::ExtractPath | Self::ExtractPathText | Self::Typeof => RelationalScalarType::Text,
            Self::ArrayLength => RelationalScalarType::BigInt,
        }
    }

    pub(crate) fn return_logical_type(self) -> LogicalType {
        self.return_scalar_type().logical_type()
    }
}

pub(crate) fn extract_function_arguments(
    kind: JsonFunctionKind,
    arguments: &[SqlFunctionArgument],
) -> Result<(&Expr, Vec<&Expr>)> {
    match kind {
        JsonFunctionKind::Typeof | JsonFunctionKind::ArrayLength => {
            let [SqlFunctionArgument::Expression(doc)] = arguments else {
                return Err(HawDBError::Semantic(format!(
                    "{} requires exactly one scalar argument",
                    kind.sql_name()
                )));
            };
            Ok((doc, Vec::new()))
        }
        JsonFunctionKind::ExtractPath | JsonFunctionKind::ExtractPathText => {
            if arguments.is_empty() {
                return Err(HawDBError::Semantic(format!(
                    "{} requires at least one scalar argument",
                    kind.sql_name()
                )));
            }
            if arguments.len() - 1 > MAX_PATH_SEGMENTS {
                return Err(HawDBError::Semantic(format!(
                    "{} exceeds maximum path depth of {MAX_PATH_SEGMENTS} segments",
                    kind.sql_name()
                )));
            }
            let mut exprs = Vec::with_capacity(arguments.len());
            for argument in arguments {
                let SqlFunctionArgument::Expression(expr) = argument else {
                    return Err(HawDBError::Semantic(format!(
                        "{} does not accept wildcard arguments",
                        kind.sql_name()
                    )));
                };
                exprs.push(expr);
            }
            let doc = exprs.remove(0);
            Ok((doc, exprs))
        }
    }
}

pub(crate) fn validate_text_argument_type(
    label: &str,
    role: &str,
    argument_type: Option<LogicalType>,
) -> Result<()> {
    if argument_type.is_some_and(|kind| !kind.is_utf8()) {
        return Err(HawDBError::Semantic(format!(
            "{label} requires TEXT {role} input"
        )));
    }
    Ok(())
}

pub(crate) fn validate_operator_operand_types(
    as_text: bool,
    left_type: Option<LogicalType>,
    right_type: Option<LogicalType>,
) -> Result<()> {
    let op = if as_text { "->>" } else { "->" };
    if left_type.is_some_and(|kind| !kind.is_utf8()) {
        return Err(HawDBError::Semantic(format!(
            "operator {op} requires TEXT JSON document input"
        )));
    }
    if right_type.is_some_and(|kind| !kind.is_utf8() && kind != LogicalType::Int64) {
        return Err(HawDBError::Semantic(format!(
            "operator {op} requires TEXT field name or BIGINT array index"
        )));
    }
    Ok(())
}

pub(crate) fn evaluate_json_operator(
    doc: RelationalValueRef<'_>,
    key: RelationalValueRef<'_>,
    as_text: bool,
) -> Result<RelationalValue> {
    let op = if as_text { "->>" } else { "->" };
    let doc = match doc {
        RelationalValueRef::Null => return Ok(RelationalValue::Null),
        RelationalValueRef::Text(text) => text,
        RelationalValueRef::Overflow(_) => {
            return Err(HawDBError::Execution(format!(
                "operator {op} reached an overflow value without hydration"
            )));
        }
        _ => {
            return Err(HawDBError::Semantic(format!(
                "operator {op} requires TEXT JSON document input"
            )));
        }
    };
    let step = match key {
        RelationalValueRef::Null => return Ok(RelationalValue::Null),
        RelationalValueRef::Text(field) => PathStep::ObjectField(field),
        RelationalValueRef::BigInt(index) => PathStep::ArrayIndex(index),
        RelationalValueRef::Overflow(_) => {
            return Err(HawDBError::Execution(format!(
                "operator {op} reached an overflow key value without hydration"
            )));
        }
        _ => {
            return Err(HawDBError::Semantic(format!(
                "operator {op} requires TEXT field name or BIGINT array index"
            )));
        }
    };
    let matched = extract_path(doc, &[step])?;
    format_extracted_value(matched, as_text)
}

pub(crate) fn evaluate_json_function(
    kind: JsonFunctionKind,
    doc: RelationalValueRef<'_>,
    path_elems: &[RelationalValueRef<'_>],
) -> Result<RelationalValue> {
    let doc = match doc {
        RelationalValueRef::Null => return Ok(RelationalValue::Null),
        RelationalValueRef::Text(text) => text,
        RelationalValueRef::Overflow(_) => {
            return Err(HawDBError::Execution(format!(
                "{} reached an overflow value without hydration",
                kind.sql_name()
            )));
        }
        _ => {
            return Err(HawDBError::Semantic(format!(
                "{} requires TEXT document input",
                kind.sql_name()
            )));
        }
    };

    match kind {
        JsonFunctionKind::Typeof => {
            let root = validate_root(doc)?;
            Ok(RelationalValue::Text(
                classify_pg_json_type(root.kind).to_owned(),
            ))
        }
        JsonFunctionKind::ArrayLength => {
            let count = measure_root_array_length(doc)?;
            let count = i64::try_from(count).map_err(|_| {
                HawDBError::Semantic("JSON array length exceeds BIGINT range".to_owned())
            })?;
            Ok(RelationalValue::BigInt(count))
        }
        JsonFunctionKind::ExtractPath | JsonFunctionKind::ExtractPathText => {
            const INLINE_PATH_STEPS: usize = 8;
            let matched = if path_elems.len() <= INLINE_PATH_STEPS {
                let mut steps = [PathStep::TextOrIndex(""); INLINE_PATH_STEPS];
                for (slot, elem) in steps.iter_mut().zip(path_elems) {
                    let Some(step) = path_step_from_ref(kind, elem)? else {
                        return Ok(RelationalValue::Null);
                    };
                    *slot = step;
                }
                extract_path(doc, &steps[..path_elems.len()])?
            } else {
                let mut steps = Vec::with_capacity(path_elems.len());
                for elem in path_elems {
                    let Some(step) = path_step_from_ref(kind, elem)? else {
                        return Ok(RelationalValue::Null);
                    };
                    steps.push(step);
                }
                extract_path(doc, &steps)?
            };
            format_extracted_value(matched, kind == JsonFunctionKind::ExtractPathText)
        }
    }
}

fn path_step_from_ref<'a>(
    kind: JsonFunctionKind,
    elem: &RelationalValueRef<'a>,
) -> Result<Option<PathStep<'a>>> {
    match elem {
        RelationalValueRef::Null => Ok(None),
        RelationalValueRef::Text(text) => Ok(Some(PathStep::TextOrIndex(text))),
        RelationalValueRef::Overflow(_) => Err(HawDBError::Execution(format!(
            "{} reached an overflow path element without hydration",
            kind.sql_name()
        ))),
        _ => Err(HawDBError::Semantic(format!(
            "{} requires TEXT path elements",
            kind.sql_name()
        ))),
    }
}

fn format_extracted_value(
    matched: Option<MatchedSlice<'_>>,
    as_text: bool,
) -> Result<RelationalValue> {
    let Some(matched) = matched else {
        return Ok(RelationalValue::Null);
    };
    if !as_text {
        // PostgreSQL `->` / `json_extract_path`: returns the JSON token verbatim
        // (including `"..."` for JSON strings and `null` for JSON null).
        return Ok(RelationalValue::Text(matched.raw.to_owned()));
    }
    // PostgreSQL `->>` / `json_extract_path_text`: converts JSON null to SQL NULL
    // and unquotes JSON strings; other JSON tokens are returned verbatim as TEXT.
    match matched.kind {
        MatchedKind::Null => Ok(RelationalValue::Null),
        MatchedKind::String => Ok(RelationalValue::Text(unescape_json_string(matched.raw)?)),
        MatchedKind::Boolean | MatchedKind::Number | MatchedKind::Array | MatchedKind::Object => {
            Ok(RelationalValue::Text(matched.raw.to_owned()))
        }
    }
}

fn classify_pg_json_type(kind: MatchedKind) -> &'static str {
    match kind {
        MatchedKind::Object => "object",
        MatchedKind::Array => "array",
        MatchedKind::String => "string",
        MatchedKind::Number => "number",
        MatchedKind::Boolean => "boolean",
        MatchedKind::Null => "null",
    }
}

#[derive(Debug, Clone, Copy)]
enum PathStep<'a> {
    ObjectField(&'a str),
    ArrayIndex(i64),
    TextOrIndex(&'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MatchedKind {
    Null,
    Boolean,
    Number,
    String,
    Array,
    Object,
}

#[derive(Debug, Clone, Copy)]
struct MatchedSlice<'a> {
    kind: MatchedKind,
    raw: &'a str,
}

/// Parses a JSON array path element matching PostgreSQL 18.0's `strtoint`
/// (`src/backend/utils/adt/jsonfuncs.c`): skips leading ASCII whitespace
/// (`isspace` in the C locale), accepts an optional `'+'` or `'-'` sign,
/// requires at least one ASCII digit, rejects trailing characters including
/// trailing whitespace, and requires the parsed value to fit in `i32`.
fn parse_pg_array_index(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    let start = bytes
        .iter()
        .position(|&b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c))?;
    let rest = &bytes[start..];
    let digits = match rest.first()? {
        b'+' | b'-' => &rest[1..],
        _ => rest,
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    text[start..].parse::<i32>().ok().map(i64::from)
}

fn validate_root(doc: &str) -> Result<MatchedSlice<'_>> {
    let mut scanner = JsonScanner::new_for_validation(doc);
    let root = scanner.scan_value(0)?;
    scanner.skip_ws();
    if !scanner.is_eof() {
        return Err(HawDBError::Semantic(
            "invalid input syntax for type json: trailing characters after root value".to_owned(),
        ));
    }
    Ok(root)
}

fn measure_root_array_length(doc: &str) -> Result<usize> {
    let mut scanner = JsonScanner::new_for_validation(doc);
    scanner.skip_ws();
    if scanner.bytes.get(scanner.pos) != Some(&b'[') {
        let root = validate_root(doc)?;
        return Err(HawDBError::Semantic(
            match root.kind {
                MatchedKind::Object => "cannot get array length of a non-array",
                MatchedKind::Null
                | MatchedKind::Boolean
                | MatchedKind::Number
                | MatchedKind::String => "cannot get array length of a scalar",
                MatchedKind::Array => unreachable!("non-array checked above"),
            }
            .to_owned(),
        ));
    }
    let count = scanner.scan_array_count(1)?;
    scanner.skip_ws();
    if !scanner.is_eof() {
        return Err(HawDBError::Semantic(
            "invalid input syntax for type json: trailing characters after root value".to_owned(),
        ));
    }
    Ok(count)
}

fn extract_path<'a>(doc: &'a str, steps: &[PathStep<'_>]) -> Result<Option<MatchedSlice<'a>>> {
    // Validate full document up front on root traversal, enforcing PostgreSQL
    // 18.0 `get_worker` escape processing (`need_escapes = true`) across the
    // entire document including unselected values.
    let mut scanner = JsonScanner::new_for_extraction(doc);
    let mut current = scanner.scan_value(0)?;
    scanner.skip_ws();
    if !scanner.is_eof() {
        return Err(HawDBError::Semantic(
            "invalid input syntax for type json: trailing characters after root value".to_owned(),
        ));
    }
    for &step in steps {
        let next = match (current.kind, step) {
            (MatchedKind::Object, PathStep::ObjectField(key) | PathStep::TextOrIndex(key)) => {
                find_object_field(current.raw, key)?
            }
            (MatchedKind::Array, PathStep::ArrayIndex(index)) => {
                find_array_element(current.raw, index)?
            }
            (MatchedKind::Array, PathStep::TextOrIndex(raw_index)) => {
                let Some(index) = parse_pg_array_index(raw_index) else {
                    return Ok(None);
                };
                find_array_element(current.raw, index)?
            }
            _ => return Ok(None),
        };
        let Some(next) = next else {
            return Ok(None);
        };
        current = next;
    }
    Ok(Some(current))
}

fn find_object_field<'a>(
    object_raw: &'a str,
    target_key: &str,
) -> Result<Option<MatchedSlice<'a>>> {
    let mut scanner = JsonScanner::new_for_extraction(object_raw);
    debug_assert_eq!(scanner.bytes.get(scanner.pos), Some(&b'{'));
    scanner.pos += 1;
    scanner.skip_ws();
    if scanner.bytes.get(scanner.pos) == Some(&b'}') {
        return Ok(None);
    }
    let mut found = None;
    loop {
        scanner.skip_ws();
        let key_start = scanner.pos;
        scanner.scan_string_only()?;
        let key_raw = &scanner.input[key_start..scanner.pos];
        scanner.skip_ws();
        scanner.pos += 1; // ':' (already validated)
        let value = scanner.scan_value(1)?;
        if json_string_equals(key_raw, target_key)? {
            // PostgreSQL returns the last matching member when duplicate keys occur.
            found = Some(value);
        }
        scanner.skip_ws();
        match scanner.bytes.get(scanner.pos) {
            Some(&b',') => scanner.pos += 1,
            Some(&b'}') => return Ok(found),
            _ => unreachable!("object was validated"),
        }
    }
}

fn find_array_element(array_raw: &str, index: i64) -> Result<Option<MatchedSlice<'_>>> {
    let mut scanner = JsonScanner::new_for_extraction(array_raw);
    debug_assert_eq!(scanner.bytes.get(scanner.pos), Some(&b'['));
    scanner.pos += 1;
    scanner.skip_ws();
    if scanner.bytes.get(scanner.pos) == Some(&b']') {
        return Ok(None);
    }
    if index >= 0 {
        let Ok(target) = usize::try_from(index) else {
            return Ok(None);
        };
        let mut current = 0usize;
        loop {
            let value = scanner.scan_value(1)?;
            if current == target {
                return Ok(Some(value));
            }
            current += 1;
            scanner.skip_ws();
            match scanner.bytes.get(scanner.pos) {
                Some(&b',') => scanner.pos += 1,
                Some(&b']') => return Ok(None),
                _ => unreachable!("array was validated"),
            }
        }
    } else {
        const INLINE_NEGATIVE_ARRAY_RING: usize = 8;
        let Ok(tail) = usize::try_from(index.unsigned_abs()) else {
            return Ok(None);
        };
        // Every JSON array element occupies at least 1 byte inside brackets, so
        // `tail > array_raw.len()` can never resolve in bounds (also fences
        // huge negative indices like `-1_000_000_000` or `i64::MIN` in O(1)).
        if tail > array_raw.len() {
            return Ok(None);
        }
        if tail <= INLINE_NEGATIVE_ARRAY_RING {
            let mut ring: [Option<MatchedSlice<'_>>; INLINE_NEGATIVE_ARRAY_RING] =
                [const { None }; INLINE_NEGATIVE_ARRAY_RING];
            let mut count = 0usize;
            loop {
                ring[count % tail] = Some(scanner.scan_value(1)?);
                count += 1;
                scanner.skip_ws();
                match scanner.bytes.get(scanner.pos) {
                    Some(&b',') => scanner.pos += 1,
                    Some(&b']') => {
                        return Ok(if count < tail {
                            None
                        } else {
                            ring[(count - tail) % tail]
                        });
                    }
                    _ => unreachable!("array was validated"),
                }
            }
        }
        // Grow on demand rather than `Vec::with_capacity(tail)` so a large
        // negative index on a small array allocates at most `array_len` slots.
        let mut ring = Vec::new();
        let mut count = 0usize;
        loop {
            let value = scanner.scan_value(1)?;
            if ring.len() < tail {
                ring.push(value);
            } else {
                ring[count % tail] = value;
            }
            count += 1;
            scanner.skip_ws();
            match scanner.bytes.get(scanner.pos) {
                Some(&b',') => scanner.pos += 1,
                Some(&b']') => {
                    return Ok(if count < tail {
                        None
                    } else {
                        Some(ring[count % tail])
                    });
                }
                _ => unreachable!("array was validated"),
            }
        }
    }
}

struct JsonScanner<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    allow_nul: bool,
}

impl<'a> JsonScanner<'a> {
    /// Extraction scanner (`->`, `->>`, `json_extract_path[_text]`): mirrors
    /// PostgreSQL 18.0 `get_worker` (`need_escapes = true`), rejecting `\u0000`
    /// anywhere in the document, including unselected values.
    fn new_for_extraction(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            allow_nul: false,
        }
    }

    /// Validation-only scanner (`json_typeof`, `json_array_length`): mirrors
    /// PostgreSQL 18.0 `need_escapes = false`, where `\u0000` remains valid
    /// raw JSON syntax.
    fn new_for_validation(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            allow_nul: true,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn scan_value(&mut self, depth: usize) -> Result<MatchedSlice<'a>> {
        if depth > MAX_JSON_DEPTH {
            return Err(HawDBError::Semantic(format!(
                "invalid input syntax for type json: nesting depth exceeds {MAX_JSON_DEPTH}"
            )));
        }
        self.skip_ws();
        let start = self.pos;
        let Some(&b) = self.bytes.get(self.pos) else {
            return Err(HawDBError::Semantic(
                "invalid input syntax for type json: unexpected end of input".to_owned(),
            ));
        };
        let kind = match b {
            b'n' => {
                self.expect_literal(b"null")?;
                MatchedKind::Null
            }
            b't' => {
                self.expect_literal(b"true")?;
                MatchedKind::Boolean
            }
            b'f' => {
                self.expect_literal(b"false")?;
                MatchedKind::Boolean
            }
            b'"' => {
                self.scan_string_only()?;
                MatchedKind::String
            }
            b'-' | b'0'..=b'9' => {
                self.scan_number()?;
                MatchedKind::Number
            }
            b'[' => {
                let _ = self.scan_array_count(depth + 1)?;
                MatchedKind::Array
            }
            b'{' => {
                self.scan_object(depth + 1)?;
                MatchedKind::Object
            }
            _ => {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: unexpected token at byte {}",
                    self.pos
                )));
            }
        };
        Ok(MatchedSlice {
            kind,
            raw: &self.input[start..self.pos],
        })
    }

    fn expect_literal(&mut self, expected: &[u8]) -> Result<()> {
        if self.bytes.get(self.pos..self.pos + expected.len()) != Some(expected) {
            return Err(HawDBError::Semantic(format!(
                "invalid input syntax for type json: invalid literal at byte {}",
                self.pos
            )));
        }
        self.pos += expected.len();
        Ok(())
    }

    fn scan_number(&mut self) -> Result<()> {
        if self.bytes.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        match self.bytes.get(self.pos) {
            Some(&b'0') => {
                self.pos += 1;
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                    self.pos += 1;
                }
            }
            _ => {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: invalid number at byte {}",
                    self.pos
                )));
            }
        }
        if self.bytes.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: missing fraction digits at byte {}",
                    self.pos
                )));
            }
        }
        if matches!(self.bytes.get(self.pos), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: missing exponent digits at byte {}",
                    self.pos
                )));
            }
        }
        Ok(())
    }

    fn scan_string_only(&mut self) -> Result<()> {
        debug_assert_eq!(self.bytes.get(self.pos), Some(&b'"'));
        self.pos += 1;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(());
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(&esc) = self.bytes.get(self.pos) else {
                    return Err(HawDBError::Semantic(
                        "invalid input syntax for type json: unterminated string escape".to_owned(),
                    ));
                };
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {
                        self.pos += 1;
                    }
                    b'u' => {
                        self.pos += 1;
                        let _ = decode_unicode_escape(self.bytes, &mut self.pos, self.allow_nul)?;
                    }
                    _ => {
                        return Err(HawDBError::Semantic(format!(
                            "invalid input syntax for type json: invalid escape sequence at byte {}",
                            self.pos
                        )));
                    }
                }
            } else if b < 0x20 {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: unescaped control character at byte {}",
                    self.pos
                )));
            } else {
                self.pos += 1;
            }
        }
        Err(HawDBError::Semantic(
            "invalid input syntax for type json: unterminated string".to_owned(),
        ))
    }

    fn scan_array_count(&mut self, depth: usize) -> Result<usize> {
        self.pos += 1; // '['
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b']') {
            self.pos += 1;
            return Ok(0);
        }
        let mut count = 0usize;
        loop {
            let _ = self.scan_value(depth)?;
            count += 1;
            self.skip_ws();
            match self.bytes.get(self.pos) {
                Some(&b',') => self.pos += 1,
                Some(&b']') => {
                    self.pos += 1;
                    return Ok(count);
                }
                _ => {
                    return Err(HawDBError::Semantic(format!(
                        "invalid input syntax for type json: expected ',' or ']' in array at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn scan_object(&mut self, depth: usize) -> Result<()> {
        self.pos += 1; // '{'
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b'"') {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: expected string key at byte {}",
                    self.pos
                )));
            }
            self.scan_string_only()?;
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b':') {
                return Err(HawDBError::Semantic(format!(
                    "invalid input syntax for type json: expected ':' after object key at byte {}",
                    self.pos
                )));
            }
            self.pos += 1;
            let _ = self.scan_value(depth)?;
            self.skip_ws();
            match self.bytes.get(self.pos) {
                Some(&b',') => self.pos += 1,
                Some(&b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => {
                    return Err(HawDBError::Semantic(format!(
                        "invalid input syntax for type json: expected ',' or '}}' in object at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }
}

fn json_string_equals(raw_quoted: &str, target: &str) -> Result<bool> {
    let inner = &raw_quoted[1..raw_quoted.len() - 1];
    if !inner.as_bytes().contains(&b'\\') {
        return Ok(inner == target);
    }
    let bytes = inner.as_bytes();
    let target_bytes = target.as_bytes();
    let mut pos = 0usize;
    let mut tpos = 0usize;
    let mut utf8_buf = [0u8; 4];
    while pos < bytes.len() {
        let b = bytes[pos];
        if b == b'\\' {
            pos += 1;
            let expected: &[u8] = match bytes[pos] {
                b'"' => {
                    pos += 1;
                    b"\""
                }
                b'\\' => {
                    pos += 1;
                    b"\\"
                }
                b'/' => {
                    pos += 1;
                    b"/"
                }
                b'b' => {
                    pos += 1;
                    b"\x08"
                }
                b'f' => {
                    pos += 1;
                    b"\x0c"
                }
                b'n' => {
                    pos += 1;
                    b"\n"
                }
                b'r' => {
                    pos += 1;
                    b"\r"
                }
                b't' => {
                    pos += 1;
                    b"\t"
                }
                b'u' => {
                    pos += 1;
                    let ch = decode_unicode_escape(bytes, &mut pos, false)?;
                    ch.encode_utf8(&mut utf8_buf).as_bytes()
                }
                _ => unreachable!("scanner already validated escape"),
            };
            if !target_bytes[tpos..].starts_with(expected) {
                return Ok(false);
            }
            tpos += expected.len();
        } else {
            if target_bytes.get(tpos) != Some(&b) {
                return Ok(false);
            }
            tpos += 1;
            pos += 1;
        }
    }
    Ok(tpos == target_bytes.len())
}

fn unescape_json_string(raw_quoted: &str) -> Result<String> {
    let inner = &raw_quoted[1..raw_quoted.len() - 1];
    if !inner.as_bytes().contains(&b'\\') {
        return Ok(inner.to_owned());
    }
    let bytes = inner.as_bytes();
    let mut pos = 0usize;
    let mut out = String::with_capacity(inner.len());
    while pos < bytes.len() {
        let b = bytes[pos];
        if b == b'\\' {
            pos += 1;
            match bytes[pos] {
                b'"' => {
                    out.push('"');
                    pos += 1;
                }
                b'\\' => {
                    out.push('\\');
                    pos += 1;
                }
                b'/' => {
                    out.push('/');
                    pos += 1;
                }
                b'b' => {
                    out.push('\u{0008}');
                    pos += 1;
                }
                b'f' => {
                    out.push('\u{000C}');
                    pos += 1;
                }
                b'n' => {
                    out.push('\n');
                    pos += 1;
                }
                b'r' => {
                    out.push('\r');
                    pos += 1;
                }
                b't' => {
                    out.push('\t');
                    pos += 1;
                }
                b'u' => {
                    pos += 1;
                    let ch = decode_unicode_escape(bytes, &mut pos, false)?;
                    out.push(ch);
                }
                _ => unreachable!("scanner already validated escape"),
            }
        } else {
            let ch = inner[pos..].chars().next().expect("valid UTF-8");
            out.push(ch);
            pos += ch.len_utf8();
        }
    }
    Ok(out)
}

fn decode_unicode_escape(bytes: &[u8], pos: &mut usize, allow_nul: bool) -> Result<char> {
    let first = parse_hex4(bytes, pos)?;
    if first == 0 && !allow_nul {
        return Err(HawDBError::Semantic(
            "unsupported Unicode escape sequence: \\u0000 cannot be converted to text".to_owned(),
        ));
    }
    if (0xD800..=0xDBFF).contains(&first) {
        if bytes.get(*pos) != Some(&b'\\') || bytes.get(*pos + 1) != Some(&b'u') {
            return Err(HawDBError::Semantic(
                "invalid input syntax for type json: unpaired high surrogate".to_owned(),
            ));
        }
        *pos += 2;
        let second = parse_hex4(bytes, pos)?;
        if !(0xDC00..=0xDFFF).contains(&second) {
            return Err(HawDBError::Semantic(
                "invalid input syntax for type json: invalid low surrogate".to_owned(),
            ));
        }
        let code = 0x10000 + (((u32::from(first) - 0xD800) << 10) | (u32::from(second) - 0xDC00));
        return char::from_u32(code).ok_or_else(|| {
            HawDBError::Semantic(
                "invalid input syntax for type json: invalid surrogate pair".to_owned(),
            )
        });
    }
    if (0xDC00..=0xDFFF).contains(&first) {
        return Err(HawDBError::Semantic(
            "invalid input syntax for type json: unpaired low surrogate".to_owned(),
        ));
    }
    char::from_u32(u32::from(first)).ok_or_else(|| {
        HawDBError::Semantic(
            "invalid input syntax for type json: invalid unicode scalar value".to_owned(),
        )
    })
}

fn parse_hex4(bytes: &[u8], pos: &mut usize) -> Result<u16> {
    if *pos + 4 > bytes.len() {
        return Err(HawDBError::Semantic(
            "invalid input syntax for type json: truncated \\uXXXX escape".to_owned(),
        ));
    }
    let mut value = 0u16;
    for _ in 0..4 {
        let digit = match bytes[*pos] {
            b'0'..=b'9' => u16::from(bytes[*pos] - b'0'),
            b'a'..=b'f' => u16::from(bytes[*pos] - b'a' + 10),
            b'A'..=b'F' => u16::from(bytes[*pos] - b'A' + 10),
            _ => {
                return Err(HawDBError::Semantic(
                    "invalid input syntax for type json: non-hexadecimal unicode escape".to_owned(),
                ));
            }
        };
        value = (value << 4) | digit;
        *pos += 1;
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_arrow_and_path_semantics_match_pg18() {
        let doc = r#"{"role":"assistant","empty":null,"arr":[10,"hi\n\u4e2d\ud83d\ude00",null],"a.b":{"c\"d":42},"dup":1,"dup":2}"#;

        // `->` keeps JSON quoting and JSON `null`; `->>` unquotes strings and maps JSON `null` to SQL NULL.
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text("role"),
                false,
            )
            .unwrap(),
            RelationalValue::Text("\"assistant\"".into())
        );
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text("role"),
                true,
            )
            .unwrap(),
            RelationalValue::Text("assistant".into())
        );
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text("empty"),
                false,
            )
            .unwrap(),
            RelationalValue::Text("null".into())
        );
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text("empty"),
                true,
            )
            .unwrap(),
            RelationalValue::Null
        );
        // Literal key with dots (no JSONPath splitting).
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text("a.b"),
                false,
            )
            .unwrap(),
            RelationalValue::Text("{\"c\\\"d\":42}".into())
        );
        // Duplicate keys return last matching entry.
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text("dup"),
                true,
            )
            .unwrap(),
            RelationalValue::Text("2".into())
        );
        // Negative array indexing matches PostgreSQL.
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPathText,
                RelationalValueRef::Text(doc),
                &[
                    RelationalValueRef::Text("arr"),
                    RelationalValueRef::Text("-2"),
                ],
            )
            .unwrap(),
            RelationalValue::Text("hi\n中😀".into())
        );
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPath,
                RelationalValueRef::Text(doc),
                &[
                    RelationalValueRef::Text("arr"),
                    RelationalValueRef::Text("-1"),
                ],
            )
            .unwrap(),
            RelationalValue::Text("null".into())
        );
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPathText,
                RelationalValueRef::Text(doc),
                &[
                    RelationalValueRef::Text("arr"),
                    RelationalValueRef::Text("-1"),
                ],
            )
            .unwrap(),
            RelationalValue::Null
        );
        // Out of bounds / wrong container returns SQL NULL.
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text("[10,20]"),
                RelationalValueRef::BigInt(-3),
                true,
            )
            .unwrap(),
            RelationalValue::Null
        );
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text("[10,20]"),
                RelationalValueRef::Text("0"),
                true,
            )
            .unwrap(),
            RelationalValue::Null
        );
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(r#"{"0":"a"}"#),
                RelationalValueRef::BigInt(0),
                true,
            )
            .unwrap(),
            RelationalValue::Null
        );
        // PostgreSQL json_typeof returns exact PG type labels.
        for (input, expected) in [
            ("{}", "object"),
            ("[]", "array"),
            ("\"s\"", "string"),
            ("123", "number"),
            ("1.5", "number"),
            ("true", "boolean"),
            ("false", "boolean"),
            ("null", "null"),
        ] {
            assert_eq!(
                evaluate_json_function(
                    JsonFunctionKind::Typeof,
                    RelationalValueRef::Text(input),
                    &[],
                )
                .unwrap(),
                RelationalValue::Text(expected.into())
            );
        }
        // PostgreSQL json_array_length counts elements and rejects non-arrays.
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ArrayLength,
                RelationalValueRef::Text("[1,2,3]"),
                &[],
            )
            .unwrap(),
            RelationalValue::BigInt(3)
        );
        let err = evaluate_json_function(
            JsonFunctionKind::ArrayLength,
            RelationalValueRef::Text("{}"),
            &[],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("cannot get array length of a non-array"),
            "{err}"
        );
        let scalar_err = evaluate_json_function(
            JsonFunctionKind::ArrayLength,
            RelationalValueRef::Text("4"),
            &[],
        )
        .unwrap_err();
        assert!(
            scalar_err
                .to_string()
                .contains("cannot get array length of a scalar"),
            "{scalar_err}"
        );
    }

    #[test]
    fn malformed_json_fails_closed() {
        for bad in [
            "",
            "{",
            r#"{"a":1,}"#,
            r#"{"a":01}"#,
            r#"{"a":"\uD800"}"#,
            r#"{"a":1} extra"#,
            "[1,2,]",
        ] {
            assert!(
                evaluate_json_operator(
                    RelationalValueRef::Text(bad),
                    RelationalValueRef::Text("a"),
                    true,
                )
                .is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn pg_array_path_strtoint_and_literal_object_keys() {
        // Positive array path cases matching PostgreSQL 18.0 strtoint:
        // leading C-locale ASCII whitespace and optional '+' / '-' sign.
        for (path, expected) in [
            ("+1", "20"),
            (" 1", "20"),
            ("\t\n\r\x0b\x0c+1", "20"),
            (" -1", "20"),
            (" -2", "10"),
            ("+0", "10"),
        ] {
            assert_eq!(
                evaluate_json_function(
                    JsonFunctionKind::ExtractPathText,
                    RelationalValueRef::Text("[10,20]"),
                    &[RelationalValueRef::Text(path)],
                )
                .unwrap(),
                RelationalValue::Text(expected.into()),
                "array path {path:?}"
            );
        }

        // Negative array path cases: trailing whitespace, space after sign,
        // empty/sign-only, or i32 overflow must return SQL NULL.
        for path in [
            "1 ",
            "+1 ",
            " 1 ",
            "+ 1",
            "- 1",
            "++1",
            "+",
            "-",
            " ",
            "2147483648",
            "-2147483649",
        ] {
            assert_eq!(
                evaluate_json_function(
                    JsonFunctionKind::ExtractPathText,
                    RelationalValueRef::Text("[10,20]"),
                    &[RelationalValueRef::Text(path)],
                )
                .unwrap(),
                RelationalValue::Null,
                "rejected array path {path:?}"
            );
        }

        // Object lookups remain strictly literal without trimming or sign parsing.
        let obj = r#"{"+1":"plus"," 1":"lead","1 ":"trail","1":"plain"}"#;
        for (key, expected) in [
            ("+1", "plus"),
            (" 1", "lead"),
            ("1 ", "trail"),
            ("1", "plain"),
        ] {
            assert_eq!(
                evaluate_json_function(
                    JsonFunctionKind::ExtractPathText,
                    RelationalValueRef::Text(obj),
                    &[RelationalValueRef::Text(key)],
                )
                .unwrap(),
                RelationalValue::Text(expected.into()),
                "literal object key {key:?}"
            );
        }
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPathText,
                RelationalValueRef::Text(r#"{"1":"plain"}"#),
                &[RelationalValueRef::Text("+1")],
            )
            .unwrap(),
            RelationalValue::Null
        );
    }

    #[test]
    fn json_extraction_rejects_unicode_nul_whole_document_while_validation_allows_it() {
        let nul_doc = r#"{"k":"\u0000"}"#;
        let unselected_nul_doc = r#"{"k":1,"other":"\u0000"}"#;

        // Extraction (`->`, `->>`, `json_extract_path`, `json_extract_path_text`)
        // mirrors PG 18.0 get_worker (need_escapes = true), rejecting `\u0000`
        // anywhere in the document including unselected sibling values.
        for (label, result) in [
            (
                "raw ->",
                evaluate_json_operator(
                    RelationalValueRef::Text(nul_doc),
                    RelationalValueRef::Text("k"),
                    false,
                ),
            ),
            (
                "text ->>",
                evaluate_json_operator(
                    RelationalValueRef::Text(nul_doc),
                    RelationalValueRef::Text("k"),
                    true,
                ),
            ),
            (
                "json_extract_path",
                evaluate_json_function(
                    JsonFunctionKind::ExtractPath,
                    RelationalValueRef::Text(nul_doc),
                    &[RelationalValueRef::Text("k")],
                ),
            ),
            (
                "json_extract_path_text",
                evaluate_json_function(
                    JsonFunctionKind::ExtractPathText,
                    RelationalValueRef::Text(nul_doc),
                    &[RelationalValueRef::Text("k")],
                ),
            ),
            (
                "unselected sibling ->>",
                evaluate_json_operator(
                    RelationalValueRef::Text(unselected_nul_doc),
                    RelationalValueRef::Text("k"),
                    true,
                ),
            ),
            (
                "unselected sibling ->",
                evaluate_json_operator(
                    RelationalValueRef::Text(unselected_nul_doc),
                    RelationalValueRef::Text("k"),
                    false,
                ),
            ),
        ] {
            let err = result.unwrap_err();
            assert!(
                err.to_string()
                    .contains("unsupported Unicode escape sequence"),
                "{label}: {err}"
            );
        }

        // Validation-only callers (`json_typeof`, `json_array_length`) do not
        // enable escape conversion (PG 18.0 need_escapes = false).
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::Typeof,
                RelationalValueRef::Text(nul_doc),
                &[],
            )
            .unwrap(),
            RelationalValue::Text("object".into())
        );
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ArrayLength,
                RelationalValueRef::Text(r#"["\u0000"]"#),
                &[],
            )
            .unwrap(),
            RelationalValue::BigInt(1)
        );

        // Positive control: literal backslash followed by `u0000` works for both raw and text extraction.
        let literal_doc = r#"{"k":"\\u0000"}"#;
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(literal_doc),
                RelationalValueRef::Text("k"),
                false,
            )
            .unwrap(),
            RelationalValue::Text(r#""\\u0000""#.into())
        );
        assert_eq!(
            evaluate_json_operator(
                RelationalValueRef::Text(literal_doc),
                RelationalValueRef::Text("k"),
                true,
            )
            .unwrap(),
            RelationalValue::Text(r"\u0000".into())
        );
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPathText,
                RelationalValueRef::Text(literal_doc),
                &[RelationalValueRef::Text("k")],
            )
            .unwrap(),
            RelationalValue::Text(r"\u0000".into())
        );
    }

    #[test]
    fn extract_path_inline_and_heap_fallback_preserve_semantics_and_errors() {
        // Depth 0 (empty path) returns root verbatim.
        let doc = r#"{"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":{"i":"deep"}}}}}}}}}"#;
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPath,
                RelationalValueRef::Text(doc),
                &[],
            )
            .unwrap(),
            RelationalValue::Text(doc.into())
        );
        // Depth 8 hits exact inline ceiling.
        let path8 = [
            RelationalValueRef::Text("a"),
            RelationalValueRef::Text("b"),
            RelationalValueRef::Text("c"),
            RelationalValueRef::Text("d"),
            RelationalValueRef::Text("e"),
            RelationalValueRef::Text("f"),
            RelationalValueRef::Text("g"),
            RelationalValueRef::Text("h"),
        ];
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPath,
                RelationalValueRef::Text(doc),
                &path8,
            )
            .unwrap(),
            RelationalValue::Text(r#"{"i":"deep"}"#.into())
        );
        // Depth 9 exercises heap Vec fallback for both ExtractPath and ExtractPathText.
        let path9 = [
            RelationalValueRef::Text("a"),
            RelationalValueRef::Text("b"),
            RelationalValueRef::Text("c"),
            RelationalValueRef::Text("d"),
            RelationalValueRef::Text("e"),
            RelationalValueRef::Text("f"),
            RelationalValueRef::Text("g"),
            RelationalValueRef::Text("h"),
            RelationalValueRef::Text("i"),
        ];
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPathText,
                RelationalValueRef::Text(doc),
                &path9,
            )
            .unwrap(),
            RelationalValue::Text("deep".into())
        );
        // NULL element before an invalid type short-circuits to NULL (left-to-right parity).
        assert_eq!(
            evaluate_json_function(
                JsonFunctionKind::ExtractPath,
                RelationalValueRef::Text(doc),
                &[RelationalValueRef::Null, RelationalValueRef::BigInt(1)],
            )
            .unwrap(),
            RelationalValue::Null
        );
        // Non-TEXT element yields Semantic error on both inline and heap paths.
        let err = evaluate_json_function(
            JsonFunctionKind::ExtractPath,
            RelationalValueRef::Text(doc),
            &[RelationalValueRef::BigInt(1)],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requires TEXT path elements"));
        let mut bad9 = path9;
        bad9[8] = RelationalValueRef::BigInt(1);
        let err = evaluate_json_function(
            JsonFunctionKind::ExtractPath,
            RelationalValueRef::Text(doc),
            &bad9,
        )
        .unwrap_err();
        assert!(err.to_string().contains("requires TEXT path elements"));
        // Overflow element yields canonical Execution error.
        let overflow =
            RelationalValueRef::Overflow(hawdb_storage::relational::RelationalOverflowRef {
                digest: "00".repeat(32).parse().unwrap(),
                scalar_type: hawdb_storage::relational::RelationalScalarType::Text,
                compressed_bytes: 64,
                uncompressed_bytes: 256,
            });
        let err = evaluate_json_function(
            JsonFunctionKind::ExtractPathText,
            RelationalValueRef::Text(doc),
            &[overflow],
        )
        .unwrap_err();
        assert!(err
            .to_string()
            .contains("reached an overflow path element without hydration"));
    }

    #[test]
    fn negative_array_ring_and_streaming_escaped_key_match_reference() {
        let arr_12 = "[0,1,2,3,4,5,6,7,8,9,10,11]";
        for (idx, expected) in [
            (-1i64, RelationalValue::Text("11".into())),
            (-2, RelationalValue::Text("10".into())),
            (-8, RelationalValue::Text("4".into())),
            (-9, RelationalValue::Text("3".into())),
            (-12, RelationalValue::Text("0".into())),
            (-13, RelationalValue::Null),
            (-1_000_000_000, RelationalValue::Null),
            (i64::MIN, RelationalValue::Null),
        ] {
            let got = evaluate_json_operator(
                RelationalValueRef::Text(arr_12),
                RelationalValueRef::BigInt(idx),
                false,
            )
            .unwrap();
            assert_eq!(got, expected, "idx={idx}");
        }
        // Negative index on small array (including huge negative and i64::MIN).
        for idx in [-1i64, -2, -3, -9, -1_000_000_000, i64::MIN] {
            let got = evaluate_json_operator(
                RelationalValueRef::Text("[10,20]"),
                RelationalValueRef::BigInt(idx),
                true,
            )
            .unwrap();
            let expected = match idx {
                -1 => RelationalValue::Text("20".into()),
                -2 => RelationalValue::Text("10".into()),
                _ => RelationalValue::Null,
            };
            assert_eq!(got, expected, "small array idx={idx}");
        }
        // Escaped object keys: all simple escapes, BMP \uXXXX, UTF-16 surrogate pair,
        // duplicate keys (last wins), mismatch early exit, and \u0000 rejection.
        let doc = concat!(
            "{",
            "\"a\\\"b\\\\c\\/d\\b\\f\\n\\r\\t\":1,",
            "\"a\\\"b\\\\c\\/d\\b\\f\\n\\r\\t\":2,",
            "\"\\u00e9\":3,",
            "\"\\uD83D\\uDE00\":4,",
            "\"caf\\u00e9-\\u4e2d\":5",
            "}"
        );
        for (key, expected) in [
            ("a\"b\\c/d\u{0008}\u{000C}\n\r\t", "2"),
            ("é", "3"),
            ("😀", "4"),
            ("café-中", "5"),
        ] {
            let got = evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text(key),
                true,
            )
            .unwrap();
            assert_eq!(got, RelationalValue::Text(expected.into()), "key={key:?}");
        }
        for miss in ["a\"b\\c/d\u{0008}\u{000C}\n\r\tx", "éx", "😀x", "absent"] {
            let got = evaluate_json_operator(
                RelationalValueRef::Text(doc),
                RelationalValueRef::Text(miss),
                true,
            )
            .unwrap();
            assert_eq!(got, RelationalValue::Null, "miss={miss:?}");
        }
        // \u0000 in key or value is still rejected even when looking up another key.
        let nul_err = evaluate_json_operator(
            RelationalValueRef::Text("{\"k\\u0000\":1,\"ok\":2}"),
            RelationalValueRef::Text("ok"),
            true,
        )
        .unwrap_err();
        assert!(nul_err.to_string().contains("\\u0000"));
        // Invalid \u0000 directly inside json_string_equals also fails closed.
        let err = json_string_equals("\"\\u0000\"", "a").unwrap_err();
        assert!(err.to_string().contains("\\u0000"));
    }
}
