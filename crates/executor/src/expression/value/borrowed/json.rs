// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

const MAX_JSON_INPUT_BYTES: usize = 1024 * 1024;
const MAX_JSON_DEPTH: usize = 128;
const INLINE_PATH_SEGMENTS: usize = 8;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Selection {
    Scalar,
    NullableScalar,
    String,
}

#[derive(Clone, Copy)]
enum SelectedSpan {
    Null,
    Bool(bool),
    Number {
        start: usize,
        end: usize,
    },
    String {
        start: usize,
        end: usize,
        has_escape: bool,
    },
    NonScalar,
}

pub(super) fn select<'a>(
    input: &Value,
    path: &str,
    selection: Selection,
    null_on_error: bool,
    account: Option<&QueryMemoryAccount>,
) -> Result<ProjectedValue<'a>> {
    let function = match (selection, null_on_error) {
        (Selection::String, false) => "JSON_STRING",
        (Selection::String, true) => "TRY_JSON_STRING",
        (_, false) => "JSON_VALUE",
        (_, true) => "TRY_JSON_VALUE",
    };
    let json = match input {
        Value::Null => return Ok(ProjectedValue::scalar(Value::Null)),
        Value::String(json) => json,
        value if null_on_error => {
            let _ = value;
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        value => {
            return Err(HawDBError::Execution(format!(
                "{function} requires a string document, got {:?}",
                description(value, account)
            )));
        }
    };
    if json.len() > MAX_JSON_INPUT_BYTES {
        if null_on_error {
            return Ok(ProjectedValue::scalar(Value::Null));
        }
        return Err(HawDBError::Execution(format!(
            "{function} document exceeds its 1 MiB input limit"
        )));
    }
    // Small JSON fields can expand far beyond their source bytes in the DOM.
    // Memory reservation and cancellation errors must always propagate, even
    // for TRY_JSON_STRING / TRY_JSON_VALUE (#2012).
    let _parse_memory = account
        .map(|account| account.reserve(json.len().saturating_mul(64)))
        .transpose()?;

    let trimmed = path.trim_start_matches("$.");
    let mut inline_segments = [""; INLINE_PATH_SEGMENTS];
    let mut heap_segments: Vec<&str> = Vec::new();
    let mut seg_count = 0usize;
    for segment in trimmed.split('.') {
        if seg_count < INLINE_PATH_SEGMENTS {
            inline_segments[seg_count] = segment;
        } else {
            if heap_segments.is_empty() {
                heap_segments.extend_from_slice(&inline_segments);
            }
            heap_segments.push(segment);
        }
        seg_count += 1;
    }
    let segments = if heap_segments.is_empty() {
        &inline_segments[..seg_count]
    } else {
        heap_segments.as_slice()
    };

    let selected = match extract_streaming(json, segments) {
        Ok(selected) => selected,
        Err(message) => {
            let error =
                HawDBError::Execution(format!("{function} document is invalid JSON: {message}"));
            if null_on_error && !matches!(error, HawDBError::RuntimeTaskStopped(_)) {
                return Ok(ProjectedValue::scalar(Value::Null));
            }
            return Err(error);
        }
    };

    if selection == Selection::String && !matches!(selected, Some(SelectedSpan::String { .. })) {
        return Ok(ProjectedValue::scalar(Value::Null));
    }
    match selected {
        None | Some(SelectedSpan::Null) => Ok(ProjectedValue::scalar(Value::Null)),
        Some(SelectedSpan::Bool(value)) => Ok(ProjectedValue::scalar(Value::Bool(value))),
        Some(SelectedSpan::Number { start, end }) => {
            let value: serde_json::Number = match serde_json::from_str(&json[start..end]) {
                Ok(number) => number,
                Err(error) => {
                    if null_on_error {
                        return Ok(ProjectedValue::scalar(Value::Null));
                    }
                    return Err(HawDBError::Execution(format!(
                        "{function} document is invalid JSON: {error}"
                    )));
                }
            };
            if let Some(integer) = value.as_i64() {
                Ok(ProjectedValue::scalar(Value::Int(integer)))
            } else if value.as_u64().is_some() {
                if null_on_error {
                    Ok(ProjectedValue::scalar(Value::Null))
                } else {
                    Err(HawDBError::Execution(format!(
                        "{function} integer exceeds signed 64-bit range"
                    )))
                }
            } else if let Some(float) = value.as_f64() {
                Ok(ProjectedValue::scalar(Value::Float(float)))
            } else if null_on_error {
                Ok(ProjectedValue::scalar(Value::Null))
            } else {
                Err(HawDBError::Execution(format!(
                    "{function} number cannot be represented"
                )))
            }
        }
        Some(SelectedSpan::String {
            start,
            end,
            has_escape,
        }) => {
            if !has_escape {
                let raw = &json[start..end];
                allocated(
                    std::mem::size_of::<Value>().saturating_add(raw.len()),
                    account,
                    || Value::String(raw.to_owned()),
                )
            } else {
                let decoded: String = match serde_json::from_str(&json[start - 1..end + 1]) {
                    Ok(decoded) => decoded,
                    Err(error) => {
                        if null_on_error {
                            return Ok(ProjectedValue::scalar(Value::Null));
                        }
                        return Err(HawDBError::Execution(format!(
                            "{function} document is invalid JSON: {error}"
                        )));
                    }
                };
                let bytes = std::mem::size_of::<Value>().saturating_add(decoded.len());
                allocated(bytes, account, || Value::String(decoded))
            }
        }
        Some(SelectedSpan::NonScalar)
            if selection == Selection::NullableScalar || null_on_error =>
        {
            Ok(ProjectedValue::scalar(Value::Null))
        }
        Some(SelectedSpan::NonScalar) => Err(HawDBError::Execution(format!(
            "{function} selected value is not scalar"
        ))),
    }
}

struct JsonScanner<'a> {
    json: &'a str,
    bytes: &'a [u8],
    segments: &'a [&'a str],
    pos: usize,
    selected: Option<SelectedSpan>,
}

/// Validates an entire RFC 8259 JSON document in a single streaming pass while
/// extracting the final value (last-key-wins on duplicate object keys) at
/// `segments`. Allocates zero DOM nodes or intermediate strings for skipped
/// branches (only decoding an object key when it contains a backslash escape).
fn extract_streaming(
    json: &str,
    segments: &[&str],
) -> std::result::Result<Option<SelectedSpan>, &'static str> {
    let mut scanner = JsonScanner {
        json,
        bytes: json.as_bytes(),
        segments,
        pos: 0,
        selected: None,
    };
    skip_ws(scanner.bytes, &mut scanner.pos);
    if scanner.pos >= scanner.bytes.len() {
        return Err("EOF while parsing a value");
    }
    scanner.parse_value(0, true, 0)?;
    skip_ws(scanner.bytes, &mut scanner.pos);
    if scanner.pos != scanner.bytes.len() {
        return Err("trailing characters");
    }
    Ok(scanner.selected)
}

#[inline]
fn skip_ws(bytes: &[u8], pos: &mut usize) {
    while *pos < bytes.len() {
        match bytes[*pos] {
            b' ' | b'\t' | b'\r' | b'\n' => *pos += 1,
            _ => break,
        }
    }
}

impl JsonScanner<'_> {
    fn parse_value(
        &mut self,
        segment_index: usize,
        matching: bool,
        depth: usize,
    ) -> std::result::Result<(), &'static str> {
        skip_ws(self.bytes, &mut self.pos);
        let Some(&byte) = self.bytes.get(self.pos) else {
            return Err("EOF while parsing a value");
        };
        let capture = matching && segment_index == self.segments.len();
        match byte {
            b'{' => {
                if depth >= MAX_JSON_DEPTH {
                    return Err("recursion limit exceeded");
                }
                if capture {
                    self.selected = Some(SelectedSpan::NonScalar);
                }
                self.pos += 1;
                skip_ws(self.bytes, &mut self.pos);
                if self.bytes.get(self.pos) == Some(&b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                let descend = matching && segment_index < self.segments.len();
                let target_key = descend.then(|| self.segments[segment_index]);
                loop {
                    skip_ws(self.bytes, &mut self.pos);
                    let (k_start, k_end, k_escaped) = parse_string(self.bytes, &mut self.pos)?;
                    skip_ws(self.bytes, &mut self.pos);
                    if self.bytes.get(self.pos) != Some(&b':') {
                        return Err("expected ':' after object key");
                    }
                    self.pos += 1;
                    let key_matches = match target_key {
                        None => false,
                        Some(target) if !k_escaped => &self.json[k_start..k_end] == target,
                        Some(target) => {
                            let decoded: String =
                                serde_json::from_str(&self.json[k_start - 1..k_end + 1])
                                    .map_err(|_| "invalid escape in object key")?;
                            decoded == target
                        }
                    };
                    if key_matches {
                        // Last-key-wins on duplicate keys: clear any prior match
                        // under this path segment before parsing the replacement.
                        self.selected = None;
                        self.parse_value(segment_index + 1, true, depth + 1)?;
                    } else {
                        self.parse_value(segment_index, false, depth + 1)?;
                    }
                    skip_ws(self.bytes, &mut self.pos);
                    match self.bytes.get(self.pos) {
                        Some(&b',') => self.pos += 1,
                        Some(&b'}') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err("expected ',' or '}' in object"),
                    }
                }
            }
            b'[' => {
                if depth >= MAX_JSON_DEPTH {
                    return Err("recursion limit exceeded");
                }
                if capture {
                    self.selected = Some(SelectedSpan::NonScalar);
                }
                self.pos += 1;
                skip_ws(self.bytes, &mut self.pos);
                if self.bytes.get(self.pos) == Some(&b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    self.parse_value(segment_index, false, depth + 1)?;
                    skip_ws(self.bytes, &mut self.pos);
                    match self.bytes.get(self.pos) {
                        Some(&b',') => self.pos += 1,
                        Some(&b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        _ => return Err("expected ',' or ']' in array"),
                    }
                }
            }
            b'"' => {
                let (start, end, has_escape) = parse_string(self.bytes, &mut self.pos)?;
                if capture {
                    self.selected = Some(SelectedSpan::String {
                        start,
                        end,
                        has_escape,
                    });
                }
                Ok(())
            }
            b't' => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"true") {
                    self.pos += 4;
                    if capture {
                        self.selected = Some(SelectedSpan::Bool(true));
                    }
                    Ok(())
                } else {
                    Err("expected 'true'")
                }
            }
            b'f' => {
                if self.bytes.get(self.pos..self.pos + 5) == Some(b"false") {
                    self.pos += 5;
                    if capture {
                        self.selected = Some(SelectedSpan::Bool(false));
                    }
                    Ok(())
                } else {
                    Err("expected 'false'")
                }
            }
            b'n' => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
                    self.pos += 4;
                    if capture {
                        self.selected = Some(SelectedSpan::Null);
                    }
                    Ok(())
                } else {
                    Err("expected 'null'")
                }
            }
            b'-' | b'0'..=b'9' => {
                let (start, end, needs_range_check) = parse_number(self.bytes, &mut self.pos)?;
                if needs_range_check
                    && serde_json::from_str::<serde_json::Number>(&self.json[start..end]).is_err()
                {
                    return Err("number out of range");
                }
                if capture {
                    self.selected = Some(SelectedSpan::Number { start, end });
                }
                Ok(())
            }
            _ => Err("unexpected character"),
        }
    }
}

fn parse_string(
    bytes: &[u8],
    pos: &mut usize,
) -> std::result::Result<(usize, usize, bool), &'static str> {
    if bytes.get(*pos) != Some(&b'"') {
        return Err("expected string");
    }
    *pos += 1;
    let start = *pos;
    let mut has_escape = false;
    while *pos < bytes.len() {
        let byte = bytes[*pos];
        if byte == b'"' {
            let end = *pos;
            *pos += 1;
            return Ok((start, end, has_escape));
        }
        if byte < 0x20 {
            return Err("control character in string");
        }
        if byte == b'\\' {
            has_escape = true;
            *pos += 1;
            let Some(&esc) = bytes.get(*pos) else {
                return Err("EOF while parsing string");
            };
            match esc {
                b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => *pos += 1,
                b'u' => {
                    *pos += 1;
                    let code = parse_hex4(bytes, pos)?;
                    if (0xDC00..=0xDFFF).contains(&code) {
                        return Err("lone leading surrogate in hex escape");
                    }
                    if (0xD800..=0xDBFF).contains(&code) {
                        if bytes.get(*pos) != Some(&b'\\') || bytes.get(*pos + 1) != Some(&b'u') {
                            return Err("unexpected end of hex escape");
                        }
                        *pos += 2;
                        let low = parse_hex4(bytes, pos)?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err("invalid trailing surrogate in hex escape");
                        }
                    }
                }
                _ => return Err("invalid escape"),
            }
        } else {
            *pos += 1;
        }
    }
    Err("EOF while parsing string")
}

fn parse_hex4(bytes: &[u8], pos: &mut usize) -> std::result::Result<u16, &'static str> {
    let mut value = 0u16;
    for _ in 0..4 {
        let Some(&b) = bytes.get(*pos) else {
            return Err("EOF while parsing hex escape");
        };
        let digit = match b {
            b'0'..=b'9' => u16::from(b - b'0'),
            b'a'..=b'f' => u16::from(b - b'a' + 10),
            b'A'..=b'F' => u16::from(b - b'A' + 10),
            _ => return Err("invalid hex digit"),
        };
        value = (value << 4) | digit;
        *pos += 1;
    }
    Ok(value)
}

fn parse_number(
    bytes: &[u8],
    pos: &mut usize,
) -> std::result::Result<(usize, usize, bool), &'static str> {
    let start = *pos;
    if bytes.get(*pos) == Some(&b'-') {
        *pos += 1;
    }
    let int_start = *pos;
    match bytes.get(*pos) {
        Some(&b'0') => *pos += 1,
        Some(b'1'..=b'9') => {
            *pos += 1;
            while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
                *pos += 1;
            }
        }
        _ => return Err("invalid number"),
    }
    let int_digits = *pos - int_start;
    if bytes.get(*pos) == Some(&b'.') {
        *pos += 1;
        if !matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            return Err("invalid fraction in number");
        }
        while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
        }
    }
    let mut has_exponent = false;
    if matches!(bytes.get(*pos), Some(b'e' | b'E')) {
        has_exponent = true;
        *pos += 1;
        if matches!(bytes.get(*pos), Some(b'+' | b'-')) {
            *pos += 1;
        }
        if !matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            return Err("invalid exponent in number");
        }
        while matches!(bytes.get(*pos), Some(b'0'..=b'9')) {
            *pos += 1;
        }
    }
    Ok((start, *pos, has_exponent || int_digits >= 309))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use std::num::NonZeroUsize;

    #[test]
    fn streaming_json_select_matches_dom_semantics_without_dom_allocations() {
        let eval = |doc: &str, path: &str, selection: Selection, null_on_error: bool| {
            select(
                &Value::String(doc.to_owned()),
                path,
                selection,
                null_on_error,
                None,
            )
            .map(ProjectedValue::into_owned)
        };

        // Nested extraction and missing paths.
        let doc = r#"{"pad":[1,{"x":"skip"},true,null],"a":{"b":{"c":42,"s":"ok\n\"q\"","u":"\u0065\uD83D\uDE00"}}}"#;
        assert_eq!(
            eval(doc, "$.a.b.c", Selection::Scalar, false).unwrap(),
            Value::Int(42)
        );
        assert_eq!(
            eval(doc, "$.a.b.s", Selection::String, false).unwrap(),
            Value::String("ok\n\"q\"".to_owned())
        );
        assert_eq!(
            eval(doc, "$.a.b.u", Selection::String, false).unwrap(),
            Value::String("e\u{1F600}".to_owned())
        );
        assert_eq!(
            eval(doc, "$.a.b.c", Selection::String, false).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(doc, "$.missing.x", Selection::Scalar, false).unwrap(),
            Value::Null
        );

        // Escaped object key lookup.
        assert_eq!(
            eval(r#"{"\u0061":{"b":7}}"#, "$.a.b", Selection::Scalar, false).unwrap(),
            Value::Int(7)
        );

        // Duplicate keys: last-key-wins (including nested overwrite & type change).
        assert_eq!(
            eval(
                r#"{"a":{"b":1},"a":{"b":2}}"#,
                "$.a.b",
                Selection::Scalar,
                false
            )
            .unwrap(),
            Value::Int(2)
        );
        assert_eq!(
            eval(
                r#"{"a":{"b":1},"a":{"c":2}}"#,
                "$.a.b",
                Selection::Scalar,
                false
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(
                r#"{"a":{"b":"ok"},"a":{"b":123}}"#,
                "$.a.b",
                Selection::String,
                false
            )
            .unwrap(),
            Value::Null
        );
        assert!(
            eval(r#"{"a":1,"a":{"k":2}}"#, "$.a", Selection::Scalar, false)
                .expect_err("later non-scalar duplicate must fail")
                .to_string()
                .contains("not scalar")
        );

        // Repeated "$." prefix & empty path match trim_start_matches("$.") semantics.
        assert_eq!(
            eval(r#"{"a":9}"#, "$.$.a", Selection::Scalar, false).unwrap(),
            Value::Int(9)
        );
        assert_eq!(
            eval(r#"{"":5}"#, "", Selection::Scalar, false).unwrap(),
            Value::Int(5)
        );

        // Invalid trailing bytes, lone surrogate, unescaped control, out-of-range skipped numbers
        // (both exponent and >=309-digit integer forms).
        let huge_int_doc = format!(r#"{{"a":1,"b":{}}}"#, "9".repeat(310));
        for bad in [
            r#"{"a":1} trailing"#,
            r#"{"a":1,"b":"\uD800"}"#,
            "{\"a\":1,\"b\":\"\n\"}",
            r#"{"a":1,"b":1e500}"#,
            r#"{"a":1e500,"a":1}"#,
            huge_int_doc.as_str(),
            r#"{"a":{"nested":1}} garbage"#,
        ] {
            let err = eval(bad, "$.a", Selection::Scalar, false)
                .expect_err("invalid JSON must fail")
                .to_string();
            assert!(err.contains("invalid JSON"), "{bad}: {err}");
            assert_eq!(
                eval(bad, "$.a", Selection::Scalar, true).unwrap(),
                Value::Null
            );
        }
        // Overflowing number on the selected path must still reject in JSON_STRING
        // (before Selection::String filters out non-strings).
        let str_overflow = eval(r#"{"a":1e500}"#, "$.a", Selection::String, false)
            .expect_err("JSON_STRING on invalid overflowing number must fail")
            .to_string();
        assert!(str_overflow.contains("invalid JSON"), "{str_overflow}");
        assert_eq!(
            eval(r#"{"a":1e500}"#, "$.a", Selection::String, true).unwrap(),
            Value::Null
        );

        // u64 > i64::MAX and non-scalar checks.
        let u64_err = eval(
            r#"{"a":18446744073709551615}"#,
            "$.a",
            Selection::Scalar,
            false,
        )
        .expect_err("u64 overflow must fail")
        .to_string();
        assert!(u64_err.contains("signed 64-bit range"), "{u64_err}");
        assert_eq!(
            eval(
                r#"{"a":18446744073709551615}"#,
                "$.a",
                Selection::Scalar,
                true
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(r#"{"a":[1,2]}"#, "$.a", Selection::NullableScalar, false).unwrap(),
            Value::Null
        );

        // Recursion limit matches serde_json (128).
        let deep = format!("{}{}", "[".repeat(129), "]".repeat(129));
        assert!(eval(&deep, "$.a", Selection::Scalar, false)
            .expect_err("depth > 128 must fail")
            .to_string()
            .contains("invalid JSON"));

        // #2012: memory admission refusal still fires even for TRY_JSON_VALUE.
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1024).unwrap());
        let account = ledger.account(
            QueryMemoryClass::PipelineBatch,
            "json",
            NonZeroUsize::new(1024).unwrap(),
        );
        let mem_err = select(
            &Value::String(r#"{"value":"limited"}"#.to_owned()),
            "$.value",
            Selection::NullableScalar,
            true,
            Some(&account),
        )
        .err()
        .expect("oversized reservation must fail");
        assert!(matches!(mem_err, HawDBError::ResourceBudgetExceeded(_)));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
