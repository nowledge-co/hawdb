// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Text scalars shared by query frontends. Callers admit each output increment
//! before allocation; regex compilation retains the regex crate's size limit.

use crate::{HawDBError, Result, ValidatedRegex, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StringFunction {
    Trim,
    RegexpReplace,
    Substring,
}

impl StringFunction {
    pub fn from_function_name(name: &str) -> Option<Self> {
        [Self::Trim, Self::RegexpReplace, Self::Substring]
            .into_iter()
            .find(|f| name.eq_ignore_ascii_case(f.function_name()))
    }

    pub const fn function_name(self) -> &'static str {
        match self {
            Self::Trim => "trim",
            Self::RegexpReplace => "regexp_replace",
            Self::Substring => "substring",
        }
    }

    pub const fn arity(self) -> (usize, usize) {
        match self {
            Self::Trim => (1, 1),
            Self::RegexpReplace => (3, 4),
            Self::Substring => (2, 3),
        }
    }

    /// Replacement supports first-match/default or global (`g`) replacement,
    /// literal text, `\1`..`\9`, `\&` (whole match) and `\\`.
    /// Unsupported flags/escapes fail explicitly. NULL arguments propagate.
    pub fn apply(self, values: &[&Value], admit: impl FnMut(usize) -> Result<()>) -> Result<Value> {
        self.apply_prepared(values, None, admit)
    }

    /// Evaluate using a validated, execution-owned invariant pattern when bound.
    #[doc(hidden)]
    pub fn apply_prepared(
        self,
        values: &[&Value],
        pattern: Option<&ValidatedRegex>,
        mut admit: impl FnMut(usize) -> Result<()>,
    ) -> Result<Value> {
        let (min, max) = self.arity();
        if !(min..=max).contains(&values.len()) {
            return Err(HawDBError::Execution(format!(
                "{}() expects {min}..={max} arguments",
                self.function_name()
            )));
        }
        if values.iter().any(|v| matches!(v, Value::Null)) {
            return Ok(Value::Null);
        }
        if self == Self::Substring {
            let Value::String(text) = values[0] else {
                return Err(HawDBError::Execution(
                    "substring() requires a string first argument".into(),
                ));
            };
            let Value::Int(start) = *values[1] else {
                return Err(HawDBError::Execution(
                    "substring() requires an integer start index".into(),
                ));
            };
            if start < 0 {
                return Err(HawDBError::Execution(
                    "substring() start index must be non-negative".into(),
                ));
            }
            let length = match values.get(2) {
                Some(Value::Int(length)) => {
                    if *length < 0 {
                        return Err(HawDBError::Execution(
                            "substring() length must be non-negative".into(),
                        ));
                    }
                    Some(*length)
                }
                Some(_) => {
                    return Err(HawDBError::Execution(
                        "substring() requires an integer length".into(),
                    ))
                }
                None => None,
            };
            if length == Some(0) {
                return Ok(Value::String(String::new()));
            }
            let start_usize = usize::try_from(start).unwrap_or(usize::MAX);
            let bytes = text.as_bytes();
            if start_usize >= bytes.len() {
                return Ok(Value::String(String::new()));
            }
            // Check ASCII only over the needed byte prefix (`0..start` for unbounded
            // suffix, `0..min(start + len, bytes.len())` for bounded slice) so short
            // prefix reads on large strings stay O(start + len) instead of scanning
            // the full string. Every byte before `prefix_end` being < 0x80 guarantees
            // both `start_usize` and `prefix_end` are valid UTF-8 char boundaries.
            let prefix_end = match length {
                None => start_usize,
                Some(len) => {
                    let len_usize = usize::try_from(len).unwrap_or(usize::MAX);
                    start_usize.saturating_add(len_usize).min(bytes.len())
                }
            };
            let slice = if bytes[..prefix_end].is_ascii() {
                match length {
                    None => &text[start_usize..],
                    Some(_) => &text[start_usize..prefix_end],
                }
            } else {
                let Some((start_byte, _)) = text.char_indices().nth(start_usize) else {
                    return Ok(Value::String(String::new()));
                };
                let rest = &text[start_byte..];
                match length {
                    None => rest,
                    Some(len) => {
                        let len_usize = usize::try_from(len).unwrap_or(usize::MAX);
                        match rest.char_indices().nth(len_usize) {
                            Some((end_rel, _)) => &rest[..end_rel],
                            None => rest,
                        }
                    }
                }
            };
            admit(slice.len())?;
            return Ok(Value::String(slice.to_owned()));
        }
        let mut string_args = [""; 4];
        debug_assert!(values.len() <= string_args.len());
        for (slot, value) in string_args.iter_mut().zip(values) {
            match value {
                Value::String(text) => *slot = text.as_str(),
                _ => {
                    return Err(HawDBError::Execution(format!(
                        "{}() requires string arguments",
                        self.function_name()
                    )));
                }
            }
        }
        let values = &string_args[..values.len()];
        if self == Self::Trim {
            let value = values[0].trim();
            admit(value.len())?;
            return Ok(Value::String(value.to_owned()));
        }
        let global = match values.get(3).copied().unwrap_or("") {
            "" => false,
            "g" => true,
            _ => {
                return Err(HawDBError::Execution(
                    "regexp_replace() supports only the 'g' flag".into(),
                ))
            }
        };
        let mut escapes = values[2].chars();
        while let Some(ch) = escapes.next() {
            if ch == '\\' && !matches!(escapes.next(), Some('\\' | '&' | '1'..='9')) {
                return Err(HawDBError::Execution(
                    "regexp_replace() unsupported replacement escape".into(),
                ));
            }
        }
        let dynamic;
        let pattern = match pattern {
            Some(pattern) if pattern.as_str() == values[1] => pattern,
            Some(_) => {
                return Err(HawDBError::Execution(
                    "regexp_replace() prepared pattern does not match its argument".into(),
                ))
            }
            None => {
                dynamic = ValidatedRegex::new(values[1]).map_err(|error| match error {
                    HawDBError::Semantic(message) => HawDBError::Execution(message),
                    error => error,
                })?;
                &dynamic
            }
        };
        pattern.with_compiled(|regex| {
            // Admit each measured piece before allocating the final buffer.
            // Early refusal also bounds replacement-expansion work. One exact
            // allocation avoids both spare capacity and repeated prefix copies.
            let mut bytes = 0usize;
            replacement_pieces(regex, values[0], values[2], global, |piece| {
                admit(piece.len())?;
                bytes = bytes.checked_add(piece.len()).ok_or_else(|| {
                    HawDBError::Execution("regexp_replace() output size overflow".into())
                })?;
                Ok(())
            })?;
            let mut output = String::new();
            output.try_reserve_exact(bytes).map_err(|_| {
                HawDBError::Execution("regexp_replace() output allocation failed".into())
            })?;
            replacement_pieces(regex, values[0], values[2], global, |piece| {
                output.push_str(piece);
                Ok(())
            })?;
            Ok(Value::String(output))
        })
    }
}

/// Visit borrowed output slices without allocating per match. Replacement
/// escapes were validated once before either the sizing or emission pass.
fn replacement_pieces(
    regex: &regex::Regex,
    input: &str,
    replacement: &str,
    global: bool,
    mut append: impl FnMut(&str) -> Result<()>,
) -> Result<()> {
    let mut cursor = 0;
    for captures in regex.captures_iter(input) {
        let found = captures.get(0).expect("regex capture zero always exists");
        append(&input[cursor..found.start()])?;
        let mut escaped = replacement.char_indices();
        let mut literal_start = 0;
        while let Some((index, ch)) = escaped.next() {
            if ch != '\\' {
                continue;
            }
            append(&replacement[literal_start..index])?;
            let (offset, escape) = escaped.next().expect("replacement escapes were validated");
            match escape {
                '\\' => append("\\")?,
                '&' => append(found.as_str())?,
                '1'..='9' => {
                    if let Some(group) = captures.get((escape as u8 - b'0') as usize) {
                        append(group.as_str())?;
                    }
                }
                _ => unreachable!("replacement escapes were validated"),
            }
            literal_start = offset + escape.len_utf8();
        }
        append(&replacement[literal_start..])?;
        cursor = found.end();
        if !global {
            break;
        }
    }
    append(&input[cursor..])
}

impl crate::RetainedHeapBytes for StringFunction {
    fn retained_heap_bytes(&self) -> Option<usize> {
        Some(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replace(input: &str, pattern: &str, replacement: &str, flags: &str) -> Result<Value> {
        let values = [input, pattern, replacement, flags].map(|v| Value::String(v.into()));
        StringFunction::RegexpReplace.apply(&values.iter().collect::<Vec<_>>(), |_| Ok(()))
    }

    #[test]
    fn regexp_replace_keeps_unicode_captures_literal_dollars_and_empty_matches() {
        assert_eq!(
            replace("α-42 β-7", r"(\p{L})-(\d+)", r"\2:\1:$1:\&:\\", "g").unwrap(),
            Value::String("42:α:$1:α-42:\\ 7:β:$1:β-7:\\".into())
        );
        assert_eq!(
            replace("αβ", "", "-", "g").unwrap(),
            Value::String("-α-β-".into())
        );
        assert_eq!(
            replace("a a", "a", "b", "").unwrap(),
            Value::String("b a".into())
        );
    }

    #[test]
    fn invalid_replacement_is_rejected_even_without_a_match() {
        assert!(replace("unmatched", "x", r"\q", "g").is_err());
        assert!(replace("unmatched", "x", "\\", "g").is_err());
    }

    #[test]
    fn output_is_admitted_before_each_allocation_and_refusal_is_terminal() {
        let values = [
            Value::String("aa".into()),
            Value::String("a".into()),
            Value::String("expanded".into()),
            Value::String("g".into()),
        ];
        let mut admitted = 0;
        let result =
            StringFunction::RegexpReplace.apply(&values.iter().collect::<Vec<_>>(), |bytes| {
                admitted += bytes;
                if admitted > 8 {
                    Err(HawDBError::Execution("test output budget exhausted".into()))
                } else {
                    Ok(())
                }
            });
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("test output budget exhausted"));
        assert_eq!(admitted, 16);
    }

    #[test]
    fn substring_uses_unicode_char_offsets_propagates_null_and_rejects_invalid_args() {
        let call = |args: Vec<Value>| -> Result<Value> {
            let refs = args.iter().collect::<Vec<_>>();
            StringFunction::Substring.apply(&refs, |_| Ok(()))
        };
        assert_eq!(
            call(vec![
                Value::String("hello".into()),
                Value::Int(1),
                Value::Int(3)
            ])
            .unwrap(),
            Value::String("ell".into())
        );
        assert_eq!(
            call(vec![Value::String("hello".into()), Value::Int(2)]).unwrap(),
            Value::String("llo".into())
        );
        // Multi-byte Unicode scalar values (CJK, Greek, 4-byte emoji).
        assert_eq!(
            call(vec![
                Value::String("你好世界".into()),
                Value::Int(1),
                Value::Int(2)
            ])
            .unwrap(),
            Value::String("好世".into())
        );
        assert_eq!(
            call(vec![
                Value::String("αβγδ".into()),
                Value::Int(1),
                Value::Int(2)
            ])
            .unwrap(),
            Value::String("βγ".into())
        );
        assert_eq!(
            call(vec![
                Value::String("a🚀b🎉c".into()),
                Value::Int(1),
                Value::Int(3)
            ])
            .unwrap(),
            Value::String("🚀b🎉".into())
        );
        assert_eq!(
            call(vec![Value::String("a🚀b".into()), Value::Int(2)]).unwrap(),
            Value::String("b".into())
        );
        // Out-of-bounds, clamped length, zero length, empty input.
        assert_eq!(
            call(vec![Value::String("hello".into()), Value::Int(5)]).unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            call(vec![
                Value::String("hello".into()),
                Value::Int(99),
                Value::Int(5)
            ])
            .unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            call(vec![
                Value::String("hello".into()),
                Value::Int(3),
                Value::Int(99)
            ])
            .unwrap(),
            Value::String("lo".into())
        );
        assert_eq!(
            call(vec![
                Value::String("hello".into()),
                Value::Int(99),
                Value::Int(0)
            ])
            .unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            call(vec![Value::String(String::new()), Value::Int(0)]).unwrap(),
            Value::String(String::new())
        );
        // NULL propagation in every argument slot.
        assert_eq!(call(vec![Value::Null, Value::Int(0)]).unwrap(), Value::Null);
        assert_eq!(
            call(vec![Value::String("abc".into()), Value::Null]).unwrap(),
            Value::Null
        );
        assert_eq!(
            call(vec![
                Value::String("abc".into()),
                Value::Int(0),
                Value::Null
            ])
            .unwrap(),
            Value::Null
        );
        // Negative indices/lengths, wrong types, and wrong arity fail explicitly.
        assert!(call(vec![Value::String("abc".into()), Value::Int(-1)]).is_err());
        assert!(call(vec![
            Value::String("abc".into()),
            Value::Int(0),
            Value::Int(-1)
        ])
        .is_err());
        assert!(call(vec![Value::Int(123), Value::Int(0)]).is_err());
        assert!(call(vec![Value::String("abc".into()), Value::String("0".into())]).is_err());
        assert!(call(vec![
            Value::String("abc".into()),
            Value::Int(0),
            Value::String("1".into())
        ])
        .is_err());
        assert!(call(vec![Value::String("abc".into())]).is_err());
        assert!(call(vec![
            Value::String("abc".into()),
            Value::Int(0),
            Value::Int(1),
            Value::Int(2)
        ])
        .is_err());
        // Output budget admission runs before allocation.
        let args = [
            Value::String("你好世界".into()),
            Value::Int(0),
            Value::Int(2),
        ];
        let refs = args.iter().collect::<Vec<_>>();
        let mut admitted = 0;
        assert!(StringFunction::Substring
            .apply(&refs, |bytes| {
                admitted += bytes;
                Err(HawDBError::Execution("budget".into()))
            })
            .is_err());
        assert_eq!(admitted, "你好".len());
    }
}

#[cfg(test)]
mod prepared_tests {
    use super::*;

    #[test]
    fn invariant_regex_is_compiled_once_and_execution_does_not_mutate_cache_owner() {
        use crate::RetainedHeapBytes;
        let before = crate::regex::compilation_count();
        let mut cached = ValidatedRegex::new(" ").unwrap();
        assert_eq!(crate::regex::compilation_count() - before, 1);
        cached.retain_source_only();
        let cached_bytes = cached.retained_heap_bytes();
        let mut execution = cached.clone();
        execution.prepare_for_execution().unwrap();
        let prepared = crate::regex::compilation_count();
        for (input, expected) in [("A B", "A_B"), ("α β", "α_β"), ("none", "none")] {
            let values = [input, " ", "_", "g"].map(|value| Value::String(value.into()));
            let result = StringFunction::RegexpReplace
                .apply_prepared(&values.iter().collect::<Vec<_>>(), Some(&execution), |_| {
                    Ok(())
                })
                .unwrap();
            assert_eq!(result, Value::String(expected.into()));
        }
        assert_eq!(crate::regex::compilation_count(), prepared);
        assert_eq!(cached.retained_heap_bytes(), cached_bytes);
        assert!(cached_bytes.is_some());
        assert!(execution.retained_heap_bytes().is_none());
    }

    #[test]
    fn many_matches_admit_all_output_before_materialization() {
        let values = ["aaaa", "a", "1234", "g"].map(|value| Value::String(value.into()));
        let mut admissions = Vec::new();
        let output = StringFunction::RegexpReplace
            .apply(&values.iter().collect::<Vec<_>>(), |bytes| {
                admissions.push(bytes);
                Ok(())
            })
            .unwrap();
        assert_eq!(output, Value::String("1234123412341234".into()));
        assert_eq!(admissions.iter().sum::<usize>(), 16);
    }

    #[test]
    fn stack_args_and_ascii_substring_preserve_semantics_and_errors() {
        // Trim: empty, whitespace, non-ASCII, non-string error, admit reject.
        for (input, expected) in [
            ("", ""),
            ("   \t\n  ", ""),
            ("  hello  ", "hello"),
            ("\u{00A0}你好世界\u{2003}", "你好世界"),
        ] {
            let arg = Value::String(input.into());
            let mut admitted = 0usize;
            let got = StringFunction::Trim
                .apply(&[&arg], |bytes| {
                    admitted += bytes;
                    Ok(())
                })
                .unwrap();
            assert_eq!(got, Value::String(expected.into()));
            assert_eq!(admitted, expected.len());
        }
        let non_str = Value::Int(7);
        let err = StringFunction::Trim
            .apply(&[&non_str], |_| Ok(()))
            .unwrap_err();
        assert!(err.to_string().contains("trim() requires string arguments"));
        let trim_arg = Value::String("  abc  ".into());
        let mut trim_admitted = 0usize;
        assert!(StringFunction::Trim
            .apply(&[&trim_arg], |bytes| {
                trim_admitted += bytes;
                Err(HawDBError::Execution("budget".into()))
            })
            .is_err());
        assert_eq!(trim_admitted, 3);

        // RegexpReplace: 3-arg, 4-arg 'g', bad flag, bad escape, non-string error.
        let r_args = [
            Value::String("a1 b2 c3".into()),
            Value::String("[0-9]".into()),
            Value::String("#".into()),
            Value::String("g".into()),
        ];
        assert_eq!(
            StringFunction::RegexpReplace
                .apply(&[&r_args[0], &r_args[1], &r_args[2]], |_| Ok(()))
                .unwrap(),
            Value::String("a# b2 c3".into())
        );
        assert_eq!(
            StringFunction::RegexpReplace
                .apply(&[&r_args[0], &r_args[1], &r_args[2], &r_args[3]], |_| {
                    Ok(())
                })
                .unwrap(),
            Value::String("a# b# c#".into())
        );
        let bad_flag = Value::String("i".into());
        assert!(StringFunction::RegexpReplace
            .apply(&[&r_args[0], &r_args[1], &r_args[2], &bad_flag], |_| Ok(()))
            .unwrap_err()
            .to_string()
            .contains("supports only the 'g' flag"));
        let bad_esc = Value::String("\\x".into());
        assert!(StringFunction::RegexpReplace
            .apply(&[&r_args[0], &r_args[1], &bad_esc], |_| Ok(()))
            .unwrap_err()
            .to_string()
            .contains("unsupported replacement escape"));
        let rr_err = StringFunction::RegexpReplace
            .apply(&[&r_args[0], &r_args[1], &r_args[2], &non_str], |_| Ok(()))
            .unwrap_err();
        assert!(rr_err
            .to_string()
            .contains("regexp_replace() requires string arguments"));

        // Substring: ASCII in-bounds, out-of-bounds, len=0, i64::MAX, admit reject, and Unicode.
        let ascii_long = "0123456789abcdef".repeat(32); // 512 B
        let ascii_val = Value::String(ascii_long.clone());
        for (start, len, expected) in [
            (0_i64, Some(5_i64), &ascii_long[0..5]),
            (10, Some(16), &ascii_long[10..26]),
            (500, Some(100), &ascii_long[500..512]),
            (500, None, &ascii_long[500..512]),
            (512, None, ""),
            (i64::MAX, Some(5), ""),
            (i64::MAX, None, ""),
            (505, Some(i64::MAX), &ascii_long[505..512]),
            (10, Some(0), ""),
        ] {
            let start_v = Value::Int(start);
            let got = match len {
                Some(l) => {
                    let len_v = Value::Int(l);
                    StringFunction::Substring
                        .apply(&[&ascii_val, &start_v, &len_v], |_| Ok(()))
                        .unwrap()
                }
                None => StringFunction::Substring
                    .apply(&[&ascii_val, &start_v], |_| Ok(()))
                    .unwrap(),
            };
            assert_eq!(
                got,
                Value::String(expected.into()),
                "start={start} len={len:?}"
            );
        }
        let s0 = Value::Int(2);
        let l0 = Value::Int(4);
        let mut ascii_admitted = 0usize;
        assert!(StringFunction::Substring
            .apply(&[&ascii_val, &s0, &l0], |bytes| {
                ascii_admitted += bytes;
                Err(HawDBError::Execution("budget".into()))
            })
            .is_err());
        assert_eq!(ascii_admitted, 4);

        let unicode_val = Value::String("héllo🚀世界".into());
        let us = Value::Int(1);
        let ul = Value::Int(5);
        assert_eq!(
            StringFunction::Substring
                .apply(&[&unicode_val, &us, &ul], |_| Ok(()))
                .unwrap(),
            Value::String("éllo🚀".into())
        );

        // Multibyte boundary cases:
        // 1. ASCII prefix followed immediately by multibyte UTF-8 takes fast path safely.
        // 2. Multibyte char ending/starting right at `prefix_end` falls back to `char_indices`.
        // 3. Multibyte char inside `0..start` falls back to `char_indices`.
        // 4. Unbounded suffix after ASCII prefix with trailing multibyte UTF-8.
        let boundary_cases = [
            ("abcdefé", 0_i64, Some(6_i64), "abcdef"),
            ("abcdeé", 0, Some(6), "abcdeé"),
            ("abcdeé", 0, Some(5), "abcde"),
            ("abcdeé", 0, Some(10), "abcdeé"),
            ("abcde🚀z", 0, Some(6), "abcde🚀"),
            ("abcde🚀z", 0, Some(5), "abcde"),
            ("abcde🚀z", 5, Some(1), "🚀"),
            ("aé", 1, None, "é"),
            ("éa", 1, None, "a"),
            ("éa", 2, Some(1), ""),
            ("éa", 3, Some(1), ""),
            ("éabcdef", 1, Some(4), "abcd"),
            ("éabcdef", 0, None, "éabcdef"),
        ];
        for (input, start, len, expected) in boundary_cases {
            let input_v = Value::String(input.into());
            let start_v = Value::Int(start);
            let got = match len {
                Some(l) => {
                    let len_v = Value::Int(l);
                    StringFunction::Substring
                        .apply(&[&input_v, &start_v, &len_v], |_| Ok(()))
                        .unwrap()
                }
                None => StringFunction::Substring
                    .apply(&[&input_v, &start_v], |_| Ok(()))
                    .unwrap(),
            };
            assert_eq!(
                got,
                Value::String(expected.into()),
                "input={input:?} start={start} len={len:?}"
            );
        }

        // Large ASCII string with short prefix and multibyte tail past `prefix_end`.
        let mut large_with_tail = "a".repeat(1 << 20);
        large_with_tail.push_str("🚀尾");
        let large_val = Value::String(large_with_tail.clone());
        assert_eq!(
            StringFunction::Substring
                .apply(&[&large_val, &Value::Int(0), &Value::Int(8)], |_| Ok(()))
                .unwrap(),
            Value::String("aaaaaaaa".into())
        );
        assert_eq!(
            StringFunction::Substring
                .apply(&[&large_val, &Value::Int(0)], |_| Ok(()))
                .unwrap(),
            Value::String(large_with_tail)
        );
    }
}
