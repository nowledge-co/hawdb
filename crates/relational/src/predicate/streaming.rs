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

//! Bound single-relation qualification with caller-owned borrowed row values.

use std::collections::HashSet;

use super::{compare_row_fields, compare_value_refs, scalar::Scalar};
use crate::query_value::{bind_sql_value, value_to_relational};
use hawdb_core::{HawDBError, Result, Value};
use hawdb_executor::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_sql::{ExprKind, SqlColumnRef, SqlComparisonOp, SqlLikeEscape, SqlPredicate};
use hawdb_storage::relational::{
    RelationalScalarType, RelationalTableSchema, RelationalValue, RelationalValueRef,
};

const INLINE_MULTI_SLOTS: usize = 4;

enum MultiSlots {
    Inline {
        slots: [(usize, usize); INLINE_MULTI_SLOTS],
        len: usize,
    },
    Heap(Box<[(usize, usize)]>),
}

impl MultiSlots {
    fn as_slice(&self) -> &[(usize, usize)] {
        match self {
            Self::Inline { slots, len } => &slots[..*len],
            Self::Heap(slots) => slots,
        }
    }
}

struct MultiSlotsBuilder {
    inline: [(usize, usize); INLINE_MULTI_SLOTS],
    len: usize,
    heap: Option<Vec<(usize, usize)>>,
}

impl MultiSlotsBuilder {
    fn new() -> Self {
        Self {
            inline: [(0, 0); INLINE_MULTI_SLOTS],
            len: 0,
            heap: None,
        }
    }

    fn push(&mut self, slot: (usize, usize)) -> usize {
        if let Some(heap) = self.heap.as_mut() {
            let index = heap.len();
            heap.push(slot);
            return index;
        }
        let index = self.len;
        if index < INLINE_MULTI_SLOTS {
            self.inline[index] = slot;
            self.len = index + 1;
            return index;
        }
        let mut heap = Vec::with_capacity(INLINE_MULTI_SLOTS * 2);
        heap.extend_from_slice(&self.inline[..self.len]);
        heap.push(slot);
        self.heap = Some(heap);
        index
    }

    fn clear(&mut self) {
        self.len = 0;
        if let Some(heap) = self.heap.as_mut() {
            heap.clear();
        }
    }

    fn finish(self) -> MultiSlots {
        match self.heap {
            Some(heap) => MultiSlots::Heap(heap.into_boxed_slice()),
            None => MultiSlots::Inline {
                slots: self.inline,
                len: self.len,
            },
        }
    }
}

/// An internal, validated predicate plan. Row ownership remains with the caller.
pub struct BoundStreamingPredicate {
    root: StreamingPredicate,
    multi_slots: Option<MultiSlots>,
}

impl BoundStreamingPredicate {
    /// Binds a streaming predicate without a memory account.
    ///
    /// Constant `IN` hash-set compilation is declined when no memory account is
    /// provided so validation-only callers do not allocate unaccounted sets.
    pub fn bind(
        predicate: &SqlPredicate,
        parameters: &[Value],
        schema: &RelationalTableSchema,
        table: &str,
        qualifier: &str,
    ) -> Result<Self> {
        Self::bind_with_memory_account(predicate, parameters, schema, table, qualifier, None)
    }

    /// Binds a streaming predicate, charging compiled constant `IN` hash sets
    /// (table capacity and retained payloads) to `memory_account` before
    /// allocation, or falling back to linear `IN` evaluation when admission is
    /// unavailable or refused.
    pub fn bind_with_memory_account(
        predicate: &SqlPredicate,
        parameters: &[Value],
        schema: &RelationalTableSchema,
        table: &str,
        qualifier: &str,
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Result<Self> {
        let mut resolve_column = |column: &SqlColumnRef| {
            let ordinal = bind_streaming_column(column, schema, table, qualifier)?;
            Ok((ordinal, schema.columns[ordinal].scalar_type))
        };
        let column_meta = |ordinal: usize| {
            let col = &schema.columns[ordinal];
            (col.name.as_str(), col.scalar_type)
        };
        StreamingPredicate::bind_with(
            predicate,
            parameters,
            &mut resolve_column,
            &column_meta,
            memory_account,
        )
        .map(|root| Self {
            root,
            multi_slots: None,
        })
    }

    /// Binds a multi-relation streaming predicate without a memory account.
    ///
    /// Constant `IN` hash-set compilation is declined when no memory account is
    /// provided so callers do not allocate unaccounted sets.
    pub fn bind_multi(
        predicate: &SqlPredicate,
        parameters: &[Value],
        relations: &[(&RelationalTableSchema, &str, &str)],
    ) -> Result<Self> {
        Self::bind_multi_with_memory_account(predicate, parameters, relations, None)
    }

    /// Binds a multi-relation streaming predicate, charging any compiled
    /// constant `IN` hash sets to `memory_account` before allocation.
    pub fn bind_multi_with_memory_account(
        predicate: &SqlPredicate,
        parameters: &[Value],
        relations: &[(&RelationalTableSchema, &str, &str)],
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Result<Self> {
        let mut slots = MultiSlotsBuilder::new();
        let root = {
            let mut resolve_column = |column: &SqlColumnRef| {
                let (binding_idx, ordinal, scalar_type) =
                    bind_multi_streaming_column(column, relations)?;
                let slot = slots.push((binding_idx, ordinal));
                Ok((slot, scalar_type))
            };
            let mut root_res = StreamingPredicate::bind_with(
                predicate,
                parameters,
                &mut resolve_column,
                &|_| ("", RelationalScalarType::BigInt),
                memory_account,
            );
            // Re-validate comparison/like messages using actual multi-relation metadata if needed.
            if root_res.is_err() {
                slots.clear();
                let mut fallback_slots = Vec::new();
                root_res = StreamingPredicate::bind_multi_exact(
                    predicate,
                    parameters,
                    relations,
                    &mut fallback_slots,
                    memory_account,
                );
                for slot in fallback_slots {
                    slots.push(slot);
                }
            }
            root_res?
        };
        Ok(Self {
            root,
            multi_slots: Some(slots.finish()),
        })
    }

    pub fn truth_with<'a>(
        &'a self,
        resolve: &impl Fn(usize) -> Result<RelationalValueRef<'a>>,
    ) -> Result<Option<bool>> {
        self.root.truth(resolve)
    }

    pub fn truth_multi<'a>(
        &'a self,
        resolve: &impl Fn(usize, usize) -> Result<RelationalValueRef<'a>>,
    ) -> Result<Option<bool>> {
        let slots = self
            .multi_slots
            .as_ref()
            .expect("truth_multi requires bind_multi")
            .as_slice();
        self.root.truth(&|slot| {
            let (binding_idx, ordinal) = slots[slot];
            resolve(binding_idx, ordinal)
        })
    }
}

enum ConstInSet {
    BigInt(HashSet<i64>),
    Text(HashSet<String>),
    Bytea(HashSet<Vec<u8>>),
    Other(HashSet<RelationalValue>),
}

impl ConstInSet {
    fn contains(&self, value: RelationalValueRef<'_>) -> bool {
        match (self, value) {
            (Self::BigInt(set), RelationalValueRef::BigInt(v)) => set.contains(&v),
            (Self::Text(set), RelationalValueRef::Text(s)) => set.contains(s),
            (Self::Bytea(set), RelationalValueRef::Bytea(b)) => set.contains(b),
            (Self::Other(set), RelationalValueRef::Boolean(v)) => {
                set.contains(&RelationalValue::Boolean(v))
            }
            (Self::Other(set), RelationalValueRef::Uuid(v)) => {
                set.contains(&RelationalValue::Uuid(v))
            }
            (Self::Other(set), RelationalValueRef::Timestamp(v)) => {
                set.contains(&RelationalValue::Timestamp(v))
            }
            (Self::Other(set), RelationalValueRef::TimestampTz(v)) => {
                set.contains(&RelationalValue::TimestampTz(v))
            }
            _ => false,
        }
    }
}

enum StreamingPredicate {
    And(Box<[Self; 2]>),
    Or(Box<[Self; 2]>),
    Not(Box<Self>),
    Compare {
        left: Scalar,
        op: SqlComparisonOp,
        right: Scalar,
    },
    RowCompare {
        left: Box<[Scalar]>,
        op: SqlComparisonOp,
        right: Box<[Scalar]>,
    },
    InList {
        left: Scalar,
        values: Box<[Scalar]>,
        negated: bool,
    },
    InConstSet {
        left: Scalar,
        values: ConstInSet,
        has_null: bool,
        negated: bool,
        _memory: QueryMemoryLease,
    },
    Like {
        left: Scalar,
        pattern: RelationalValue,
        case_insensitive: bool,
        negated: bool,
        escape: SqlLikeEscape,
        plan: LikePlan,
    },
    IsNull {
        column: Scalar,
        negated: bool,
    },
}

/// Pre-classified zero-allocation execution plan for a constant `LIKE`/`ILIKE` pattern.
///
/// Only references UTF-8 byte offsets into the already-owned `pattern` string so binding
/// performs zero heap allocations and needs no query-memory-account charge.
/// - For case-sensitive `LIKE` (`case_insensitive == false`), UTF-8 self-synchronization
///   makes exact byte/slice matching equivalent to scalar-character matching for all valid
///   UTF-8 patterns, escapes, and candidate rows (`Exact`/`Prefix`/`Suffix`/`Contains`/
///   `General`). Invalid trailing escapes still return `Fallback` so `NULL` and `Overflow`
///   precedence stays unchanged.
/// - For case-insensitive `ILIKE` (`case_insensitive == true`), pure ASCII patterns, escapes,
///   and rows use ASCII byte slices; any non-ASCII pattern, escape, or candidate row falls
///   back to `hawdb_sql::sql_like_matches` to preserve Unicode default case folding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LikePlan {
    Exact,
    Prefix {
        literal_len: u32,
    },
    Suffix {
        literal_start: u32,
    },
    Contains {
        literal_start: u32,
        literal_end: u32,
    },
    General,
    Fallback,
}

impl LikePlan {
    fn compile(pattern: &RelationalValue, escape: SqlLikeEscape, case_insensitive: bool) -> Self {
        let RelationalValue::Text(pattern) = pattern else {
            return Self::Fallback;
        };
        let escape_char = match escape {
            SqlLikeEscape::Disabled => None,
            SqlLikeEscape::Character(ch) => Some(ch),
        };
        if case_insensitive && (!pattern.is_ascii() || escape_char.is_some_and(|ch| !ch.is_ascii()))
        {
            return Self::Fallback;
        }
        let mut has_escape = false;
        let mut has_underscore = false;
        let mut has_pct = false;
        let mut first_lit: Option<usize> = None;
        let mut last_lit = 0usize;
        let mut saw_pct_after_lit = false;
        let mut split_lit = false;
        let mut chars = pattern.char_indices();
        while let Some((i, ch)) = chars.next() {
            if Some(ch) == escape_char {
                if chars.next().is_none() {
                    // Defer trailing-escape Semantic error to truth() so NULL
                    // and Overflow precedence stays unchanged.
                    return Self::Fallback;
                }
                has_escape = true;
                continue;
            }
            match ch {
                '%' => {
                    has_pct = true;
                    if first_lit.is_some() {
                        saw_pct_after_lit = true;
                    }
                }
                '_' => has_underscore = true,
                _ => {
                    if saw_pct_after_lit {
                        split_lit = true;
                    } else if first_lit.is_none() {
                        first_lit = Some(i);
                    }
                    last_lit = i + ch.len_utf8();
                }
            }
        }
        if has_escape || has_underscore || split_lit {
            return Self::General;
        }
        let Some(start) = first_lit else {
            // Empty pattern is Exact; one or more '%' matches any text.
            return if has_pct {
                Self::Prefix { literal_len: 0 }
            } else {
                Self::Exact
            };
        };
        if !has_pct {
            return Self::Exact;
        }
        let (Ok(start_u32), Ok(end_u32)) = (u32::try_from(start), u32::try_from(last_lit)) else {
            return Self::General;
        };
        let has_leading = start > 0;
        let has_trailing = last_lit < pattern.len();
        match (has_leading, has_trailing) {
            (false, true) => Self::Prefix {
                literal_len: end_u32,
            },
            (true, false) => Self::Suffix {
                literal_start: start_u32,
            },
            (true, true) => Self::Contains {
                literal_start: start_u32,
                literal_end: end_u32,
            },
            (false, false) => Self::Exact,
        }
    }

    fn matches(
        self,
        value: &str,
        pattern: &str,
        escape: SqlLikeEscape,
        case_insensitive: bool,
    ) -> Option<bool> {
        if matches!(self, Self::Fallback) {
            return None;
        }
        if case_insensitive {
            let is_ascii = value.is_ascii();
            if !is_ascii && !can_use_ascii_pattern_utf8_ilike(value) {
                return None;
            }
            let vb = value.as_bytes();
            let pb = pattern.as_bytes();
            let matched = match self {
                Self::Exact => vb.eq_ignore_ascii_case(pb),
                Self::Prefix { literal_len } => {
                    let prefix = &pb[..literal_len as usize];
                    vb.len() >= prefix.len() && vb[..prefix.len()].eq_ignore_ascii_case(prefix)
                }
                Self::Suffix { literal_start } => {
                    let suffix = &pb[literal_start as usize..];
                    vb.len() >= suffix.len()
                        && vb[vb.len() - suffix.len()..].eq_ignore_ascii_case(suffix)
                }
                Self::Contains {
                    literal_start,
                    literal_end,
                } => {
                    let needle = &pb[literal_start as usize..literal_end as usize];
                    needle.is_empty()
                        || vb
                            .windows(needle.len())
                            .any(|window| window.eq_ignore_ascii_case(needle))
                }
                Self::General => {
                    let escape_byte = match escape {
                        SqlLikeEscape::Disabled => None,
                        SqlLikeEscape::Character(ch) => Some(ch as u8),
                    };
                    if is_ascii {
                        general_ascii_like_matches(vb, pb, escape_byte, true)
                    } else {
                        general_utf8_ilike_ascii_pattern(value, pb, escape_byte)
                    }
                }
                Self::Fallback => return None,
            };
            return Some(matched);
        }
        let vb = value.as_bytes();
        let pb = pattern.as_bytes();
        let matched = match self {
            Self::Exact => vb == pb,
            Self::Prefix { literal_len } => vb.starts_with(&pb[..literal_len as usize]),
            Self::Suffix { literal_start } => vb.ends_with(&pb[literal_start as usize..]),
            Self::Contains {
                literal_start,
                literal_end,
            } => value.contains(&pattern[literal_start as usize..literal_end as usize]),
            Self::General => {
                let escape_char = match escape {
                    SqlLikeEscape::Disabled => None,
                    SqlLikeEscape::Character(ch) => Some(ch),
                };
                if pattern.is_ascii()
                    && value.is_ascii()
                    && escape_char.is_none_or(|ch| ch.is_ascii())
                {
                    general_ascii_like_matches(vb, pb, escape_char.map(|ch| ch as u8), false)
                } else {
                    general_utf8_like_matches(value, pattern, escape_char)
                }
            }
            Self::Fallback => return None,
        };
        Some(matched)
    }
}

#[inline]
fn is_safe_ascii_pattern_ilike_char(ch: char) -> bool {
    // Reject every non-ASCII scalar value whose Unicode 16.0 Full Case Folding
    // (`caseless::default_case_fold`) either emits multiple chars (breaking `_`
    // width) or emits an ASCII char (colliding with ASCII pattern literals).
    // Fast-path: 0x212B..=0xFAFF (CJK, Kana, Hangul, symbols) and > 0xFB17
    // (emoji, fullwidth, supplementary planes) contain none.
    let code = ch as u32;
    if code > 0xFB17 || (0x212B..=0xFAFF).contains(&code) {
        return true;
    }
    !matches!(
        code,
        0x00DF
            | 0x0130
            | 0x0149
            | 0x017F
            | 0x01F0
            | 0x0390
            | 0x03B0
            | 0x0587
            | 0x1E96..=0x1E9A
            | 0x1E9E
            | 0x1F50
            | 0x1F52
            | 0x1F54
            | 0x1F56
            | 0x1F80..=0x1FAF
            | 0x1FB2..=0x1FB4
            | 0x1FB6..=0x1FB7
            | 0x1FBC
            | 0x1FC2..=0x1FC4
            | 0x1FC6..=0x1FC7
            | 0x1FCC
            | 0x1FD2..=0x1FD3
            | 0x1FD6..=0x1FD7
            | 0x1FE2..=0x1FE4
            | 0x1FE6..=0x1FE7
            | 0x1FF2..=0x1FF4
            | 0x1FF6..=0x1FF7
            | 0x1FFC
            | 0x212A
            | 0xFB00..=0xFB06
            | 0xFB13..=0xFB17
    )
}

fn can_use_ascii_pattern_utf8_ilike(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] >= 0x80 {
            return value[index..]
                .chars()
                .all(|ch| ch.is_ascii() || is_safe_ascii_pattern_ilike_char(ch));
        }
        index += 1;
    }
    true
}

fn general_utf8_ilike_ascii_pattern(value: &str, pattern: &[u8], escape: Option<u8>) -> bool {
    let mut vi = 0usize;
    let mut pi = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_vi = 0usize;
    while let Some((v_ch, v_len)) = next_utf8_char(value, vi) {
        if pi < pattern.len() {
            let pb = pattern[pi];
            if Some(pb) == escape {
                // Guaranteed pi + 1 < pattern.len() because trailing escape returned Fallback.
                if v_ch.is_ascii() && (v_ch as u8).eq_ignore_ascii_case(&pattern[pi + 1]) {
                    vi += v_len;
                    pi += 2;
                    continue;
                }
            } else if pb == b'%' {
                star_pi = Some(pi);
                star_vi = vi;
                pi += 1;
                continue;
            } else if pb == b'_' || (v_ch.is_ascii() && (v_ch as u8).eq_ignore_ascii_case(&pb)) {
                vi += v_len;
                pi += 1;
                continue;
            }
        }
        if let Some(sp) = star_pi {
            let Some((_, step)) = next_utf8_char(value, star_vi) else {
                return false;
            };
            star_vi += step;
            vi = star_vi;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < pattern.len() && pattern[pi] == b'%' && Some(pattern[pi]) != escape {
        pi += 1;
    }
    pi == pattern.len()
}

#[inline]
fn next_utf8_char(s: &str, byte_index: usize) -> Option<(char, usize)> {
    let ch = s[byte_index..].chars().next()?;
    Some((ch, ch.len_utf8()))
}

fn general_utf8_like_matches(value: &str, pattern: &str, escape: Option<char>) -> bool {
    let mut vi = 0usize;
    let mut pi = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_vi = 0usize;
    while let Some((v_ch, v_len)) = next_utf8_char(value, vi) {
        if let Some((p_ch, p_len)) = next_utf8_char(pattern, pi) {
            if Some(p_ch) == escape {
                // Guaranteed a character follows because trailing escape returned Fallback.
                if let Some((esc_ch, esc_len)) = next_utf8_char(pattern, pi + p_len)
                    && v_ch == esc_ch
                {
                    vi += v_len;
                    pi += p_len + esc_len;
                    continue;
                }
            } else if p_ch == '%' {
                star_pi = Some(pi);
                star_vi = vi;
                pi += p_len;
                continue;
            } else if p_ch == '_' || v_ch == p_ch {
                vi += v_len;
                pi += p_len;
                continue;
            }
        }
        if let Some(sp) = star_pi {
            let Some((_, step)) = next_utf8_char(value, star_vi) else {
                return false;
            };
            star_vi += step;
            vi = star_vi;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while let Some((p_ch, p_len)) = next_utf8_char(pattern, pi) {
        if p_ch == '%' && Some(p_ch) != escape {
            pi += p_len;
        } else {
            break;
        }
    }
    pi == pattern.len()
}

#[inline]
fn ascii_byte_eq(left: u8, right: u8, case_insensitive: bool) -> bool {
    if case_insensitive {
        left.eq_ignore_ascii_case(&right)
    } else {
        left == right
    }
}

fn general_ascii_like_matches(
    value: &[u8],
    pattern: &[u8],
    escape: Option<u8>,
    case_insensitive: bool,
) -> bool {
    let mut vi = 0usize;
    let mut pi = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_vi = 0usize;
    while vi < value.len() {
        if pi < pattern.len() {
            let pb = pattern[pi];
            if Some(pb) == escape {
                // Guaranteed pi + 1 < pattern.len() because trailing escape returned Fallback.
                if ascii_byte_eq(value[vi], pattern[pi + 1], case_insensitive) {
                    vi += 1;
                    pi += 2;
                    continue;
                }
            } else if pb == b'%' {
                star_pi = Some(pi);
                star_vi = vi;
                pi += 1;
                continue;
            } else if pb == b'_' || ascii_byte_eq(value[vi], pb, case_insensitive) {
                vi += 1;
                pi += 1;
                continue;
            }
        }
        if let Some(sp) = star_pi {
            star_vi += 1;
            vi = star_vi;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < pattern.len() && pattern[pi] == b'%' && Some(pattern[pi]) != escape {
        pi += 1;
    }
    pi == pattern.len()
}

impl StreamingPredicate {
    #[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
    fn bind_with<'s>(
        predicate: &SqlPredicate,
        parameters: &[Value],
        resolve_column: &mut impl FnMut(&SqlColumnRef) -> Result<(usize, RelationalScalarType)>,
        column_meta: &impl Fn(usize) -> (&'s str, RelationalScalarType),
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Result<Self> {
        match &predicate.kind {
            ExprKind::And(left, right) => Ok(Self::And(Box::new([
                Self::bind_with(
                    left,
                    parameters,
                    resolve_column,
                    column_meta,
                    memory_account,
                )?,
                Self::bind_with(
                    right,
                    parameters,
                    resolve_column,
                    column_meta,
                    memory_account,
                )?,
            ]))),
            ExprKind::Or(left, right) => Ok(Self::Or(Box::new([
                Self::bind_with(
                    left,
                    parameters,
                    resolve_column,
                    column_meta,
                    memory_account,
                )?,
                Self::bind_with(
                    right,
                    parameters,
                    resolve_column,
                    column_meta,
                    memory_account,
                )?,
            ]))),
            ExprKind::Not(predicate) => Ok(Self::Not(Box::new(Self::bind_with(
                predicate,
                parameters,
                resolve_column,
                column_meta,
                memory_account,
            )?))),
            ExprKind::Compare { left, op, right } => {
                let mut left = Scalar::bind_with(left, parameters, resolve_column)?;
                let mut right = Scalar::bind_with(right, parameters, resolve_column)?;
                right.coerce_comparison_literal(&left)?;
                left.coerce_comparison_literal(&right)?;
                validate_comparison_with(&left, &right, column_meta)?;
                Ok(Self::Compare {
                    left,
                    op: *op,
                    right,
                })
            }
            ExprKind::RowCompare { left, op, right } => {
                if left.len() != right.len() {
                    return Err(HawDBError::Semantic(
                        "row comparison requires the same number of fields on both sides"
                            .to_string(),
                    ));
                }
                let mut bound_left = Vec::with_capacity(left.len());
                let mut bound_right = Vec::with_capacity(right.len());
                for (left, right) in left.iter().zip(right) {
                    let mut left = Scalar::bind_with(left, parameters, resolve_column)?;
                    let mut right = Scalar::bind_with(right, parameters, resolve_column)?;
                    right.coerce_comparison_literal(&left)?;
                    left.coerce_comparison_literal(&right)?;
                    validate_comparison_with(&left, &right, column_meta)?;
                    bound_left.push(left);
                    bound_right.push(right);
                }
                Ok(Self::RowCompare {
                    left: bound_left.into_boxed_slice(),
                    op: *op,
                    right: bound_right.into_boxed_slice(),
                })
            }
            ExprKind::InList {
                left,
                values,
                negated,
            } => {
                let left = Scalar::bind_with(left, parameters, resolve_column)?;
                let mut values = values
                    .iter()
                    .map(|expression| {
                        let mut value = Scalar::bind_with(expression, parameters, resolve_column)?;
                        value.coerce_comparison_literal(&left)?;
                        validate_comparison_with(&left, &value, column_meta)?;
                        Ok(value)
                    })
                    .collect::<Result<Box<[_]>>>()?;
                if let Some(in_set) =
                    try_build_const_in_set(&left, &mut values, *negated, memory_account)
                {
                    Ok(in_set)
                } else {
                    Ok(Self::InList {
                        left,
                        values,
                        negated: *negated,
                    })
                }
            }
            ExprKind::Like {
                left,
                pattern,
                case_insensitive,
                negated,
                escape,
            } => {
                let left = Scalar::bind_with(left, parameters, resolve_column)?;
                let pattern =
                    value_to_relational(bind_sql_value(pattern.require_value()?, parameters)?)?;
                match &left {
                    Scalar::Column(left_slot, scalar_type) => {
                        if *scalar_type != RelationalScalarType::Text {
                            return Err(HawDBError::Semantic(
                                "LIKE and ILIKE require a TEXT column".to_string(),
                            ));
                        }
                        let (name, _) = column_meta(*left_slot);
                        validate_value_type_meta(name, *scalar_type, &pattern)?;
                    }
                    other => {
                        if other.kind()?.is_some_and(|kind| !kind.is_utf8()) {
                            return Err(HawDBError::Semantic(
                                "LIKE and ILIKE require TEXT values".to_string(),
                            ));
                        }
                        if !matches!(pattern, RelationalValue::Null | RelationalValue::Text(_)) {
                            return Err(HawDBError::Semantic(
                                "LIKE and ILIKE require TEXT values".to_string(),
                            ));
                        }
                    }
                }
                let plan = LikePlan::compile(&pattern, *escape, *case_insensitive);
                Ok(Self::Like {
                    left,
                    pattern,
                    case_insensitive: *case_insensitive,
                    negated: *negated,
                    escape: *escape,
                    plan,
                })
            }
            ExprKind::IsNull {
                expression: column,
                negated,
            } => Ok(Self::IsNull {
                column: Scalar::bind_with(column, parameters, resolve_column)?,
                negated: *negated,
            }),
            _ => Err(HawDBError::Semantic(
                "unsupported streaming predicate expression".to_owned(),
            )),
        }
    }

    fn bind_multi_exact(
        predicate: &SqlPredicate,
        parameters: &[Value],
        relations: &[(&RelationalTableSchema, &str, &str)],
        slots: &mut Vec<(usize, usize)>,
        memory_account: Option<&QueryMemoryAccount>,
    ) -> Result<Self> {
        let slots_cell = std::cell::RefCell::new(slots);
        let mut resolve_column = |column: &SqlColumnRef| {
            let (binding_idx, ordinal, scalar_type) =
                bind_multi_streaming_column(column, relations)?;
            let mut guard = slots_cell.borrow_mut();
            let slot = guard.len();
            guard.push((binding_idx, ordinal));
            Ok((slot, scalar_type))
        };
        let column_meta = |slot: usize| {
            let (binding_idx, ordinal) = slots_cell.borrow()[slot];
            let col = &relations[binding_idx].0.columns[ordinal];
            (col.name.as_str(), col.scalar_type)
        };
        Self::bind_with(
            predicate,
            parameters,
            &mut resolve_column,
            &column_meta,
            memory_account,
        )
    }

    fn truth<'a>(
        &'a self,
        resolve: &impl Fn(usize) -> Result<RelationalValueRef<'a>>,
    ) -> Result<Option<bool>> {
        match self {
            Self::And(pair) => {
                let [left, right] = pair.as_ref();
                match left.truth(resolve)? {
                    Some(false) => Ok(Some(false)),
                    Some(true) => right.truth(resolve),
                    None => match right.truth(resolve)? {
                        Some(false) => Ok(Some(false)),
                        Some(true) | None => Ok(None),
                    },
                }
            }
            Self::Or(pair) => {
                let [left, right] = pair.as_ref();
                match left.truth(resolve)? {
                    Some(true) => Ok(Some(true)),
                    Some(false) => right.truth(resolve),
                    None => match right.truth(resolve)? {
                        Some(true) => Ok(Some(true)),
                        Some(false) | None => Ok(None),
                    },
                }
            }
            Self::Not(predicate) => predicate
                .truth(resolve)
                .map(|truth| truth.map(|value| !value)),
            Self::Compare { left, op, right } => {
                let left = left.evaluate(resolve)?;
                let right = right.evaluate(resolve)?;
                compare_value_refs(left.as_ref(), right.as_ref(), *op)
            }
            Self::RowCompare { left, op, right } => {
                compare_row_fields(left.len(), right.len(), *op, |index, field_op| {
                    let left = left[index].evaluate(resolve)?;
                    let right = right[index].evaluate(resolve)?;
                    compare_value_refs(left.as_ref(), right.as_ref(), field_op)
                })
            }
            Self::InList {
                left,
                values,
                negated,
            } => {
                let left = left.evaluate(resolve)?;
                let mut has_unknown = false;
                for value in values {
                    let value = value.evaluate(resolve)?;
                    match compare_value_refs(left.as_ref(), value.as_ref(), SqlComparisonOp::Eq)? {
                        Some(true) => return Ok(Some(!*negated)),
                        None => has_unknown = true,
                        Some(false) => {}
                    }
                }
                Ok(if has_unknown { None } else { Some(*negated) })
            }
            Self::InConstSet {
                left,
                values,
                has_null,
                negated,
                _memory: _,
            } => {
                let left = left.evaluate(resolve)?;
                let left = left.as_ref();
                if matches!(left, RelationalValueRef::Overflow(_)) {
                    return Err(HawDBError::Execution(
                        "predicate comparison reached an overflow value without hydration"
                            .to_string(),
                    ));
                }
                if matches!(left, RelationalValueRef::Null) {
                    return Ok(None);
                }
                if values.contains(left) {
                    Ok(Some(!*negated))
                } else if *has_null {
                    Ok(None)
                } else {
                    Ok(Some(*negated))
                }
            }
            Self::Like {
                left,
                pattern,
                case_insensitive,
                negated,
                escape,
                plan,
            } => {
                let left = left.evaluate(resolve)?;
                match (left.as_ref(), pattern.as_ref()) {
                    (RelationalValueRef::Null, _) | (_, RelationalValueRef::Null) => Ok(None),
                    (RelationalValueRef::Text(value), RelationalValueRef::Text(pattern)) => {
                        let matched = match plan.matches(value, pattern, *escape, *case_insensitive)
                        {
                            Some(matched) => matched,
                            None => hawdb_sql::sql_like_matches(
                                value,
                                pattern,
                                *escape,
                                *case_insensitive,
                            )?,
                        };
                        Ok(Some(matched != *negated))
                    }
                    (RelationalValueRef::Overflow(_), _) => Err(HawDBError::Execution(
                        "LIKE reached an overflow value without hydration".to_string(),
                    )),
                    _ => Err(HawDBError::Semantic(
                        "LIKE and ILIKE require TEXT values".to_string(),
                    )),
                }
            }
            Self::IsNull { column, negated } => {
                let value = column.evaluate(resolve)?;
                Ok(Some(
                    matches!(value.as_ref(), RelationalValueRef::Null) != *negated,
                ))
            }
        }
    }
}

fn hash_set_table_bytes<T>(len: usize) -> Option<usize> {
    if len == 0 {
        return Some(std::mem::size_of::<HashSet<T>>());
    }
    let buckets = len
        .checked_mul(8)?
        .div_ceil(7)
        .max(4)
        .checked_next_power_of_two()?;
    let item_bytes = buckets.checked_mul(std::mem::size_of::<T>())?;
    let ctrl_bytes = buckets.checked_add(16)?;
    std::mem::size_of::<HashSet<T>>()
        .checked_add(item_bytes)?
        .checked_add(ctrl_bytes)
}

fn try_build_const_in_set(
    left: &Scalar,
    values: &mut [Scalar],
    negated: bool,
    memory_account: Option<&QueryMemoryAccount>,
) -> Option<StreamingPredicate> {
    const IN_CONST_SET_THRESHOLD: usize = 8;
    let account = memory_account?;
    if values.len() <= IN_CONST_SET_THRESHOLD {
        return None;
    }
    let left_kind = left.kind().ok()??;
    // Only index exact-equality types where RelationalValue::Eq matches SQL Eq
    // without cross-numeric coercion (e.g. BigInt vs DoublePrecision/Decimal).
    let expected_type = match left_kind {
        hawdb_core::LogicalType::Int64
        | hawdb_core::LogicalType::Boolean
        | hawdb_core::LogicalType::String
        | hawdb_core::LogicalType::Text
        | hawdb_core::LogicalType::Binary
        | hawdb_core::LogicalType::Uuid
        | hawdb_core::LogicalType::LocalDateTime
        | hawdb_core::LogicalType::DateTime => left_kind,
        _ => return None,
    };
    let mut has_null = false;
    let mut non_null_count = 0usize;
    let mut payload_bytes = 0usize;
    for item in values.iter() {
        let Scalar::Value(value) = item else {
            return None;
        };
        match (expected_type, value) {
            (_, RelationalValue::Null) => has_null = true,
            (hawdb_core::LogicalType::Int64, RelationalValue::BigInt(_)) => {
                non_null_count = non_null_count.checked_add(1)?;
            }
            (
                hawdb_core::LogicalType::String | hawdb_core::LogicalType::Text,
                RelationalValue::Text(s),
            ) => {
                non_null_count = non_null_count.checked_add(1)?;
                payload_bytes = payload_bytes.checked_add(s.len())?;
            }
            (hawdb_core::LogicalType::Binary, RelationalValue::Bytea(b)) => {
                non_null_count = non_null_count.checked_add(1)?;
                payload_bytes = payload_bytes.checked_add(b.len())?;
            }
            (
                hawdb_core::LogicalType::Boolean
                | hawdb_core::LogicalType::Uuid
                | hawdb_core::LogicalType::LocalDateTime
                | hawdb_core::LogicalType::DateTime,
                other,
            ) => {
                if matches!(other, RelationalValue::Overflow(_))
                    || other.logical_type() != Some(expected_type)
                {
                    return None;
                }
                non_null_count = non_null_count.checked_add(1)?;
                payload_bytes = payload_bytes.checked_add(other.estimated_payload_bytes())?;
            }
            _ => return None,
        }
    }
    let table_bytes = match expected_type {
        hawdb_core::LogicalType::Int64 => hash_set_table_bytes::<i64>(non_null_count)?,
        hawdb_core::LogicalType::String | hawdb_core::LogicalType::Text => {
            hash_set_table_bytes::<String>(non_null_count)?
        }
        hawdb_core::LogicalType::Binary => hash_set_table_bytes::<Vec<u8>>(non_null_count)?,
        _ => hash_set_table_bytes::<RelationalValue>(non_null_count)?,
    };
    let total_bytes = table_bytes.checked_add(payload_bytes)?;
    let memory = account.reserve(total_bytes).ok()?;
    let const_set = match expected_type {
        hawdb_core::LogicalType::Int64 => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter() {
                if let Scalar::Value(RelationalValue::BigInt(v)) = item {
                    set.insert(*v);
                }
            }
            ConstInSet::BigInt(set)
        }
        hawdb_core::LogicalType::String | hawdb_core::LogicalType::Text => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter_mut() {
                if let Scalar::Value(RelationalValue::Text(s)) = item {
                    set.insert(std::mem::take(s));
                }
            }
            ConstInSet::Text(set)
        }
        hawdb_core::LogicalType::Binary => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter_mut() {
                if let Scalar::Value(RelationalValue::Bytea(b)) = item {
                    set.insert(std::mem::take(b));
                }
            }
            ConstInSet::Bytea(set)
        }
        _ => {
            let mut set = HashSet::with_capacity(non_null_count);
            for item in values.iter_mut() {
                if let Scalar::Value(other) = item
                    && !matches!(other, RelationalValue::Null)
                {
                    set.insert(std::mem::replace(other, RelationalValue::Null));
                }
            }
            ConstInSet::Other(set)
        }
    };
    Some(StreamingPredicate::InConstSet {
        left: left.clone(),
        values: const_set,
        has_null,
        negated,
        _memory: memory,
    })
}

pub fn bind_streaming_column(
    column: &SqlColumnRef,
    schema: &RelationalTableSchema,
    table: &str,
    qualifier: &str,
) -> Result<usize> {
    if column
        .qualifier
        .as_deref()
        .is_some_and(|candidate| candidate != qualifier && candidate != table)
    {
        return Err(HawDBError::Semantic(format!(
            "column {} is unknown or ambiguous",
            column.name
        )));
    }
    schema.column_position(&column.name).ok_or_else(|| {
        HawDBError::Semantic(format!("column {} is unknown or ambiguous", column.name))
    })
}

pub fn bind_multi_streaming_column(
    column: &SqlColumnRef,
    relations: &[(&RelationalTableSchema, &str, &str)],
) -> Result<(usize, usize, RelationalScalarType)> {
    let mut matched: Option<(usize, usize, RelationalScalarType)> = None;
    for (binding_idx, (schema, table, qualifier)) in relations.iter().enumerate() {
        if column
            .qualifier
            .as_deref()
            .is_some_and(|candidate| candidate != *qualifier && candidate != *table)
        {
            continue;
        }
        if let Some(ordinal) = schema.column_position(&column.name) {
            if matched.is_some() {
                return Err(HawDBError::Semantic(format!(
                    "column {} is unknown or ambiguous",
                    column.name
                )));
            }
            matched = Some((binding_idx, ordinal, schema.columns[ordinal].scalar_type));
        }
    }
    matched.ok_or_else(|| {
        HawDBError::Semantic(format!("column {} is unknown or ambiguous", column.name))
    })
}

fn validate_value_type_meta(
    name: &str,
    scalar_type: RelationalScalarType,
    value: &RelationalValue,
) -> Result<()> {
    if value
        .scalar_type()
        .is_some_and(|value_type| !scalar_type.value_type_matches(Some(value_type)))
    {
        return Err(HawDBError::Semantic(format!(
            "relational comparison on {name} has an incompatible scalar type"
        )));
    }
    Ok(())
}

fn validate_comparison_with<'s>(
    left: &Scalar,
    right: &Scalar,
    column_meta: &impl Fn(usize) -> (&'s str, RelationalScalarType),
) -> Result<()> {
    left.validate_comparison(right).map_err(|error| {
        if !matches!(error, HawDBError::Semantic(_)) {
            return error;
        }
        match (left, right) {
            (Scalar::Column(left, _), Scalar::Column(right, _)) => HawDBError::Semantic(format!(
                "relational comparison between {} and {} has incompatible scalar types",
                column_meta(*left).0,
                column_meta(*right).0
            )),
            (Scalar::Column(left, _), _) => HawDBError::Semantic(format!(
                "relational comparison on {} has an incompatible scalar type",
                column_meta(*left).0
            )),
            _ => error,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_sql::SqlStatement;
    use hawdb_storage::relational::RelationalColumnSchema;

    fn test_schema() -> RelationalTableSchema {
        RelationalTableSchema {
            materialized_view: None,
            name: "items".into(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".into(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "tag".into(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "blob".into(),
                    scalar_type: RelationalScalarType::Bytea,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }

    fn parse_predicate(where_clause: &str) -> SqlPredicate {
        let prepared =
            hawdb_sql::prepare_postgres_sql(&format!("SELECT id FROM items WHERE {where_clause}"))
                .unwrap();
        let SqlStatement::Select(select) = prepared.statement else {
            panic!("expected SELECT");
        };
        select.selection.expect("predicate")
    }

    #[test]
    fn bound_in_const_set_matches_three_valued_sql_logic() {
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        use std::num::NonZeroUsize;

        let schema = test_schema();
        let budget = NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::BlockingState, "const in set", budget);

        let predicate =
            parse_predicate("id IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, NULL)");
        let bound = BoundStreamingPredicate::bind_with_memory_account(
            &predicate,
            &[],
            &schema,
            "items",
            "items",
            Some(&account),
        )
        .expect("bind IN list");
        assert!(matches!(bound.root, StreamingPredicate::InConstSet { .. }));
        assert!(ledger.snapshot().used_bytes > 0);

        assert_eq!(
            bound
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(10)))
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            bound
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(99)))
                .unwrap(),
            None
        );
        assert_eq!(
            bound.truth_with(&|_| Ok(RelationalValueRef::Null)).unwrap(),
            None
        );
        drop(bound);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        let negated = parse_predicate(
            "id NOT IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, NULL)",
        );
        let bound_neg = BoundStreamingPredicate::bind_with_memory_account(
            &negated,
            &[],
            &schema,
            "items",
            "items",
            Some(&account),
        )
        .expect("bind NOT IN list");
        assert!(matches!(
            bound_neg.root,
            StreamingPredicate::InConstSet { .. }
        ));
        assert_eq!(
            bound_neg
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(10)))
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            bound_neg
                .truth_with(&|_| Ok(RelationalValueRef::BigInt(99)))
                .unwrap(),
            None
        );
        drop(bound_neg);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn bound_in_const_set_declines_without_account_or_under_small_budget_for_variable_width_lists()
    {
        use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};
        use std::num::NonZeroUsize;

        let schema = test_schema();
        let text_params: Vec<Value> = (0..16)
            .map(|i| Value::String(format!("tag-{i:02}-{}", "a".repeat(256))))
            .collect();
        let bytea_params: Vec<Value> = (0..16)
            .map(|i| Value::Binary(vec![(i as u8).wrapping_add(1); 256]))
            .collect();
        let placeholders = (1..=16)
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let text_in = parse_predicate(&format!("tag IN ({placeholders}, NULL)"));
        let text_not_in = parse_predicate(&format!("tag NOT IN ({placeholders}, NULL)"));
        let text_not_in_no_null = parse_predicate(&format!("tag NOT IN ({placeholders})"));
        let bytea_in = parse_predicate(&format!("blob IN ({placeholders}, NULL)"));
        let bytea_not_in = parse_predicate(&format!("blob NOT IN ({placeholders}, NULL)"));
        let bytea_not_in_no_null = parse_predicate(&format!("blob NOT IN ({placeholders})"));

        let small_budget = NonZeroUsize::new(512).unwrap();
        let ample_budget = NonZeroUsize::new(64 * 1024).unwrap();

        // Text variable-width list: unbudgeted, small-budget fallback, and admitted set.
        let hit_text = format!("tag-05-{}", "a".repeat(256));
        let miss_text = format!("miss-{}", "b".repeat(256));
        for (mode, use_small) in [("none", false), ("small", true), ("ample", false)] {
            let ledger = QueryMemoryLedger::new(if use_small {
                small_budget
            } else {
                ample_budget
            });
            let account = (mode != "none").then(|| {
                ledger.account(
                    QueryMemoryClass::BlockingState,
                    "text in",
                    if use_small {
                        small_budget
                    } else {
                        ample_budget
                    },
                )
            });
            let bound_in = BoundStreamingPredicate::bind_with_memory_account(
                &text_in,
                &text_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in = BoundStreamingPredicate::bind_with_memory_account(
                &text_not_in,
                &text_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in_no_null = BoundStreamingPredicate::bind_with_memory_account(
                &text_not_in_no_null,
                &text_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            if mode == "ample" {
                assert!(matches!(
                    bound_in.root,
                    StreamingPredicate::InConstSet { .. }
                ));
                assert!(ledger.snapshot().used_bytes >= 16 * 256);
            } else {
                assert!(matches!(bound_in.root, StreamingPredicate::InList { .. }));
                assert!(matches!(
                    bound_not_in.root,
                    StreamingPredicate::InList { .. }
                ));
                assert_eq!(ledger.snapshot().used_bytes, 0);
                assert_eq!(ledger.snapshot().peak_bytes, 0);
            }
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&hit_text)))
                    .unwrap(),
                Some(true)
            );
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&miss_text)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Null))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&hit_text)))
                    .unwrap(),
                Some(false)
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&miss_text)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in_no_null
                    .truth_with(&|_| Ok(RelationalValueRef::Text(&miss_text)))
                    .unwrap(),
                Some(true)
            );
            assert_eq!(
                bound_not_in_no_null
                    .truth_with(&|_| Ok(RelationalValueRef::Null))
                    .unwrap(),
                None
            );
            drop(bound_in);
            drop(bound_not_in);
            drop(bound_not_in_no_null);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }

        // Bytea variable-width list: unbudgeted, small-budget fallback, and admitted set.
        let hit_bytea = vec![6u8; 256];
        let miss_bytea = vec![250u8; 256];
        for (mode, use_small) in [("none", false), ("small", true), ("ample", false)] {
            let ledger = QueryMemoryLedger::new(if use_small {
                small_budget
            } else {
                ample_budget
            });
            let account = (mode != "none").then(|| {
                ledger.account(
                    QueryMemoryClass::BlockingState,
                    "bytea in",
                    if use_small {
                        small_budget
                    } else {
                        ample_budget
                    },
                )
            });
            let bound_in = BoundStreamingPredicate::bind_with_memory_account(
                &bytea_in,
                &bytea_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in = BoundStreamingPredicate::bind_with_memory_account(
                &bytea_not_in,
                &bytea_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            let bound_not_in_no_null = BoundStreamingPredicate::bind_with_memory_account(
                &bytea_not_in_no_null,
                &bytea_params,
                &schema,
                "items",
                "items",
                account.as_ref(),
            )
            .unwrap();
            if mode == "ample" {
                assert!(matches!(
                    bound_in.root,
                    StreamingPredicate::InConstSet { .. }
                ));
                assert!(ledger.snapshot().used_bytes >= 16 * 256);
            } else {
                assert!(matches!(bound_in.root, StreamingPredicate::InList { .. }));
                assert_eq!(ledger.snapshot().used_bytes, 0);
                assert_eq!(ledger.snapshot().peak_bytes, 0);
            }
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&hit_bytea)))
                    .unwrap(),
                Some(true)
            );
            assert_eq!(
                bound_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&miss_bytea)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&hit_bytea)))
                    .unwrap(),
                Some(false)
            );
            assert_eq!(
                bound_not_in
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&miss_bytea)))
                    .unwrap(),
                None
            );
            assert_eq!(
                bound_not_in_no_null
                    .truth_with(&|_| Ok(RelationalValueRef::Bytea(&miss_bytea)))
                    .unwrap(),
                Some(true)
            );
            drop(bound_in);
            drop(bound_not_in);
            drop(bound_not_in_no_null);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    fn multi_slots_inline_promotes_cleanly_and_and_or_pairs_preserve_truth() {
        let mut builder = MultiSlotsBuilder::new();
        for i in 0..INLINE_MULTI_SLOTS {
            assert_eq!(builder.push((0, i)), i);
        }
        assert!(builder.heap.is_none());
        assert_eq!(builder.push((1, 9)), INLINE_MULTI_SLOTS);
        assert!(builder.heap.is_some());
        builder.clear();
        assert_eq!(builder.push((2, 7)), 0);
        let frozen = builder.finish();
        assert_eq!(frozen.as_slice(), &[(2, 7)]);

        let schema = test_schema();
        let pred_and = parse_predicate("id = 1 AND tag = 'x'");
        let bound_and =
            BoundStreamingPredicate::bind_multi(&pred_and, &[], &[(&schema, "items", "items")])
                .unwrap();
        assert!(matches!(bound_and.root, StreamingPredicate::And(_)));
        assert!(matches!(
            bound_and.multi_slots.as_ref().unwrap(),
            MultiSlots::Inline { len: 2, .. }
        ));
        assert_eq!(
            bound_and
                .truth_multi(&|_, col| Ok(match col {
                    0 => RelationalValueRef::BigInt(1),
                    _ => RelationalValueRef::Null,
                }))
                .unwrap(),
            None
        );
        assert_eq!(
            bound_and
                .truth_multi(&|_, col| Ok(match col {
                    0 => RelationalValueRef::BigInt(0),
                    _ => RelationalValueRef::Null,
                }))
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            bound_and
                .truth_multi(&|_, col| Ok(match col {
                    0 => RelationalValueRef::BigInt(1),
                    _ => RelationalValueRef::Text("x"),
                }))
                .unwrap(),
            Some(true)
        );

        let pred_or = parse_predicate("id = 1 OR tag = 'x'");
        let bound_or =
            BoundStreamingPredicate::bind_multi(&pred_or, &[], &[(&schema, "items", "items")])
                .unwrap();
        assert!(matches!(bound_or.root, StreamingPredicate::Or(_)));
        assert_eq!(
            bound_or
                .truth_multi(&|_, col| Ok(match col {
                    0 => RelationalValueRef::BigInt(1),
                    _ => RelationalValueRef::Null,
                }))
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            bound_or
                .truth_multi(&|_, col| Ok(match col {
                    0 => RelationalValueRef::BigInt(0),
                    _ => RelationalValueRef::Null,
                }))
                .unwrap(),
            None
        );
    }

    #[test]
    fn ascii_like_plan_matches_sql_like_matches_across_edge_cases() {
        let patterns = [
            ("", LikePlan::Exact, LikePlan::Exact),
            ("abc", LikePlan::Exact, LikePlan::Exact),
            (
                "%",
                LikePlan::Prefix { literal_len: 0 },
                LikePlan::Prefix { literal_len: 0 },
            ),
            (
                "%%%",
                LikePlan::Prefix { literal_len: 0 },
                LikePlan::Prefix { literal_len: 0 },
            ),
            (
                "pre%",
                LikePlan::Prefix { literal_len: 3 },
                LikePlan::Prefix { literal_len: 3 },
            ),
            (
                "pre%%",
                LikePlan::Prefix { literal_len: 3 },
                LikePlan::Prefix { literal_len: 3 },
            ),
            (
                "%suf",
                LikePlan::Suffix { literal_start: 1 },
                LikePlan::Suffix { literal_start: 1 },
            ),
            (
                "%%suf",
                LikePlan::Suffix { literal_start: 2 },
                LikePlan::Suffix { literal_start: 2 },
            ),
            (
                "%mid%",
                LikePlan::Contains {
                    literal_start: 1,
                    literal_end: 4,
                },
                LikePlan::Contains {
                    literal_start: 1,
                    literal_end: 4,
                },
            ),
            ("a%b%c", LikePlan::General, LikePlan::General),
            ("item_02%", LikePlan::General, LikePlan::General),
            ("a\\%b", LikePlan::General, LikePlan::General),
            ("a\\_b", LikePlan::General, LikePlan::General),
            ("a\\\\b", LikePlan::General, LikePlan::General),
            ("value\\", LikePlan::Fallback, LikePlan::Fallback),
            (
                "%ß%",
                LikePlan::Contains {
                    literal_start: 1,
                    literal_end: 3,
                },
                LikePlan::Fallback,
            ),
            (
                "北京%",
                LikePlan::Prefix { literal_len: 6 },
                LikePlan::Fallback,
            ),
            (
                "%东京",
                LikePlan::Suffix { literal_start: 1 },
                LikePlan::Fallback,
            ),
            (
                "%café%",
                LikePlan::Contains {
                    literal_start: 1,
                    literal_end: 6,
                },
                LikePlan::Fallback,
            ),
            ("café", LikePlan::Exact, LikePlan::Fallback),
            ("café_latte", LikePlan::General, LikePlan::Fallback),
            ("a%北京%b", LikePlan::General, LikePlan::Fallback),
            ("🦀%🚀", LikePlan::General, LikePlan::Fallback),
            ("Straße", LikePlan::Exact, LikePlan::Fallback),
        ];
        let values = [
            "",
            "abc",
            "ABC",
            "pre",
            "prefix",
            "prefix_北京",
            "PRE_FIX",
            "PRE_北京",
            "suf",
            "xxsuf",
            "XXSUF",
            "mid",
            "xmidy",
            "XMIDY",
            "abc",
            "a1b2c",
            "a1B2C",
            "a_b_c",
            "item_02",
            "itemX02_tail",
            "ITEMX02_TAIL",
            "a%b",
            "a_b",
            "a\\b",
            "a§b",
            "value\\",
            "bad§",
            "Straße",
            "STRASSE",
            "ß",
            "KelvinK",
            "ſ",
            "İ",
            "é",
            "aé",
            "aéb",
            "café",
            "my café latte",
            "café_latte",
            "caféXlatte",
            "北京欢迎你",
            "欢迎来到北京",
            "欢迎到东京",
            "aXX北京YYb",
            "🦀middle🚀",
            "🦀🚀",
            "🦀a",
        ];
        let escapes = [
            SqlLikeEscape::Character('\\'),
            SqlLikeEscape::Disabled,
            SqlLikeEscape::Character('!'),
            SqlLikeEscape::Character('%'),
            SqlLikeEscape::Character('_'),
            SqlLikeEscape::Character('§'),
        ];

        for (pattern, expected_cs_plan, expected_ci_plan) in patterns {
            let rel_pat = RelationalValue::Text(pattern.to_string());
            let cs_plan = LikePlan::compile(&rel_pat, SqlLikeEscape::Character('\\'), false);
            assert_eq!(cs_plan, expected_cs_plan, "cs pattern={pattern:?}");
            let ci_plan = LikePlan::compile(&rel_pat, SqlLikeEscape::Character('\\'), true);
            assert_eq!(ci_plan, expected_ci_plan, "ci pattern={pattern:?}");
            for escape in escapes {
                for case_insensitive in [false, true] {
                    let plan = LikePlan::compile(&rel_pat, escape, case_insensitive);
                    for value in values {
                        let expected =
                            hawdb_sql::sql_like_matches(value, pattern, escape, case_insensitive);
                        let actual = match plan.matches(value, pattern, escape, case_insensitive) {
                            Some(matched) => Ok(matched),
                            None => hawdb_sql::sql_like_matches(
                                value,
                                pattern,
                                escape,
                                case_insensitive,
                            ),
                        };
                        match (&expected, &actual) {
                            (Ok(exp), Ok(act)) => assert_eq!(
                                exp, act,
                                "pattern={pattern:?} value={value:?} escape={escape:?} ci={case_insensitive}"
                            ),
                            (Err(e1), Err(e2)) => assert_eq!(e1.to_string(), e2.to_string()),
                            _ => panic!(
                                "mismatch pattern={pattern:?} value={value:?} escape={escape:?} ci={case_insensitive}: {expected:?} vs {actual:?}"
                            ),
                        }
                    }
                }
            }
        }

        // Trailing escape (ASCII and multi-byte) must preserve NULL/Overflow precedence.
        let schema = test_schema();
        for sql in ["tag LIKE 'bad\\'", "tag LIKE 'bad§' ESCAPE '§'"] {
            let pred = parse_predicate(sql);
            let bound =
                BoundStreamingPredicate::bind(&pred, &[], &schema, "items", "items").unwrap();
            assert_eq!(
                bound.truth_with(&|_| Ok(RelationalValueRef::Null)).unwrap(),
                None,
                "sql={sql}"
            );
            let overflow_err = bound
                .truth_with(&|_| {
                    Ok(RelationalValueRef::Overflow(
                        hawdb_storage::relational::RelationalOverflowRef {
                            digest: hawdb_integrity::Sha256Digest::from_bytes([0xab; 32]),
                            scalar_type: RelationalScalarType::Text,
                            compressed_bytes: 16,
                            uncompressed_bytes: 100,
                        },
                    ))
                })
                .unwrap_err();
            assert!(
                matches!(overflow_err, HawDBError::Execution(_)),
                "sql={sql}"
            );
            let text_err = bound
                .truth_with(&|_| Ok(RelationalValueRef::Text("abc")))
                .unwrap_err();
            assert!(matches!(text_err, HawDBError::Semantic(_)), "sql={sql}");
        }
        assert!(std::mem::size_of::<LikePlan>() <= 16);

        // Non-ASCII escape char, NOT LIKE, multi-byte '_' counting, and ILIKE fallback.
        for (sql, value, expected) in [
            ("tag LIKE 'a§%b' ESCAPE '§'", "a%b", Some(true)),
            ("tag LIKE 'a§%b' ESCAPE '§'", "axb", Some(false)),
            ("tag LIKE 'a§_b' ESCAPE '§'", "a_b", Some(true)),
            ("tag LIKE 'a§_b' ESCAPE '§'", "axb", Some(false)),
            ("tag LIKE 'a§§b' ESCAPE '§'", "a§b", Some(true)),
            ("tag NOT LIKE 'pre%'", "prefix", Some(false)),
            ("tag NOT LIKE 'pre%'", "other", Some(true)),
            ("tag NOT LIKE '%北京%'", "你好北京世界", Some(false)),
            ("tag NOT LIKE '%北京%'", "你好上海世界", Some(true)),
            ("tag LIKE '_'", "ß", Some(true)),
            ("tag LIKE '__'", "ß", Some(false)),
            ("tag LIKE 'caf_'", "café", Some(true)),
            ("tag LIKE 'caf__'", "café", Some(false)),
            ("tag ILIKE 'kelvin_'", "KelvinK", Some(true)),
            ("tag ILIKE 's'", "ſ", Some(true)),
            ("tag ILIKE '%STRASSE%'", "Straße", Some(true)),
            ("tag ILIKE '%FI%'", "ﬁ", Some(true)),
            ("tag ILIKE '_'", "ﬁ", Some(true)),
            ("tag ILIKE 'caf_'", "café", Some(true)),
            ("tag ILIKE 'caf__'", "café", Some(false)),
            ("tag ILIKE '%HELLO%'", "你好Hello世界🚀", Some(true)),
            ("tag ILIKE '%HELLO%'", "你好World世界🚀", Some(false)),
            ("tag ILIKE 'a_%b'", "a你好世界🚀B", Some(true)),
            ("tag ILIKE 'a\\%%b' ESCAPE '\\'", "a%中文B", Some(true)),
        ] {
            let p = parse_predicate(sql);
            let b = BoundStreamingPredicate::bind(&p, &[], &schema, "items", "items").unwrap();
            assert_eq!(
                b.truth_with(&|_| Ok(RelationalValueRef::Text(value)))
                    .unwrap(),
                expected,
                "sql={sql:?} value={value:?}"
            );
        }
    }

    #[test]
    fn utf8_ilike_ascii_pattern_fast_path_matches_sql_like_for_all_unicode_scalars() {
        let mut buf = [0u8; 4];
        let pat_one = RelationalValue::Text("_".to_string());
        let plan_one = LikePlan::compile(&pat_one, SqlLikeEscape::Disabled, true);
        let pat_ascii_letters: Vec<(String, LikePlan)> = ('a'..='z')
            .map(|ch| {
                let s = ch.to_string();
                let plan = LikePlan::compile(
                    &RelationalValue::Text(s.clone()),
                    SqlLikeEscape::Disabled,
                    true,
                );
                (s, plan)
            })
            .collect();
        let pat_contains_a = RelationalValue::Text("%a%".to_string());
        let plan_contains_a = LikePlan::compile(&pat_contains_a, SqlLikeEscape::Disabled, true);
        let mut safe_count = 0usize;
        let mut fallback_count = 0usize;

        for ch in '\u{0080}'..=char::MAX {
            let s = ch.encode_utf8(&mut buf);
            let is_safe = can_use_ascii_pattern_utf8_ilike(s);
            if is_safe {
                safe_count += 1;
                // Must match `_` with exact 1-char fold width.
                let fast_one = plan_one.matches(s, "_", SqlLikeEscape::Disabled, true);
                assert_eq!(fast_one, Some(true), "ch=U+{:04X}", ch as u32);
                assert!(
                    hawdb_sql::sql_like_matches(s, "_", SqlLikeEscape::Disabled, true).unwrap(),
                    "safe char folded to multi-char: U+{:04X}",
                    ch as u32
                );
                // Must never match any ASCII letter in Exact or Contains.
                assert_eq!(
                    plan_contains_a.matches(s, "%a%", SqlLikeEscape::Disabled, true),
                    Some(false),
                    "ch=U+{:04X}",
                    ch as u32
                );
                for (pat, plan) in &pat_ascii_letters {
                    let fast = plan.matches(s, pat, SqlLikeEscape::Disabled, true);
                    assert_eq!(fast, Some(false), "ch=U+{:04X} pat={pat:?}", ch as u32);
                }
                // Check ascii-collision directly against sql_like_matches for
                // every scalar in the Latin/Greek/symbol blocks where case
                // folding entries live, plus sampled high planes.
                let code = ch as u32;
                if code <= 0x2200 || (0xFA00..=0xFC00).contains(&code) {
                    for b in b' '..=b'~' {
                        if matches!(b, b'%' | b'_') {
                            continue;
                        }
                        let ascii = [b];
                        let ascii_pat = std::str::from_utf8(&ascii).unwrap();
                        assert!(
                            !hawdb_sql::sql_like_matches(
                                s,
                                ascii_pat,
                                SqlLikeEscape::Disabled,
                                true
                            )
                            .unwrap(),
                            "safe char U+{code:04X} collided with ASCII {ascii_pat:?}"
                        );
                    }
                }
            } else {
                fallback_count += 1;
                assert_eq!(
                    plan_one.matches(s, "_", SqlLikeEscape::Disabled, true),
                    None,
                    "fallback char unexpectedly accepted: U+{:04X}",
                    ch as u32
                );
            }
        }
        assert_eq!(fallback_count, 106);
        assert!(safe_count > 1_100_000);

        // Verify exact parity on representative fallback strings (multi-char & ASCII-colliding).
        for (value, pattern) in [
            ("Straße", "%STRASSE%"),
            ("Straße", "stra_e"),
            ("ẞ", "ss"),
            ("ﬁle", "FILE"),
            ("ﬁle", "_le"),
            ("KelvinK", "kelvink"),
            ("ſimple", "SIMPLE"),
            ("İ", "i\u{0307}"),
            ("ŉ", "'n"),
            ("և", "եւ"),
        ] {
            let rel_pat = RelationalValue::Text(pattern.to_string());
            let plan = LikePlan::compile(&rel_pat, SqlLikeEscape::Disabled, true);
            assert_eq!(
                plan.matches(value, pattern, SqlLikeEscape::Disabled, true),
                None,
                "expected fallback for value={value:?} pattern={pattern:?}"
            );
        }
    }
}
