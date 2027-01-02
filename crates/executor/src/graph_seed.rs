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

//! Accounted canonical graph relevance; no host projection supplies signals.

use crate::pipeline::runtime_checkpoint;
use crate::{QueryMemoryAccount, QueryMemoryLease};
use hawdb_core::{HawDBError, Result, RuntimeTaskContext, Value};
use hawdb_storage_contracts::NodeRecord;
use std::cmp::Ordering;
use std::fmt::Write;

const PROPERTIES: &[&str] = &["id", "title", "name", "summary", "content", "body", "text"];
pub(crate) const SCORED_PROPERTIES: &[&str] = PROPERTIES;

fn tokens(text: &str) -> impl Iterator<Item = &str> {
    text.split(|ch: char| !ch.is_alphanumeric() && ch != '_')
        .filter(|token| !token.is_empty())
}

fn ascii_order(left: &str, right: &str) -> Ordering {
    left.bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .cmp(right.bytes().map(|byte| byte.to_ascii_lowercase()))
}

struct Terms<'a> {
    values: Vec<&'a str>,
    _allocation: QueryMemoryLease,
}

impl<'a> Terms<'a> {
    fn new(
        text: &'a str,
        account: &QueryMemoryAccount,
        task: Option<&RuntimeTaskContext>,
    ) -> Result<Self> {
        let mut count = 0usize;
        for _ in tokens(text) {
            runtime_checkpoint(task)?;
            count = count
                .checked_add(1)
                .ok_or_else(|| HawDBError::Execution("graph term count overflow".into()))?;
        }
        let bytes = count
            .checked_mul(std::mem::size_of::<&str>())
            .ok_or_else(|| HawDBError::Execution("graph term size overflow".into()))?;
        let allocation = account.retained_state().unwrap_or(account).reserve(bytes)?;
        let mut values = Vec::with_capacity(count);
        for token in tokens(text) {
            runtime_checkpoint(task)?;
            values.push(token);
        }
        values.sort_unstable_by(|left, right| ascii_order(left, right));
        values.dedup_by(|left, right| left.eq_ignore_ascii_case(right));
        runtime_checkpoint(task)?;
        Ok(Self {
            values,
            _allocation: allocation,
        })
    }
}

/// Fixed canonical graph relevance shared by query and legacy retrieval paths.
pub struct GraphSeedScorer<'a> {
    query: &'a str,
    terms: Terms<'a>,
    account: &'a QueryMemoryAccount,
    task: Option<&'a RuntimeTaskContext>,
}

#[derive(Debug, Clone, Copy)]
pub struct GraphSeedRelevance {
    pub score: f64,
    matched_properties: u8,
}

impl GraphSeedRelevance {
    pub fn matched_properties(&self) -> impl Iterator<Item = &'static str> + '_ {
        PROPERTIES
            .iter()
            .enumerate()
            .filter_map(|(index, property)| {
                (self.matched_properties & (1 << index) != 0).then_some(*property)
            })
    }
}

fn contains_ascii_case_insensitive_bytes(
    haystack: &[u8],
    needle: &[u8],
    task: Option<&RuntimeTaskContext>,
) -> Result<bool> {
    let nlen = needle.len();
    if nlen == 0 {
        return Ok(true);
    }
    if nlen > haystack.len() {
        return Ok(false);
    }
    let first = needle[0].to_ascii_lowercase();
    let first_mask = if first.is_ascii_lowercase() {
        0x20
    } else {
        0x00
    };
    if nlen == 1 {
        for (index, &byte) in haystack.iter().enumerate() {
            if index % 1024 == 0 {
                runtime_checkpoint(task)?;
            }
            if (byte | first_mask) == first {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    let last = needle[nlen - 1].to_ascii_lowercase();
    let last_mask = if last.is_ascii_lowercase() {
        0x20
    } else {
        0x00
    };
    let middle = &needle[1..nlen - 1];
    let limit = haystack.len() - nlen + 1;
    for index in 0..limit {
        if index % 1024 == 0 {
            runtime_checkpoint(task)?;
        }
        if (haystack[index] | first_mask) == first
            && (haystack[index + nlen - 1] | last_mask) == last
            && haystack[index + 1..index + nlen - 1].eq_ignore_ascii_case(middle)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

impl<'a> GraphSeedScorer<'a> {
    pub fn new(
        query: &'a str,
        account: &'a QueryMemoryAccount,
        task: Option<&'a RuntimeTaskContext>,
    ) -> Result<Self> {
        Ok(Self {
            query: query.trim(),
            terms: Terms::new(query, account, task)?,
            account,
            task,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.terms.values.is_empty()
    }

    fn count_matched_terms_via_sorted(&self, text: &str) -> Result<usize> {
        let property_terms = Terms::new(text, self.account, self.task)?;
        let mut matched = 0usize;
        let mut right = 0usize;
        for left in &self.terms.values {
            runtime_checkpoint(self.task)?;
            while right < property_terms.values.len()
                && ascii_order(property_terms.values[right], left).is_lt()
            {
                right += 1;
                runtime_checkpoint(self.task)?;
            }
            if right < property_terms.values.len()
                && property_terms.values[right].eq_ignore_ascii_case(left)
            {
                matched += 1;
            }
        }
        Ok(matched)
    }

    fn count_matched_terms(&self, text: &str) -> Result<usize> {
        let query_terms = &self.terms.values;
        let term_count = query_terms.len();
        if term_count == 0 {
            return Ok(0);
        }
        if term_count > 64 {
            return self.count_matched_terms_via_sorted(text);
        }
        let all_mask = if term_count == 64 {
            u64::MAX
        } else {
            (1u64 << term_count) - 1
        };
        let mut hit_mask = 0u64;
        for token in tokens(text) {
            runtime_checkpoint(self.task)?;
            if let Ok(index) = query_terms.binary_search_by(|term| ascii_order(term, token)) {
                hit_mask |= 1u64 << index;
                if hit_mask == all_mask {
                    break;
                }
            }
        }
        Ok(hit_mask.count_ones() as usize)
    }

    pub fn score(&self, node: &NodeRecord) -> Result<GraphSeedRelevance> {
        let mut relevance = GraphSeedRelevance {
            score: 0.0,
            matched_properties: 0,
        };
        let query_bytes = self.query.as_bytes();
        for (property_index, property) in PROPERTIES.iter().enumerate() {
            runtime_checkpoint(self.task)?;
            let Some(value) = node.properties.get(*property) else {
                continue;
            };
            let (text, _text_allocation) = property_text(value, self.account, self.task)?;
            let matched = self.count_matched_terms(&text)?;
            let mut contains = false;
            let mut exact = false;
            if !query_bytes.is_empty() && query_bytes.len() <= text.len() {
                contains =
                    contains_ascii_case_insensitive_bytes(text.as_bytes(), query_bytes, self.task)?;
                exact = text.len() == query_bytes.len() && contains;
            }
            if matched > 0 || exact || contains {
                relevance.matched_properties |= 1 << property_index;
                relevance.score += matched as f64;
                if contains {
                    relevance.score += 2.0;
                }
                if *property == "id" && exact {
                    relevance.score += 8.0;
                }
            }
        }
        Ok(relevance)
    }
}

#[derive(Default)]
struct TextSize(usize);
impl Write for TextSize {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.0 = self.0.checked_add(text.len()).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

fn write_property(
    value: &Value,
    output: &mut impl Write,
    task: Option<&RuntimeTaskContext>,
) -> Result<()> {
    runtime_checkpoint(task)?;
    let write_error = |_| HawDBError::Execution("graph property text size overflow".into());
    match value {
        Value::Null => {}
        Value::Bool(value) => write!(output, "{value}").map_err(write_error)?,
        Value::Int(value) => write!(output, "{value}").map_err(write_error)?,
        Value::Float(value) => write!(output, "{value}").map_err(write_error)?,
        Value::Decimal(value) => write!(output, "{value}").map_err(write_error)?,
        Value::String(value) => output.write_str(value).map_err(write_error)?,
        Value::Uuid(value) => write!(output, "{value}").map_err(write_error)?,
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => write!(output, "{value}").map_err(write_error)?,
        Value::Binary(bytes) => {
            output.write_str("\\x").map_err(write_error)?;
            for byte in bytes {
                runtime_checkpoint(task)?;
                write!(output, "{byte:02x}").map_err(write_error)?;
            }
        }
        Value::Vector(vector) => {
            output.write_str("VECTOR[").map_err(write_error)?;
            for (index, coordinate) in vector.as_ref().coordinates().enumerate() {
                runtime_checkpoint(task)?;
                if index > 0 {
                    output.write_char(',').map_err(write_error)?;
                }
                write!(output, "{coordinate}").map_err(write_error)?;
            }
            output.write_char(']').map_err(write_error)?;
        }
        Value::List(values) => {
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.write_char(',').map_err(write_error)?;
                }
                write_property(value, output, task)?;
            }
        }
        Value::Map(values) => {
            for (index, (key, value)) in values.iter().enumerate() {
                if index > 0 {
                    output.write_char(',').map_err(write_error)?;
                }
                output.write_str(key).map_err(write_error)?;
                output.write_char(':').map_err(write_error)?;
                write_property(value, output, task)?;
            }
        }
    }
    Ok(())
}

/// Format canonical properties with admission before allocating owned text.
#[doc(hidden)]
pub fn property_text<'a>(
    value: &'a Value,
    account: &QueryMemoryAccount,
    task: Option<&RuntimeTaskContext>,
) -> Result<(std::borrow::Cow<'a, str>, Option<QueryMemoryLease>)> {
    if let Value::String(text) = value {
        return Ok((std::borrow::Cow::Borrowed(text), None));
    }
    let mut size = TextSize::default();
    write_property(value, &mut size, task)?;
    let allocation = account.reserve(size.0)?;
    let mut text = String::with_capacity(size.0);
    write_property(value, &mut text, task)?;
    Ok((std::borrow::Cow::Owned(text), Some(allocation)))
}

/// Read canonical numeric features without allocating property text.
///
/// Singleton lists have the same text as their only value; larger lists, maps,
/// binary values, UUIDs and booleans cannot format as finite numbers. Empty
/// external/source IDs retain the legacy canonical-ID and source-alias fallback.
#[doc(hidden)]
pub fn numeric_property(node: &NodeRecord, key: &str) -> Option<f64> {
    let value = match key {
        "kind" => return None,
        "external_id" => {
            let Some(value) = node
                .properties
                .get("id")
                .filter(|value| !property_text_is_empty(value))
            else {
                return Some(node.id.0 as f64);
            };
            value
        }
        "source_id" => ["source_id", "thread_id", "source"]
            .into_iter()
            .filter_map(|key| node.properties.get(key))
            .find(|value| !property_text_is_empty(value))?,
        _ => node.properties.get(key)?,
    };
    finite_numeric_value(value)
}

fn finite_numeric_value(mut value: &Value) -> Option<f64> {
    while let Value::List(values) = value {
        if values.len() != 1 {
            return None;
        }
        value = &values[0];
    }
    let number = match value {
        Value::Int(value) => *value as f64,
        Value::Float(value) => *value,
        Value::String(value) => value.parse::<f64>().ok()?,
        _ => return None,
    };
    number.is_finite().then_some(number)
}

fn property_text_is_empty(mut value: &Value) -> bool {
    while let Value::List(values) = value {
        if values.len() != 1 {
            return values.is_empty();
        }
        value = &values[0];
    }
    match value {
        Value::Null => true,
        Value::String(text) => text.is_empty(),
        Value::Map(values) => values.is_empty(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use hawdb_storage_contracts::NodeId;
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroUsize;

    fn oracle_score(scorer: &GraphSeedScorer<'_>, node: &NodeRecord) -> GraphSeedRelevance {
        let mut relevance = GraphSeedRelevance {
            score: 0.0,
            matched_properties: 0,
        };
        for (property_index, property) in PROPERTIES.iter().enumerate() {
            let Some(value) = node.properties.get(*property) else {
                continue;
            };
            let (text, _lease) = property_text(value, scorer.account, scorer.task).unwrap();
            let matched = scorer.count_matched_terms_via_sorted(&text).unwrap();
            let mut contains = false;
            let mut exact = false;
            if !scorer.query.is_empty() {
                contains = text
                    .as_bytes()
                    .windows(scorer.query.len())
                    .any(|w| w.eq_ignore_ascii_case(scorer.query.as_bytes()));
                exact = text.eq_ignore_ascii_case(scorer.query);
            }
            if matched > 0 || exact || contains {
                relevance.matched_properties |= 1 << property_index;
                relevance.score += matched as f64;
                if contains {
                    relevance.score += 2.0;
                }
                if *property == "id" && exact {
                    relevance.score += 8.0;
                }
            }
        }
        relevance
    }

    #[test]
    fn bitmask_term_matching_and_phrase_scan_match_sorted_oracle_at_all_boundaries() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1024 * 1024).unwrap());
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "test",
            NonZeroUsize::new(512 * 1024).unwrap(),
        );
        let terms_64 = (0..64)
            .map(|i| format!("t{i:02}"))
            .collect::<Vec<_>>()
            .join(" ");
        let terms_65 = (0..65)
            .map(|i| format!("t{i:02}"))
            .collect::<Vec<_>>()
            .join(" ");
        let queries = [
            "".to_string(),
            "---".to_string(),
            "a".to_string(),
            "alpha".to_string(),
            "Alpha ALPHA alpha beta".to_string(),
            "图数据库 HawDB".to_string(),
            "Café".to_string(),
            terms_64.clone(),
            terms_65.clone(),
        ];
        let all_64_upper = (0..64)
            .map(|i| format!("T{i:02}"))
            .collect::<Vec<_>>()
            .join(" ");
        let nodes = vec![
            NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::new(),
                properties: BTreeMap::new(),
            },
            NodeRecord {
                id: NodeId(2),
                labels: BTreeSet::new(),
                properties: BTreeMap::from([
                    ("id".into(), Value::String("ALPHA".into())),
                    ("title".into(), Value::String("".into())),
                    ("name".into(), Value::String("alpha alpha BETA beta".into())),
                    ("summary".into(), Value::String("图数据库 hawdb 🚀".into())),
                    (
                        "content".into(),
                        Value::String(format!("dup dup {all_64_upper} extra")),
                    ),
                    (
                        "body".into(),
                        Value::String(format!("partial T00 T31 T63 T64 {terms_65}")),
                    ),
                    (
                        "text".into(),
                        Value::List(vec![Value::String("a".into()), Value::Int(42)]),
                    ),
                ]),
            },
            NodeRecord {
                id: NodeId(3),
                labels: BTreeSet::new(),
                properties: BTreeMap::from([
                    ("id".into(), Value::String("---".into())),
                    ("body".into(), Value::String("café Café ПРИВЕТ".into())),
                    ("text".into(), Value::String("zzz".repeat(400) + "a")),
                ]),
            },
        ];

        for query in &queries {
            let scorer = GraphSeedScorer::new(query, &account, None).unwrap();
            for node in &nodes {
                let got = scorer.score(node).unwrap();
                let exp = oracle_score(&scorer, node);
                assert_eq!(
                    got.score.to_bits(),
                    exp.score.to_bits(),
                    "score mismatch query={query:?} node={}",
                    node.id.0
                );
                assert_eq!(
                    got.matched_properties, exp.matched_properties,
                    "mask mismatch query={query:?} node={}",
                    node.id.0
                );
            }
        }
        assert_eq!(
            GraphSeedScorer::new(&terms_64, &account, None)
                .unwrap()
                .count_matched_terms(&format!("{all_64_upper} {all_64_upper}"))
                .unwrap(),
            64
        );
        assert_eq!(
            GraphSeedScorer::new(&terms_65, &account, None)
                .unwrap()
                .count_matched_terms(&terms_65)
                .unwrap(),
            65
        );
        // Punctuation-only query still matches exact id and substring via oracle parity.
        let punct_scorer = GraphSeedScorer::new("---", &account, None).unwrap();
        assert!(punct_scorer.score(&nodes[2]).unwrap().score >= 10.0);
        // Single-char query matching exact end of > 1024 B text (checkpoint cadence).
        let a_scorer = GraphSeedScorer::new("a", &account, None).unwrap();
        assert_eq!(
            a_scorer.score(&nodes[2]).unwrap().score.to_bits(),
            oracle_score(&a_scorer, &nodes[2]).score.to_bits()
        );
        drop(punct_scorer);
        drop(a_scorer);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
