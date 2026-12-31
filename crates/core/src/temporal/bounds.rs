// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Half-open `[start, end)` bounds for partial/fuzzy ISO 8601 dates and datetimes.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};

use super::construct::attach;
use super::parse::{
    invalid, parse_date_with_precision, parse_offset, parse_time_with_precision, split_date_time,
    split_offset,
};
use super::types::{date_from_ymd, from_epoch_nanos, offset_from_seconds};
use super::{
    Date, OffsetDateTime, Range, RangeElement, SignedDuration, TemporalError, TemporalResult, Time,
    UtcOffset,
};
use crate::Value;

/// Granularity inferred from a partial or exact temporal input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TemporalPrecision {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl TemporalPrecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Quarter => "quarter",
            Self::Month => "month",
            Self::Week => "week",
            Self::Day => "day",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
            Self::Millisecond => "millisecond",
            Self::Microsecond => "microsecond",
            Self::Nanosecond => "nanosecond",
        }
    }
}

/// Canonical half-open temporal interval `[start, end)` satisfying `start < end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalBounds<T> {
    pub start: T,
    pub end: T,
    pub precision: TemporalPrecision,
}

impl<T: RangeElement> TemporalBounds<T> {
    /// Interpret the parsed precision as a half-open interval. Zoned endpoints
    /// compare by instant here, independently of Cypher scalar ordering.
    pub fn range(&self) -> TemporalResult<Range<T>> {
        Range::new(Included(self.start), Excluded(self.end))
    }

    fn checked(start: T, end: T, precision: TemporalPrecision) -> TemporalResult<Self> {
        let bounds = Self {
            start,
            end,
            precision,
        };
        if bounds.range()?.is_empty() {
            return Err(TemporalError::new("empty temporal bounds"));
        }
        Ok(bounds)
    }
}

/// Parses a partial or full ISO 8601 date string into half-open `[start, end)`.
///
/// Supported forms: `YYYY`, `YYYY-Q[1-4]`, `YYYYQ[1-4]`, `YYYY-MM`, `YYYY-Www`,
/// `YYYYWww`, `YYYY-MM-DD`, `YYYYMMDD`, `YYYY-Www-D`, `YYYYWwwD`, `YYYY-DDD`,
/// and `YYYYDDD`. Years outside `0000..=9999` require an explicit sign.
/// Sub-day inputs and intervals whose exclusive `end` overflows are rejected.
pub fn parse_date_bounds(input: &str) -> TemporalResult<TemporalBounds<Date>> {
    let text = input.trim();
    if text.is_empty() || text.contains(['T', 't']) {
        return Err(invalid("date", input));
    }
    let (start, precision) = parse_date_with_precision(text, true)?;
    let end = exclusive_date_end(start, precision, input)?;
    TemporalBounds::checked(start, end, precision)
}

fn exclusive_date_end(
    start: Date,
    precision: TemporalPrecision,
    input: &str,
) -> TemporalResult<Date> {
    let overflow = || TemporalError::new(format!("date bounds overflow: '{input}'"));
    match precision {
        TemporalPrecision::Year => {
            let next_year = start.year().checked_add(1).ok_or_else(overflow)?;
            date_from_ymd(next_year, 1, 1).ok_or_else(overflow)
        }
        TemporalPrecision::Quarter => {
            let month = u32::from(start.month() as u8);
            let (end_year, end_month) = if month >= 10 {
                (start.year().checked_add(1).ok_or_else(overflow)?, 1)
            } else {
                (start.year(), month + 3)
            };
            date_from_ymd(end_year, end_month, 1).ok_or_else(overflow)
        }
        TemporalPrecision::Month => {
            let month = u32::from(start.month() as u8);
            let (end_year, end_month) = if month == 12 {
                (start.year().checked_add(1).ok_or_else(overflow)?, 1)
            } else {
                (start.year(), month + 1)
            };
            date_from_ymd(end_year, end_month, 1).ok_or_else(overflow)
        }
        TemporalPrecision::Week => start
            .checked_add(SignedDuration::days(7))
            .ok_or_else(overflow),
        TemporalPrecision::Day => next_day(start, input),
        _ => Err(invalid("date", input)),
    }
}

fn next_day(date: Date, input: impl std::fmt::Display) -> TemporalResult<Date> {
    date.next_day()
        .ok_or_else(|| TemporalError::new(format!("date bounds overflow: '{input}'")))
}

/// Parses a partial or full ISO 8601 datetime string into half-open `[start, end)`.
///
/// Uses `default_offset` when the input does not specify a fixed UTC offset.
/// Named time-zone regions and intervals whose exclusive `end` overflows are rejected.
pub fn parse_datetime_bounds(
    input: &str,
    default_offset: UtcOffset,
) -> TemporalResult<TemporalBounds<OffsetDateTime>> {
    let text = input.trim();
    if text.contains('[') {
        return Err(TemporalError::new(format!(
            "named time zones are not supported, use a UTC offset: '{input}'"
        )));
    }
    let (date_text, time_text) = split_date_time(text, input, "datetime")?;
    let Some(time_text) = time_text else {
        let date_bounds = parse_date_bounds(date_text)?;
        let start = attach(date_bounds.start.with_time(Time::MIDNIGHT), default_offset)
            .ok_or_else(|| invalid("datetime", input))?;
        let end = attach(date_bounds.end.with_time(Time::MIDNIGHT), default_offset)
            .ok_or_else(|| TemporalError::new(format!("datetime bounds overflow: '{input}'")))?;
        return TemporalBounds::checked(start, end, date_bounds.precision);
    };
    let (start_date, date_precision) =
        parse_date_with_precision(date_text, true).map_err(|_| invalid("datetime", input))?;
    if date_precision != TemporalPrecision::Day {
        return Err(invalid("datetime", input));
    }
    let (clock, offset_text) = split_offset(time_text);
    let offset = match offset_text {
        Some(offset_text) => parse_offset(offset_text).map_err(|_| invalid("datetime", input))?,
        None => default_offset,
    };
    let (time, precision, step_nanos) = parse_time_with_precision(clock, "datetime", input)?;
    let start =
        attach(start_date.with_time(time), offset).ok_or_else(|| invalid("datetime", input))?;
    let end = add_step_checked(start, offset, step_nanos, input)?;
    TemporalBounds::checked(start, end, precision)
}

fn add_step_checked(
    start: OffsetDateTime,
    offset: UtcOffset,
    step_nanos: i128,
    input: impl std::fmt::Display,
) -> TemporalResult<OffsetDateTime> {
    let overflow = || TemporalError::new(format!("datetime bounds overflow: '{input}'"));
    let end_nanos = start
        .unix_timestamp_nanos()
        .checked_add(step_nanos)
        .ok_or_else(overflow)?;
    let end_utc = from_epoch_nanos(end_nanos).ok_or_else(overflow)?;
    end_utc.checked_to_offset(offset).ok_or_else(overflow)
}

pub(super) fn evaluate_date_bounds(arg: &Value) -> TemporalResult<Value> {
    let bounds = match arg {
        Value::String(text) => parse_date_bounds(text)?,
        Value::Date(date) => TemporalBounds {
            start: *date,
            end: next_day(*date, date)?,
            precision: TemporalPrecision::Day,
        },
        _ => {
            return Err(TemporalError::new(
                "date.bounds() expects a string or date value",
            ));
        }
    };
    Ok(bounds_map(
        Value::Date(bounds.start),
        Value::Date(bounds.end),
        bounds.precision,
    ))
}

pub(super) fn evaluate_datetime_bounds(arg: &Value, tz: Option<&Value>) -> TemporalResult<Value> {
    let default_offset = match tz {
        None => offset_from_seconds(0).expect("UTC offset"),
        Some(Value::String(text)) => parse_offset(text)?,
        Some(_) => {
            return Err(TemporalError::new(
                "datetime.bounds() timezone argument must be a string offset",
            ));
        }
    };
    let bounds = match arg {
        Value::String(text) => parse_datetime_bounds(text, default_offset)?,
        Value::Date(date) => {
            let start = attach(date.with_time(Time::MIDNIGHT), default_offset)
                .ok_or_else(|| TemporalError::new("datetime bounds overflow"))?;
            let end_date = next_day(*date, date)?;
            let end = attach(end_date.with_time(Time::MIDNIGHT), default_offset)
                .ok_or_else(|| TemporalError::new("datetime bounds overflow"))?;
            TemporalBounds {
                start,
                end,
                precision: TemporalPrecision::Day,
            }
        }
        Value::LocalDateTime(local) => {
            let start = attach(*local, default_offset)
                .ok_or_else(|| TemporalError::new("datetime bounds overflow"))?;
            let end = add_step_checked(start, default_offset, 1, local)?;
            TemporalBounds {
                start,
                end,
                precision: TemporalPrecision::Nanosecond,
            }
        }
        Value::DateTime(dt) => {
            let end = add_step_checked(*dt, dt.offset(), 1, dt)?;
            TemporalBounds {
                start: *dt,
                end,
                precision: TemporalPrecision::Nanosecond,
            }
        }
        _ => {
            return Err(TemporalError::new(
                "datetime.bounds() expects a string or temporal instant",
            ));
        }
    };
    Ok(bounds_map(
        Value::DateTime(bounds.start),
        Value::DateTime(bounds.end),
        bounds.precision,
    ))
}

fn bounds_map(start: Value, end: Value, precision: TemporalPrecision) -> Value {
    let mut map = BTreeMap::new();
    map.insert("start".to_string(), start);
    map.insert("end".to_string(), end);
    map.insert(
        "precision".to_string(),
        Value::String(precision.as_str().to_string()),
    );
    Value::Map(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_lazy_display_preserves_outputs_and_overflow_errors() {
        let date = date_from_ymd(2026, 6, 15).unwrap();
        let time_mid = Time::from_hms_nano(12, 30, 45, 123_456_789).unwrap();
        let local = time::PrimitiveDateTime::new(date, time_mid);
        let offset = offset_from_seconds(2 * 3600).unwrap();
        let dt = attach(local, offset).unwrap();

        // Happy paths: Date, LocalDateTime, DateTime, and String inputs.
        let Value::Map(db) = evaluate_date_bounds(&Value::Date(date)).unwrap() else {
            panic!("expected map");
        };
        assert_eq!(db.get("start"), Some(&Value::Date(date)));
        assert_eq!(
            db.get("end"),
            Some(&Value::Date(date_from_ymd(2026, 6, 16).unwrap()))
        );
        assert_eq!(db.get("precision"), Some(&Value::String("day".into())));

        let Value::Map(dt_from_date) = evaluate_datetime_bounds(&Value::Date(date), None).unwrap()
        else {
            panic!("expected map");
        };
        assert_eq!(
            dt_from_date.get("start"),
            Some(&Value::DateTime(
                attach(date.with_time(Time::MIDNIGHT), UtcOffset::UTC).unwrap()
            ))
        );
        assert_eq!(
            dt_from_date.get("end"),
            Some(&Value::DateTime(
                attach(
                    date_from_ymd(2026, 6, 16)
                        .unwrap()
                        .with_time(Time::MIDNIGHT),
                    UtcOffset::UTC
                )
                .unwrap()
            ))
        );
        assert_eq!(
            dt_from_date.get("precision"),
            Some(&Value::String("day".into()))
        );

        let Value::Map(dt_from_local) = evaluate_datetime_bounds(
            &Value::LocalDateTime(local),
            Some(&Value::String("+02:00".into())),
        )
        .unwrap() else {
            panic!("expected map");
        };
        assert_eq!(dt_from_local.get("start"), Some(&Value::DateTime(dt)));
        assert_eq!(
            dt_from_local.get("end"),
            Some(&Value::DateTime(dt + SignedDuration::nanoseconds(1)))
        );
        assert_eq!(
            dt_from_local.get("precision"),
            Some(&Value::String("nanosecond".into()))
        );

        let Value::Map(dt_from_dt) = evaluate_datetime_bounds(&Value::DateTime(dt), None).unwrap()
        else {
            panic!("expected map");
        };
        assert_eq!(dt_from_dt.get("start"), Some(&Value::DateTime(dt)));
        assert_eq!(
            dt_from_dt.get("end"),
            Some(&Value::DateTime(dt + SignedDuration::nanoseconds(1)))
        );

        // String path regression check.
        let Value::Map(str_date) = evaluate_date_bounds(&Value::String("2026-06".into())).unwrap()
        else {
            panic!("expected map");
        };
        assert_eq!(
            str_date.get("start"),
            Some(&Value::Date(date_from_ymd(2026, 6, 1).unwrap()))
        );
        assert_eq!(
            str_date.get("end"),
            Some(&Value::Date(date_from_ymd(2026, 7, 1).unwrap()))
        );
        assert_eq!(
            str_date.get("precision"),
            Some(&Value::String("month".into()))
        );

        let Value::Map(str_dt) =
            evaluate_datetime_bounds(&Value::String("2026-06-15T12:30Z".into()), None).unwrap()
        else {
            panic!("expected map");
        };
        assert_eq!(
            str_dt.get("precision"),
            Some(&Value::String("minute".into()))
        );

        // Overflow errors keep exact `'...'` quoted formatting matching `.to_string()`.
        let max_date = Date::MAX;
        let err = evaluate_date_bounds(&Value::Date(max_date)).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("date bounds overflow: '{max_date}'")
        );
        let err_dt_date = evaluate_datetime_bounds(&Value::Date(max_date), None).unwrap_err();
        assert_eq!(
            err_dt_date.to_string(),
            format!("date bounds overflow: '{max_date}'")
        );

        let max_time = Time::from_hms_nano(23, 59, 59, 999_999_999).unwrap();
        let max_local = time::PrimitiveDateTime::new(max_date, max_time);
        let err_local =
            evaluate_datetime_bounds(&Value::LocalDateTime(max_local), None).unwrap_err();
        assert_eq!(
            err_local.to_string(),
            format!("datetime bounds overflow: '{max_local}'")
        );

        let max_dt = attach(max_local, UtcOffset::UTC).unwrap();
        let err_dt = evaluate_datetime_bounds(&Value::DateTime(max_dt), None).unwrap_err();
        assert_eq!(
            err_dt.to_string(),
            format!("datetime bounds overflow: '{max_dt}'")
        );
    }
}
