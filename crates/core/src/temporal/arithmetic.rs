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

//! Temporal arithmetic, `duration.between` and truncation.

use super::types::*;
use super::Weekday;

use crate::temporal::{Date, PlainDateTime, SignedDuration, Time, UtcOffset};

use super::construct::{attach, kind_name, DurationBuilder, Number};
use super::{
    delta_nanos, is_temporal, Duration, TemporalError, TemporalKind, TemporalResult, NANOS_PER_DAY,
};
use crate::Value;

/// The arithmetic operators that accept temporal operands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalArithmeticOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

impl TemporalArithmeticOp {
    const fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Remainder => "%",
        }
    }
}

fn overflow() -> TemporalError {
    TemporalError::new("temporal arithmetic result is out of range")
}

const fn is_instant(value: &Value) -> bool {
    matches!(
        value,
        Value::Date(_) | Value::LocalTime(_) | Value::LocalDateTime(_) | Value::DateTime(_)
    )
}

/// Evaluates `left op right` when either operand is temporal; returns
/// `None` for non-temporal operands so numeric arithmetic stays unchanged.
/// NULL operands must be handled by the caller.
///
/// Supported: instant ± duration, duration + instant, duration ± duration,
/// duration × number, number × duration and duration ÷ number.
pub fn arithmetic(
    left: &Value,
    op: TemporalArithmeticOp,
    right: &Value,
) -> Option<TemporalResult<Value>> {
    if !is_temporal(left) && !is_temporal(right) {
        return None;
    }
    use TemporalArithmeticOp as Op;
    Some(match (op, left, right) {
        (Op::Add, Value::Duration(left), Value::Duration(right)) => left
            .checked_add(**right)
            .map(Value::duration)
            .ok_or_else(overflow),
        (Op::Subtract, Value::Duration(left), Value::Duration(right)) => left
            .checked_sub(**right)
            .map(Value::duration)
            .ok_or_else(overflow),
        (Op::Add, instant, Value::Duration(duration))
        | (Op::Add, Value::Duration(duration), instant)
            if is_instant(instant) =>
        {
            add_duration(instant, duration)
        }
        (Op::Subtract, instant, Value::Duration(duration)) if is_instant(instant) => duration
            .checked_neg()
            .ok_or_else(overflow)
            .and_then(|duration| add_duration(instant, &duration)),
        (Op::Multiply, Value::Duration(duration), factor)
        | (Op::Multiply, factor, Value::Duration(duration))
            if matches!(factor, Value::Int(_) | Value::Float(_)) =>
        {
            scale(duration, factor, false)
        }
        (Op::Divide, Value::Duration(duration), divisor)
            if matches!(divisor, Value::Int(_) | Value::Float(_)) =>
        {
            scale(duration, divisor, true)
        }
        _ => Err(TemporalError::new(format!(
            "unsupported temporal arithmetic: {} {} {}",
            kind_name(left),
            op.symbol(),
            kind_name(right)
        ))),
    })
}

fn add_months(date: Date, months: i64) -> Option<Date> {
    let index = i64::from(date.year())
        .checked_mul(12)?
        .checked_add(i64::from(date.month() as u8 - 1))?
        .checked_add(months)?;
    let year = i32::try_from(index.div_euclid(12)).ok()?;
    let month = index.rem_euclid(12) as u32 + 1;
    let mut day = u32::from(date.day());
    loop {
        if let Some(date) = date_from_ymd(year, month, day) {
            return Some(date);
        }
        if day <= 28 {
            return None;
        }
        day -= 1;
    }
}

fn add_to_local_datetime(value: PlainDateTime, duration: &Duration) -> Option<PlainDateTime> {
    add_months(value.date(), duration.months)?
        .with_time(value.time())
        .checked_add(duration_days(duration.days)?)?
        .checked_add(duration.time)
}

/// Adds a duration: months first (clamping the day of month), then days,
/// then the exact time. Dates ignore the sub-day remainder of the time part
/// and local times ignore months and days, as in openCypher.
fn add_duration(instant: &Value, duration: &Duration) -> TemporalResult<Value> {
    let result = match instant {
        Value::Date(date) => {
            let whole_days = i64::try_from(duration.time_nanos() / NANOS_PER_DAY).ok();
            whole_days
                .and_then(|whole_days| duration.days.checked_add(whole_days))
                .and_then(duration_days)
                .and_then(|days| add_months(*date, duration.months)?.checked_add(days))
                .map(Value::Date)
        }
        Value::LocalTime(time) => Some(Value::LocalTime(*time + duration.time)),
        Value::LocalDateTime(value) => {
            add_to_local_datetime(*value, duration).map(Value::LocalDateTime)
        }
        Value::DateTime(value) => add_to_local_datetime(local_datetime(*value), duration)
            .and_then(|local| attach(local, value.offset()))
            .map(Value::DateTime),
        _ => unreachable!("callers pass temporal instants"),
    };
    result.ok_or_else(overflow)
}

/// `duration * number` and `duration / number`.
///
/// Multiplying by an integer is exact. Dividing by an integer is exact when
/// it divides every component (`duration({hours: 10000}) / 2`). Otherwise
/// the components are scaled in `f64` and fractions cascade into smaller
/// units, which is approximate: an exact time part beyond 2^53 nanoseconds
/// (about 104 days) loses nanosecond precision.
fn scale(duration: &Duration, factor: &Value, divide: bool) -> TemporalResult<Value> {
    if let (Value::Int(factor), false) = (factor, divide) {
        let factor = *factor;
        return duration
            .months
            .checked_mul(factor)
            .zip(duration.days.checked_mul(factor))
            .zip(duration.time_nanos().checked_mul(i128::from(factor)))
            .and_then(|((months, days), nanos)| Duration::from_parts(months, days, nanos))
            .map(Value::duration)
            .ok_or_else(overflow);
    }
    if let (Value::Int(divisor), true) = (factor, divide) {
        let divisor = *divisor;
        if divisor == 0 {
            return Err(TemporalError::new("division by zero"));
        }
        let nanos = duration.time_nanos();
        if duration.months.checked_rem(divisor) == Some(0)
            && duration.days.checked_rem(divisor) == Some(0)
            && nanos.checked_rem(i128::from(divisor)) == Some(0)
        {
            return duration
                .months
                .checked_div(divisor)
                .zip(duration.days.checked_div(divisor))
                .zip(nanos.checked_div(i128::from(divisor)))
                .and_then(|((months, days), nanos)| Duration::from_parts(months, days, nanos))
                .map(Value::duration)
                .ok_or_else(overflow);
        }
    }
    let factor = match factor {
        Value::Int(value) => *value as f64,
        Value::Float(value) => *value,
        _ => unreachable!("callers pass numeric factors"),
    };
    if divide && factor == 0.0 {
        return Err(TemporalError::new("division by zero"));
    }
    let factor = if divide { 1.0 / factor } else { factor };
    if !factor.is_finite() {
        return Err(overflow());
    }
    let mut builder = DurationBuilder::default();
    builder.add("months", Number::Float(duration.months as f64 * factor))?;
    builder.add("days", Number::Float(duration.days as f64 * factor))?;
    builder.add(
        "nanoseconds",
        Number::Float(duration.time_nanos() as f64 * factor),
    )?;
    builder.finish().map(Value::duration)
}

/// Which part of `duration.between` a function returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BetweenMode {
    /// `duration.between`: months, then days, then the exact remainder.
    Full,
    /// `duration.inMonths`: whole months only.
    Months,
    /// `duration.inDays`: whole days only.
    Days,
    /// `duration.inSeconds`: the exact time difference only.
    Seconds,
}

struct Parts {
    date: Option<Date>,
    time: Option<Time>,
    offset: Option<UtcOffset>,
}

fn parts(value: &Value) -> Option<Parts> {
    Some(match value {
        Value::Date(date) => Parts {
            date: Some(*date),
            time: None,
            offset: None,
        },
        Value::LocalTime(time) => Parts {
            date: None,
            time: Some(*time),
            offset: None,
        },
        Value::LocalDateTime(value) => Parts {
            date: Some(value.date()),
            time: Some(value.time()),
            offset: None,
        },
        Value::DateTime(value) => Parts {
            date: Some(value.date()),
            time: Some(value.time()),
            offset: Some(value.offset()),
        },
        _ => return None,
    })
}

fn month_difference(start: PlainDateTime, end: PlainDateTime) -> Option<i64> {
    let index =
        |value: PlainDateTime| i64::from(value.year()) * 12 + i64::from(value.month() as u32 - 1);
    let mut months = index(end) - index(start);
    let shifted = |months: i64| -> Option<PlainDateTime> {
        Some(add_months(start.date(), months)?.with_time(start.time()))
    };
    if months > 0 && shifted(months)? > end {
        months -= 1;
    } else if months < 0 && shifted(months)? < end {
        months += 1;
    }
    Some(months)
}

/// `duration.between(a, b)` and the `duration.in*` variants. Zoned values
/// are compared on one timeline (b is re-expressed in a's offset); a local
/// value paired with a zoned one is read in the zoned value's offset. When
/// either value has no date, only the times are compared.
pub(crate) fn between(left: &Value, right: &Value, mode: BetweenMode) -> TemporalResult<Value> {
    let (Some(start), Some(mut end)) = (parts(left), parts(right)) else {
        return Err(TemporalError::new(format!(
            "duration.between() expects two temporal instants, got {} and {}",
            kind_name(left),
            kind_name(right)
        )));
    };
    if let (Some(start_offset), Some(end_offset)) = (start.offset, end.offset) {
        let local = end
            .date
            .expect("zoned values have a date")
            .with_time(end.time.expect("zoned values have a time"));
        let shifted = local
            .checked_sub(SignedDuration::seconds(i64::from(
                end_offset.whole_seconds(),
            )))
            .and_then(|utc| {
                utc.checked_add(SignedDuration::seconds(i64::from(
                    start_offset.whole_seconds(),
                )))
            })
            .ok_or_else(overflow)?;
        end.date = Some(shifted.date());
        end.time = Some(shifted.time());
    }
    let zero = Duration::default();
    let (Some(start_date), Some(end_date)) = (start.date, end.date) else {
        let start_time = start.time.unwrap_or(Time::MIDNIGHT);
        let end_time = end.time.unwrap_or(Time::MIDNIGHT);
        let nanos = delta_nanos(end_time - start_time);
        return Ok(Value::duration(match mode {
            BetweenMode::Full | BetweenMode::Seconds => {
                Duration::from_parts(0, 0, nanos).ok_or_else(overflow)?
            }
            BetweenMode::Months | BetweenMode::Days => zero,
        }));
    };
    let start = start_date.with_time(start.time.unwrap_or(Time::MIDNIGHT));
    let end = end_date.with_time(end.time.unwrap_or(Time::MIDNIGHT));
    let exact = delta_nanos(end - start);
    let duration = match mode {
        BetweenMode::Seconds => Duration::from_parts(0, 0, exact),
        BetweenMode::Days => Duration::from_parts(0, (exact / NANOS_PER_DAY) as i64, 0),
        BetweenMode::Months | BetweenMode::Full => {
            let months = month_difference(start, end).ok_or_else(overflow)?;
            if mode == BetweenMode::Months {
                Duration::from_parts(months, 0, 0)
            } else {
                let middle = add_months(start.date(), months)
                    .ok_or_else(overflow)?
                    .with_time(start.time());
                let remainder = delta_nanos(end - middle);
                let days = remainder / NANOS_PER_DAY;
                Duration::from_parts(months, days as i64, remainder - days * NANOS_PER_DAY)
            }
        }
    };
    duration.map(Value::duration).ok_or_else(overflow)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TruncateDateUnit {
    Millennium,
    Century,
    Decade,
    Year,
    WeekYear,
    Quarter,
    Month,
    Week,
    Day,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TruncateTimeUnit {
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TruncateUnit {
    Date(TruncateDateUnit),
    Time(TruncateTimeUnit),
}

impl TruncateUnit {
    fn parse(unit: &str) -> Option<Self> {
        match unit.len() {
            3 if unit.eq_ignore_ascii_case("day") => Some(Self::Date(TruncateDateUnit::Day)),
            4 => {
                if unit.eq_ignore_ascii_case("year") {
                    Some(Self::Date(TruncateDateUnit::Year))
                } else if unit.eq_ignore_ascii_case("week") {
                    Some(Self::Date(TruncateDateUnit::Week))
                } else if unit.eq_ignore_ascii_case("hour") {
                    Some(Self::Time(TruncateTimeUnit::Hour))
                } else {
                    None
                }
            }
            5 if unit.eq_ignore_ascii_case("month") => Some(Self::Date(TruncateDateUnit::Month)),
            6 => {
                if unit.eq_ignore_ascii_case("decade") {
                    Some(Self::Date(TruncateDateUnit::Decade))
                } else if unit.eq_ignore_ascii_case("minute") {
                    Some(Self::Time(TruncateTimeUnit::Minute))
                } else if unit.eq_ignore_ascii_case("second") {
                    Some(Self::Time(TruncateTimeUnit::Second))
                } else {
                    None
                }
            }
            7 => {
                if unit.eq_ignore_ascii_case("century") {
                    Some(Self::Date(TruncateDateUnit::Century))
                } else if unit.eq_ignore_ascii_case("quarter") {
                    Some(Self::Date(TruncateDateUnit::Quarter))
                } else {
                    None
                }
            }
            8 if unit.eq_ignore_ascii_case("weekyear") => {
                Some(Self::Date(TruncateDateUnit::WeekYear))
            }
            10 if unit.eq_ignore_ascii_case("millennium") => {
                Some(Self::Date(TruncateDateUnit::Millennium))
            }
            11 => {
                if unit.eq_ignore_ascii_case("millisecond") {
                    Some(Self::Time(TruncateTimeUnit::Millisecond))
                } else if unit.eq_ignore_ascii_case("microsecond") {
                    Some(Self::Time(TruncateTimeUnit::Microsecond))
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

fn truncate_date(date: Date, unit: TruncateDateUnit) -> Option<Date> {
    let year_start = |year: i32| date_from_ymd(year, 1, 1);
    match unit {
        TruncateDateUnit::Millennium => year_start(date.year() - date.year().rem_euclid(1000)),
        TruncateDateUnit::Century => year_start(date.year() - date.year().rem_euclid(100)),
        TruncateDateUnit::Decade => year_start(date.year() - date.year().rem_euclid(10)),
        TruncateDateUnit::Year => year_start(date.year()),
        TruncateDateUnit::WeekYear => {
            date_from_iso_week(date.to_iso_week_date().0, 1, Weekday::Monday)
        }
        TruncateDateUnit::Quarter => {
            date_from_ymd(date.year(), (date.month() as u32 - 1) / 3 * 3 + 1, 1)
        }
        TruncateDateUnit::Month => date_from_ymd(date.year(), date.month() as u32, 1),
        TruncateDateUnit::Week => date.checked_sub(SignedDuration::days(i64::from(
            date.weekday().number_days_from_monday(),
        ))),
        TruncateDateUnit::Day => Some(date),
    }
}

fn truncate_time(time: Time, unit: TruncateTimeUnit) -> Option<Time> {
    let nanos = time.nanosecond();
    match unit {
        TruncateTimeUnit::Hour => Time::from_hms(time.hour(), 0, 0).ok(),
        TruncateTimeUnit::Minute => Time::from_hms(time.hour(), time.minute(), 0).ok(),
        TruncateTimeUnit::Second => Time::from_hms(time.hour(), time.minute(), time.second()).ok(),
        TruncateTimeUnit::Millisecond => time_from_hms_nano(
            u32::from(time.hour()),
            u32::from(time.minute()),
            u32::from(time.second()),
            nanos - nanos % 1_000_000,
        ),
        TruncateTimeUnit::Microsecond => time_from_hms_nano(
            u32::from(time.hour()),
            u32::from(time.minute()),
            u32::from(time.second()),
            nanos - nanos % 1_000,
        ),
    }
}

/// `date.truncate(unit, value)` and its `localtime`, `localdatetime` and
/// `datetime` siblings. Zoned results keep the input offset (UTC for local
/// inputs).
pub fn truncate(kind: TemporalKind, unit: &str, value: &Value) -> TemporalResult<Value> {
    let Some(source) = parts(value) else {
        return Err(TemporalError::new(format!(
            "{}.truncate() expects a temporal instant, got {}",
            kind.function_name(),
            kind_name(value)
        )));
    };
    if kind.has_date() && source.date.is_none() {
        return Err(TemporalError::new(format!(
            "{}.truncate() cannot truncate a {} value",
            kind.function_name(),
            kind_name(value)
        )));
    }
    let (date, time) = match TruncateUnit::parse(unit) {
        Some(TruncateUnit::Date(unit_kind)) => {
            if kind == TemporalKind::LocalTime && unit_kind != TruncateDateUnit::Day {
                return Err(TemporalError::new(format!(
                    "{}.truncate() does not support unit '{unit}'",
                    kind.function_name()
                )));
            }
            (
                source
                    .date
                    .map(|date| truncate_date(date, unit_kind).ok_or_else(overflow))
                    .transpose()?,
                Time::MIDNIGHT,
            )
        }
        Some(TruncateUnit::Time(unit_kind)) if kind.has_time() => (
            source.date,
            truncate_time(source.time.unwrap_or(Time::MIDNIGHT), unit_kind).ok_or_else(overflow)?,
        ),
        _ => {
            return Err(TemporalError::new(format!(
                "{}.truncate() does not support unit '{unit}'",
                kind.function_name()
            )));
        }
    };
    Ok(match kind {
        TemporalKind::Date => Value::Date(date.expect("date kinds have a date")),
        TemporalKind::LocalTime => Value::LocalTime(time),
        TemporalKind::LocalDateTime => {
            Value::LocalDateTime(date.expect("date kinds have a date").with_time(time))
        }
        TemporalKind::DateTime => attach(
            date.expect("date kinds have a date").with_time(time),
            source
                .offset
                .unwrap_or_else(|| offset_from_seconds(0).expect("UTC offset")),
        )
        .map(Value::DateTime)
        .ok_or_else(overflow)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_matches_units_case_insensitively_and_preserves_errors() {
        let dt = Value::DateTime(
            attach(
                date_from_ymd(2026, 10, 30)
                    .unwrap()
                    .with_time(time_from_hms_nano(12, 34, 56, 789_654_321).unwrap()),
                offset_from_seconds(7_200).unwrap(),
            )
            .unwrap(),
        );
        let iso_edge = Value::Date(date_from_ymd(2027, 1, 1).unwrap());
        let local_time = Value::LocalTime(time_from_hms_nano(12, 34, 56, 789_654_321).unwrap());
        let local_dt = Value::LocalDateTime(
            date_from_ymd(2026, 10, 30)
                .unwrap()
                .with_time(time_from_hms_nano(12, 34, 56, 789_654_321).unwrap()),
        );

        let date_cases = [
            ("MiLlEnNiUm", date_from_ymd(2000, 1, 1).unwrap()),
            ("CENTURY", date_from_ymd(2000, 1, 1).unwrap()),
            ("Decade", date_from_ymd(2020, 1, 1).unwrap()),
            ("YEAR", date_from_ymd(2026, 1, 1).unwrap()),
            ("QuArTeR", date_from_ymd(2026, 10, 1).unwrap()),
            ("MONTH", date_from_ymd(2026, 10, 1).unwrap()),
            ("WeEk", date_from_ymd(2026, 10, 26).unwrap()),
            ("Day", date_from_ymd(2026, 10, 30).unwrap()),
        ];
        for (unit, expected) in date_cases {
            assert_eq!(
                truncate(TemporalKind::Date, unit, &dt).unwrap(),
                Value::Date(expected),
                "date.truncate({unit})"
            );
        }
        assert_eq!(
            truncate(TemporalKind::Date, "weekYear", &iso_edge).unwrap(),
            Value::Date(date_from_ymd(2025, 12, 29).unwrap())
        );

        let time_cases = [
            ("HOUR", time_from_hms_nano(12, 0, 0, 0).unwrap()),
            ("MiNuTe", time_from_hms_nano(12, 34, 0, 0).unwrap()),
            ("SECOND", time_from_hms_nano(12, 34, 56, 0).unwrap()),
            (
                "MilliSecond",
                time_from_hms_nano(12, 34, 56, 789_000_000).unwrap(),
            ),
            (
                "MICROSECOND",
                time_from_hms_nano(12, 34, 56, 789_654_000).unwrap(),
            ),
        ];
        for (unit, expected) in time_cases {
            assert_eq!(
                truncate(TemporalKind::LocalTime, unit, &dt).unwrap(),
                Value::LocalTime(expected),
                "localtime.truncate({unit})"
            );
            assert_eq!(
                truncate(TemporalKind::LocalDateTime, unit, &local_dt).unwrap(),
                Value::LocalDateTime(date_from_ymd(2026, 10, 30).unwrap().with_time(expected)),
                "localdatetime.truncate({unit})"
            );
            assert_eq!(
                truncate(TemporalKind::DateTime, unit, &dt).unwrap(),
                Value::DateTime(
                    attach(
                        date_from_ymd(2026, 10, 30).unwrap().with_time(expected),
                        offset_from_seconds(7_200).unwrap(),
                    )
                    .unwrap()
                ),
                "datetime.truncate({unit})"
            );
        }

        // LocalTime allows `day` (truncating to midnight) and rejects every other date unit.
        assert_eq!(
            truncate(TemporalKind::LocalTime, "Day", &local_time).unwrap(),
            Value::LocalTime(Time::MIDNIGHT)
        );
        for unit in [
            "millennium",
            "CENTURY",
            "decade",
            "YEAR",
            "weekYear",
            "quarter",
            "month",
            "week",
        ] {
            assert_eq!(
                truncate(TemporalKind::LocalTime, unit, &local_time)
                    .unwrap_err()
                    .to_string(),
                format!("localtime.truncate() does not support unit '{unit}'")
            );
        }

        // Error message byte-for-byte parity across all 4 error branches.
        assert_eq!(
            truncate(TemporalKind::Date, "day", &Value::Int(1))
                .unwrap_err()
                .to_string(),
            "date.truncate() expects a temporal instant, got INTEGER"
        );
        for (kind, name) in [
            (TemporalKind::Date, "date"),
            (TemporalKind::LocalDateTime, "localdatetime"),
            (TemporalKind::DateTime, "datetime"),
        ] {
            assert_eq!(
                truncate(kind, "day", &local_time).unwrap_err().to_string(),
                format!("{name}.truncate() cannot truncate a LOCAL TIME value")
            );
        }
        assert_eq!(
            truncate(TemporalKind::Date, "HOUR", &dt)
                .unwrap_err()
                .to_string(),
            "date.truncate() does not support unit 'HOUR'"
        );
        assert_eq!(
            truncate(TemporalKind::DateTime, "FortNight", &dt)
                .unwrap_err()
                .to_string(),
            "datetime.truncate() does not support unit 'FortNight'"
        );
        assert_eq!(
            truncate(TemporalKind::Date, "yeár", &dt)
                .unwrap_err()
                .to_string(),
            "date.truncate() does not support unit 'yeár'"
        );
    }
}
