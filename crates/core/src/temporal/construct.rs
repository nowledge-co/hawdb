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

//! Constructors: strings, maps, conversions between temporal kinds, the
//! statement clock and epoch values.

use super::types::*;
use super::SignedDuration;

use std::collections::BTreeMap;

use crate::temporal::{Date, OffsetDateTime, PlainDateTime, Time, UtcOffset};

use super::parse::{parse_offset, weekday_from_number};
use super::{
    parse_date, parse_datetime, parse_duration, parse_local_datetime, parse_local_time, Duration,
    TemporalError, TemporalKind, TemporalResult, AVERAGE_DAYS_PER_MONTH, NANOS_PER_DAY,
    NANOS_PER_SECOND,
};
use crate::Value;

fn utc() -> UtcOffset {
    offset_from_seconds(0).expect("UTC offset")
}

/// A numeric duration component.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Number {
    Int(i64),
    Float(f64),
    /// An exact decimal from ISO text: `±whole.fraction` with `digits`
    /// fractional digits (at most 18).
    Decimal {
        negative: bool,
        whole: u64,
        fraction: u64,
        digits: u32,
    },
}

impl Number {
    fn as_f64(self) -> f64 {
        match self {
            Self::Int(value) => value as f64,
            Self::Float(value) => value,
            Self::Decimal {
                negative,
                whole,
                fraction,
                digits,
            } => {
                let magnitude = whole as f64 + fraction as f64 / 10f64.powi(digits as i32);
                if negative {
                    -magnitude
                } else {
                    magnitude
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum DurationUnit {
    Months(i128),
    Days(i128),
    Nanos(i128),
}

fn duration_unit(key: &str) -> Option<DurationUnit> {
    let unit = match key.len() {
        4 if key.eq_ignore_ascii_case("days") => DurationUnit::Days(1),
        5 if key.eq_ignore_ascii_case("years") => DurationUnit::Months(12),
        5 if key.eq_ignore_ascii_case("weeks") => DurationUnit::Days(7),
        5 if key.eq_ignore_ascii_case("hours") => DurationUnit::Nanos(3_600 * NANOS_PER_SECOND),
        6 if key.eq_ignore_ascii_case("months") => DurationUnit::Months(1),
        7 if key.eq_ignore_ascii_case("minutes") => DurationUnit::Nanos(60 * NANOS_PER_SECOND),
        7 if key.eq_ignore_ascii_case("seconds") => DurationUnit::Nanos(NANOS_PER_SECOND),
        8 if key.eq_ignore_ascii_case("quarters") => DurationUnit::Months(3),
        11 if key.eq_ignore_ascii_case("nanoseconds") => DurationUnit::Nanos(1),
        12 if key.eq_ignore_ascii_case("milliseconds") => DurationUnit::Nanos(1_000_000),
        12 if key.eq_ignore_ascii_case("microseconds") => DurationUnit::Nanos(1_000),
        _ => return None,
    };
    Some(unit)
}

fn out_of_range() -> TemporalError {
    TemporalError::new("duration is out of range")
}

/// Accumulates duration components exactly for integers. Fractional values
/// cascade downward: fractional months become days through the average
/// month, fractional days become nanoseconds.
#[derive(Debug, Default)]
pub(crate) struct DurationBuilder {
    months: i128,
    days: i128,
    nanos: i128,
    fractional_months: f64,
    fractional_days: f64,
    fractional_nanos: f64,
}

impl DurationBuilder {
    pub(crate) fn add(&mut self, key: &str, value: Number) -> TemporalResult<()> {
        let unit = duration_unit(key)
            .ok_or_else(|| TemporalError::new(format!("unknown duration component '{key}'")))?;
        let (target, fraction, factor) = match unit {
            DurationUnit::Months(factor) => (&mut self.months, &mut self.fractional_months, factor),
            DurationUnit::Days(factor) => (&mut self.days, &mut self.fractional_days, factor),
            DurationUnit::Nanos(factor) => (&mut self.nanos, &mut self.fractional_nanos, factor),
        };
        match value {
            Number::Int(value) => {
                *target = i128::from(value)
                    .checked_mul(factor)
                    .and_then(|value| target.checked_add(value))
                    .ok_or_else(out_of_range)?;
            }
            Number::Decimal {
                negative,
                whole,
                fraction: digits_value,
                digits,
            } if matches!(unit, DurationUnit::Nanos(_)) => {
                // Exact: ISO seconds keep all nine fractional digits.
                let scale = 10i128.pow(digits);
                let magnitude = i128::from(whole)
                    .checked_mul(factor)
                    .and_then(|value| value.checked_add(i128::from(digits_value) * factor / scale))
                    .ok_or_else(out_of_range)?;
                let signed = if negative { -magnitude } else { magnitude };
                *target = target.checked_add(signed).ok_or_else(out_of_range)?;
            }
            value @ (Number::Float(_) | Number::Decimal { .. }) => {
                let total = value.as_f64() * factor as f64;
                if !total.is_finite() || total.abs() >= 1e36 {
                    return Err(out_of_range());
                }
                let whole = total.trunc();
                *target = target.checked_add(whole as i128).ok_or_else(out_of_range)?;
                *fraction += total - whole;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> TemporalResult<Duration> {
        let days_from_months = self.fractional_months * AVERAGE_DAYS_PER_MONTH;
        let whole_days = days_from_months.trunc();
        let fractional_days = self.fractional_days + (days_from_months - whole_days);
        let nanos_from_days = fractional_days * NANOS_PER_DAY as f64 + self.fractional_nanos;
        let days = self
            .days
            .checked_add(whole_days as i128)
            .ok_or_else(out_of_range)?;
        let nanos = self
            .nanos
            .checked_add(nanos_from_days.round() as i128)
            .ok_or_else(out_of_range)?;
        Duration::from_parts(
            i64::try_from(self.months).map_err(|_| out_of_range())?,
            i64::try_from(days).map_err(|_| out_of_range())?,
            nanos,
        )
        .ok_or_else(out_of_range)
    }
}

/// `duration(string | map | duration)`.
pub(crate) fn duration(value: &Value) -> TemporalResult<Value> {
    match value {
        Value::Duration(duration) => Ok(Value::duration(**duration)),
        Value::String(text) => parse_duration(text).map(Value::duration),
        Value::Map(map) => {
            let mut builder = DurationBuilder::default();
            for (key, value) in map {
                let number = match value {
                    Value::Null => continue,
                    Value::Int(value) => Number::Int(*value),
                    Value::Float(value) => Number::Float(*value),
                    _ => {
                        return Err(TemporalError::new(format!(
                            "duration component '{key}' must be a number"
                        )))
                    }
                };
                builder.add(key, number)?;
            }
            builder.finish().map(Value::duration)
        }
        other => Err(TemporalError::new(format!(
            "duration() expects a string or map, got {}",
            kind_name(other)
        ))),
    }
}

pub(crate) fn kind_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Bool(_) => "BOOLEAN",
        Value::Int(_) => "INTEGER",
        Value::Decimal(_) => "DECIMAL",
        Value::Float(_) => "FLOAT",
        Value::String(_) => "STRING",
        Value::Binary(_) => "BINARY",
        Value::Vector(_) => "VECTOR",
        Value::Uuid(_) => "UUID",
        Value::List(_) => "LIST",
        Value::Map(_) => "MAP",
        Value::Date(_) => "DATE",
        Value::LocalTime(_) => "LOCAL TIME",
        Value::LocalDateTime(_) => "LOCAL DATETIME",
        Value::DateTime(_) => "ZONED DATETIME",
        Value::Duration(_) => "DURATION",
    }
}

/// Builds a temporal instant of `kind` from no argument (the clock), a
/// string, a map or another temporal value.
pub fn construct(
    kind: TemporalKind,
    argument: Option<&Value>,
    now: OffsetDateTime,
) -> TemporalResult<Value> {
    match argument {
        None => Ok(from_datetime(kind, now)),
        Some(Value::Null) => Ok(Value::Null),
        Some(Value::String(text)) => match kind {
            TemporalKind::Date => parse_date(text).map(Value::Date),
            TemporalKind::LocalTime => parse_local_time(text).map(Value::LocalTime),
            TemporalKind::LocalDateTime => parse_local_datetime(text).map(Value::LocalDateTime),
            TemporalKind::DateTime => parse_datetime(text).map(Value::DateTime),
        },
        Some(Value::Map(map)) => from_map(kind, map, now),
        Some(value) => convert(kind, value),
    }
}

fn from_datetime(kind: TemporalKind, value: OffsetDateTime) -> Value {
    match kind {
        TemporalKind::Date => Value::Date(value.date()),
        TemporalKind::LocalTime => Value::LocalTime(value.time()),
        TemporalKind::LocalDateTime => Value::LocalDateTime(local_datetime(value)),
        TemporalKind::DateTime => Value::DateTime(value),
    }
}

/// Converts one temporal value to another kind, keeping its local fields.
/// Local values become zoned datetimes in UTC.
pub(crate) fn convert(kind: TemporalKind, value: &Value) -> TemporalResult<Value> {
    let converted = match (kind, value) {
        (TemporalKind::Date, Value::Date(date)) => Some(Value::Date(*date)),
        (TemporalKind::Date, Value::LocalDateTime(value)) => Some(Value::Date(value.date())),
        (TemporalKind::Date, Value::DateTime(value)) => Some(Value::Date(value.date())),
        (TemporalKind::LocalTime, Value::LocalTime(time)) => Some(Value::LocalTime(*time)),
        (TemporalKind::LocalTime, Value::LocalDateTime(value)) => {
            Some(Value::LocalTime(value.time()))
        }
        (TemporalKind::LocalTime, Value::DateTime(value)) => Some(Value::LocalTime(value.time())),
        (TemporalKind::LocalDateTime, Value::LocalDateTime(value)) => {
            Some(Value::LocalDateTime(*value))
        }
        (TemporalKind::LocalDateTime, Value::DateTime(value)) => {
            Some(Value::LocalDateTime(local_datetime(*value)))
        }
        (TemporalKind::LocalDateTime, Value::Date(date)) => {
            Some(Value::LocalDateTime(date.with_time(Time::MIDNIGHT)))
        }
        (TemporalKind::DateTime, Value::DateTime(value)) => Some(Value::DateTime(*value)),
        (TemporalKind::DateTime, Value::LocalDateTime(value)) => {
            attach(*value, utc()).map(Value::DateTime)
        }
        (TemporalKind::DateTime, Value::Date(date)) => {
            attach(date.with_time(Time::MIDNIGHT), utc()).map(Value::DateTime)
        }
        _ => None,
    };
    converted.ok_or_else(|| {
        TemporalError::new(format!(
            "{}() cannot convert a {} value",
            kind.function_name(),
            kind_name(value)
        ))
    })
}

pub(crate) fn attach(value: PlainDateTime, offset: UtcOffset) -> Option<OffsetDateTime> {
    value
        .assume_offset(offset)
        .checked_to_utc()
        .map(|_| value.assume_offset(offset))
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum FieldKey {
    Year = 0,
    Month = 1,
    Day = 2,
    Week = 3,
    DayOfWeek = 4,
    OrdinalDay = 5,
    Quarter = 6,
    DayOfQuarter = 7,
    Hour = 8,
    Minute = 9,
    Second = 10,
    Millisecond = 11,
    Microsecond = 12,
    Nanosecond = 13,
    Timezone = 14,
    Date = 15,
    Time = 16,
    DateTime = 17,
    EpochMillis = 18,
    EpochSeconds = 19,
}

impl FieldKey {
    const COUNT: usize = 20;

    #[inline]
    const fn index(self) -> usize {
        self as usize
    }

    #[inline]
    const fn bit(self) -> u32 {
        1u32 << (self as u32)
    }

    #[inline]
    const fn name(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Month => "month",
            Self::Day => "day",
            Self::Week => "week",
            Self::DayOfWeek => "dayOfWeek",
            Self::OrdinalDay => "ordinalDay",
            Self::Quarter => "quarter",
            Self::DayOfQuarter => "dayOfQuarter",
            Self::Hour => "hour",
            Self::Minute => "minute",
            Self::Second => "second",
            Self::Millisecond => "millisecond",
            Self::Microsecond => "microsecond",
            Self::Nanosecond => "nanosecond",
            Self::Timezone => "timezone",
            Self::Date => "date",
            Self::Time => "time",
            Self::DateTime => "datetime",
            Self::EpochMillis => "epochMillis",
            Self::EpochSeconds => "epochSeconds",
        }
    }

    fn parse(key: &str) -> Option<Self> {
        let field = match key.len() {
            3 if key.eq_ignore_ascii_case("day") => Self::Day,
            4 if key.eq_ignore_ascii_case("year") => Self::Year,
            4 if key.eq_ignore_ascii_case("week") => Self::Week,
            4 if key.eq_ignore_ascii_case("hour") => Self::Hour,
            4 if key.eq_ignore_ascii_case("date") => Self::Date,
            4 if key.eq_ignore_ascii_case("time") => Self::Time,
            5 if key.eq_ignore_ascii_case("month") => Self::Month,
            6 if key.eq_ignore_ascii_case("minute") => Self::Minute,
            6 if key.eq_ignore_ascii_case("second") => Self::Second,
            7 if key.eq_ignore_ascii_case("quarter") => Self::Quarter,
            8 if key.eq_ignore_ascii_case("timezone") => Self::Timezone,
            8 if key.eq_ignore_ascii_case("datetime") => Self::DateTime,
            9 if key.eq_ignore_ascii_case("dayOfWeek") => Self::DayOfWeek,
            10 if key.eq_ignore_ascii_case("ordinalDay") => Self::OrdinalDay,
            10 if key.eq_ignore_ascii_case("nanosecond") => Self::Nanosecond,
            11 if key.eq_ignore_ascii_case("millisecond") => Self::Millisecond,
            11 if key.eq_ignore_ascii_case("microsecond") => Self::Microsecond,
            11 if key.eq_ignore_ascii_case("epochMillis") => Self::EpochMillis,
            12 if key.eq_ignore_ascii_case("dayOfQuarter") => Self::DayOfQuarter,
            12 if key.eq_ignore_ascii_case("epochSeconds") => Self::EpochSeconds,
            _ => return None,
        };
        Some(field)
    }
}

const DATE_KEYS_MASK: u32 = FieldKey::Year.bit()
    | FieldKey::Month.bit()
    | FieldKey::Day.bit()
    | FieldKey::Week.bit()
    | FieldKey::DayOfWeek.bit()
    | FieldKey::OrdinalDay.bit()
    | FieldKey::Quarter.bit()
    | FieldKey::DayOfQuarter.bit();

const TIME_KEYS_MASK: u32 = FieldKey::Hour.bit()
    | FieldKey::Minute.bit()
    | FieldKey::Second.bit()
    | FieldKey::Millisecond.bit()
    | FieldKey::Microsecond.bit()
    | FieldKey::Nanosecond.bit();

const EPOCH_DISALLOWED_MASK: u32 = DATE_KEYS_MASK
    | FieldKey::Hour.bit()
    | FieldKey::Minute.bit()
    | FieldKey::Second.bit()
    | FieldKey::Date.bit()
    | FieldKey::Time.bit()
    | FieldKey::DateTime.bit();

const fn allowed_fields_mask(kind: TemporalKind) -> u32 {
    let base = FieldKey::Timezone.bit();
    match kind {
        TemporalKind::Date => base | DATE_KEYS_MASK | FieldKey::Date.bit(),
        TemporalKind::LocalTime => base | TIME_KEYS_MASK | FieldKey::Time.bit(),
        TemporalKind::LocalDateTime => {
            base | DATE_KEYS_MASK
                | FieldKey::Date.bit()
                | TIME_KEYS_MASK
                | FieldKey::Time.bit()
                | FieldKey::DateTime.bit()
        }
        TemporalKind::DateTime => {
            base | DATE_KEYS_MASK
                | FieldKey::Date.bit()
                | TIME_KEYS_MASK
                | FieldKey::Time.bit()
                | FieldKey::DateTime.bit()
                | FieldKey::EpochMillis.bit()
                | FieldKey::EpochSeconds.bit()
        }
    }
}

/// Case-insensitive zero-allocation view of a constructor map. NULL entries are absent.
struct Fields<'a> {
    function: &'static str,
    values: [Option<&'a Value>; FieldKey::COUNT],
    present_mask: u32,
}

impl<'a> Fields<'a> {
    fn new(
        function: &'static str,
        map: &'a BTreeMap<String, Value>,
        allowed_mask: u32,
    ) -> TemporalResult<Self> {
        let mut values = [None; FieldKey::COUNT];
        let mut present_mask = 0u32;
        for (key, value) in map {
            // Validate key membership before skipping NULL values so disallowed keys
            // still fail even when paired with NULL.
            let Some(field) = FieldKey::parse(key) else {
                return Err(TemporalError::new(format!(
                    "{function}() does not accept the map key '{key}'"
                )));
            };
            let bit = field.bit();
            if (allowed_mask & bit) == 0 {
                return Err(TemporalError::new(format!(
                    "{function}() does not accept the map key '{key}'"
                )));
            }
            if matches!(value, Value::Null) {
                continue;
            }
            let slot = &mut values[field.index()];
            if slot.is_some() {
                return Err(TemporalError::new(format!(
                    "{function}() map key '{key}' is given more than once"
                )));
            }
            *slot = Some(value);
            present_mask |= bit;
        }
        Ok(Self {
            function,
            values,
            present_mask,
        })
    }

    #[inline]
    fn has(&self, key: FieldKey) -> bool {
        (self.present_mask & key.bit()) != 0
    }

    #[inline]
    fn has_any(&self, mask: u32) -> bool {
        (self.present_mask & mask) != 0
    }

    #[inline]
    fn only_timezone(&self) -> bool {
        (self.present_mask & !FieldKey::Timezone.bit()) == 0
    }

    #[inline]
    fn value(&self, key: FieldKey) -> Option<&'a Value> {
        self.values[key.index()]
    }

    fn int(&self, key: FieldKey) -> TemporalResult<Option<i64>> {
        match self.value(key) {
            None => Ok(None),
            Some(Value::Int(value)) => Ok(Some(*value)),
            Some(_) => Err(TemporalError::new(format!(
                "{}() map key '{}' must be an integer",
                self.function,
                key.name()
            ))),
        }
    }

    fn small(&self, key: FieldKey) -> TemporalResult<Option<u32>> {
        self.int(key)?
            .map(|value| {
                u32::try_from(value).map_err(|_| {
                    TemporalError::new(format!(
                        "{}() map key '{}' is out of range: {value}",
                        self.function,
                        key.name()
                    ))
                })
            })
            .transpose()
    }

    fn invalid(&self) -> TemporalError {
        TemporalError::new(format!(
            "{}() map does not describe a valid value",
            self.function
        ))
    }
}

fn date_fields(fields: &Fields<'_>, base: Option<Date>) -> TemporalResult<Option<Date>> {
    if !fields.has_any(DATE_KEYS_MASK) {
        return Ok(base);
    }
    let year = fields.int(FieldKey::Year)?;
    let year = match year {
        Some(year) => Some(i32::try_from(year).map_err(|_| fields.invalid())?),
        None => None,
    };
    let month = fields.small(FieldKey::Month)?;
    let day = fields.small(FieldKey::Day)?;
    let week = fields.small(FieldKey::Week)?;
    let day_of_week = fields.small(FieldKey::DayOfWeek)?;
    let ordinal = fields.small(FieldKey::OrdinalDay)?;
    let quarter = fields.small(FieldKey::Quarter)?;
    let day_of_quarter = fields.small(FieldKey::DayOfQuarter)?;
    let groups = [
        month.is_some() || day.is_some(),
        week.is_some() || day_of_week.is_some(),
        ordinal.is_some(),
        quarter.is_some() || day_of_quarter.is_some(),
    ]
    .into_iter()
    .filter(|group| *group)
    .count();
    if groups > 1 {
        return Err(TemporalError::new(format!(
            "{}() map mixes calendar, week, ordinal and quarter fields",
            fields.function
        )));
    }
    if let Some(base) = base {
        if week.is_some() || day_of_week.is_some() || ordinal.is_some() || quarter.is_some() {
            return Err(TemporalError::new(format!(
                "{}() supports only year, month and day overrides of a base date",
                fields.function
            )));
        }
        return date_from_ymd(
            year.unwrap_or(base.year()),
            month.unwrap_or(base.month() as u32),
            day.unwrap_or(u32::from(base.day())),
        )
        .map(Some)
        .ok_or_else(|| fields.invalid());
    }
    let Some(year) = year else {
        return Err(TemporalError::new(format!(
            "{}() map requires 'year'",
            fields.function
        )));
    };
    let date = if week.is_some() || day_of_week.is_some() {
        let week = week.ok_or_else(|| {
            TemporalError::new(format!("{}() 'dayOfWeek' requires 'week'", fields.function))
        })?;
        weekday_from_number(day_of_week.unwrap_or(1))
            .and_then(|weekday| date_from_iso_week(year, week, weekday))
    } else if let Some(ordinal) = ordinal {
        date_from_ordinal(year, ordinal)
    } else if quarter.is_some() || day_of_quarter.is_some() {
        let quarter = quarter.ok_or_else(|| {
            TemporalError::new(format!(
                "{}() 'dayOfQuarter' requires 'quarter'",
                fields.function
            ))
        })?;
        if !(1..=4).contains(&quarter) {
            return Err(fields.invalid());
        }
        let start = date_from_ymd(year, (quarter - 1) * 3 + 1, 1);
        let offset = day_of_quarter.unwrap_or(1);
        start
            .filter(|_| offset >= 1)
            .and_then(|start| start.checked_add(SignedDuration::days(i64::from(offset - 1))))
            .filter(|date| ((date.month() as u32) - 1) / 3 + 1 == quarter && date.year() == year)
    } else {
        if day.is_some() && month.is_none() {
            return Err(TemporalError::new(format!(
                "{}() 'day' requires 'month'",
                fields.function
            )));
        }
        date_from_ymd(year, month.unwrap_or(1), day.unwrap_or(1))
    };
    date.map(Some).ok_or_else(|| fields.invalid())
}

fn time_fields(fields: &Fields<'_>, base: Option<Time>) -> TemporalResult<Option<Time>> {
    if !fields.has_any(TIME_KEYS_MASK) {
        return Ok(base);
    }
    let hour = fields.small(FieldKey::Hour)?;
    let minute = fields.small(FieldKey::Minute)?;
    let second = fields.small(FieldKey::Second)?;
    let millisecond = fields.small(FieldKey::Millisecond)?;
    let microsecond = fields.small(FieldKey::Microsecond)?;
    let nanosecond = fields.small(FieldKey::Nanosecond)?;
    let has_fraction = millisecond.is_some() || microsecond.is_some() || nanosecond.is_some();
    if millisecond.is_some_and(|value| value >= 1_000)
        || microsecond.is_some_and(|value| value >= 1_000_000)
        || nanosecond.is_some_and(|value| value >= 1_000_000_000)
    {
        return Err(fields.invalid());
    }
    let fraction = u64::from(millisecond.unwrap_or(0)) * 1_000_000
        + u64::from(microsecond.unwrap_or(0)) * 1_000
        + u64::from(nanosecond.unwrap_or(0));
    if fraction >= 1_000_000_000 {
        return Err(fields.invalid());
    }
    let (hour, minute, second, nanos) = match base {
        Some(base) => (
            hour.unwrap_or(u32::from(base.hour())),
            minute.unwrap_or(u32::from(base.minute())),
            second.unwrap_or(u32::from(base.second())),
            if has_fraction {
                fraction as u32
            } else {
                base.nanosecond()
            },
        ),
        None => {
            let Some(hour) = hour else {
                return Err(TemporalError::new(format!(
                    "{}() map requires 'hour' for a time",
                    fields.function
                )));
            };
            if (second.is_some() && minute.is_none()) || (has_fraction && second.is_none()) {
                return Err(TemporalError::new(format!(
                    "{}() time fields must not skip a larger unit",
                    fields.function
                )));
            }
            (
                hour,
                minute.unwrap_or(0),
                second.unwrap_or(0),
                fraction as u32,
            )
        }
    };
    if second > 59 || nanos >= 1_000_000_000 {
        return Err(fields.invalid());
    }
    time_from_hms_nano(hour, minute, second, nanos)
        .map(Some)
        .ok_or_else(|| fields.invalid())
}

fn base_date(fields: &Fields<'_>) -> TemporalResult<Option<Date>> {
    match fields.value(FieldKey::Date) {
        None => Ok(None),
        Some(Value::Date(date)) => Ok(Some(*date)),
        Some(Value::LocalDateTime(value)) => Ok(Some(value.date())),
        Some(Value::DateTime(value)) => Ok(Some(value.date())),
        Some(value) => Err(TemporalError::new(format!(
            "{}() map key 'date' must be a temporal value with a date, got {}",
            fields.function,
            kind_name(value)
        ))),
    }
}

fn base_time(fields: &Fields<'_>) -> TemporalResult<(Option<Time>, Option<UtcOffset>)> {
    match fields.value(FieldKey::Time) {
        None => Ok((None, None)),
        Some(Value::LocalTime(time)) => Ok((Some(*time), None)),
        Some(Value::LocalDateTime(value)) => Ok((Some(value.time()), None)),
        Some(Value::DateTime(value)) => Ok((Some(value.time()), Some(value.offset()))),
        Some(value) => Err(TemporalError::new(format!(
            "{}() map key 'time' must be a temporal value with a time, got {}",
            fields.function,
            kind_name(value)
        ))),
    }
}

fn base_datetime(
    fields: &Fields<'_>,
) -> TemporalResult<Option<(PlainDateTime, Option<UtcOffset>)>> {
    match fields.value(FieldKey::DateTime) {
        None => Ok(None),
        Some(Value::LocalDateTime(value)) => Ok(Some((*value, None))),
        Some(Value::DateTime(value)) => Ok(Some((local_datetime(*value), Some(value.offset())))),
        Some(Value::Date(date)) => Ok(Some((date.with_time(Time::MIDNIGHT), None))),
        Some(value) => Err(TemporalError::new(format!(
            "{}() map key 'datetime' must be a temporal value with a date, got {}",
            fields.function,
            kind_name(value)
        ))),
    }
}

fn timezone(fields: &Fields<'_>) -> TemporalResult<Option<UtcOffset>> {
    match fields.value(FieldKey::Timezone) {
        None => Ok(None),
        Some(Value::String(text)) => parse_offset(text).map(Some),
        Some(_) => Err(TemporalError::new(format!(
            "{}() map key 'timezone' must be a string offset",
            fields.function
        ))),
    }
}

fn from_map(
    kind: TemporalKind,
    map: &BTreeMap<String, Value>,
    now: OffsetDateTime,
) -> TemporalResult<Value> {
    let function = kind.function_name();
    let fields = Fields::new(function, map, allowed_fields_mask(kind))?;
    let zone = timezone(&fields)?;
    if fields.only_timezone() {
        // `date({timezone: '+01:00'})`: the statement clock in that offset.
        return Ok(from_datetime(
            kind,
            now.checked_to_offset(zone.unwrap_or_else(utc))
                .ok_or_else(|| fields.invalid())?,
        ));
    }
    if kind == TemporalKind::DateTime
        && (fields.has(FieldKey::EpochMillis) || fields.has(FieldKey::EpochSeconds))
    {
        return epoch_from_map(&fields, zone);
    }
    if !matches!(kind, TemporalKind::DateTime) && zone.is_some() {
        return Err(TemporalError::new(format!(
            "{function}() accepts 'timezone' only to read the current clock"
        )));
    }
    match kind {
        TemporalKind::Date => {
            let base = base_date(&fields)?;
            date_fields(&fields, base)?
                .map(Value::Date)
                .ok_or_else(|| fields.invalid())
        }
        TemporalKind::LocalTime => {
            let (base, _) = base_time(&fields)?;
            time_fields(&fields, base)?
                .map(Value::LocalTime)
                .ok_or_else(|| fields.invalid())
        }
        TemporalKind::LocalDateTime | TemporalKind::DateTime => {
            let datetime_base = base_datetime(&fields)?;
            if datetime_base.is_some() && (fields.has(FieldKey::Date) || fields.has(FieldKey::Time))
            {
                return Err(TemporalError::new(format!(
                    "{function}() map cannot combine 'datetime' with 'date' or 'time'"
                )));
            }
            let (time_base, time_offset) = base_time(&fields)?;
            let date_base = match datetime_base {
                Some((value, _)) => Some(value.date()),
                None => base_date(&fields)?,
            };
            let time_base = match datetime_base {
                Some((value, _)) => Some(value.time()),
                None => time_base,
            };
            let date = date_fields(&fields, date_base)?
                .ok_or_else(|| TemporalError::new(format!("{function}() map requires a date")))?;
            let time = time_fields(&fields, time_base)?.unwrap_or(Time::MIDNIGHT);
            let local = date.with_time(time);
            if kind == TemporalKind::LocalDateTime {
                return Ok(Value::LocalDateTime(local));
            }
            let base_offset = datetime_base.and_then(|(_, offset)| offset).or(time_offset);
            match (zone, base_offset, datetime_base) {
                // A zoned base re-expressed in another offset keeps its instant
                // when no local field was overridden.
                (Some(zone), Some(offset), Some(_))
                    if !fields.has_any(DATE_KEYS_MASK | TIME_KEYS_MASK) =>
                {
                    attach(local, offset)
                        .and_then(|value| value.checked_to_offset(zone))
                        .map(Value::DateTime)
                        .ok_or_else(|| fields.invalid())
                }
                _ => attach(local, zone.or(base_offset).unwrap_or_else(utc))
                    .map(Value::DateTime)
                    .ok_or_else(|| fields.invalid()),
            }
        }
    }
}

fn epoch_from_map(fields: &Fields<'_>, zone: Option<UtcOffset>) -> TemporalResult<Value> {
    if fields.has(FieldKey::EpochMillis) && fields.has(FieldKey::EpochSeconds) {
        return Err(TemporalError::new(
            "datetime() map cannot combine 'epochMillis' and 'epochSeconds'",
        ));
    }
    if fields.has_any(EPOCH_DISALLOWED_MASK) {
        return Err(TemporalError::new(
            "datetime() epoch maps accept only sub-second fields and 'timezone'",
        ));
    }
    let base = match (
        fields.int(FieldKey::EpochMillis)?,
        fields.int(FieldKey::EpochSeconds)?,
    ) {
        (Some(millis), None) => i128::from(millis) * 1_000_000,
        (None, Some(seconds)) => i128::from(seconds) * NANOS_PER_SECOND,
        _ => unreachable!("epoch key presence was checked"),
    };
    let fraction = i128::from(fields.int(FieldKey::Millisecond)?.unwrap_or(0)) * 1_000_000
        + i128::from(fields.int(FieldKey::Microsecond)?.unwrap_or(0)) * 1_000
        + i128::from(fields.int(FieldKey::Nanosecond)?.unwrap_or(0));
    let value = epoch_nanos(base + fraction)?;
    Ok(Value::DateTime(
        value
            .checked_to_offset(zone.unwrap_or_else(utc))
            .ok_or_else(|| fields.invalid())?,
    ))
}

fn epoch_nanos(nanos: i128) -> TemporalResult<OffsetDateTime> {
    let seconds = i64::try_from(nanos.div_euclid(NANOS_PER_SECOND));
    let subsecond = nanos.rem_euclid(NANOS_PER_SECOND) as u32;
    seconds
        .ok()
        .and_then(|seconds| datetime_from_timestamp(seconds, subsecond))
        .ok_or_else(|| TemporalError::new("epoch value is out of the supported datetime range"))
}

/// `datetime.fromepoch(seconds, nanoseconds)` in UTC.
pub fn from_epoch(seconds: i64, nanos: i64) -> TemporalResult<Value> {
    epoch_nanos(i128::from(seconds) * NANOS_PER_SECOND + i128::from(nanos)).map(Value::DateTime)
}

/// `datetime.fromepochmillis(milliseconds)` in UTC.
pub fn from_epoch_millis(millis: i64) -> TemporalResult<Value> {
    epoch_nanos(i128::from(millis) * 1_000_000).map(Value::DateTime)
}

#[cfg(test)]
mod construct_zero_alloc_tests {
    use super::*;

    fn fixed_now() -> OffsetDateTime {
        datetime_from_timestamp(1_735_689_600, 0).expect("fixed now") // 2025-01-01T00:00:00Z
    }

    fn map_of(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
        Value::Map(
            entries
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
        )
    }

    #[test]
    fn field_key_bitmask_and_duration_unit_preserve_semantics_and_errors() {
        let now = fixed_now();

        // 1. Mixed-case keys across DateTime construct.
        let dt = construct(
            TemporalKind::DateTime,
            Some(&map_of([
                ("YeAr", Value::Int(2026)),
                ("mOnTh", Value::Int(12)),
                ("DAY", Value::Int(31)),
                ("Hour", Value::Int(10)),
                ("MINUTE", Value::Int(30)),
                ("Second", Value::Int(45)),
                ("TimeZone", Value::String("+02:00".into())),
            ])),
            now,
        )
        .unwrap();
        let expected_dt = Value::DateTime(
            attach(
                date_from_ymd(2026, 12, 31)
                    .unwrap()
                    .with_time(time_from_hms_nano(10, 30, 45, 0).unwrap()),
                offset_from_seconds(7_200).unwrap(),
            )
            .unwrap(),
        );
        assert_eq!(dt, expected_dt);

        // 2. Duplicate non-Null case-insensitive keys fail with colliding key name.
        let dup_err = construct(
            TemporalKind::Date,
            Some(&map_of([
                ("Year", Value::Int(2026)),
                ("year", Value::Int(2025)),
            ])),
            now,
        )
        .unwrap_err();
        assert_eq!(
            dup_err.to_string(),
            "date() map key 'year' is given more than once"
        );

        // 3. One Null + one non-Null case-insensitive duplicate is tolerated.
        let date_ok = construct(
            TemporalKind::Date,
            Some(&map_of([
                ("YEAR", Value::Null),
                ("year", Value::Int(2026)),
                ("month", Value::Int(3)),
                ("day", Value::Int(4)),
            ])),
            now,
        )
        .unwrap();
        assert_eq!(date_ok, Value::Date(date_from_ymd(2026, 3, 4).unwrap()));

        // 4. Disallowed / unknown key paired with Null still fails before Null skipping.
        let bad_date_key = construct(
            TemporalKind::Date,
            Some(&map_of([("hour", Value::Null)])),
            now,
        )
        .unwrap_err();
        assert_eq!(
            bad_date_key.to_string(),
            "date() does not accept the map key 'hour'"
        );
        let unknown_key = construct(
            TemporalKind::DateTime,
            Some(&map_of([("bogus", Value::Null)])),
            now,
        )
        .unwrap_err();
        assert_eq!(
            unknown_key.to_string(),
            "datetime() does not accept the map key 'bogus'"
        );

        // 5. Empty map / only timezone / all-Null entries read the statement clock.
        let clock_tz = construct(
            TemporalKind::DateTime,
            Some(&map_of([("TIMEZONE", Value::String("+01:00".into()))])),
            now,
        )
        .unwrap();
        assert_eq!(
            clock_tz,
            Value::DateTime(
                now.checked_to_offset(offset_from_seconds(3_600).unwrap())
                    .unwrap()
            )
        );
        let all_null = construct(
            TemporalKind::Date,
            Some(&map_of([("year", Value::Null)])),
            now,
        )
        .unwrap();
        assert_eq!(all_null, Value::Date(now.date()));

        // 6. Epoch maps (epochMillis / epochSeconds) and combined-epoch rejection.
        let from_ms = construct(
            TemporalKind::DateTime,
            Some(&map_of([
                ("EPOCHMILLIS", Value::Int(1_735_689_600_123)),
                ("microsecond", Value::Int(456)),
            ])),
            now,
        )
        .unwrap();
        assert_eq!(
            from_ms,
            Value::DateTime(datetime_from_timestamp(1_735_689_600, 123_456_000).unwrap())
        );
        let from_s = construct(
            TemporalKind::DateTime,
            Some(&map_of([("epochseconds", Value::Int(1_735_689_600))])),
            now,
        )
        .unwrap();
        assert_eq!(from_s, Value::DateTime(now));
        let both_err = construct(
            TemporalKind::DateTime,
            Some(&map_of([
                ("epochMillis", Value::Int(0)),
                ("epochSeconds", Value::Int(0)),
            ])),
            now,
        )
        .unwrap_err();
        assert_eq!(
            both_err.to_string(),
            "datetime() map cannot combine 'epochMillis' and 'epochSeconds'"
        );
        let epoch_mix_err = construct(
            TemporalKind::DateTime,
            Some(&map_of([
                ("epochSeconds", Value::Int(0)),
                ("year", Value::Int(2025)),
            ])),
            now,
        )
        .unwrap_err();
        assert_eq!(
            epoch_mix_err.to_string(),
            "datetime() epoch maps accept only sub-second fields and 'timezone'"
        );

        // 7. Duration mixed-case units and unknown unit error (exact casing preserved).
        let dur = duration(&map_of([
            ("YeArS", Value::Int(1)),
            ("QuArTeRs", Value::Int(1)),
            ("MONTHS", Value::Int(2)),
            ("Weeks", Value::Int(1)),
            ("DAYS", Value::Int(2)),
            ("Hours", Value::Int(3)),
            ("MINUTES", Value::Int(4)),
            ("sEcOnDs", Value::Int(5)),
            ("MilliSeconds", Value::Int(6)),
            ("MICROSECONDS", Value::Int(7)),
            ("NanoSeconds", Value::Int(8)),
        ]))
        .unwrap();
        assert_eq!(
            dur,
            Value::duration(Duration::from_parts(17, 9, 11_045_006_007_008).unwrap())
        );
        let bad_dur = duration(&map_of([("Decades", Value::Int(1))])).unwrap_err();
        assert_eq!(bad_dur.to_string(), "unknown duration component 'Decades'");

        // 8. Exact canonical key name in type error.
        let type_err = construct(
            TemporalKind::Date,
            Some(&map_of([("DAYOFWEEK", Value::String("Mon".into()))])),
            now,
        )
        .unwrap_err();
        assert_eq!(
            type_err.to_string(),
            "date() map key 'dayOfWeek' must be an integer"
        );
    }
}
