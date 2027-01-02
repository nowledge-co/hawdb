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

//! ISO 8601 parsing for the openCypher temporal string forms.

use super::types::*;

use crate::temporal::{Date, OffsetDateTime, PlainDateTime, Time, UtcOffset, Weekday};

use super::construct::DurationBuilder;
use super::{Duration, TemporalError, TemporalPrecision, TemporalResult, NANOS_PER_SECOND};

pub(super) fn invalid(kind: &str, input: &str) -> TemporalError {
    TemporalError::new(format!("invalid {kind} string: '{input}'"))
}

pub(super) fn all_digits(input: &str) -> bool {
    !input.is_empty() && input.bytes().all(|byte| byte.is_ascii_digit())
}

pub(super) fn number<T: std::str::FromStr>(
    input: &str,
    kind: &str,
    full: &str,
) -> TemporalResult<T> {
    if !all_digits(input) {
        return Err(invalid(kind, full));
    }
    input.parse().map_err(|_| invalid(kind, full))
}

/// Parses `YYYY-MM-DD`, `YYYYMMDD`, `YYYY-MM`, `YYYY`, `YYYY-Www[-D]`,
/// `YYYYWww[D]`, `YYYY-DDD` and `YYYYDDD`. Years outside `0000..=9999`
/// need an explicit sign.
pub fn parse_date(input: &str) -> TemporalResult<Date> {
    parse_date_with_precision(input, false).map(|(date, _)| date)
}

pub(super) fn parse_date_with_precision(
    input: &str,
    allow_quarter: bool,
) -> TemporalResult<(Date, TemporalPrecision)> {
    let text = input.trim();
    let (negative, unsigned) = match text.as_bytes().first() {
        Some(b'+') => (false, &text[1..]),
        Some(b'-') => (true, &text[1..]),
        _ => (false, text),
    };
    let signed = unsigned.len() != text.len();
    let year_len = if signed {
        unsigned
            .bytes()
            .take_while(u8::is_ascii_digit)
            .count()
            .max(4)
    } else {
        4
    };
    if unsigned.len() < year_len || !unsigned.is_ascii() {
        return Err(invalid("date", input));
    }
    let (year_text, rest) = unsigned.split_at(year_len);
    let mut year: i32 = number(year_text, "date", input)?;
    if negative {
        year = year.checked_neg().ok_or_else(|| invalid("date", input))?;
    }
    let (date, precision) = if rest.is_empty() {
        (date_from_ymd(year, 1, 1), TemporalPrecision::Year)
    } else if let Some(rest) = rest.strip_prefix('-') {
        parse_date_rest(year, rest, true, allow_quarter, input)?
    } else {
        parse_date_rest(year, rest, false, allow_quarter, input)?
    };
    date.map(|date| (date, precision))
        .ok_or_else(|| invalid("date", input))
}

fn parse_date_rest(
    year: i32,
    rest: &str,
    extended: bool,
    allow_quarter: bool,
    input: &str,
) -> TemporalResult<(Option<Date>, TemporalPrecision)> {
    if allow_quarter && let Some(quarter_text) = rest.strip_prefix(['Q', 'q']) {
        if quarter_text.len() != 1 {
            return Err(invalid("date", input));
        }
        let quarter: u32 = number(quarter_text, "date", input)?;
        if !(1..=4).contains(&quarter) {
            return Err(invalid("date", input));
        }
        let start_month = (quarter - 1) * 3 + 1;
        return Ok((
            date_from_ymd(year, start_month, 1),
            TemporalPrecision::Quarter,
        ));
    }
    if let Some(week) = rest.strip_prefix(['W', 'w']) {
        let (week_text, day_text) = if extended {
            match week.split_once('-') {
                Some((week, day)) => (week, Some(day)),
                None => (week, None),
            }
        } else if week.len() == 3 {
            (&week[..2], Some(&week[2..]))
        } else {
            (week, None)
        };
        if week_text.len() != 2 || day_text.is_some_and(|day| day.len() != 1) {
            return Err(invalid("date", input));
        }
        let week: u32 = number(week_text, "date", input)?;
        let Some(day_text) = day_text else {
            return Ok((
                date_from_iso_week(year, week, Weekday::Monday),
                TemporalPrecision::Week,
            ));
        };
        let day: u32 = number(day_text, "date", input)?;
        let weekday = weekday_from_number(day).ok_or_else(|| invalid("date", input))?;
        return Ok((
            date_from_iso_week(year, week, weekday),
            TemporalPrecision::Day,
        ));
    }
    if extended {
        return match rest.split_once('-') {
            Some((month, day)) if month.len() == 2 && day.len() == 2 => Ok((
                date_from_ymd(
                    year,
                    number(month, "date", input)?,
                    number(day, "date", input)?,
                ),
                TemporalPrecision::Day,
            )),
            None if rest.len() == 2 => Ok((
                date_from_ymd(year, number(rest, "date", input)?, 1),
                TemporalPrecision::Month,
            )),
            None if rest.len() == 3 => Ok((
                date_from_ordinal(year, number(rest, "date", input)?),
                TemporalPrecision::Day,
            )),
            _ => Err(invalid("date", input)),
        };
    }
    match rest.len() {
        4 => Ok((
            date_from_ymd(
                year,
                number(&rest[..2], "date", input)?,
                number(&rest[2..], "date", input)?,
            ),
            TemporalPrecision::Day,
        )),
        3 => Ok((
            date_from_ordinal(year, number(rest, "date", input)?),
            TemporalPrecision::Day,
        )),
        _ => Err(invalid("date", input)),
    }
}

pub(super) fn weekday_from_number(day: u32) -> Option<Weekday> {
    Some(match day {
        1 => Weekday::Monday,
        2 => Weekday::Tuesday,
        3 => Weekday::Wednesday,
        4 => Weekday::Thursday,
        5 => Weekday::Friday,
        6 => Weekday::Saturday,
        7 => Weekday::Sunday,
        _ => return None,
    })
}

/// Parses `HH:MM:SS.fffffffff`, `HH:MM:SS`, `HH:MM`, `HH` and the basic
/// forms `HHMMSS[.f]` and `HHMM`. A comma is accepted as decimal mark.
pub fn parse_local_time(input: &str) -> TemporalResult<Time> {
    parse_time_text(input.trim(), input)
}

fn parse_time_text(text: &str, input: &str) -> TemporalResult<Time> {
    parse_time_with_precision(text, "time", input).map(|(time, _, _)| time)
}

pub(super) fn parse_time_with_precision(
    text: &str,
    kind: &str,
    input: &str,
) -> TemporalResult<(Time, TemporalPrecision, i128)> {
    let (clock, fraction) = match text.find(['.', ',']) {
        Some(index) => (&text[..index], Some(&text[index + 1..])),
        None => (text, None),
    };
    let fields: Vec<&str> = if clock.contains(':') {
        clock.split(':').collect()
    } else if matches!(clock.len(), 2 | 4 | 6) && all_digits(clock) {
        (0..clock.len())
            .step_by(2)
            .map(|index| &clock[index..index + 2])
            .collect()
    } else {
        return Err(invalid(kind, input));
    };
    if fields.is_empty() || fields.len() > 3 || fields.iter().any(|field| field.len() != 2) {
        return Err(invalid(kind, input));
    }
    if fraction.is_some() && fields.len() != 3 {
        return Err(invalid(kind, input));
    }
    let hour: u32 = number(fields[0], kind, input)?;
    let minute: u32 = fields
        .get(1)
        .map(|field| number(field, kind, input))
        .transpose()?
        .unwrap_or(0);
    let second: u32 = fields
        .get(2)
        .map(|field| number(field, kind, input))
        .transpose()?
        .unwrap_or(0);
    if second > 59 {
        return Err(invalid(kind, input));
    }
    let (nanos, precision, step_nanos) = match fraction {
        Some(fraction) => {
            if fraction.is_empty() || fraction.len() > 9 || !all_digits(fraction) {
                return Err(invalid(kind, input));
            }
            let nanos = parse_fraction(fraction, input).map_err(|_| invalid(kind, input))?;
            let step = 10_i128.pow(9 - fraction.len() as u32);
            let precision = match fraction.len() {
                1..=3 => TemporalPrecision::Millisecond,
                4..=6 => TemporalPrecision::Microsecond,
                _ => TemporalPrecision::Nanosecond,
            };
            (nanos, precision, step)
        }
        None => match fields.len() {
            1 => (0, TemporalPrecision::Hour, 3_600 * NANOS_PER_SECOND),
            2 => (0, TemporalPrecision::Minute, 60 * NANOS_PER_SECOND),
            _ => (0, TemporalPrecision::Second, NANOS_PER_SECOND),
        },
    };
    let time =
        time_from_hms_nano(hour, minute, second, nanos).ok_or_else(|| invalid(kind, input))?;
    Ok((time, precision, step_nanos))
}

pub(super) fn parse_fraction(fraction: &str, input: &str) -> TemporalResult<u32> {
    if fraction.is_empty() || fraction.len() > 9 || !all_digits(fraction) {
        return Err(invalid("time", input));
    }
    let mut nanos: u32 = number(fraction, "time", input)?;
    for _ in fraction.len()..9 {
        nanos *= 10;
    }
    Ok(nanos)
}

pub(super) fn split_date_time<'a>(
    text: &'a str,
    input: &str,
    kind: &str,
) -> TemporalResult<(&'a str, Option<&'a str>)> {
    match text.find(['T', 't']) {
        Some(index) => {
            let time = &text[index + 1..];
            if time.is_empty() {
                return Err(invalid(kind, input));
            }
            Ok((&text[..index], Some(time)))
        }
        None => Ok((text, None)),
    }
}

/// Parses `<date>[T<time>]`. A missing time is midnight.
pub fn parse_local_datetime(input: &str) -> TemporalResult<PlainDateTime> {
    let text = input.trim();
    let (date, time) = split_date_time(text, input, "local datetime")?;
    let date = parse_date(date).map_err(|_| invalid("local datetime", input))?;
    let time = time
        .map(|time| parse_time_text(time, input).map_err(|_| invalid("local datetime", input)))
        .transpose()?
        .unwrap_or(Time::MIDNIGHT);
    Ok(date.with_time(time))
}

/// Parses `<date>[T<time>[<offset>]]`, where the offset is `Z`, `±HH`,
/// `±HHMM`, `±HH:MM` or `±HH:MM:SS`. A missing offset means UTC. Named
/// time-zone regions (`[Europe/Stockholm]`) are refused.
pub fn parse_datetime(input: &str) -> TemporalResult<OffsetDateTime> {
    let text = input.trim();
    if text.contains('[') {
        return Err(TemporalError::new(format!(
            "named time zones are not supported, use a UTC offset: '{input}'"
        )));
    }
    let (date, time) = split_date_time(text, input, "datetime")?;
    let date = parse_date(date).map_err(|_| invalid("datetime", input))?;
    let (time, offset) = match time {
        None => (Time::MIDNIGHT, offset_from_seconds(0).expect("UTC offset")),
        Some(time) => {
            let (clock, offset) = split_offset(time);
            let offset = match offset {
                Some(offset) => parse_offset(offset).map_err(|_| invalid("datetime", input))?,
                None => offset_from_seconds(0).expect("UTC offset"),
            };
            (
                parse_time_text(clock, input).map_err(|_| invalid("datetime", input))?,
                offset,
            )
        }
    };
    super::construct::attach(date.with_time(time), offset).ok_or_else(|| invalid("datetime", input))
}

pub fn split_offset(time: &str) -> (&str, Option<&str>) {
    match time.find(['Z', 'z', '+', '-']) {
        Some(index) => (&time[..index], Some(&time[index..])),
        None => (time, None),
    }
}

/// Parses a UTC offset (`Z`, `UTC`, `±HH`, `±HHMM`, `±HH:MM`, or `±HH:MM:SS`)
/// and returns its signed seconds east of UTC.
pub fn parse_utc_offset_seconds(input: &str) -> TemporalResult<i32> {
    parse_offset(input).map(UtcOffset::whole_seconds)
}

/// Parses a UTC offset: `Z`, `UTC`, `±HH`, `±HHMM`, `±HH:MM` or `±HH:MM:SS`.
pub(crate) fn parse_offset(input: &str) -> TemporalResult<UtcOffset> {
    let text = input.trim();
    if text.eq_ignore_ascii_case("Z") || text.eq_ignore_ascii_case("UTC") {
        return Ok(offset_from_seconds(0).expect("UTC offset"));
    }
    let sign = match text.as_bytes().first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return Err(invalid_offset(input)),
    };
    let body = &text[1..];
    let fields: Vec<&str> = if body.contains(':') {
        body.split(':').collect()
    } else if matches!(body.len(), 2 | 4 | 6) && all_digits(body) {
        (0..body.len())
            .step_by(2)
            .map(|index| &body[index..index + 2])
            .collect()
    } else {
        return Err(invalid_offset(input));
    };
    if fields.is_empty() || fields.len() > 3 || fields.iter().any(|field| field.len() != 2) {
        return Err(invalid_offset(input));
    }
    let mut seconds = 0i32;
    for (field, scale) in fields.iter().zip([3_600, 60, 1]) {
        let value: i32 = number(field, "offset", input)?;
        if (scale != 3_600 && value > 59) || (scale == 3_600 && value > 18) {
            return Err(invalid_offset(input));
        }
        seconds += value * scale;
    }
    if seconds > 18 * 3_600 {
        return Err(invalid_offset(input));
    }
    offset_from_seconds(sign * seconds).ok_or_else(|| invalid_offset(input))
}

fn invalid_offset(input: &str) -> TemporalError {
    if input.contains('/') {
        TemporalError::new(format!(
            "named time zones are not supported, use a UTC offset: '{input}'"
        ))
    } else {
        invalid("time zone offset", input)
    }
}

/// Parses an ISO 8601 duration `[-]P[nY][nM][nW][nD][T[nH][nM][nS]]`.
/// Components may be negative or fractional; fractions cascade into smaller
/// units (a fractional month uses the average month of 30.436875 days).
pub fn parse_duration(input: &str) -> TemporalResult<Duration> {
    let text = input.trim();
    let (negate, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let Some(body) = text.strip_prefix(['P', 'p']) else {
        return Err(invalid("duration", input));
    };
    let (date_part, time_part) = match body.find(['T', 't']) {
        Some(index) => (&body[..index], Some(&body[index + 1..])),
        None => (body, None),
    };
    if body.is_empty() || time_part.is_some_and(str::is_empty) {
        return Err(invalid("duration", input));
    }
    let mut builder = DurationBuilder::default();
    parse_duration_section(date_part, &["Y", "M", "W", "D"], &mut builder, input)?;
    if let Some(time_part) = time_part {
        parse_duration_section(time_part, &["H", "M", "S"], &mut builder, input)?;
    }
    let duration = builder.finish()?;
    if negate {
        duration
            .checked_neg()
            .ok_or_else(|| TemporalError::new("duration is out of range"))
    } else {
        Ok(duration)
    }
}

fn parse_duration_section(
    section: &str,
    units: &[&str],
    builder: &mut DurationBuilder,
    input: &str,
) -> TemporalResult<()> {
    let time = units.len() == 3;
    let mut rest = section;
    let mut next_unit = 0usize;
    while !rest.is_empty() {
        let end = rest
            .find(|ch: char| ch.is_ascii_alphabetic())
            .ok_or_else(|| invalid("duration", input))?;
        let (number_text, tail) = rest.split_at(end);
        let unit = tail[..1].to_ascii_uppercase();
        rest = &tail[1..];
        let position = units[next_unit..]
            .iter()
            .position(|candidate| *candidate == unit)
            .ok_or_else(|| invalid("duration", input))?;
        next_unit += position + 1;
        let value = parse_duration_number(number_text, input)?;
        let key = match (time, unit.as_str()) {
            (false, "Y") => "years",
            (false, "M") => "months",
            (false, "W") => "weeks",
            (false, "D") => "days",
            (true, "H") => "hours",
            (true, "M") => "minutes",
            (true, "S") => "seconds",
            _ => return Err(invalid("duration", input)),
        };
        builder.add(key, value)?;
    }
    Ok(())
}

fn parse_duration_number(text: &str, input: &str) -> TemporalResult<super::construct::Number> {
    use super::construct::Number;
    let normalized = text.replace(',', ".");
    let (negative, unsigned) = match normalized.as_bytes().first() {
        Some(b'-') => (true, &normalized[1..]),
        Some(b'+') => (false, &normalized[1..]),
        _ => (false, normalized.as_str()),
    };
    let (whole, fraction) = match unsigned.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (unsigned, None),
    };
    if !all_digits(whole) || fraction.is_some_and(|fraction| !all_digits(fraction)) {
        return Err(invalid("duration", input));
    }
    let Some(fraction) = fraction else {
        return normalized
            .parse::<i64>()
            .map(Number::Int)
            .map_err(|_| invalid("duration", input));
    };
    let fraction = fraction.trim_end_matches('0');
    let fraction = if fraction.is_empty() { "0" } else { fraction };
    if fraction.len() > 18 {
        return Err(invalid("duration", input));
    }
    Ok(Number::Decimal {
        negative,
        whole: whole.parse().map_err(|_| invalid("duration", input))?,
        fraction: fraction.parse().map_err(|_| invalid("duration", input))?,
        digits: fraction.len() as u32,
    })
}

/// The ISO day number of `date` (Monday is 1).
pub(super) fn iso_weekday(date: Date) -> i64 {
    i64::from(date.weekday().number_from_monday())
}
