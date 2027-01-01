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

//! ISO 8601 rendering of temporal values, as used by `Display`, string
//! conversion and the tagged JSON bindings.

use super::types::*;

use std::fmt::{Formatter, Write};

use crate::temporal::{Date, OffsetDateTime, PlainDateTime, Time, UtcOffset};

use super::Duration;

fn write_year(out: &mut impl Write, year: i32) -> std::fmt::Result {
    if (0..=9999).contains(&year) {
        write!(out, "{year:04}")
    } else if year < 0 {
        write!(out, "-{:04}", year.unsigned_abs())
    } else {
        write!(out, "+{year}")
    }
}

pub(super) fn write_date(out: &mut impl Write, date: Date) -> std::fmt::Result {
    write_year(out, date.year())?;
    write!(out, "-{:02}-{:02}", (date.month() as u32), date.day())
}

/// Writes `.fff`, `.ffffff` or `.fffffffff`, whichever is the shortest exact
/// form, or nothing for a whole second.
fn write_fraction(out: &mut impl Write, nanos: u32) -> std::fmt::Result {
    if nanos == 0 {
        Ok(())
    } else if nanos.is_multiple_of(1_000_000) {
        write!(out, ".{:03}", nanos / 1_000_000)
    } else if nanos.is_multiple_of(1_000) {
        write!(out, ".{:06}", nanos / 1_000)
    } else {
        write!(out, ".{nanos:09}")
    }
}

pub(super) fn write_time(out: &mut impl Write, time: Time) -> std::fmt::Result {
    write!(
        out,
        "{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    )?;
    write_fraction(out, time.nanosecond())
}

pub(super) fn write_offset(out: &mut impl Write, offset: UtcOffset) -> std::fmt::Result {
    let seconds = offset.whole_seconds();
    if seconds == 0 {
        return out.write_char('Z');
    }
    let sign = if seconds < 0 { '-' } else { '+' };
    let seconds = seconds.unsigned_abs();
    write!(out, "{sign}{:02}:{:02}", seconds / 3_600, seconds / 60 % 60)?;
    if !seconds.is_multiple_of(60) {
        write!(out, ":{:02}", seconds % 60)?;
    }
    Ok(())
}

fn decimal_len(mut value: u32) -> usize {
    let mut len = 1;
    while value >= 10 {
        value /= 10;
        len += 1;
    }
    len
}

fn date_len(date: Date) -> usize {
    let year = date.year();
    let year_len = if (0..=9999).contains(&year) {
        4
    } else {
        1 + decimal_len(year.unsigned_abs()).max(4)
    };
    year_len + 6 // "-MM-DD"
}

fn time_len(time: Time) -> usize {
    let nanos = time.nanosecond();
    let frac_len = if nanos == 0 {
        0
    } else if nanos.is_multiple_of(1_000_000) {
        4
    } else if nanos.is_multiple_of(1_000) {
        7
    } else {
        10
    };
    8 + frac_len // "HH:MM:SS" + fraction
}

fn offset_len(offset: UtcOffset) -> usize {
    let seconds = offset.whole_seconds();
    if seconds == 0 {
        1
    } else if seconds.unsigned_abs().is_multiple_of(60) {
        6
    } else {
        9
    }
}

pub(super) fn offset_string(offset: UtcOffset) -> String {
    let seconds = offset.whole_seconds();
    if seconds == 0 {
        return "+00:00".to_owned();
    }
    let cap = if seconds.unsigned_abs().is_multiple_of(60) {
        6
    } else {
        9
    };
    let mut out = String::with_capacity(cap);
    write_offset(&mut out, offset).expect("writing to a string succeeds");
    out
}

pub fn format_date(date: Date) -> String {
    let mut out = String::with_capacity(date_len(date));
    write_date(&mut out, date).expect("writing to a string succeeds");
    out
}

pub fn format_local_time(time: Time) -> String {
    let mut out = String::with_capacity(time_len(time));
    write_time(&mut out, time).expect("writing to a string succeeds");
    out
}

pub fn format_local_datetime(value: PlainDateTime) -> String {
    let mut out = String::with_capacity(date_len(value.date()) + 1 + time_len(value.time()));
    write_date(&mut out, value.date()).expect("writing to a string succeeds");
    out.push('T');
    write_time(&mut out, value.time()).expect("writing to a string succeeds");
    out
}

pub fn format_datetime(value: OffsetDateTime) -> String {
    let local = local_datetime(value);
    let offset = value.offset();
    let mut out = String::with_capacity(
        date_len(local.date()) + 1 + time_len(local.time()) + offset_len(offset),
    );
    write_date(&mut out, local.date()).expect("writing to a string succeeds");
    out.push('T');
    write_time(&mut out, local.time()).expect("writing to a string succeeds");
    write_offset(&mut out, offset).expect("writing to a string succeeds");
    out
}

/// Writes `P[nY][nM][nD][T[nH][nM][n.fS]]`, or `PT0S` for zero. Components
/// keep their own sign, as openCypher prints them.
pub(super) fn write_duration(f: &mut Formatter<'_>, duration: &Duration) -> std::fmt::Result {
    let years = duration.months / 12;
    let months = duration.months % 12;
    let nanos = duration.time_nanos();
    let sign = if nanos < 0 { "-" } else { "" };
    let magnitude = nanos.unsigned_abs();
    let hours = magnitude / 3_600_000_000_000;
    let minutes = magnitude / 60_000_000_000 % 60;
    let seconds = magnitude / 1_000_000_000 % 60;
    let fraction = (magnitude % 1_000_000_000) as u32;
    f.write_char('P')?;
    if years != 0 {
        write!(f, "{years}Y")?;
    }
    if months != 0 {
        write!(f, "{months}M")?;
    }
    if duration.days != 0 {
        write!(f, "{}D", duration.days)?;
    }
    if magnitude != 0 {
        f.write_char('T')?;
        if hours != 0 {
            write!(f, "{sign}{hours}H")?;
        }
        if minutes != 0 {
            write!(f, "{sign}{minutes}M")?;
        }
        if seconds != 0 || fraction != 0 {
            write!(f, "{sign}{seconds}")?;
            if fraction != 0 {
                let mut buf = [b'0'; 10];
                buf[0] = b'.';
                let mut rem = fraction;
                for slot in buf[1..].iter_mut().rev() {
                    *slot = b'0' + (rem % 10) as u8;
                    rem /= 10;
                }
                let mut end = buf.len();
                while end > 1 && buf[end - 1] == b'0' {
                    end -= 1;
                }
                let text = std::str::from_utf8(&buf[..end]).expect("ASCII decimal fraction");
                f.write_str(text)?;
            }
            f.write_char('S')?;
        }
    } else if duration.months == 0 && duration.days == 0 {
        f.write_str("T0S")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::construct::attach;

    fn assert_exact_string(actual: &str, expected: &str, cap: usize) {
        assert_eq!(actual, expected);
        assert_eq!(cap, expected.len(), "capacity mismatch for {expected:?}");
    }

    #[test]
    fn formatters_allocate_exact_capacity_and_match_iso_output() {
        let utc = offset_string(UtcOffset::UTC);
        assert_exact_string(&utc, "+00:00", utc.capacity());
        let plus_530 = offset_string(offset_from_seconds(5 * 3600 + 30 * 60).unwrap());
        assert_exact_string(&plus_530, "+05:30", plus_530.capacity());
        let minus_8 = offset_string(offset_from_seconds(-8 * 3600).unwrap());
        assert_exact_string(&minus_8, "-08:00", minus_8.capacity());
        let with_secs = offset_string(offset_from_seconds(3600 + 2 * 60 + 3).unwrap());
        assert_exact_string(&with_secs, "+01:02:03", with_secs.capacity());

        for (year, month, day, expected) in [
            (0, 1, 1, "0000-01-01"),
            (2026, 10, 30, "2026-10-30"),
            (-1, 2, 3, "-0001-02-03"),
            (-9999, 12, 31, "-9999-12-31"),
            (-10000, 1, 1, "-10000-01-01"),
            (10000, 6, 15, "+10000-06-15"),
            (123456, 7, 8, "+123456-07-08"),
        ] {
            let s = format_date(date_from_ymd(year, month, day).unwrap());
            assert_exact_string(&s, expected, s.capacity());
        }

        for (nanos, expected) in [
            (0, "12:34:56"),
            (789_000_000, "12:34:56.789"),
            (789_654_000, "12:34:56.789654"),
            (789_654_321, "12:34:56.789654321"),
        ] {
            let s = format_local_time(time_from_hms_nano(12, 34, 56, nanos).unwrap());
            assert_exact_string(&s, expected, s.capacity());
        }

        let d = date_from_ymd(2026, 10, 30).unwrap();
        let t_whole = time_from_hms_nano(12, 34, 56, 0).unwrap();
        let t_nano = time_from_hms_nano(12, 34, 56, 789_654_321).unwrap();
        let ldt = format_local_datetime(d.with_time(t_nano));
        assert_exact_string(&ldt, "2026-10-30T12:34:56.789654321", ldt.capacity());
        let ldt_neg =
            format_local_datetime(date_from_ymd(-10000, 1, 1).unwrap().with_time(t_whole));
        assert_exact_string(&ldt_neg, "-10000-01-01T12:34:56", ldt_neg.capacity());

        let dt_utc = format_datetime(attach(d.with_time(t_whole), UtcOffset::UTC).unwrap());
        assert_exact_string(&dt_utc, "2026-10-30T12:34:56Z", dt_utc.capacity());
        let dt_plus = format_datetime(
            attach(
                d.with_time(t_nano),
                offset_from_seconds(5 * 3600 + 30 * 60).unwrap(),
            )
            .unwrap(),
        );
        assert_exact_string(
            &dt_plus,
            "2026-10-30T12:34:56.789654321+05:30",
            dt_plus.capacity(),
        );
        let dt_secs = format_datetime(
            attach(
                date_from_ymd(10000, 6, 15).unwrap().with_time(t_nano),
                offset_from_seconds(-(3600 + 2 * 60 + 3)).unwrap(),
            )
            .unwrap(),
        );
        assert_exact_string(
            &dt_secs,
            "+10000-06-15T12:34:56.789654321-01:02:03",
            dt_secs.capacity(),
        );
    }

    #[test]
    fn duration_display_formats_fractional_seconds_without_trailing_zeros() {
        for (months, days, nanos, expected) in [
            (0, 0, 0, "PT0S"),
            (14, 3, 4_000_000_000, "P1Y2M3DT4S"),
            (-14, -3, -4_500_000_000, "P-1Y-2M-3DT-4.5S"),
            (0, 0, 1, "PT0.000000001S"),
            (0, 0, -1, "PT-0.000000001S"),
            (0, 0, 100_000_000, "PT0.1S"),
            (0, 0, 123_450_000, "PT0.12345S"),
            (0, 0, 999_999_999, "PT0.999999999S"),
            (0, 0, 3_661_000_000_000, "PT1H1M1S"),
            (0, 0, 3_661_000_001_000, "PT1H1M1.000001S"),
        ] {
            let duration = Duration::from_parts(months, days, nanos).unwrap();
            assert_eq!(duration.to_string(), expected);
        }
    }
}
