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

//! Component access (`d.year`, `dt.epochMillis`, `duration.minutes`, ...).

use super::types::*;

use crate::temporal::{Date, Time, UtcOffset};

use super::construct::kind_name;
use super::format::offset_string;
use super::parse::iso_weekday;
use super::{Duration, TemporalError, TemporalResult};
use crate::Value;

fn date_component(date: Date, key: &str) -> Option<i64> {
    Some(match key.len() {
        3 if key.eq_ignore_ascii_case("day") => i64::from(date.day()),
        4 => {
            if key.eq_ignore_ascii_case("year") {
                i64::from(date.year())
            } else if key.eq_ignore_ascii_case("week") {
                i64::from(date.iso_week())
            } else {
                return None;
            }
        }
        5 if key.eq_ignore_ascii_case("month") => i64::from(date.month() as u32),
        7 => {
            if key.eq_ignore_ascii_case("quarter") {
                i64::from(((date.month() as u32) - 1) / 3 + 1)
            } else if key.eq_ignore_ascii_case("weekday") {
                iso_weekday(date)
            } else {
                return None;
            }
        }
        8 if key.eq_ignore_ascii_case("weekyear") => i64::from(date.to_iso_week_date().0),
        9 => {
            if key.eq_ignore_ascii_case("dayofyear") {
                i64::from(date.ordinal())
            } else if key.eq_ignore_ascii_case("dayofweek") {
                iso_weekday(date)
            } else {
                return None;
            }
        }
        10 if key.eq_ignore_ascii_case("ordinalday") => i64::from(date.ordinal()),
        12 if key.eq_ignore_ascii_case("dayofquarter") => {
            let start = date_from_ymd(date.year(), ((date.month() as u32) - 1) / 3 * 3 + 1, 1)?;
            (date - start).whole_days() + 1
        }
        _ => return None,
    })
}

fn time_component(time: Time, key: &str) -> Option<i64> {
    Some(match key.len() {
        4 if key.eq_ignore_ascii_case("hour") => i64::from(time.hour()),
        6 => {
            if key.eq_ignore_ascii_case("minute") {
                i64::from(time.minute())
            } else if key.eq_ignore_ascii_case("second") {
                i64::from(time.second())
            } else {
                return None;
            }
        }
        10 if key.eq_ignore_ascii_case("nanosecond") => i64::from(time.nanosecond()),
        11 => {
            if key.eq_ignore_ascii_case("millisecond") {
                i64::from(time.nanosecond() / 1_000_000)
            } else if key.eq_ignore_ascii_case("microsecond") {
                i64::from(time.nanosecond() / 1_000)
            } else {
                return None;
            }
        }
        _ => return None,
    })
}

fn offset_component(offset: UtcOffset, key: &str) -> Option<Value> {
    let seconds = offset.whole_seconds();
    Some(match key.len() {
        6 if key.eq_ignore_ascii_case("offset") => Value::String(offset_string(offset)),
        8 if key.eq_ignore_ascii_case("timezone") => Value::String(offset_string(offset)),
        13 => {
            if key.eq_ignore_ascii_case("offsetminutes") {
                Value::Int(i64::from(seconds / 60))
            } else if key.eq_ignore_ascii_case("offsetseconds") {
                Value::Int(i64::from(seconds))
            } else {
                return None;
            }
        }
        _ => return None,
    })
}

fn duration_component(duration: &Duration, key: &str) -> Option<i64> {
    let seconds = duration.seconds();
    let nanos = duration.nanos_of_second();
    Some(match key.len() {
        4 if key.eq_ignore_ascii_case("days") => duration.days,
        5 => {
            if key.eq_ignore_ascii_case("years") {
                duration.months / 12
            } else if key.eq_ignore_ascii_case("weeks") {
                duration.days / 7
            } else if key.eq_ignore_ascii_case("hours") {
                seconds / 3_600
            } else {
                return None;
            }
        }
        6 if key.eq_ignore_ascii_case("months") => duration.months,
        7 => {
            if key.eq_ignore_ascii_case("minutes") {
                seconds / 60
            } else if key.eq_ignore_ascii_case("seconds") {
                seconds
            } else {
                return None;
            }
        }
        8 if key.eq_ignore_ascii_case("quarters") => duration.months / 3,
        10 if key.eq_ignore_ascii_case("daysofweek") => duration.days % 7,
        11 if key.eq_ignore_ascii_case("nanoseconds") => {
            seconds.checked_mul(1_000_000_000)?.checked_add(nanos)?
        }
        12 => {
            if key.eq_ignore_ascii_case("milliseconds") {
                seconds.checked_mul(1_000)?.checked_add(nanos / 1_000_000)?
            } else if key.eq_ignore_ascii_case("microseconds") {
                seconds.checked_mul(1_000_000)?.checked_add(nanos / 1_000)?
            } else if key.eq_ignore_ascii_case("monthsofyear") {
                duration.months % 12
            } else {
                return None;
            }
        }
        13 if key.eq_ignore_ascii_case("minutesofhour") => seconds / 60 % 60,
        14 if key.eq_ignore_ascii_case("quartersofyear") => duration.months / 3 % 4,
        15 => {
            if key.eq_ignore_ascii_case("monthsofquarter") {
                duration.months % 3
            } else if key.eq_ignore_ascii_case("secondsofminute") {
                seconds % 60
            } else {
                return None;
            }
        }
        19 if key.eq_ignore_ascii_case("nanosecondsofsecond") => nanos,
        20 => {
            if key.eq_ignore_ascii_case("millisecondsofsecond") {
                nanos / 1_000_000
            } else if key.eq_ignore_ascii_case("microsecondsofsecond") {
                nanos / 1_000
            } else {
                return None;
            }
        }
        _ => return None,
    })
}

/// Reads the component `key` (case-insensitive) of a temporal value. Unknown
/// components are errors; `epochMillis`/`epochSeconds` and the offset
/// fields exist only on zoned datetimes, as in openCypher.
pub fn component(value: &Value, key: &str) -> TemporalResult<Value> {
    let result = match value {
        Value::Date(date) => date_component(*date, key).map(Value::Int),
        Value::LocalTime(time) => time_component(*time, key).map(Value::Int),
        Value::LocalDateTime(value) => date_component(value.date(), key)
            .or_else(|| time_component(value.time(), key))
            .map(Value::Int),
        Value::DateTime(value) => date_component(value.date(), key)
            .or_else(|| time_component(value.time(), key))
            .map(Value::Int)
            .or_else(|| offset_component(value.offset(), key))
            .or_else(|| {
                if key.eq_ignore_ascii_case("epochseconds") {
                    Some(Value::Int(value.unix_timestamp()))
                } else if key.eq_ignore_ascii_case("epochmillis") {
                    Some(Value::Int(epoch_millis(*value)))
                } else {
                    None
                }
            }),
        Value::Duration(duration) => duration_component(duration, key).map(Value::Int),
        other => {
            return Err(TemporalError::new(format!(
                "cannot read component '{key}' of a {} value",
                kind_name(other)
            )))
        }
    };
    result.ok_or_else(|| {
        TemporalError::new(format!(
            "{} value has no component '{key}'",
            kind_name(value)
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::construct::attach;

    #[test]
    fn component_matches_all_names_without_allocating_and_preserves_errors() {
        let d = date_from_ymd(2026, 10, 30).unwrap();
        let t = time_from_hms_nano(12, 34, 56, 789_654_321).unwrap();
        let ldt = d.with_time(t);
        let dt = attach(ldt, offset_from_seconds(5 * 3600 + 30 * 60).unwrap()).unwrap();
        let dur = Duration::from_parts(15, 10, 3_723_456_789_012).unwrap();

        let date_val = Value::Date(d);
        let time_val = Value::LocalTime(t);
        let ldt_val = Value::LocalDateTime(ldt);
        let dt_val = Value::DateTime(dt);
        let dur_val = Value::Duration(Box::new(dur));

        // Date components (mixed case).
        for (key, expected) in [
            ("YEAR", 2026),
            ("Quarter", 4),
            ("mOnTh", 10),
            ("WEEK", i64::from(d.iso_week())),
            ("WeekYear", i64::from(d.to_iso_week_date().0)),
            ("DayOfQuarter", 30),
            ("DAY", 30),
            ("OrdinalDay", i64::from(d.ordinal())),
            ("DayOfYear", i64::from(d.ordinal())),
            ("DayOfWeek", iso_weekday(d)),
            ("WeekDay", iso_weekday(d)),
        ] {
            assert_eq!(component(&date_val, key).unwrap(), Value::Int(expected));
            assert_eq!(component(&ldt_val, key).unwrap(), Value::Int(expected));
            assert_eq!(component(&dt_val, key).unwrap(), Value::Int(expected));
        }

        // Time components (mixed case).
        for (key, expected) in [
            ("HOUR", 12),
            ("Minute", 34),
            ("SECOND", 56),
            ("MilliSecond", 789),
            ("MicroSecond", 789_654),
            ("NanoSecond", 789_654_321),
        ] {
            assert_eq!(component(&time_val, key).unwrap(), Value::Int(expected));
            assert_eq!(component(&ldt_val, key).unwrap(), Value::Int(expected));
            assert_eq!(component(&dt_val, key).unwrap(), Value::Int(expected));
        }

        // DateTime offset & epoch components (mixed case).
        assert_eq!(
            component(&dt_val, "TimeZone").unwrap(),
            Value::String("+05:30".to_owned())
        );
        assert_eq!(
            component(&dt_val, "OFFSET").unwrap(),
            Value::String("+05:30".to_owned())
        );
        assert_eq!(
            component(&dt_val, "OffsetMinutes").unwrap(),
            Value::Int(330)
        );
        assert_eq!(
            component(&dt_val, "OffsetSeconds").unwrap(),
            Value::Int(19_800)
        );
        assert_eq!(
            component(&dt_val, "EpochSeconds").unwrap(),
            Value::Int(dt.unix_timestamp())
        );
        assert_eq!(
            component(&dt_val, "EpochMillis").unwrap(),
            Value::Int(epoch_millis(dt))
        );

        // Duration components including exact 20-byte max-length keys.
        let secs = dur.seconds();
        let nanos = dur.nanos_of_second();
        for (key, expected) in [
            ("YEARS", 1),
            ("QUARTERS", 5),
            ("MONTHS", 15),
            ("WEEKS", 1),
            ("DAYS", 10),
            ("HOURS", secs / 3_600),
            ("MINUTES", secs / 60),
            ("SECONDS", secs),
            ("MilliSeconds", secs * 1_000 + nanos / 1_000_000),
            ("MicroSeconds", secs * 1_000_000 + nanos / 1_000),
            ("NanoSeconds", secs * 1_000_000_000 + nanos),
            ("QuartersOfYear", 1),
            ("MonthsOfQuarter", 0),
            ("MonthsOfYear", 3),
            ("DaysOfWeek", 3),
            ("MinutesOfHour", secs / 60 % 60),
            ("SecondsOfMinute", secs % 60),
            ("MillisecondsOfSecond", nanos / 1_000_000),
            ("MicrosecondsOfSecond", nanos / 1_000),
            ("NanosecondsOfSecond", nanos),
        ] {
            assert_eq!(
                component(&dur_val, key).unwrap(),
                Value::Int(expected),
                "duration.{key}"
            );
        }

        // Error priority & byte-identical casing for long (>24 B) and non-ASCII keys.
        let long_key = "this_is_a_very_long_component_name_exceeding_24_bytes";
        for key in ["UnknownKey", long_key, "yeár", "偏移量"] {
            assert_eq!(
                component(&Value::Int(42), key).unwrap_err().to_string(),
                format!("cannot read component '{key}' of a INTEGER value")
            );
            assert_eq!(
                component(&date_val, key).unwrap_err().to_string(),
                format!("DATE value has no component '{key}'")
            );
            assert_eq!(
                component(&dur_val, key).unwrap_err().to_string(),
                format!("DURATION value has no component '{key}'")
            );
        }
    }
}
