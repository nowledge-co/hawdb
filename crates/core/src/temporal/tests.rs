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

use std::collections::BTreeMap;

use super::*;

fn now() -> OffsetDateTime {
    datetime_from_timestamp(1_793_361_600, 0).unwrap() // 2026-10-30T12:00:00Z
}

fn call(function: TemporalFunction, arguments: &[Value]) -> TemporalResult<Value> {
    evaluate(function, arguments, now())
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

fn date(text: &str) -> Value {
    Value::Date(parse_date(text).unwrap())
}

fn datetime(text: &str) -> Value {
    Value::DateTime(parse_datetime(text).unwrap())
}

fn local_datetime(text: &str) -> Value {
    Value::LocalDateTime(parse_local_datetime(text).unwrap())
}

fn duration(text: &str) -> Value {
    Value::duration(parse_duration(text).unwrap())
}

const DATE: TemporalFunction = TemporalFunction::Construct(TemporalKind::Date);
const LOCAL_TIME: TemporalFunction = TemporalFunction::Construct(TemporalKind::LocalTime);
const LOCAL_DATETIME: TemporalFunction = TemporalFunction::Construct(TemporalKind::LocalDateTime);
const DATETIME: TemporalFunction = TemporalFunction::Construct(TemporalKind::DateTime);

#[test]
fn iso_strings_round_trip_through_display() {
    for text in [
        "2026-10-30",
        "0001-01-01",
        "-0044-03-15",
        "+12345-06-07",
        "9999-12-31",
    ] {
        assert_eq!(date(text).to_string(), text);
    }
    for text in [
        "00:00:00",
        "23:59:59.999999999",
        "12:30:00.5",
        "12:30:00.000001",
    ] {
        let value = Value::LocalTime(parse_local_time(text).unwrap());
        let rendered = value.to_string();
        assert_eq!(
            Value::LocalTime(parse_local_time(&rendered).unwrap()),
            value
        );
    }
    assert_eq!(
        Value::LocalTime(parse_local_time("12:30:00.5").unwrap()).to_string(),
        "12:30:00.500"
    );
    for text in [
        "2026-10-30T12:00:00+02:00",
        "2026-10-30T12:00:00Z",
        "2026-10-30T12:00:00.123-05:30",
        "1969-12-31T23:59:59.999999999+14:00",
    ] {
        assert_eq!(datetime(text).to_string(), text);
    }
    for text in [
        "PT0S",
        "P1Y2M3DT4H5M6.5S",
        "P14D",
        "PT-1H-30M",
        "P-1M",
        "PT0.000000001S",
        "PT-0.5S",
        "PT123456789.123456789S",
    ] {
        let value = duration(text);
        assert_eq!(duration(&value.to_string()), value, "{text}");
    }
    assert_eq!(duration("P1Y2M3DT4H5M6.5S").to_string(), "P1Y2M3DT4H5M6.5S");
    assert_eq!(duration("P2W").to_string(), "P14D");
}

#[test]
fn alternative_iso_date_and_time_forms_are_accepted() {
    assert_eq!(date("20261030"), date("2026-10-30"));
    assert_eq!(date("2026-10"), date("2026-10-01"));
    assert_eq!(date("2026"), date("2026-01-01"));
    assert_eq!(date("2026-W44-5"), date("2026-10-30"));
    assert_eq!(date("2026W445"), date("2026-10-30"));
    assert_eq!(date("2026-303"), date("2026-10-30"));
    assert_eq!(
        parse_local_time("1230").unwrap(),
        parse_local_time("12:30:00").unwrap()
    );
    assert_eq!(
        parse_datetime("2026-10-30T12:00+0200").unwrap(),
        parse_datetime("2026-10-30T12:00:00+02:00").unwrap()
    );
    for invalid in ["2026-13-01", "2026-02-30", "26-01-01", "2026-1-1", "x"] {
        assert!(parse_date(invalid).is_err(), "{invalid}");
    }
    for invalid in ["24:00", "12:60", "12:00:60", "12:00:00.1234567890"] {
        assert!(parse_local_time(invalid).is_err(), "{invalid}");
    }
    let named = parse_datetime("2026-10-30T12:00[Europe/Stockholm]").unwrap_err();
    assert!(named.message().contains("named time zones"));
    assert!(parse_duration("P").is_err());
    assert!(parse_duration("PT").is_err());
    assert!(parse_duration("P1H").is_err());
    assert!(parse_duration("PT1D").is_err());
    assert!(parse_duration("P1D2Y").is_err());
}

#[test]
fn constructors_accept_strings_maps_conversions_and_the_clock() {
    assert_eq!(call(DATE, &[]).unwrap(), date("2026-10-30"));
    assert_eq!(
        call(DATETIME, &[]).unwrap(),
        datetime("2026-10-30T12:00:00Z")
    );
    assert_eq!(
        call(LOCAL_TIME, &[]).unwrap(),
        Value::LocalTime(parse_local_time("12:00").unwrap())
    );
    assert_eq!(
        call(
            DATE,
            &[map(&[("timezone", Value::String("+13:00".into()))])]
        )
        .unwrap(),
        date("2026-10-31")
    );
    assert_eq!(
        call(
            DATE,
            &[map(&[
                ("year", Value::Int(2026)),
                ("month", Value::Int(10)),
                ("day", Value::Int(30)),
            ])]
        )
        .unwrap(),
        date("2026-10-30")
    );
    assert_eq!(
        call(
            DATE,
            &[map(&[
                ("year", Value::Int(2026)),
                ("week", Value::Int(44)),
                ("dayOfWeek", Value::Int(5)),
            ])]
        )
        .unwrap(),
        date("2026-10-30")
    );
    assert_eq!(
        call(
            DATE,
            &[map(&[
                ("year", Value::Int(2026)),
                ("quarter", Value::Int(4)),
                ("dayOfQuarter", Value::Int(30)),
            ])]
        )
        .unwrap(),
        date("2026-10-30")
    );
    assert_eq!(
        call(
            DATETIME,
            &[map(&[
                ("year", Value::Int(2026)),
                ("month", Value::Int(10)),
                ("day", Value::Int(30)),
                ("hour", Value::Int(12)),
                ("timezone", Value::String("+02:00".into())),
            ])]
        )
        .unwrap(),
        datetime("2026-10-30T12:00:00+02:00")
    );
    assert_eq!(
        call(
            DATETIME,
            &[map(&[("epochMillis", Value::Int(1_793_361_600_123))])]
        )
        .unwrap(),
        datetime("2026-10-30T12:00:00.123Z")
    );
    assert_eq!(
        call(
            DATETIME,
            &[map(&[
                ("epochSeconds", Value::Int(1_793_361_600)),
                ("nanosecond", Value::Int(7)),
            ])]
        )
        .unwrap(),
        datetime("2026-10-30T12:00:00.000000007Z")
    );
    assert_eq!(
        call(DATE, &[datetime("2026-10-30T23:30:00-05:00")]).unwrap(),
        date("2026-10-30")
    );
    assert_eq!(
        call(LOCAL_DATETIME, &[date("2026-10-30")]).unwrap(),
        local_datetime("2026-10-30T00:00:00")
    );
    assert_eq!(
        call(DATETIME, &[local_datetime("2026-10-30T01:02:03")]).unwrap(),
        datetime("2026-10-30T01:02:03Z")
    );
    assert_eq!(
        call(
            LOCAL_DATETIME,
            &[map(&[
                ("date", date("2026-10-30")),
                ("hour", Value::Int(7)),
                ("day", Value::Int(1)),
            ])]
        )
        .unwrap(),
        local_datetime("2026-10-01T07:00:00")
    );
    assert_eq!(call(DATE, &[Value::Null]).unwrap(), Value::Null);
    for invalid in [
        map(&[("month", Value::Int(1))]),
        map(&[("year", Value::Int(2026)), ("day", Value::Int(3))]),
        map(&[("year", Value::Int(2026)), ("hour", Value::Int(3))]),
        map(&[("year", Value::String("2026".into()))]),
        map(&[
            ("year", Value::Int(2026)),
            ("month", Value::Int(2)),
            ("day", Value::Int(30)),
        ]),
        Value::Int(7),
        Value::LocalTime(parse_local_time("12:00").unwrap()),
    ] {
        assert!(
            call(DATE, std::slice::from_ref(&invalid)).is_err(),
            "{invalid:?}"
        );
    }
    assert!(call(DATE, &[Value::Null, Value::Null]).is_err());
    assert_eq!(
        call(TemporalFunction::DateTimeFromEpochMillis, &[Value::Int(-1)]).unwrap(),
        datetime("1969-12-31T23:59:59.999Z")
    );
    assert_eq!(
        call(
            TemporalFunction::DateTimeFromEpoch,
            &[Value::Int(1), Value::Int(5)]
        )
        .unwrap(),
        datetime("1970-01-01T00:00:01.000000005Z")
    );
}

#[test]
fn clock_reading_map_matches_constructor_exact_timezone_key() {
    assert!(is_clock_reading_map(&map(&[])));
    assert!(is_clock_reading_map(&map(&[(
        "timezone",
        Value::String("+01:00".into()),
    )])));
    assert!(!is_clock_reading_map(&map(&[(
        "TIMEZONE",
        Value::String("+01:00".into()),
    )])));
    assert!(!is_clock_reading_map(&map(&[
        ("timezone", Value::String("+01:00".into())),
        ("year", Value::Int(2026)),
    ])));
    assert!(!is_clock_reading_map(&map(&[("year", Value::Int(2026))])));
    assert!(!is_clock_reading_map(&Value::Null));
}

#[test]
fn duration_maps_cascade_fractions_like_opencypher() {
    let from_map = |entries: &[(&str, Value)]| call(TemporalFunction::Duration, &[map(entries)]);
    assert_eq!(
        from_map(&[("days", Value::Int(3)), ("hours", Value::Int(2))]).unwrap(),
        duration("P3DT2H")
    );
    assert_eq!(
        from_map(&[("months", Value::Float(0.75))]).unwrap(),
        duration("P22DT19H51M49.5S")
    );
    assert_eq!(
        from_map(&[("days", Value::Float(1.5))]).unwrap(),
        duration("P1DT12H")
    );
    assert_eq!(
        from_map(&[("weeks", Value::Int(1)), ("minutes", Value::Int(-90))]).unwrap(),
        duration("P7DT-1H-30M")
    );
    assert_eq!(
        from_map(&[("hours", Value::Int(25))]).unwrap(),
        duration("PT25H"),
        "time does not carry into days"
    );
    assert!(from_map(&[("fortnights", Value::Int(1))]).is_err());
    assert!(from_map(&[("days", Value::String("1".into()))]).is_err());
}

#[test]
fn components_follow_opencypher_names() {
    let value = datetime("2026-10-30T12:34:56.789012345+02:00");
    let read = |key| component(&value, key).unwrap();
    assert_eq!(read("year"), Value::Int(2026));
    assert_eq!(read("quarter"), Value::Int(4));
    assert_eq!(read("month"), Value::Int(10));
    assert_eq!(read("week"), Value::Int(44));
    assert_eq!(read("weekYear"), Value::Int(2026));
    assert_eq!(read("day"), Value::Int(30));
    assert_eq!(read("ordinalDay"), Value::Int(303));
    assert_eq!(read("dayOfYear"), Value::Int(303));
    assert_eq!(read("dayOfQuarter"), Value::Int(30));
    assert_eq!(read("dayOfWeek"), Value::Int(5));
    assert_eq!(read("hour"), Value::Int(12));
    assert_eq!(read("minute"), Value::Int(34));
    assert_eq!(read("second"), Value::Int(56));
    assert_eq!(read("millisecond"), Value::Int(789));
    assert_eq!(read("microsecond"), Value::Int(789_012));
    assert_eq!(read("nanosecond"), Value::Int(789_012_345));
    assert_eq!(read("offset"), Value::String("+02:00".into()));
    assert_eq!(read("offsetMinutes"), Value::Int(120));
    assert_eq!(read("epochSeconds"), Value::Int(1_793_356_496));
    assert_eq!(read("epochMillis"), Value::Int(1_793_356_496_789));
    assert!(component(&local_datetime("2026-10-30T00:00:00"), "epochMillis").is_err());
    assert!(component(&date("2026-10-30"), "hour").is_err());
    assert!(component(&Value::Int(3), "year").is_err());

    let value = duration("P1Y5M10DT25H61M1.5S");
    let read = |key| component(&value, key).unwrap();
    assert_eq!(read("years"), Value::Int(1));
    assert_eq!(read("months"), Value::Int(17));
    assert_eq!(read("monthsOfYear"), Value::Int(5));
    assert_eq!(read("quarters"), Value::Int(5));
    assert_eq!(read("days"), Value::Int(10));
    assert_eq!(read("weeks"), Value::Int(1));
    assert_eq!(read("hours"), Value::Int(26));
    assert_eq!(read("minutes"), Value::Int(1_561));
    assert_eq!(read("minutesOfHour"), Value::Int(1));
    assert_eq!(read("seconds"), Value::Int(93_661));
    assert_eq!(read("milliseconds"), Value::Int(93_661_500));
    assert_eq!(read("nanosecondsOfSecond"), Value::Int(500_000_000));
    let negative = duration("PT-0.5S");
    assert_eq!(component(&negative, "seconds").unwrap(), Value::Int(-1));
    assert_eq!(
        component(&negative, "milliseconds").unwrap(),
        Value::Int(-500)
    );
}

#[test]
fn arithmetic_applies_months_days_then_time() {
    let add = |left: &Value, right: &Value| {
        arithmetic(left, TemporalArithmeticOp::Add, right)
            .unwrap()
            .unwrap()
    };
    let subtract = |left: &Value, right: &Value| {
        arithmetic(left, TemporalArithmeticOp::Subtract, right)
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        add(&date("2026-01-31"), &duration("P1M")),
        date("2026-02-28")
    );
    assert_eq!(
        add(&date("2026-01-01"), &duration("PT47H")),
        date("2026-01-02")
    );
    assert_eq!(
        add(&duration("P1D"), &date("2026-01-01")),
        date("2026-01-02")
    );
    assert_eq!(
        add(
            &datetime("2026-10-30T23:00:00+02:00"),
            &duration("P1M1DT2H")
        ),
        datetime("2026-12-02T01:00:00+02:00")
    );
    assert_eq!(
        subtract(&local_datetime("2026-03-31T00:00:00"), &duration("P1M")),
        local_datetime("2026-02-28T00:00:00")
    );
    assert_eq!(
        add(
            &Value::LocalTime(parse_local_time("23:00").unwrap()),
            &duration("P1DT2H")
        ),
        Value::LocalTime(parse_local_time("01:00").unwrap())
    );
    assert_eq!(
        add(&duration("P1M"), &duration("P1DT1S")),
        duration("P1M1DT1S")
    );
    assert_eq!(
        subtract(&duration("P1M"), &duration("P1DT1S")),
        duration("P1M-1DT-1S")
    );
    let multiply = |left: &Value, right: &Value| {
        arithmetic(left, TemporalArithmeticOp::Multiply, right)
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        multiply(&duration("P1M2DT3S"), &Value::Int(2)),
        duration("P2M4DT6S")
    );
    assert_eq!(
        multiply(&Value::Float(0.5), &duration("P1D")),
        duration("PT12H")
    );
    assert_eq!(
        arithmetic(
            &duration("P1D"),
            TemporalArithmeticOp::Divide,
            &Value::Int(2)
        )
        .unwrap()
        .unwrap(),
        duration("PT12H")
    );
    // Integer divisors that divide every component are exact beyond 2^53 ns,
    // where the f64 path would round to a multiple of 4 ns.
    let divide = |left: &Value, divisor: i64| {
        arithmetic(left, TemporalArithmeticOp::Divide, &Value::Int(divisor))
            .unwrap()
            .unwrap()
    };
    assert_eq!(divide(&duration("PT10000H"), 2), duration("PT5000H"));
    assert_eq!(
        divide(&duration("PT10000H0.000000002S"), 2),
        duration("PT5000H0.000000001S")
    );
    assert_eq!(
        divide(&duration("P2M4DT-10000H0.000000003S"), -1),
        duration("P-2M-4DT10000H-0.000000003S")
    );
    assert_eq!(
        multiply(&duration("PT5000H0.000000001S"), &Value::Int(2)),
        duration("PT10000H0.000000002S")
    );
    assert!(arithmetic(&Value::Int(1), TemporalArithmeticOp::Add, &Value::Int(2)).is_none());
    for (left, op, right) in [
        (
            date("2026-01-01"),
            TemporalArithmeticOp::Add,
            date("2026-01-01"),
        ),
        (
            date("2026-01-01"),
            TemporalArithmeticOp::Subtract,
            date("2026-01-01"),
        ),
        (duration("P1D"), TemporalArithmeticOp::Add, Value::Int(1)),
        (duration("P1D"), TemporalArithmeticOp::Divide, Value::Int(0)),
        (
            Value::Int(1),
            TemporalArithmeticOp::Subtract,
            duration("P1D"),
        ),
    ] {
        assert!(arithmetic(&left, op, &right).unwrap().is_err());
    }
}

#[test]
fn between_matches_opencypher_examples() {
    let between = |function, left: Value, right: Value| call(function, &[left, right]).unwrap();
    assert_eq!(
        between(
            TemporalFunction::DurationBetween,
            date("1984-10-11"),
            date("2015-06-24")
        ),
        duration("P30Y8M13D")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationBetween,
            local_datetime("2015-07-21T21:40:32.142"),
            local_datetime("2016-07-21T21:45:22.142")
        ),
        duration("P1YT4M50S")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationBetween,
            local_datetime("2015-01-02T11:00:00"),
            local_datetime("2015-01-01T12:00:00")
        ),
        duration("PT-23H")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationBetween,
            datetime("2026-10-30T12:00:00+02:00"),
            datetime("2026-10-30T12:00:00Z")
        ),
        duration("PT2H")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationInMonths,
            date("1984-10-11"),
            date("2015-06-24")
        ),
        duration("P30Y8M")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationInDays,
            date("2026-01-01"),
            local_datetime("2026-01-03T23:00:00")
        ),
        duration("P2D")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationInSeconds,
            date("2026-01-01"),
            date("2026-01-02")
        ),
        duration("PT24H")
    );
    assert_eq!(
        between(
            TemporalFunction::DurationBetween,
            Value::LocalTime(parse_local_time("12:00").unwrap()),
            local_datetime("2026-01-03T13:30:00")
        ),
        duration("PT1H30M")
    );
    let minutes = component(
        &between(
            TemporalFunction::DurationBetween,
            datetime("2026-10-30T12:00:00Z"),
            datetime("2026-10-30T12:42:59Z"),
        ),
        "minutes",
    )
    .unwrap();
    assert_eq!(minutes, Value::Int(42));
    assert!(call(
        TemporalFunction::DurationBetween,
        &[duration("P1D"), date("2026-01-01")]
    )
    .is_err());
}

#[test]
fn truncation_covers_date_and_time_units() {
    let value = datetime("2026-10-30T12:34:56.789+02:00");
    let truncate = |kind, unit: &str, value: &Value| {
        call(
            TemporalFunction::Truncate(kind),
            &[Value::String(unit.into()), value.clone()],
        )
    };
    assert_eq!(
        truncate(TemporalKind::Date, "month", &value).unwrap(),
        date("2026-10-01")
    );
    assert_eq!(
        truncate(TemporalKind::Date, "week", &value).unwrap(),
        date("2026-10-26")
    );
    assert_eq!(
        truncate(TemporalKind::Date, "quarter", &value).unwrap(),
        date("2026-10-01")
    );
    assert_eq!(
        truncate(TemporalKind::Date, "millennium", &value).unwrap(),
        date("2000-01-01")
    );
    assert_eq!(
        truncate(TemporalKind::Date, "weekYear", &date("2027-01-01")).unwrap(),
        date("2025-12-29"),
        "2027-01-01 belongs to ISO week-year 2026"
    );
    assert_eq!(
        truncate(TemporalKind::DateTime, "day", &value).unwrap(),
        datetime("2026-10-30T00:00:00+02:00")
    );
    assert_eq!(
        truncate(TemporalKind::DateTime, "millisecond", &value).unwrap(),
        value
    );
    assert_eq!(
        truncate(TemporalKind::LocalDateTime, "hour", &value).unwrap(),
        local_datetime("2026-10-30T12:00:00")
    );
    assert_eq!(
        truncate(TemporalKind::LocalTime, "minute", &value).unwrap(),
        Value::LocalTime(parse_local_time("12:34").unwrap())
    );
    assert!(truncate(TemporalKind::Date, "hour", &value).is_err());
    assert!(truncate(TemporalKind::Date, "fortnight", &value).is_err());
    assert!(truncate(
        TemporalKind::Date,
        "day",
        &Value::LocalTime(parse_local_time("12:00").unwrap())
    )
    .is_err());
}

#[test]
fn comparable_ordering_is_same_kind_and_matches_total_order() {
    let values = [
        date("2026-01-01"),
        date("2026-01-02"),
        datetime("2026-01-01T12:00:00+02:00"),
        datetime("2026-01-01T10:00:00Z"),
        datetime("2026-01-01T11:00:00Z"),
        local_datetime("2026-01-01T00:00:00"),
        Value::LocalTime(parse_local_time("10:00").unwrap()),
        duration("P1D"),
        Value::Int(1),
    ];
    for left in &values {
        for right in &values {
            match comparable_ordering(left, right) {
                Some(ordering) => assert_eq!(ordering, left.cmp(right), "{left} {right}"),
                None => assert!(
                    std::mem::discriminant(left) != std::mem::discriminant(right)
                        || matches!(left, Value::Duration(_))
                        || matches!(left, Value::Int(_))
                ),
            }
        }
    }
    // Same instant, different offset: ordered by offset, never equal.
    let east = datetime("2026-01-01T12:00:00+02:00");
    let utc = datetime("2026-01-01T10:00:00Z");
    assert_eq!(comparable_ordering(&utc, &east), Some(Ordering::Less));
    assert_ne!(east, utc);
    assert_eq!(
        comparable_ordering(&duration("P1D"), &duration("P2D")),
        None
    );
}

#[test]
fn ordering_is_null_covers_durations_and_cross_type_temporal_pairs() {
    let ordered_samples = [
        date("2026-01-01"),
        Value::LocalTime(parse_local_time("10:00").unwrap()),
        local_datetime("2026-01-01T10:00:00"),
        datetime("2026-01-01T10:00:00Z"),
    ];
    let dur = duration("P1D");
    let non_temporal = [
        Value::Int(1),
        Value::Float(1.0),
        Value::String("2026".into()),
    ];

    for (i, left) in ordered_samples.iter().enumerate() {
        for (j, right) in ordered_samples.iter().enumerate() {
            assert_eq!(
                ordering_is_null(left, right),
                i != j,
                "{left:?} vs {right:?}"
            );
        }
        assert!(ordering_is_null(left, &dur));
        assert!(ordering_is_null(&dur, left));
        for other in &non_temporal {
            assert!(ordering_is_null(left, other), "{left:?} vs {other:?}");
            assert!(ordering_is_null(other, left), "{other:?} vs {left:?}");
        }
    }
    assert!(ordering_is_null(&dur, &dur));
    assert!(!ordering_is_null(
        &Value::Int(1),
        &Value::String("a".into())
    ));
}

#[test]
fn statement_clock_is_pinned_and_restored() {
    let pinned = datetime_from_timestamp(0, 0).unwrap();
    with_statement_clock(pinned, || {
        assert_eq!(statement_now(), pinned);
        with_stable_statement_clock(|| assert_eq!(statement_now(), pinned));
    });
    with_stable_statement_clock(|| {
        let first = statement_now();
        assert_eq!(statement_now(), first);
    });
    assert_ne!(statement_now(), pinned);
    assert_eq!(pinned_statement_clock(), None);
    with_statement_clock(pinned, || {
        let carried = pinned_statement_clock();
        assert_eq!(carried, Some(pinned));
        // A worker thread re-pins the carried instant.
        let observed =
            std::thread::spawn(move || with_optional_statement_clock(carried, statement_now))
                .join()
                .unwrap();
        assert_eq!(observed, pinned);
    });
}

#[test]
fn function_names_resolve_case_insensitively() {
    for function in TemporalFunction::ALL {
        let name = function.function_name().to_uppercase();
        let (namespace, member) = match name.split_once('.') {
            Some((namespace, member)) => (namespace, Some(member)),
            None => (name.as_str(), None),
        };
        assert!(TemporalFunction::is_namespace(namespace));
        assert_eq!(
            TemporalFunction::from_name(namespace, member),
            Some(function)
        );
    }
    assert_eq!(TemporalFunction::from_name("duration", Some("since")), None);
    assert!(!TemporalFunction::is_namespace("time"));
    assert!(DATE.reads_clock(0));
    assert!(!DATE.reads_clock(1));
    assert!(!TemporalFunction::Duration.reads_clock(0));
}

#[test]
fn large_calendar_boundaries_and_offset_conversion_are_checked() {
    for text in [
        "-999999-01-01",
        "+999999-12-31",
        "-262143-01-01",
        "+294276-12-31",
    ] {
        let value = date(text);
        assert_eq!(value.to_string(), text);
        let kind = codec::TemporalValueKind::of(&value).unwrap();
        assert_eq!(
            codec::decode_payload(kind, &codec::payload(&value).unwrap()).unwrap(),
            value
        );
    }
    assert!(parse_date("+1000000-01-01").is_err());
    assert!(parse_date("-1000000-01-01").is_err());
    assert!(parse_datetime("+999999-12-31T23:59:59-01:00").is_err());
    assert!(parse_datetime("-999999-01-01T00:00:00+01:00").is_err());
    let pin = parse_datetime("2026-10-30T13:00:00+01:00").unwrap();
    assert_eq!(
        evaluate(DATETIME, &[], pin).unwrap(),
        datetime("2026-10-30T12:00:00Z")
    );
    with_statement_clock(pin, || {
        assert_eq!(
            evaluate(DATETIME, &[], statement_now()).unwrap(),
            datetime("2026-10-30T12:00:00Z")
        );
        assert_eq!(statement_now().offset(), UtcOffset::UTC);
    });
}

#[test]
fn parse_date_bounds_covers_all_precisions_and_rejects_overflow_and_subday() {
    let cases = [
        ("2024", "2024-01-01", "2025-01-01", TemporalPrecision::Year),
        (
            "2024-Q1",
            "2024-01-01",
            "2024-04-01",
            TemporalPrecision::Quarter,
        ),
        (
            "2024-Q2",
            "2024-04-01",
            "2024-07-01",
            TemporalPrecision::Quarter,
        ),
        (
            "2024-Q3",
            "2024-07-01",
            "2024-10-01",
            TemporalPrecision::Quarter,
        ),
        (
            "2024Q4",
            "2024-10-01",
            "2025-01-01",
            TemporalPrecision::Quarter,
        ),
        (
            "2024-02",
            "2024-02-01",
            "2024-03-01",
            TemporalPrecision::Month,
        ),
        (
            "2023-02",
            "2023-02-01",
            "2023-03-01",
            TemporalPrecision::Month,
        ),
        (
            "2024-W30",
            "2024-07-22",
            "2024-07-29",
            TemporalPrecision::Week,
        ),
        (
            "2024W30",
            "2024-07-22",
            "2024-07-29",
            TemporalPrecision::Week,
        ),
        (
            "2020-W53",
            "2020-12-28",
            "2021-01-04",
            TemporalPrecision::Week,
        ),
        (
            "2025-W01",
            "2024-12-30",
            "2025-01-06",
            TemporalPrecision::Week,
        ),
        (
            "1900-02",
            "1900-02-01",
            "1900-03-01",
            TemporalPrecision::Month,
        ),
        (
            "2024-07-15",
            "2024-07-15",
            "2024-07-16",
            TemporalPrecision::Day,
        ),
        (
            "20240715",
            "2024-07-15",
            "2024-07-16",
            TemporalPrecision::Day,
        ),
        (
            "2024-W30-3",
            "2024-07-24",
            "2024-07-25",
            TemporalPrecision::Day,
        ),
        (
            "2024W303",
            "2024-07-24",
            "2024-07-25",
            TemporalPrecision::Day,
        ),
        (
            "2024-060",
            "2024-02-29",
            "2024-03-01",
            TemporalPrecision::Day,
        ),
        (
            "2024060",
            "2024-02-29",
            "2024-03-01",
            TemporalPrecision::Day,
        ),
        (
            "2024-366",
            "2024-12-31",
            "2025-01-01",
            TemporalPrecision::Day,
        ),
        (
            "-0001-Q4",
            "-0001-10-01",
            "0000-01-01",
            TemporalPrecision::Quarter,
        ),
    ];
    for (input, start, end, precision) in cases {
        let bounds = parse_date_bounds(input).unwrap_or_else(|e| panic!("{input}: {e}"));
        assert_eq!(bounds.precision, precision, "{input}");
        assert_eq!(bounds.start, parse_date(start).unwrap(), "{input}");
        assert_eq!(bounds.end, parse_date(end).unwrap(), "{input}");
        assert!(bounds.start < bounds.end, "{input}");
    }
    for invalid in [
        "",
        "2024-Q0",
        "2024-Q5",
        "2024-13",
        "202402",
        "2023-366",
        "2024-07-15T12:00Z",
        "+999999",
        "+999999-Q4",
        "+999999-12",
        "+999999-12-31",
        "+999999-W52",
        "2023-W53",
    ] {
        assert!(
            parse_date_bounds(invalid).is_err(),
            "expected error for '{invalid}'"
        );
    }
    // `parse_date` must remain unchanged and reject quarter syntax.
    assert!(parse_date("2024-Q3").is_err());
}

#[test]
fn parse_datetime_bounds_and_functions_handle_precision_offsets_null_and_overflow() {
    let plus2 = UtcOffset::from_hms(2, 0, 0).unwrap();
    let cases = [
        (
            "2024",
            UtcOffset::UTC,
            "2024-01-01T00:00:00Z",
            "2025-01-01T00:00:00Z",
            TemporalPrecision::Year,
        ),
        (
            "2024-Q3",
            plus2,
            "2024-07-01T00:00:00+02:00",
            "2024-10-01T00:00:00+02:00",
            TemporalPrecision::Quarter,
        ),
        (
            "2024-07-15T14Z",
            UtcOffset::UTC,
            "2024-07-15T14:00:00Z",
            "2024-07-15T15:00:00Z",
            TemporalPrecision::Hour,
        ),
        (
            "2024-07-15T14:30Z",
            UtcOffset::UTC,
            "2024-07-15T14:30:00Z",
            "2024-07-15T14:31:00Z",
            TemporalPrecision::Minute,
        ),
        (
            "2024-07-15T14:30:05+02:00",
            UtcOffset::UTC,
            "2024-07-15T14:30:05+02:00",
            "2024-07-15T14:30:06+02:00",
            TemporalPrecision::Second,
        ),
        (
            "2024-07-15T14:30:05.1Z",
            UtcOffset::UTC,
            "2024-07-15T14:30:05.1Z",
            "2024-07-15T14:30:05.2Z",
            TemporalPrecision::Millisecond,
        ),
        (
            "2024-07-15T14:30:05.1234Z",
            UtcOffset::UTC,
            "2024-07-15T14:30:05.1234Z",
            "2024-07-15T14:30:05.1235Z",
            TemporalPrecision::Microsecond,
        ),
        (
            "2024-07-15T14:30:05.123456789Z",
            UtcOffset::UTC,
            "2024-07-15T14:30:05.123456789Z",
            "2024-07-15T14:30:05.123456790Z",
            TemporalPrecision::Nanosecond,
        ),
        (
            "2024-07-15T14:30:05,5Z",
            UtcOffset::UTC,
            "2024-07-15T14:30:05.5Z",
            "2024-07-15T14:30:05.6Z",
            TemporalPrecision::Millisecond,
        ),
        (
            "2024-07-15T14",
            UtcOffset::UTC,
            "2024-07-15T14:00:00Z",
            "2024-07-15T15:00:00Z",
            TemporalPrecision::Hour,
        ),
        (
            "2024-07-15T1430",
            UtcOffset::UTC,
            "2024-07-15T14:30:00Z",
            "2024-07-15T14:31:00Z",
            TemporalPrecision::Minute,
        ),
        (
            "2024-07-15T143005",
            plus2,
            "2024-07-15T14:30:05+02:00",
            "2024-07-15T14:30:06+02:00",
            TemporalPrecision::Second,
        ),
        // Sub-day bounds on +999999-12-31 remain valid when end does not overflow.
        (
            "+999999-12-31T10:00:00Z",
            UtcOffset::UTC,
            "+999999-12-31T10:00:00Z",
            "+999999-12-31T10:00:01Z",
            TemporalPrecision::Second,
        ),
        // Explicit input offset overrides default_offset.
        (
            "2024-07-15T14:30Z",
            plus2,
            "2024-07-15T14:30:00Z",
            "2024-07-15T14:31:00Z",
            TemporalPrecision::Minute,
        ),
    ];
    for (input, default_offset, start, end, precision) in cases {
        let bounds =
            parse_datetime_bounds(input, default_offset).unwrap_or_else(|e| panic!("{input}: {e}"));
        assert_eq!(bounds.precision, precision, "{input}");
        assert_eq!(bounds.start, parse_datetime(start).unwrap(), "{input}");
        assert_eq!(bounds.end, parse_datetime(end).unwrap(), "{input}");
        assert!(datetime_cmp(&bounds.start, &bounds.end).is_lt(), "{input}");
    }
    for invalid in [
        "2024-Q3T12:00Z",
        "2024-02T12:00Z",
        "2024-07-15T12:00[Europe/Berlin]",
        "2024-07-15T24:00:00Z",
        "2024-07-15T12:00:60Z",
        "2024-07-15T12:00:00.1234567890Z",
        "+999999-12-31T23:59:59Z",
        "+999999-12-31T23:59:59-01:00",
    ] {
        assert!(
            parse_datetime_bounds(invalid, UtcOffset::UTC).is_err(),
            "expected error for '{invalid}'"
        );
    }
    let pin = datetime_from_timestamp(0, 0).unwrap();
    assert_eq!(
        evaluate(TemporalFunction::DateBounds, &[Value::Null], pin).unwrap(),
        Value::Null
    );
    assert_eq!(
        evaluate(
            TemporalFunction::DateTimeBounds,
            &[Value::String("2024".into()), Value::Null],
            pin
        )
        .unwrap(),
        Value::Null
    );
    let date_map = evaluate(
        TemporalFunction::DateBounds,
        &[Value::String("2024-Q3".into())],
        pin,
    )
    .unwrap();
    let Value::Map(entries) = date_map else {
        panic!("expected map");
    };
    assert_eq!(entries["start"], date("2024-07-01"));
    assert_eq!(entries["end"], date("2024-10-01"));
    assert_eq!(entries["precision"], Value::String("quarter".into()));
    let Value::Map(dt_from_date) = evaluate(
        TemporalFunction::DateTimeBounds,
        &[date("2024-07-01"), Value::String("+02:00".into())],
        pin,
    )
    .unwrap() else {
        panic!("expected map");
    };
    assert_eq!(dt_from_date["start"], datetime("2024-07-01T00:00:00+02:00"));
    assert_eq!(dt_from_date["end"], datetime("2024-07-02T00:00:00+02:00"));
    assert_eq!(dt_from_date["precision"], Value::String("day".into()));
    let Value::Map(dt_from_local) = evaluate(
        TemporalFunction::DateTimeBounds,
        &[
            Value::LocalDateTime(parse_local_datetime("2024-07-01T12:00:00").unwrap()),
            Value::String("+02:00".into()),
        ],
        pin,
    )
    .unwrap() else {
        panic!("expected map");
    };
    assert_eq!(
        dt_from_local["start"],
        datetime("2024-07-01T12:00:00+02:00")
    );
    assert_eq!(
        dt_from_local["end"],
        datetime("2024-07-01T12:00:00.000000001+02:00")
    );
    assert_eq!(
        dt_from_local["precision"],
        Value::String("nanosecond".into())
    );
    assert!(evaluate(TemporalFunction::DateTimeBounds, &[Value::Int(42)], pin,).is_err());
    assert!(evaluate(TemporalFunction::DateBounds, &[Value::Int(42)], pin).is_err());
    assert!(evaluate(TemporalFunction::DateBounds, &[date("+999999-12-31")], pin,).is_err());
    assert!(evaluate(
        TemporalFunction::DateTimeBounds,
        &[datetime("+999999-12-31T23:59:59.999999999Z")],
        pin,
    )
    .is_err());
}

#[test]
fn bounds_reject_non_ascii_tokens_without_panicking() {
    for invalid in ["202\u{e9}", "2024W1\u{e9}", "20241\u{e9}0"] {
        assert!(parse_date_bounds(invalid).is_err());
        assert!(parse_date(invalid).is_err());
    }
    for invalid in ["2024-01-01T1\u{e9}0", "2024-01-01T12+1\u{e9}0"] {
        assert!(parse_datetime_bounds(invalid, UtcOffset::UTC).is_err());
        assert!(parse_datetime(invalid).is_err());
    }
    assert!(evaluate(
        TemporalFunction::DateTimeBounds,
        &[
            Value::String("2024".into()),
            Value::String("+1\u{e9}0".into())
        ],
        now()
    )
    .is_err());
}

#[test]
fn date_ranges_canonicalize_and_handle_empty_and_unbounded() {
    use std::ops::Bound::*;
    let feb = parse_date_bounds("2024-02").unwrap().range().unwrap();
    let first = parse_date("2024-02-01").unwrap();
    let leap = parse_date("2024-02-29").unwrap();
    let march = parse_date("2024-03-01").unwrap();
    assert_eq!(
        feb,
        Range::new(Excluded(first.previous_day().unwrap()), Included(leap)).unwrap()
    );
    assert_eq!(feb.bounds(), Some((Included(first), Excluded(march))));
    assert!(feb.contains(first) && feb.contains(leap) && !feb.contains(march));
    let all = Range::new(Unbounded, Unbounded).unwrap();
    let empty = Range::empty();
    assert_eq!(all.bounds(), Some((Unbounded, Unbounded)));
    assert_eq!(empty.bounds(), None);
    assert!(all.contains_range(&feb) && feb.contains_range(&empty));
    assert!(empty.contains_range(&empty) && !empty.contains_range(&all));
    assert!(!empty.adjacent(&feb) && !empty.overlaps(&feb));
    assert_eq!(all.intersection(&feb), feb);
    let tail = Range::new(Excluded(leap), Unbounded).unwrap();
    assert!(feb.adjacent(&tail) && tail.adjacent(&feb));
    assert_eq!(tail.intersection(&feb), empty);
    assert_eq!(Range::new(Excluded(leap), Excluded(march)).unwrap(), empty);
    assert!(Range::new(Included(march), Excluded(first)).is_err());
    assert!(Range::new(Unbounded, Included(Date::MAX)).is_err());
    assert!(Range::new(Excluded(Date::MAX), Unbounded).is_err());
    assert_eq!(
        Range::new(Excluded(Date::MAX), Included(Date::MAX)).unwrap(),
        empty
    );
}

#[test]
fn timestamp_ranges_preserve_endpoint_inclusivity_and_compare_instants() {
    use std::ops::Bound::*;
    let t = parse_local_datetime("2024-02-01T00:00").unwrap();
    for left_closed in [true, false] {
        for right_closed in [true, false] {
            let left = Range::new(
                Unbounded,
                if left_closed {
                    Included(t)
                } else {
                    Excluded(t)
                },
            )
            .unwrap();
            let right = Range::new(
                if right_closed {
                    Included(t)
                } else {
                    Excluded(t)
                },
                Unbounded,
            )
            .unwrap();
            assert_eq!(left.contains(t), left_closed);
            assert_eq!(right.contains(t), right_closed);
            assert_eq!(left.adjacent(&right), left_closed != right_closed);
            assert_eq!(left.overlaps(&right), left_closed && right_closed);
            assert_eq!(
                left.intersection(&right).bounds(),
                (left_closed && right_closed).then_some((Included(t), Included(t)))
            );
        }
    }
    let hour = parse_datetime_bounds("2024-01-01T00Z", UtcOffset::UTC)
        .unwrap()
        .range()
        .unwrap();
    let same = parse_datetime_bounds("2024-01-01T08+08:00", UtcOffset::UTC)
        .unwrap()
        .range()
        .unwrap();
    assert_eq!(hour, same);
    let start = parse_datetime("2023-12-31T19:00-05:00").unwrap();
    let end = parse_datetime("2024-01-01T09:00+08:00").unwrap();
    assert!(hour.contains(start));
    assert!(!hour.contains(end));
    assert!(hour.adjacent(&Range::new(Included(end), Unbounded).unwrap()));
    assert!(datetime_cmp(&start, &parse_datetime("2024-01-01T00Z").unwrap()).is_lt());
}

#[test]
fn fuzzy_months_distinguish_exact_union_and_difference_from_merge() {
    let window = |s| parse_date_bounds(s).unwrap().range().unwrap();
    let jan = window("2024-01");
    let feb = window("2024-02");
    let mar = window("2024-03");
    let q1 = window("2024-Q1");
    let empty = Range::empty();
    assert!(jan.union(&mar).is_err() && mar.union(&jan).is_err());
    assert_eq!(jan.merge(&mar), q1);
    assert!(q1.difference(&feb).is_err());
    assert_eq!(q1.difference(&mar).unwrap(), jan.union(&feb).unwrap());
    assert_eq!(q1.difference(&jan).unwrap(), mar.union(&feb).unwrap());
    assert_eq!(feb.union(&q1).unwrap(), q1);
    assert_eq!(feb.difference(&q1).unwrap(), empty);
    assert_eq!(feb.difference(&mar).unwrap(), feb);
    for r in [empty, q1] {
        assert_eq!(r.union(&empty).unwrap(), r);
        assert_eq!(empty.union(&r).unwrap(), r);
        assert_eq!(r.difference(&empty).unwrap(), r);
        assert_eq!(empty.difference(&r).unwrap(), empty);
    }
}

#[test]
fn timestamp_set_operations_preserve_single_instant_gaps() {
    use std::ops::Bound::*;
    let a = parse_datetime("2024-01-01T00Z").unwrap();
    let b = parse_datetime("2024-01-01T08+08:00").unwrap();
    let left = Range::new(Unbounded, Excluded(a)).unwrap();
    let right = Range::new(Excluded(b), Unbounded).unwrap();
    let all = Range::new(Unbounded, Unbounded).unwrap();
    let point = Range::new(Included(a), Included(b)).unwrap();
    assert!(left.union(&right).is_err());
    assert_eq!(left.merge(&right), all);
    assert!(all.difference(&point).is_err());
    let tail = all.difference(&left).unwrap();
    assert_eq!(tail.bounds(), Some((Included(a), Unbounded)));
    assert_eq!(tail.difference(&right).unwrap(), point);
    assert_eq!(left.union(&tail).unwrap(), all);
    assert_eq!(tail.difference(&point).unwrap(), right);
}
