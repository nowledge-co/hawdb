---
title: Cypher Temporal Types
description: Native openCypher temporal types in HawDB — DATE, LOCAL TIME, LOCAL DATETIME, ZONED DATETIME, and DURATION — ordering, equality, and Rust mappings.
---

# Cypher Temporal Types

HawDB implements native openCypher temporal types as `Value` variants backed by the `time` 0.3 crate (with `large-dates`, minimum `0.3.47`). The host API exposes parsers, formatters, the statement clock, and the binary payload codec under `hawdb::temporal`.

## Supported types

| Cypher type | `Value` variant | Rust type | Notes |
| --- | --- | --- | --- |
| `DATE` | `Value::Date` | `Date` | Proleptic Gregorian, years `-999999` through `999999`. |
| `LOCAL TIME` | `Value::LocalTime` | `Time` | Nanosecond precision, no leap seconds. |
| `LOCAL DATETIME` | `Value::LocalDateTime` | `PlainDateTime` | Calendar date and time of day without offset. |
| `ZONED DATETIME` | `Value::DateTime` | `OffsetDateTime` | **Fixed UTC offset only** (no named time-zone regions). |
| `DURATION` | `Value::Duration` | `TemporalDuration` | Keeps `months`, `days`, and exact `time(): SignedDuration` separate. |

:::note Unsupported temporal forms
`ZONED TIME` (time with an offset) and named time-zone regions (such as `America/New_York`) are not supported. Cypher text constructors limit fixed offsets to ±18 hours and require a representable UTC calendar value.
:::

## Ordering and equality semantics

- Temporal kinds rank in `Value`'s total order after all existing scalar kinds in the order: `DATE`, `LOCAL TIME`, `LOCAL DATETIME`, `ZONED DATETIME`, `DURATION`.
- **`ZONED DATETIME`:** Ordered by UTC instant first, then by offset. Equal instants in different offsets are **distinct values** (`=` returns `false`, matching openCypher), so `Ord`, `Eq`, and `Hash` agree.
- **`DURATION`:** Calendar `months` and `days` are kept separate from the exact `time()` component (`i64`-millisecond symmetric range) because months and days have no fixed length. Durations have a total internal order `(months, days, time)` for `ORDER BY`, grouping, `DISTINCT`, and indexes. Cypher `<`, `<=`, `>`, `>=` between two durations return `NULL`; `=` compares components (`P1D <> PT24H`).

## Engineering reference

- [`docs/CYPHER_TEMPORAL.md`](https://github.com/nowledge-co/hawdb/blob/main/docs/CYPHER_TEMPORAL.md)
