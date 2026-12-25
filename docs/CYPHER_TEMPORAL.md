# Cypher temporal types

HawDB implements the openCypher temporal types as native `Value` variants
built on [time](https://docs.rs/time) 0.3 with `large-dates` (issues #1361 and #1831).

The minimum supported `time` version is 0.3.47, allowing hosts with Lance 9's
exact dependency to share one temporal crate. The facade preserves
`PlainDateTime` and `SignedDuration` through compatibility names available in
both the minimum and newer 0.3 releases. This changes dependency composition,
not temporal algorithms or binary encodings. See
[the compatibility issue](https://github.com/nowledge-co/hawdb/issues/1837).

## Types

| Cypher type | `Value` variant | Rust type | Notes |
| --- | --- | --- | --- |
| `DATE` | `Value::Date` | `Date` | proleptic Gregorian, years -999999 through 999999 |
| `LOCAL TIME` | `Value::LocalTime` | `Time` | nanosecond precision, no leap seconds |
| `LOCAL DATETIME` | `Value::LocalDateTime` | `PlainDateTime` | |
| `ZONED DATETIME` | `Value::DateTime` | `OffsetDateTime` | fixed UTC offset only |
| `DURATION` | `Value::Duration` | `hawdb_core::temporal::Duration` (`TemporalDuration`) | `months`, `days`, exact `time(): SignedDuration` |

A duration keeps calendar months and days separate from its exact time part:
one month or one day has no fixed length. `ZONED TIME` (time with an offset)
and named time-zone regions are not supported. The host API exposes the module
as `hawdb::temporal` (parsers, formatters, the statement clock and the binary
payload codec).

The public Rust temporal types and statement clock now use native `time` types.
The exact duration component retains the previous symmetric i64-millisecond
limit; `Duration::new` and `from_parts` return `Option` and decoders reject overflow.
The exact time field is read through `time()`. Fixed-offset host datetimes follow
`time`'s local-calendar and offset range; Cypher text constructors still limit
offsets to 18 hours and require a representable UTC calendar value. Existing
representable graph payloads keep their CE-day, nanosecond and offset encodings.
SQL timestamps have their own PostgreSQL range; see
[SQL timestamps](specs/POSTGRES_SQL_PGQ_SPEC.md#sql-timestamps).

## Ordering, equality and comparison

* New kinds rank after all existing kinds in `Value`'s total order, in the
  order date, local time, local datetime, zoned datetime, duration.
* Within a kind, values order chronologically. Zoned datetimes order by UTC
  instant and then by offset, so equal instants in different offsets are
  *different* values (`=` is false, as in openCypher) and `Ord`, `Eq` and
  `Hash` agree. `<`/`>` therefore order two such values by offset.
* Durations have a total internal order `(months, days, time)` for sorting,
  grouping, `DISTINCT` and indexes. Cypher `<`, `<=`, `>`, `>=` between two
  durations return `NULL`; `=` compares components (`P1D <> PT24H`). This
  holds for every operand form (property, parameter, folded literal or
  general expression) and in storage filters, so `NOT n.d < $limit` is
  `NULL` too and selects no rows.
* Ordering comparisons (`<`, `<=`, `>`, `>=`) between two durations, between
  different temporal kinds (e.g. `Date` vs `LocalDateTime` or `DateTime` vs
  `LocalDateTime`), or between a temporal value and a non-temporal value (e.g.
  `Int` vs `DateTime` or `Date` vs `String`) return `NULL` under three-valued
  logic (so `NOT (a < b)` is also `NULL` and selects no rows). This holds
  across folded evaluation, runtime projections/filters, and storage range
  filters. Equality (`=`) and inequality (`<>`) keep openCypher cross-type
  `false` / `true` semantics (and `NULL` when either operand is `NULL`).
* `ORDER BY`, `min`, `max`, `collect`, `count` and `DISTINCT` work on all kinds
  (including mixed `Int` + temporal columns, ordered by `Value`'s total order).

## Functions

| Function | Behaviour |
| --- | --- |
| `date()`, `localtime()`, `localdatetime()`, `datetime()` | Statement clock (UTC). |
| `date(x)` … `datetime(x)` | `x` is an ISO 8601 string, a map, another temporal value (conversion) or `NULL`. |
| `datetime({epochMillis: n})`, `datetime({epochSeconds: n[, nanosecond: n]})` | UTC unless `timezone` is given. |
| `datetime.fromepoch(s, ns)`, `datetime.fromepochmillis(ms)` | UTC. |
| `duration('P1Y2M3DT4H5M6.5S')`, `duration({days: 3, hours: 2})` | Components may be negative or fractional; fractions cascade (a month is 30.436875 days). Time does not carry into days (`PT25H` stays 25 hours). |
| `duration.between(a, b)` | Months, then days, then the exact remainder. |
| `duration.inMonths/inDays/inSeconds(a, b)` | Whole months, whole days, exact time. |
| `date/localtime/localdatetime/datetime.truncate(unit, x)` | Units `millennium`, `century`, `decade`, `year`, `weekYear`, `quarter`, `month`, `week`, `day`, `hour`, `minute`, `second`, `millisecond`, `microsecond`. |
| `date.bounds(x)` | Half-open `{start, end, precision}` map of `DATE` values for `YYYY`, `YYYY-Q[1-4]`, `YYYYQ[1-4]`, `YYYY-MM`, `YYYY-Www`, `YYYYWww`, or full date inputs (rejects sub-day and overflow). |
| `datetime.bounds(x[, timezone])` | Half-open `{start, end, precision}` map of `ZONED DATETIME` values (defaults to UTC offset unless `x` carries an offset or `timezone` is given; rejects named zones and overflow). |

Accepted strings: dates `YYYY-MM-DD`, `YYYYMMDD`, `YYYY-MM`, `YYYY`,
`YYYY-Www-D`, `YYYY-DDD` (signed for years outside 0000–9999); times
`HH:MM[:SS[.fffffffff]]` and `HHMM[SS]`; offsets `Z`, `±HH`, `±HHMM`,
`±HH:MM[:SS]`. A datetime without an offset is UTC. Map constructors accept
`year`/`month`/`day`, `week`/`dayOfWeek`, `ordinalDay`, `quarter`/`dayOfQuarter`,
`hour`…`nanosecond`, base values `date`, `time`, `datetime`, and `timezone`.

### Component access

Property syntax works on any expression (`p.birthday.month`,
`duration.between(a, b).minutes`, `$map.key`):

* instants: `year`, `quarter`, `month`, `week`, `weekYear`, `day`,
  `ordinalDay` (alias `dayOfYear`), `dayOfQuarter`, `dayOfWeek` (alias
  `weekDay`, Monday = 1), `hour`, `minute`, `second`, `millisecond`,
  `microsecond`, `nanosecond`; zoned datetimes add `timezone`/`offset`
  (`"+02:00"`), `offsetMinutes`, `offsetSeconds`, `epochSeconds`, `epochMillis`;
* durations: `years`, `quarters`, `months`, `weeks`, `days`, `hours`,
  `minutes`, `seconds`, `milliseconds`, `microseconds`, `nanoseconds` and the
  `…Of…` forms (`monthsOfYear`, `minutesOfHour`, `nanosecondsOfSecond`, …).
  As in Neo4j, `hours`/`minutes`/`seconds` read only the time part:
  `duration.between(a, b).minutes` ignores whole months and days; use
  `duration.inSeconds(a, b).minutes` for total elapsed minutes.

Unknown components are errors. On maps, `.key` reads the entry.

### Arithmetic

`instant ± duration` applies months (clamping the day of month), then days,
then the exact time. Dates ignore the sub-day remainder of the time part;
local times ignore months and days and wrap at midnight. `duration ± duration`
is component-wise; `duration * number`, `number * duration` and
`duration / number` scale components (fractions cascade). Multiplying by an
integer is exact, and so is dividing by an integer that divides months, days
and the exact time part (`duration({hours: 10000}) / 2`). Other factors and
divisors scale in `f64`, which is approximate: an exact time part beyond 2^53
nanoseconds (about 104 days) loses nanosecond precision. `instant - instant`
is not supported (use `duration.between`). Scalar `+ - * / %` (with unary minus)
are now available in `WHERE` operands and `CASE`, not only in `RETURN`.

### Statement clock

All clock reads in one statement (`date()`, `datetime()`,
`CURRENT_TIMESTAMP()`, …) observe one instant: planning pins the clock with
`hawdb::temporal::with_stable_statement_clock`, and execution pins the same
instant again (also on parallel workers), so clock reads evaluated per row,
such as `datetime({timezone: n.tz})`, agree with clock reads bound during
planning. Hosts and tests may pin it explicitly with
`hawdb::temporal::with_statement_clock`. Relational SQL statements inside a
transaction pin this clock to the transaction start instead (PostgreSQL
`CURRENT_TIMESTAMP`); Cypher statements in the same transaction keep their own
statement clock, as in Neo4j. Statements that read the clock while
planning are non-deterministic and bypass the plan cache: zero-argument calls,
constructors whose map argument has only `timezone`, and statements whose
parameters include such a map (`datetime($tz)` with `$tz = {timezone: …}`).
`CURRENT_TIMESTAMP()`, `timestamp()`, `CAST(x AS TIMESTAMP)` and `date_part`
keep their `INT64` epoch-nanosecond results for compatibility with existing
hosts such as Nowledge Mem. `timestamp()` parses ISO strings with optional
explicit UTC offsets (`Z`, `z`, `±HH`, `±HHMM`, `±HH:MM`, `±HH:MM:SS`) and
normalizes them to UTC epoch nanoseconds.

## Planning and indexes

Temporal function calls are evaluated per row. In `WHERE`, a comparison
between a graph property and an expression whose inputs are all constants or
parameters is folded during planning, e.g.
`m.creationDate < datetime($start) + duration({days: $d})` becomes a native
`PropertyCompare` that storage filters, `CREATE RANGE INDEX` range seeks and
persistent range projections use. Such folded plans are cached per exact
parameter value: each distinct `$start` plans again and takes a new cache
entry. For a hot query, bind the temporal value itself as the parameter
(`m.creationDate < $end` with a `{"$datetime": …}` or native datetime
parameter); that plan is cached by parameter shape and rebound per execution.
Constant `date.bounds(x).start` / `.end` and `datetime.bounds(x[, tz]).start` /
`.end` expressions fold into native `PropertyCompare` bounds the same way.
Range projections index dates, local times, local datetimes and zoned datetimes
(not durations). Persistent `Source` segment zone maps track `Date`,
`LocalTime`, `LocalDateTime`, and UTC `DateTime` bounds per tag (never
cross-pruning across tags and never indexing `Duration`); `DateTime` zone maps
store UTC instants only and never prune equal-UTC boundary blocks where offsets
break ties. Legacy V1 `source_scan_segments.hawdb` descriptors without optional
`temporal` lines decode with no temporal zone map and never skip temporal
reads. Columnar shadow chunk zone maps still leave temporal columns in residual
rows.

## Temporal ranges in the Rust core

The Rust parsers expose the same finite half-open window through
`TemporalBounds::range()`. For example, `parse_date_bounds("2024-02")?.range()?`
contains February 29 and excludes March 1. Converting a window to a range
drops the precision label. Keep the original bounds when precision matters.

`hawdb_core::temporal::Range::new` accepts two `std::ops::Bound` values.
It rejects reversed endpoints and distinguishes `Range::empty()` from
two unbounded ends. Predicates include `contains`, `contains_range`,
`overlaps`, and `adjacent`. Every range contains the empty
range. Empty ranges never overlap or adjoin another range.

For fuzzy windows, `intersection` returns their shared portion. As with
PostgreSQL single ranges, `union` (+) and `difference` (-) return an error
if two separate pieces would be needed. Only `merge` (range_merge) fills
gaps. For example, the union of January and March 2024 fails, while their
merge spans Q1 including February. Subtracting February from Q1 fails,
but subtracting March returns January through February.

| Endpoint | PostgreSQL analogue | Boundary behavior |
| --- | --- | --- |
| `Date` | `daterange` | Canonicalize to `[start, end)` by advancing excluded lower and included upper dates one day. Reject overflow. |
| `PlainDateTime` | `tsrange` | Preserve both inclusion flags, even for neighboring timestamps. |
| `OffsetDateTime` | `tstzrange` | Preserve inclusion flags and compare UTC instants. Equal instants with different offsets compare equal. |

These operations are Rust helpers. Cypher bounds still return maps, and
Cypher scalar comparisons still use the offset to break ties. For example,
`08:00+08:00` and `00:00Z` on the same date are one instant for range
membership but distinct Cypher scalar values. The Rust helpers add no SQL
range syntax, persisted range type, or new index format.

## Persistence and format compatibility

Every persistent encoder stores the same fixed-width little-endian payload
(`hawdb_core::temporal::codec`): date = `i32` days since 0001-01-01 (day 1);
local time = `u64` nanoseconds of the day; local datetime = date + time; zoned
datetime = UTC date + UTC time + `i32` offset seconds; duration = `i64` months,
`i64` days, `i64` seconds (floored) and `u32` nanoseconds. Decoding validates
every field and treats out-of-range data as corruption.

| Format | Encoding |
| --- | --- |
| WAL binary | value fields 11–15 (LEN payload) |
| Canonical checkpoint and persistent property projections | value tags 11–15 + payload |
| Text checkpoint, predicate checkpoint, source-scan reference | `D`, `T`, `L`, `Z`, `P` + canonical ISO text (non-canonical text is rejected) |
| Executor spill | tags 10–14 + payload |
| Columnar shadow | temporal columns stay in the residual property rows; no chunk encoding or zone-map bit is used |

No descriptor or columnar `FORMAT_VERSION` changed: value tags are additive
and self-describing, existing tags are unchanged (new binaries read old data),
and every decoder already rejects unknown tags — WAL readers skip unknown
fields and then refuse the empty value — so older binaries fail closed on the
first temporal value instead of misreading it. Persisted index statistics keys
encode temporals as `t<kind><hex payload>`.

## Bindings and JSON

FFI, Go, CLI, developer and compatibility JSON use single-key tagged ISO
strings, accepted as parameters and produced in results:
`{"$date": "2026-10-30"}`, `{"$localtime": "12:30:00"}`,
`{"$localdatetime": "2026-10-30T12:30:00"}`,
`{"$datetime": "2026-10-30T12:00:00+02:00"}`, `{"$duration": "P1M2DT3.5S"}`.
Go exposes them as the string types `Date`, `LocalTime`, `LocalDateTime`,
`DateTime` and `Duration`. Python returns the same tagged dicts (Python's
`datetime` has microsecond precision and `timedelta` has no months) and also
accepts `datetime.date`, naive `datetime.time`, naive and aware
`datetime.datetime` and `datetime.timedelta` parameters. The retained
zero-copy node APIs report temporal values as unsupported types. Relational
SQL binds local datetimes to `TIMESTAMP` and zoned datetimes to `TIMESTAMPTZ`
and returns those types as the same values; it refuses date, local time and
duration parameters. See the SQL timestamp section of
[the PostgreSQL SQL/PGQ specification](specs/POSTGRES_SQL_PGQ_SPEC.md).

## Differences from Neo4j

* Fixed UTC offsets only; no named zones, no `ZONED TIME`.
* `datetime.transaction()/statement()/realtime()`, `*.truncate` with an
  override map, and the `P2012-02-02T14:37:21` duration form are not supported.
* Mixed-kind comparisons are `false`, not `NULL` (duration ordering is `NULL`).
* `epochMillis`/`epochSeconds` exist only on zoned datetimes; UNWIND mutations
  store temporal values from parameters (`row.created`), not `datetime(row.x)`.
* `RETURN` items still cannot be bare comparisons (`RETURN a < b`); use `CASE`.
