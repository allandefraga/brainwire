use brainwire_core::{schema::GraphMapping, temporal, temporal::Kind, value::Value};
use brainwire_cypher::{execute, ExecError, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping =
        serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json")).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn with(db: &Database, query: &str, params: &BTreeMap<String, Value>) -> Vec<Vec<Value>> {
    execute(db, query, params)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|out| match out {
                    Out::Value(v) => v,
                    other => panic!("{query}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

fn rows(db: &Database, query: &str) -> Vec<Vec<Value>> {
    with(db, query, &BTreeMap::new())
}

/// The one value of `RETURN expr`, as text: ISO for temporal values.
fn text(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Temporal(t) => t.to_string(),
        Value::Str(s) => s.clone(),
        Value::Int(i) => i.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::List(items) => items.iter().map(text).collect::<Vec<_>>().join(" "),
        other => format!("{other:?}"),
    }
}

fn check(db: &Database, cases: &[(&str, &str)]) {
    for (expr, want) in cases {
        let got = rows(db, &format!("RETURN {expr}"));
        assert_eq!(text(&got[0][0]), *want, "{expr}");
    }
}

/// Client errors, with a part of the message.
fn refuse(db: &Database, cases: &[(&str, &str)]) {
    for (query, want) in cases {
        match execute(db, query, &BTreeMap::new()) {
            Err(ExecError::Semantic(m) | ExecError::Statement { message: m, .. }) => {
                assert!(m.contains(want), "{query}: {m}")
            }
            other => panic!("{query}: {other:?}"),
        }
    }
}

#[test]
fn constructors_read_text_maps_and_other_values() {
    let (_dir, db) = database();
    check(
        &db,
        &[
            ("date('2026-01-10T10:00:00+00:00')", "2026-01-10"),
            ("date('2026-01-10')", "2026-01-10"),
            ("DATE({year: 2026, month: 2})", "2026-02-01"),
            ("date({Year: 2026, WEEK: 1, dayofweek: 3})", "2025-12-31"),
            ("date({year: 2026, quarter: 2, dayOfQuarter: 3})", "2026-04-03"),
            ("date({year: 2026, ordinalDay: 60})", "2026-03-01"),
            ("date({date: date('1984-11-11'), day: 28})", "1984-11-28"),
            ("date({date: date('1984-11-11'), week: 1})", "1984-01-08"),
            ("date({date: date('1984-11-11'), quarter: 3})", "1984-08-11"),
            ("date(datetime('2026-01-10T23:30:00-03:00'))", "2026-01-10"),
            ("localtime({hour: 12, minute: 31, second: 14, millisecond: 645, microsecond: 876, nanosecond: 123})", "12:31:14.645876123"),
            ("localtime('21:40')", "21:40:00"),
            ("localdatetime('2026-01-10 10:00:00.5')", "2026-01-10T10:00:00.5"),
            ("localdatetime({year: 2026, hour: 3})", "2026-01-01T03:00:00"),
            ("datetime('2026-01-10')", "2026-01-10T00:00:00Z"),
            ("datetime('2026-01-10 10:00:00-03')", "2026-01-10T10:00:00-03:00"),
            ("datetime({year: 2026, timezone: '+0530'})", "2026-01-01T00:00:00+05:30"),
            ("datetime({datetime: datetime('2026-01-01T00:00:00Z'), timezone: '-03:00'})", "2025-12-31T21:00:00-03:00"),
            ("datetime({date: date('2026-05-06'), time: localtime('07:08')})", "2026-05-06T07:08:00Z"),
            ("datetime({epochSeconds: 1767225600, nanosecond: 5})", "2026-01-01T00:00:00.000000005Z"),
            ("datetime({epochMillis: 1767225600250})", "2026-01-01T00:00:00.25Z"),
            ("datetime.fromEpoch(1767225600, 1)", "2026-01-01T00:00:00.000000001Z"),
            ("datetime.fromEpochMillis(-1)", "1969-12-31T23:59:59.999Z"),
            ("duration({months: 14, days: 3, hours: 5, seconds: 1.5})", "P1Y2M3DT5H1.5S"),
            ("duration('P1W')", "P7D"),
            ("date(null)", "null"),
            ("date({year: null})", "null"),
            ("duration(null)", "null"),
            ("duration.between(null, date())", "null"),
            ("date.truncate('month', null)", "null"),
        ],
    );
    refuse(
        &db,
        &[
            ("RETURN date('garbage')", "is not a date"),
            ("RETURN date('2026-02-30')", "no day 30"),
            ("RETURN date(1)", "does not accept integer"),
            ("RETURN date({month: 2})", "year"),
            ("RETURN date({year: 2026, day: 5})", "month"),
            ("RETURN date({year: 2026, foo: 5})", "no foo"),
            ("RETURN date({year: 2026, hour: 5})", "no hour"),
            ("RETURN date({year: 2026, month: 2, week: 5})", "not by two"),
            ("RETURN date({year: 2026.5})", "does not accept float"),
            ("RETURN date({year: 10000})", "from 1 to 9999"),
            ("RETURN date({year: 9223372036854775807})", "from 1 to 9999"),
            ("RETURN date(duration('P1D'))", "does not accept duration"),
            ("RETURN date(localtime())", "needs a date"),
            ("RETURN localtime({minute: 5})", "hour"),
            (
                "RETURN localdatetime('2026-01-10T10:00:00Z')",
                "use datetime()",
            ),
            (
                "RETURN datetime('2026-01-10T10:00:00[America/Nowhere]')",
                "unknown time zone",
            ),
            (
                "RETURN datetime({year: 2026, timezone: 'Sao_Paulo'})",
                "unknown time zone",
            ),
            ("RETURN date({timezone: 'x'})", "unknown time zone"),
            (
                "RETURN datetime({year: 2026, timezone: 3})",
                "does not accept integer",
            ),
            (
                "RETURN time('10:00[Europe/Paris]')",
                "not a named time zone",
            ),
            ("RETURN time({hour: 1, foo: 5})", "no foo"),
            ("RETURN time(date())", "needs a time"),
            ("RETURN time('10:00+19:00')", "from -18:00 to +18:00"),
            (
                "RETURN datetime.fromEpoch(9223372036854775807, 0)",
                "out of range",
            ),
            (
                "RETURN datetime({epochMillis: -9223372036854775808})",
                "out of range",
            ),
            (
                "RETURN datetime({epochSeconds: 1, year: 2026})",
                "goes alone",
            ),
            ("RETURN duration('1 day')", "is not a duration"),
            (
                "RETURN duration({day: 1})",
                "unknown duration component day",
            ),
            (
                "RETURN duration({days: 9223372036854775807})",
                "out of range",
            ),
            ("RETURN duration({days: 1e300})", "out of range"),
            ("RETURN duration({days: '1'})", "does not accept string"),
            ("RETURN duration({})", "at least one"),
        ],
    );
}

#[test]
fn components_types_and_text() {
    let (_dir, db) = database();
    check(
        &db,
        &[
            ("[x IN [date('2026-01-31')] | [x.year, x.quarter, x.month, x.week, x.weekYear, x.day, x.dayOfWeek, x.weekDay, x.dayOfQuarter, x.ordinalDay]]", "2026 1 1 5 2026 31 6 6 31 31"),
            ("[x IN [datetime('2026-01-31T13:14:15.123456789-03:30')] | [x.hour, x.minute, x.second, x.millisecond, x.microsecond, x.nanosecond, x.timezone, x.offset, x.offsetMinutes, x.offsetSeconds, x.epochSeconds, x.epochMillis]]", "13 14 15 123 123456 123456789 -03:30 -03:30 -210 -12600 1769877855 1769877855123"),
            ("[x IN [duration('P14M8DT90M1.5S')] | [x.years, x.quarters, x.months, x.weeks, x.days, x.hours, x.minutes, x.seconds, x.milliseconds, x.monthsOfYear, x.daysOfWeek, x.minutesOfHour, x.secondsOfMinute, x.millisecondsOfSecond]]", "1 4 14 1 8 1 90 5401 5401500 2 1 30 1 500"),
            ("date('2026-01-31').YEAR", "2026"),
            ("[valueType(date()), valueType(localtime()), valueType(time()), valueType(localdatetime()), valueType(datetime()), valueType(duration('P1D'))]", "DATE NOT NULL LOCAL TIME NOT NULL ZONED TIME NOT NULL LOCAL DATETIME NOT NULL ZONED DATETIME NOT NULL DURATION NOT NULL"),
            ("toString(datetime('2026-01-31T10:00+00:00'))", "2026-01-31T10:00:00Z"),
            ("toStringOrNull(duration('PT90M'))", "PT1H30M"),
        ],
    );
    refuse(
        &db,
        &[
            ("RETURN date().foo", "unknown date component foo"),
            ("RETURN date().hour", "unknown date component hour"),
            (
                "WITH duration('P1D') AS d RETURN d.day",
                "unknown duration component",
            ),
            (
                "RETURN 'day ' + date()",
                "cannot apply arithmetic to string and date",
            ),
        ],
    );
}

#[test]
fn arithmetic_and_truncation() {
    let (_dir, db) = database();
    check(
        &db,
        &[
            ("date('2026-01-31') + duration('P1M')", "2026-02-28"),
            ("duration('P1M') + date('2026-01-31')", "2026-02-28"),
            ("date('2026-03-31') - duration({months: 1})", "2026-02-28"),
            ("date('2026-01-01') + duration('PT36H')", "2026-01-02"),
            ("localtime('10:00') + duration('PT20H')", "06:00:00"),
            ("datetime('2026-01-01T00:00:00+02:00') - duration('PT1S')", "2025-12-31T23:59:59+02:00"),
            ("duration('P1D') - duration('P2DT1H')", "P-1DT-1H"),
            ("duration('P1DT12H') * 2", "P2DT24H"),
            ("0.5 * duration('P1M')", "P15DT5H14M33S"),
            ("duration('P1D') / 2", "PT12H"),
            ("date('2026-01-31') + null", "null"),
            ("[1] + date('2026-01-31')", "1 2026-01-31"),
            ("duration.between(date('2026-01-01'), date('2026-02-03'))", "P1M2D"),
            ("duration.inMonths(date('2026-01-01'), date('2027-02-03'))", "P1Y1M"),
            ("duration.inDays(date('2026-01-01'), date('2026-02-03')).days", "33"),
            ("duration.inSeconds(date('2026-01-01'), datetime('2026-01-02T01:00Z'))", "PT25H"),
            ("date.truncate('month', date('2026-01-31'))", "2026-01-01"),
            ("date.truncate('week', datetime('2026-01-31T10:00Z'), {dayOfWeek: 2})", "2026-01-27"),
            ("date.truncate('quarter', date('2026-06-30'))", "2026-04-01"),
            ("date.truncate('weekYear', date('2026-06-30'))", "2025-12-29"),
            ("date.truncate('century', date('2026-06-30'))", "2000-01-01"),
            ("date.truncate('millennium', date('0026-06-30'))", "0001-01-01"),
            ("datetime.truncate('hour', datetime('2026-01-31T10:20:30-03:00'))", "2026-01-31T10:00:00-03:00"),
            ("datetime.truncate('day', date('2026-01-31'), {hour: 6, timezone: '+01:00'})", "2026-01-31T06:00:00+01:00"),
            ("localdatetime.truncate('millisecond', localdatetime('2026-01-31T10:20:30.123456789'), {nanosecond: 2})", "2026-01-31T10:20:30.123000002"),
            ("localtime.truncate('minute', localdatetime('2026-01-31T10:20:30'))", "10:20:00"),
        ],
    );
    refuse(
        &db,
        &[
            (
                "RETURN date('2026-01-31') - date('2026-01-01')",
                "duration.between",
            ),
            ("RETURN date('2026-01-31') + 1", "cannot apply arithmetic"),
            (
                "RETURN duration('P1D') - date('2026-01-01')",
                "cannot apply arithmetic",
            ),
            ("RETURN date('2026-01-31') * 2", "cannot apply arithmetic"),
            (
                "RETURN date('9999-12-31') + duration('P1D')",
                "out of range",
            ),
            (
                "RETURN duration('P2000000000M') * 9223372036854775807",
                "out of range",
            ),
            (
                "RETURN duration.between(date(), 1)",
                "does not accept integer",
            ),
            ("RETURN date.truncate('hour', date())", "cannot truncate"),
            (
                "RETURN date.truncate('nonsense', date())",
                "cannot truncate",
            ),
            (
                "RETURN localtime.truncate('month', localtime())",
                "cannot truncate",
            ),
        ],
    );
    assert!(matches!(
        execute(&db, "RETURN duration('P1D') / 0", &BTreeMap::new()),
        Err(ExecError::Statement { .. })
    ));
}

#[test]
fn comparison_grouping_and_order() {
    let (_dir, db) = database();
    check(
        &db,
        &[
            ("date('2026-01-01') < date('2026-01-02')", "true"),
            ("date('2026-01-01') < datetime('2026-01-02')", "null"),
            ("date('2026-01-01') = '2026-01-01'", "false"),
            ("date('2026-01-01') < '2027'", "null"),
            (
                "datetime('2026-01-01T10:00+02:00') < datetime('2026-01-01T09:00Z')",
                "true",
            ),
            ("duration('P12M') = duration('P1Y')", "true"),
            ("duration('P1D') = duration('PT24H')", "false"),
            ("duration('P1D') < duration('P2D')", "null"),
            ("date('2026-01-01') IN [null, date('2026-01-01')]", "true"),
            ("date('2026-01-01') = null", "null"),
        ],
    );
    let days =
        "UNWIND ['2026-03-01', '2026-01-10T10:00:00+00:00', null, '2026-03-01 11:00:00'] AS t ";
    let one = |q: &str| {
        rows(&db, &format!("{days}{q}"))
            .iter()
            .map(|r| r.iter().map(text).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        one("RETURN DISTINCT date(t) AS d ORDER BY d DESC"),
        ["null", "2026-03-01", "2026-01-10"]
    );
    assert_eq!(
        one("RETURN date(t) AS d, count(*) AS n ORDER BY d"),
        ["2026-01-10|1", "2026-03-01|2", "null|1"]
    );
    assert_eq!(
        one("RETURN min(date(t)), max(date(t)), count(DISTINCT date(t))"),
        ["2026-01-10|2026-03-01|2"]
    );
    let mixed = rows(&db, "UNWIND [1, 'a', duration('P1M'), duration('P1D'), date('2026-01-01'), localtime('10:00'), datetime('2026-01-01'), localdatetime('2026-01-01'), [1], true, null] AS x RETURN collect(x) AS xs, x ORDER BY x");
    let mixed: Vec<_> = mixed.iter().map(|r| text(&r[1])).collect();
    assert_eq!(
        mixed.join(" "),
        "1 2026-01-01T00:00:00Z 2026-01-01T00:00:00 2026-01-01 10:00:00 P1D P1M a true 1 null"
    );
}

#[test]
fn a_time_of_day_with_an_offset() {
    let (_dir, db) = database();
    check(
        &db,
        &[
            ("time('21:40:32.142+0100')", "21:40:32.142+01:00"),
            ("time({hour: 12, minute: 31, timezone: '+01:00'})", "12:31:00+01:00"),
            ("time({hour: 12})", "12:00:00Z"),
            ("time(localtime('12:31:14.5'))", "12:31:14.5Z"),
            ("time({time: localtime('12:31'), timezone: '+05:00'})", "12:31:00+05:00"),
            ("time({time: time('12:31+01:00'), timezone: '+05:00'})", "16:31:00+05:00"),
            ("time({time: time('12:31+01:00'), second: 42})", "12:31:42+01:00"),
            ("time(datetime('2026-01-10T12:00-03:00'))", "12:00:00-03:00"),
            ("time(datetime('2026-01-10T12:00[Europe/Stockholm]'))", "12:00:00+01:00"),
            ("datetime({date: date('2026-01-10'), time: time('12:00+02:00')})", "2026-01-10T12:00:00+02:00"),
            ("localtime(time('12:31:14+05:00'))", "12:31:14"),
            ("time.truncate('hour', time('12:31:14.5+01:00'))", "12:00:00+01:00"),
            ("time.truncate('day', datetime('2026-01-10T12:00-03:00'))", "00:00:00-03:00"),
            ("time.truncate('minute', time('12:31:14+01:00'), {second: 9, timezone: '+05:00'})", "12:31:09+05:00"),
            ("time('23:00+01:00') + duration('PT2H')", "01:00:00+01:00"),
            ("time('01:00Z') - duration({minutes: 90})", "23:30:00Z"),
            ("duration.between(time('14:30'), time('16:30+01:00'))", "PT1H"),
            ("duration.inSeconds(date('1984-10-11'), time('16:30+01:00'))", "PT16H30M"),
            ("[x IN [time('12:31:14.5-03:30')] | [x.hour, x.minute, x.nanosecond, x.timezone, x.offset, x.offsetMinutes, x.offsetSeconds]]", "12 31 500000000 -03:30 -03:30 -210 -12600"),
            ("toString(time('10:00+01:00'))", "10:00:00+01:00"),
            ("time('10:00+01:00') < time('09:35:14Z')", "true"),
            ("time('10:00+01:00') = time('09:00Z')", "false"),
            ("time('09:00Z') = time('09:00+00:00')", "true"),
            ("time('09:00Z') = localtime('09:00')", "false"),
            ("valueType(time.transaction('-03:00'))", "ZONED TIME NOT NULL"),
            ("time.transaction('+05:30') = time.statement('+05:30')", "true"),
            ("time(null)", "null"),
            ("time.truncate('hour', null)", "null"),
            ("time({timezone: '+02:00'}).offset", "+02:00"),
            ("time({timezone: 'America/Sao_Paulo'}).offset", "-03:00"),
            ("time.realtime('+02:00').offset", "+02:00"),
        ],
    );
    // By instant, then offset: 10:00+01:00 sorts before 09:30Z and after 08:30Z.
    let got = rows(
        &db,
        "UNWIND [time('09:30Z'), time('10:00+01:00'), time('08:30Z')] AS t RETURN t ORDER BY t",
    );
    let order: Vec<_> = got.iter().map(|r| text(&r[0])).collect();
    assert_eq!(order, ["08:30:00Z", "10:00:00+01:00", "09:30:00Z"]);
}

#[test]
fn named_time_zones() {
    let (_dir, db) = database();
    check(
        &db,
        &[
            ("datetime({year: 2026, month: 1, day: 10, hour: 10, timezone: 'America/Sao_Paulo'})", "2026-01-10T10:00:00-03:00[America/Sao_Paulo]"),
            ("datetime('2026-01-10T10:00:00[America/Sao_Paulo]')", "2026-01-10T10:00:00-03:00[America/Sao_Paulo]"),
            ("datetime('2026-01-10T10:00:00-03:00[America/Sao_Paulo]')", "2026-01-10T10:00:00-03:00[America/Sao_Paulo]"),
            // The same instant on another clock.
            ("datetime({datetime: datetime('2026-01-10T10:00:00Z'), timezone: 'America/Sao_Paulo'})", "2026-01-10T07:00:00-03:00[America/Sao_Paulo]"),
            ("datetime('2026-01-10T13:00:00Z') = datetime({datetime: datetime('2026-01-10T13:00:00Z'), timezone: 'America/Sao_Paulo'})", "false"),
            ("datetime('2026-01-10T10:00:00[America/Sao_Paulo]') = datetime('2026-01-10T10:00:00[America/Sao_Paulo]')", "true"),
            ("datetime('2026-01-10T13:00:00Z') < datetime('2026-01-10T10:00:01[America/Sao_Paulo]')", "true"),
            // The clock skips 02:00 to 03:00 on 10 March 2024 in New York, and shows 01:00 twice on 3 November.
            ("datetime({year: 2024, month: 3, day: 10, hour: 2, minute: 30, timezone: 'America/New_York'})", "2024-03-10T03:30:00-04:00[America/New_York]"),
            ("datetime({year: 2024, month: 11, day: 3, hour: 1, minute: 30, timezone: 'America/New_York'})", "2024-11-03T01:30:00-04:00[America/New_York]"),
            ("datetime('2024-11-03T01:30:00-05:00[America/New_York]')", "2024-11-03T01:30:00-05:00[America/New_York]"),
            ("datetime({datetime: datetime('2024-11-03T01:30:00-05:00[America/New_York]'), minute: 45})", "2024-11-03T01:45:00-05:00[America/New_York]"),
            // A day moves the clock and 24 hours the instant; the zone stays and the offset follows.
            ("datetime('2024-03-09T12:00[America/New_York]') + duration('P1D')", "2024-03-10T12:00:00-04:00[America/New_York]"),
            ("datetime('2024-03-09T12:00[America/New_York]') + duration('PT24H')", "2024-03-10T13:00:00-04:00[America/New_York]"),
            ("datetime('2024-03-10T12:00[America/New_York]') - duration('P1M')", "2024-02-10T12:00:00-05:00[America/New_York]"),
            ("datetime.truncate('day', datetime('2024-03-10T12:31[America/New_York]'))", "2024-03-10T00:00:00-05:00[America/New_York]"),
            ("datetime.truncate('hour', datetime('2024-03-10T12:31-01:00'), {timezone: 'America/New_York'})", "2024-03-10T12:00:00-04:00[America/New_York]"),
            ("datetime.truncate('year', date('2026-05-05'), {timezone: 'America/Sao_Paulo'})", "2026-01-01T00:00:00-03:00[America/Sao_Paulo]"),
            ("datetime.transaction('America/Sao_Paulo').timezone", "America/Sao_Paulo"),
            ("datetime.statement('America/Sao_Paulo').offsetMinutes", "-180"),
            ("datetime.realtime('Asia/Kolkata').offset", "+05:30"),
            ("datetime({timezone: 'Asia/Kolkata'}).offset", "+05:30"),
            ("localtime({timezone: 'Asia/Kolkata'}) = localtime(datetime({timezone: 'Asia/Kolkata'}))", "true"),
            ("localdatetime.transaction('Asia/Kolkata') = localdatetime(datetime.transaction('Asia/Kolkata'))", "true"),
            ("date({timezone: 'Pacific/Kiritimati'}) >= date({timezone: 'Etc/GMT+12'})", "true"),
            ("date.transaction('America/Sao_Paulo') = date(datetime.transaction('America/Sao_Paulo'))", "true"),
            ("datetime({timezone: 'America/Sao_Paulo'}).timezone", "America/Sao_Paulo"),
            ("datetime('2026-01-10T10:00:00[America/Sao_Paulo]').timezone", "America/Sao_Paulo"),
            ("datetime('2026-01-10T10:00:00-03:00').timezone", "-03:00"),
            ("datetime({epochSeconds: 1767225600, timezone: 'America/Sao_Paulo'})", "2025-12-31T21:00:00-03:00[America/Sao_Paulo]"),
            ("toString(datetime('2026-01-10T10:00:00[America/Sao_Paulo]'))", "2026-01-10T10:00:00-03:00[America/Sao_Paulo]"),
            ("valueType(datetime('2026-01-10T10:00:00[America/Sao_Paulo]'))", "ZONED DATETIME NOT NULL"),
            ("duration.inSeconds(datetime({year: 2017, month: 10, day: 29, hour: 0, timezone: 'Europe/Stockholm'}), localdatetime('2017-10-29T04:00'))", "PT5H"),
            ("duration.between(datetime('2017-10-28T23:00+02:00[Europe/Stockholm]'), datetime('2017-10-29T04:00+01:00[Europe/Stockholm]'))", "PT6H"),
            ("datetime({date: date('2026-01-10'), timezone: 'America/Sao_Paulo'})", "2026-01-10T00:00:00-03:00[America/Sao_Paulo]"),
            // A time of another zone is read on the date it lands on, then moved: Stockholm is at
            // +02:00 in March 1984 and +01:00 in October.
            ("datetime({year: 1984, month: 10, day: 11, time: time('12:31+01:00'), second: 42, timezone: 'Pacific/Honolulu'})", "1984-10-11T01:31:42-10:00[Pacific/Honolulu]"),
            ("datetime({year: 1984, month: 3, day: 28, time: datetime('1984-10-11T12:00[Europe/Stockholm]'), timezone: 'Pacific/Honolulu'})", "1984-03-28T00:00:00-10:00[Pacific/Honolulu]"),
            ("datetime({year: 1984, month: 10, day: 11, time: localtime('12:31'), timezone: 'Pacific/Honolulu'})", "1984-10-11T12:31:00-10:00[Pacific/Honolulu]"),
            // Offsets with seconds, as the zones had them before 1900.
            ("time({hour: 12, minute: 34, second: 56, timezone: '+02:05:59'})", "12:34:56+02:05:59"),
            ("datetime('1818-07-21T21:40:32.142[Europe/Stockholm]')", "1818-07-21T21:40:32.142+00:53:28[Europe/Stockholm]"),
        ],
    );
}

#[test]
fn the_clock_is_one_instant_per_query() {
    let (_dir, db) = database();
    let got = rows(
        &db,
        "UNWIND range(1, 5000) AS i RETURN count(DISTINCT datetime()), count(DISTINCT datetime.transaction()), min(datetime()) = max(datetime.statement()), max(datetime.realtime()) >= min(datetime()), date() = date(datetime()), localdatetime() = localdatetime(datetime()), datetime({timezone: '+05:00'}).hour = datetime.transaction('+05:00').hour",
    );
    let yes = Value::Bool(true);
    assert_eq!(got[0][..2], [Value::Int(1), Value::Int(1)]);
    assert!(got[0][2..].iter().all(|v| *v == yes), "{got:?}");
}

#[test]
fn dates_kept_as_text_filter_nodes_with_and_without_an_index() {
    let (_dir, db) = database();
    let run = |q: &str| execute(&db, q, &BTreeMap::new()).unwrap();
    run("UNWIND range(0, 99) AS i CREATE (:Customer {entity_id: 'c' + i, due: toString(date('2026-01-01') + duration({days: i})) + 'T10:00:00+00:00'})");
    for indexed in [false, true] {
        if indexed {
            run("CREATE INDEX FOR (c:Customer) ON (c.due)");
        }
        let got = rows(&db, "MATCH (c:Customer) WHERE date(c.due) >= date('2026-02-01') AND date(c.due) < date('2026-02-01') + duration('P30D') RETURN count(c), min(date(c.due)), count(date(c.missing))");
        assert_eq!(text(&Value::List(got[0].clone())), "30 2026-02-01 0");
        // Text is not a date: equal to none, and in no order with one.
        for predicate in [
            "= date('2026-01-01')",
            "< date('2027-01-01')",
            "IN [date('2026-01-01')]",
        ] {
            let q = format!("MATCH (c:Customer) WHERE c.due {predicate} RETURN count(c)");
            assert_eq!(rows(&db, &q), [[Value::Int(0)]], "{q}");
        }
    }
}

#[test]
fn storing_one_is_refused_and_writes_nothing() {
    let (_dir, db) = database();
    let params = BTreeMap::from([(
        "d".to_string(),
        Value::Temporal(temporal::parse(Kind::Date, "2026-01-01").unwrap()),
    )]);
    for query in [
        "CREATE (:Customer {entity_id: 'x', at: date()})",
        "CREATE (:Customer {entity_id: 'x', at: $d})",
        "MERGE (c:Customer {entity_id: 'x'}) SET c.at = $d",
        "MERGE (c:Customer {entity_id: 'x'}) SET c += {at: [{deep: $d}]}",
        "MERGE (c:Customer {entity_id: 'x'}) ON CREATE SET c.at = duration('P1D')",
        "MERGE (c:Customer {at: $d})",
        "UNWIND [{at: $d}] AS row MERGE (c:Customer {entity_id: 'x'}) SET c += row",
        "CALL db.setNodeAcls([{at: $d}])",
    ] {
        match execute(&db, query, &params) {
            Err(ExecError::Semantic(m) | ExecError::Statement { message: m, .. }) => {
                assert!(m.contains("toString("), "{query}: {m}")
            }
            other => panic!("{query}: {other:?}"),
        }
    }
    assert_eq!(
        rows(&db, "MATCH (c:Customer {entity_id: 'x'}) RETURN count(c)"),
        [[Value::Int(0)]]
    );
    execute(
        &db,
        "CREATE (:Customer {entity_id: 'x', at: toString($d)})",
        &params,
    )
    .unwrap();
    assert_eq!(
        rows(
            &db,
            "MATCH (c:Customer {entity_id: 'x'}) RETURN date(c.at).year"
        ),
        [[Value::Int(2026)]]
    );
}

#[test]
fn parameters_carry_temporal_values() {
    let (_dir, db) = database();
    let at = |kind, t| Value::Temporal(temporal::parse(kind, t).unwrap());
    let params = BTreeMap::from([
        ("d".to_string(), at(Kind::Date, "2026-01-01")),
        (
            "l".to_string(),
            Value::List(vec![
                at(Kind::Date, "2026-01-01"),
                at(Kind::Date, "2026-01-05"),
            ]),
        ),
        (
            "m".to_string(),
            Value::Map(BTreeMap::from([(
                "at".into(),
                at(Kind::DateTime, "2026-01-01T10:00-03:00"),
            )])),
        ),
    ]);
    let got = with(
        &db,
        "RETURN $d + duration('P1D'), date('2026-01-05') IN $l, $m.at.hour, $d, $m",
        &params,
    );
    assert_eq!(got[0][0], at(Kind::Date, "2026-01-02"));
    assert_eq!(got[0][1..3], [Value::Bool(true), Value::Int(10)]);
    assert_eq!(got[0][3..], [params["d"].clone(), params["m"].clone()]);
}

/// `cargo test --release ... -- --ignored --nocapture`: what a date predicate costs a row.
#[test]
#[ignore = "a measurement"]
fn measure_a_date_predicate_over_many_rows() {
    let (_dir, db) = database();
    for start in (0..200_000).step_by(20_000) {
        rows(&db, &format!("UNWIND range({start}, {}) AS i CREATE (:Customer {{entity_id: 'c' + i, due: '2026-01-1' + (i % 10) + 'T10:00:00+00:00'}})", start + 19_999));
    }
    for predicate in [
        "c.due < '2026-01-15'",
        "date(c.due) < date('2026-01-15')",
        "date(c.due) < date() + duration('P30D')",
    ] {
        let q = format!("MATCH (c:Customer) WHERE {predicate} RETURN count(c)");
        let best = (0..5)
            .map(|_| {
                let started = std::time::Instant::now();
                rows(&db, &q);
                started.elapsed()
            })
            .min();
        println!("{best:?} {predicate}");
    }
}
