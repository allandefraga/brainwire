//! `date`, `localtime`, `time`, `localdatetime`, `datetime` and `duration` in expressions. The
//! calendar and the ISO text live in `brainwire_core::temporal`.
use super::eval::{by_zero, type_error};
use super::val::Val;
use super::*;
use brainwire_core::temporal::{
    self as time, Between, DurationSum, Kind, Parts, Temporal, Tz, Zone,
};

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

fn done(value: Result<Temporal, String>) -> Result<Val, ExecError> {
    value.map(Val::Temporal).map_err(ExecError::Semantic)
}

/// Seconds and nanoseconds since the epoch.
pub(super) fn wall_clock() -> (i64, u32) {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or((0, 0), |d| (d.as_secs() as i64, d.subsec_nanos()))
}

/// `value.name`, such as `date().year`.
pub(super) fn component(value: &Temporal, name: &str) -> Result<Val, ExecError> {
    value.component(name).map(Val::from).ok_or_else(|| {
        // The one component a far date can be too large for.
        semantic(
            if name.eq_ignore_ascii_case("epochMillis") && value.kind() == Some(Kind::DateTime) {
                format!("the {name} of {value} does not fit an integer")
            } else {
                format!("unknown {} component {name}", value.type_name())
            },
        )
    })
}

pub(super) fn value_type(value: &Temporal) -> &'static str {
    match value.kind() {
        Some(Kind::Date) => "DATE NOT NULL",
        Some(Kind::LocalTime) => "LOCAL TIME NOT NULL",
        Some(Kind::Time) => "ZONED TIME NOT NULL",
        Some(Kind::LocalDateTime) => "LOCAL DATETIME NOT NULL",
        Some(Kind::DateTime) => "ZONED DATETIME NOT NULL",
        None => "DURATION NOT NULL",
    }
}

/// Arithmetic with at least one temporal operand; neither is null.
pub(super) fn arith(a: &Val, op: ArithOp, b: &Val) -> Result<Val, ExecError> {
    let result = match (op, a, b) {
        (ArithOp::Add, Val::Temporal(a), Val::Temporal(b)) => a.plus(b, 1),
        (ArithOp::Sub, Val::Temporal(a), Val::Temporal(b)) => {
            if a.kind().is_some() && b.kind().is_some() {
                return Err(super::eval::mismatch(format!(
                    "cannot subtract a {} from a {}: use duration.between(from, to)",
                    b.type_name(),
                    a.type_name()
                )));
            }
            a.plus(b, -1)
        }
        (ArithOp::Div, Val::Temporal(t), Val::Int(0)) if t.kind().is_none() => {
            return Err(by_zero())
        }
        (ArithOp::Mul, Val::Temporal(t), n @ (Val::Int(_) | Val::Float(_)))
        | (ArithOp::Mul, n @ (Val::Int(_) | Val::Float(_)), Val::Temporal(t)) => {
            t.times(&n.clone().into_value()?, false)
        }
        (ArithOp::Div, Val::Temporal(t), n @ (Val::Int(_) | Val::Float(_))) => {
            t.times(&n.clone().into_value()?, true)
        }
        _ => None,
    };
    done(result.ok_or_else(|| {
        super::eval::mismatch(format!(
            "cannot apply arithmetic to {} and {}",
            a.type_name(),
            b.type_name()
        ))
    })?)
}

/// A temporal function by its lowercased name; `None` when `name` is not one.
pub(super) fn call(
    name: &str,
    args: &[Val],
    ctx: &Context<'_, '_>,
) -> Result<Option<Val>, ExecError> {
    let (family, method) = name.split_once('.').unwrap_or((name, ""));
    let kind = match family {
        "date" => Kind::Date,
        "localtime" => Kind::LocalTime,
        "time" => Kind::Time,
        "localdatetime" => Kind::LocalDateTime,
        "datetime" => Kind::DateTime,
        "duration" => return duration(name, method, args).map(Some),
        _ => return Ok(None),
    };
    if args.iter().any(Val::is_null) {
        return Ok(Some(Val::Null));
    }
    let now = |tz| Temporal::from_epoch(kind, ctx.budget.clock().0, ctx.budget.clock().1, tz);
    let int = |v: &Val| match v {
        Val::Int(i) => Ok(*i),
        other => Err(type_error(name, other)),
    };
    let value = match (method, args) {
        ("" | "transaction" | "statement", []) => now(Tz::Fixed(0)),
        ("transaction" | "statement", [zone]) => now(zone_arg(zone)?),
        ("realtime", zone) => {
            let (seconds, nanos) = wall_clock();
            let tz = zone
                .first()
                .map(zone_arg)
                .transpose()?
                .unwrap_or(Tz::Fixed(0));
            Temporal::from_epoch(kind, seconds, nanos, tz)
        }
        ("", [Val::Str(text)]) => time::parse(kind, text),
        ("", [Val::Temporal(t)]) => t
            .parts()
            .ok_or_else(|| type_error(name, &args[0]))?
            .build(kind),
        ("", [Val::Map(map)]) => match map.iter().next() {
            // Only a time zone: now, on that zone's clock.
            Some((key, zone)) if map.len() == 1 && key.eq_ignore_ascii_case("timezone") => {
                match zone {
                    Val::Null => return Ok(Some(Val::Null)),
                    zone => now(zone_arg(zone)?),
                }
            }
            _ => return from_map(kind, map, None, ctx.budget.clock().0).map(Some),
        },
        ("truncate", [unit, rest @ ..]) => {
            let Val::Str(unit) = unit else {
                return Err(type_error(name, unit));
            };
            let parts = match rest.first() {
                None => now(Tz::Fixed(0)).map_err(ExecError::Semantic)?.parts(),
                Some(Val::Temporal(t)) => t.parts(),
                Some(other) => return Err(type_error(name, other)),
            };
            let mut parts = parts.ok_or_else(|| type_error(name, &rest[0]))?;
            // Keep only what `kind` has, so `date.truncate('hour', ...)` is an error.
            match kind {
                Kind::Date => parts.nanos = None,
                Kind::LocalTime | Kind::Time => parts.days = None,
                _ => parts.nanos = parts.nanos.or(parts.days.map(|_| 0)),
            }
            let parts = time::truncate(unit, parts).map_err(ExecError::Semantic)?;
            match rest.get(1) {
                None => parts.build(kind),
                Some(Val::Map(map)) => {
                    let step = match unit.to_ascii_lowercase().as_str() {
                        "millisecond" => 1_000_000,
                        "microsecond" => 1_000,
                        _ => 1_000_000_000,
                    };
                    return from_map(kind, map, Some((parts, step)), ctx.budget.clock().0)
                        .map(Some);
                }
                Some(other) => return Err(type_error(name, other)),
            }
        }
        ("fromepoch", [seconds, nanos]) => u32::try_from(int(nanos)?)
            .ok()
            .filter(|n| *n < 1_000_000_000)
            .ok_or_else(|| "nanoseconds must be from 0 to 999999999".to_string())
            .and_then(|nanos| Ok((int(seconds).map_err(|e| e.to_string())?, nanos)))
            .and_then(|(seconds, nanos)| Temporal::from_epoch(kind, seconds, nanos, Tz::Fixed(0))),
        ("fromepochmillis", [millis]) => {
            let millis = int(millis)?;
            let nanos = millis.rem_euclid(1000) as u32 * 1_000_000;
            Temporal::from_epoch(kind, millis.div_euclid(1000), nanos, Tz::Fixed(0))
        }
        (_, [other, ..]) => return Err(type_error(name, other)),
        _ => return Ok(None),
    };
    done(value).map(Some)
}

fn duration(name: &str, method: &str, args: &[Val]) -> Result<Val, ExecError> {
    if args.iter().any(Val::is_null) {
        return Ok(Val::Null);
    }
    let how = match method {
        "between" => Between::All,
        "inmonths" => Between::Months,
        "indays" => Between::Days,
        "inseconds" => Between::Seconds,
        _ => {
            return match args {
                [Val::Str(text)] => done(time::parse_duration(text)),
                [Val::Temporal(t @ Temporal::Duration { .. })] => Ok(Val::Temporal(*t)),
                [Val::Map(map)] => {
                    if map.is_empty() {
                        return Err(semantic("duration needs at least one component"));
                    }
                    let mut sum = DurationSum::default();
                    for (unit, value) in map {
                        match value {
                            Val::Null => return Ok(Val::Null),
                            Val::Int(_) | Val::Float(_) => {}
                            other => return Err(type_error(unit, other)),
                        }
                        sum.add(unit, &value.clone().into_value()?)
                            .map_err(ExecError::Semantic)?;
                    }
                    done(sum.build())
                }
                other => Err(type_error(name, other.first().unwrap_or(&Val::Null))),
            }
        }
    };
    match args {
        [Val::Temporal(a), Val::Temporal(b)] => done(time::between(how, a, b)),
        [Val::Temporal(_), other] | [other, ..] => Err(type_error(name, other)),
        [] => Err(semantic(format!("wrong number of arguments for {name}"))),
    }
}

fn zone_arg(zone: &Val) -> Result<Tz, ExecError> {
    match zone {
        Val::Str(text) => time::read_zone(text).map_err(ExecError::Semantic),
        other => Err(type_error("a time zone", other)),
    }
}

const NAMES: [&str; 16] = [
    "year",
    "month",
    "day",
    "week",
    "dayOfWeek",
    "quarter",
    "dayOfQuarter",
    "ordinalDay",
    "hour",
    "minute",
    "second",
    "millisecond",
    "microsecond",
    "nanosecond",
    "epochSeconds",
    "epochMillis",
];

/// A value from components: `{year: 2026, month: 2}`, or `{date: d, hour: 5}` on top of another
/// value. `truncated` is the start of a unit whose finer components the map sets, and the
/// nanoseconds that unit leaves free. A time has no date to look a named zone's offset up on:
/// it takes the one in force at `clock`, in seconds since the epoch.
fn from_map(
    kind: Kind,
    map: &BTreeMap<String, Val>,
    truncated: Option<(Parts, i64)>,
    clock: i64,
) -> Result<Val, ExecError> {
    if map.values().any(Val::is_null) {
        return Ok(Val::Null);
    }
    let mut base = truncated.map_or(Parts::default(), |(parts, _)| parts);
    let (mut fields, mut zone) = ([None::<i64>; NAMES.len()], None);
    for (key, value) in map {
        let lower = key.to_ascii_lowercase();
        let source = || match value {
            Val::Temporal(t) => t.parts().ok_or_else(|| type_error(key, value)),
            other => Err(type_error(key, other)),
        };
        let no_part = || semantic(format!("a {} has no {key}", kind.name()));
        match lower.as_str() {
            "date" | "time" | "datetime" if truncated.is_none() => {
                let from = source()?;
                if lower != "time" {
                    base.days = Some(from.days.filter(|_| kind.has_date()).ok_or_else(no_part)?);
                }
                if lower != "date" {
                    base.nanos = Some(from.nanos.filter(|_| kind.has_time()).ok_or_else(no_part)?);
                    base.offset = from.offset;
                    base.zone = from.zone;
                }
            }
            "timezone" if kind.has_offset() => {
                zone = Some(match zone_arg(value)? {
                    Tz::Named(named) if kind == Kind::Time => {
                        Tz::Fixed(named.offset_at(clock).map_err(ExecError::Semantic)?)
                    }
                    tz => tz,
                })
            }
            _ => {
                let at = NAMES
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(key))
                    .filter(|at| match at {
                        0..=7 => kind.has_date(),
                        8..=13 => kind.has_time(),
                        _ => kind == Kind::DateTime && truncated.is_none(),
                    })
                    .ok_or_else(no_part)?;
                fields[at] = match value {
                    Val::Int(i) => Some(*i),
                    other => return Err(type_error(key, other)),
                };
            }
        }
    }
    // A truncated value keeps its clock and takes the zone; any other is moved to it, in `build`.
    let moved = match (zone, truncated.is_some()) {
        (Some(Tz::Fixed(offset)), true) => {
            base = Parts {
                offset: Some(offset),
                zone: None,
                ..base
            };
            None
        }
        (Some(Tz::Named(zone)), true) => {
            base = Parts {
                offset: None,
                zone: Some(zone),
                ..base
            };
            None
        }
        (tz, false) => tz,
        (None, true) => None,
    };
    build(kind, base, &fields, truncated.map(|(_, step)| step), moved)
        .map(Val::Temporal)
        .map_err(ExecError::Semantic)
}

fn build(
    kind: Kind,
    base: Parts,
    fields: &[Option<i64>; NAMES.len()],
    step: Option<i64>,
    zone: Option<Tz>,
) -> Result<Temporal, String> {
    let [year, month, day, week, week_day, quarter, quarter_day, year_day, hour, minute, second, milli, micro, nano, epoch_s, epoch_ms] =
        *fields;
    // Without a value to start from, a component needs the larger ones.
    let needs = |what: &str| format!("{} needs the component {what}", kind.name());

    let within = |what: &str, value: Option<i64>, below: i64| match value {
        Some(v) if !(0..below).contains(&v) => {
            Err(format!("{what} must be from 0 to {}, found {v}", below - 1))
        }
        v => Ok(v.unwrap_or(0)),
    };
    let sub = within("millisecond", milli, 1_000)? * 1_000_000
        + within(
            "microsecond",
            micro,
            if milli.is_some() { 1_000 } else { 1_000_000 },
        )? * 1_000
        + within(
            "nanosecond",
            nano,
            match (micro, milli) {
                (Some(_), _) => 1_000,
                (_, Some(_)) => 1_000_000,
                _ => 1_000_000_000,
            },
        )?;

    if let Some(seconds) = epoch_s.or_else(|| epoch_ms.map(|ms| ms.div_euclid(1000))) {
        let rest = epoch_ms.map_or(0, |ms| ms.rem_euclid(1000) * 1_000_000) + sub;
        let others = fields[..11].iter().any(Option::is_some)
            || base.days.is_some()
            || base.nanos.is_some()
            || (epoch_s.is_some() && epoch_ms.is_some());
        if others || rest >= 1_000_000_000 {
            return Err("epochSeconds or epochMillis goes alone or with nanosecond".into());
        }
        return Temporal::from_epoch(kind, seconds, rest as u32, zone.unwrap_or(Tz::Fixed(0)));
    }

    let days = if !kind.has_date() {
        None
    } else {
        let groups = [
            month.or(day).is_some(),
            week.or(week_day).is_some(),
            quarter.or(quarter_day).is_some(),
            year_day.is_some(),
        ];
        if groups.iter().filter(|given| **given).count() > 1 {
            return Err("give a date by month, week, quarter or ordinalDay, not by two".into());
        }
        // A larger component that is missing comes from `base`; a smaller one starts at 1.
        let part = |what: &str, given: Option<i64>, from: Option<i64>, smaller: Option<i64>| match (
            given.or(from),
            smaller,
        ) {
            (Some(v), _) => Ok(v),
            (None, None) => Ok(1),
            (None, Some(_)) => Err(needs(what)),
        };
        let civil = base.days.map(time::civil);
        let known_year = |from: Option<i64>| year.or(from).ok_or_else(|| needs("year"));
        Some(if groups[1] {
            let iso = base.days.map(time::iso_week);
            time::date_of_week(
                known_year(iso.map(|w| w.0))?,
                part("week", week, iso.map(|w| w.1), week_day)?,
                week_day.or(base.days.map(time::weekday)).unwrap_or(1),
            )?
        } else if groups[3] {
            time::date_of_year(known_year(civil.map(|c| c.0))?, year_day.unwrap_or(1))?
        } else if let (true, Some((y, m, d)), None) = (groups[2], civil, quarter_day) {
            // Another quarter keeps the month's place in it: 11 November is 11 August in Q3.
            let days = time::date_of_month(year.unwrap_or(y), m, d)?;
            let to = quarter.unwrap_or(1);
            time::date_of_quarter(year.unwrap_or(y), to, 1)?;
            time::add_months(days, (to - (m + 2) / 3) * 3)
        } else if groups[2] {
            time::date_of_quarter(
                known_year(civil.map(|c| c.0))?,
                part(
                    "quarter",
                    quarter,
                    civil.map(|c| (c.1 + 2) / 3),
                    quarter_day,
                )?,
                quarter_day.unwrap_or(1),
            )?
        } else if let (Some(days), None, None, None) = (base.days, year, month, day) {
            days
        } else {
            time::date_of_month(
                known_year(civil.map(|c| c.0))?,
                part("month", month, civil.map(|c| c.1), day)?,
                day.or(civil.map(|c| c.2)).unwrap_or(1),
            )?
        })
    };

    let nanos = if !kind.has_time() {
        None
    } else {
        let sub_given = milli.or(micro).or(nano);
        let from = base.nanos.map(|n| (n / 1_000_000_000, n % 1_000_000_000));
        if from.is_none() {
            let clock = [("hour", hour), ("minute", minute), ("second", second)];
            let given = [hour, minute, second, sub_given];
            for (at, (what, value)) in clock.into_iter().enumerate() {
                let smaller = given[at + 1..].iter().any(Option::is_some);
                if value.is_none() && (smaller || (at == 0 && kind == Kind::LocalTime)) {
                    return Err(needs(what));
                }
            }
        }
        let (s, rest) = from.unwrap_or((0, 0));
        let rest = match (step, sub_given) {
            (_, None) => rest,
            (None, _) => sub,
            // On top of a truncated value: only the digits the unit cut off are free.
            (Some(step), _) if sub < step => rest + sub,
            (Some(step), _) => {
                return Err(format!(
                    "the truncated unit leaves {} nanoseconds",
                    step - 1
                ))
            }
        };
        Some(time::time_of_day(
            hour.unwrap_or(s / 3600),
            minute.unwrap_or(s / 60 % 60),
            second.unwrap_or(s % 60),
            rest,
        )?)
    };
    let mut parts = Parts {
        days,
        nanos,
        offset: base.offset,
        zone: base.zone,
    };
    if let Some(tz) = zone {
        // A value from a time of its own zone has the offset that zone has on this date; one
        // with an offset moves to the clock of `tz`, one without only takes it.
        if parts.zone.is_some() && days.is_some() {
            parts = parts.build(Kind::DateTime)?.parts().unwrap_or_default();
        }
        parts = parts.at(tz)?;
    }
    parts.build(kind)
}

/// Bytes of a value in a spill file, after its tag.
pub(super) const ENCODED: usize = 33;

pub(super) fn encode(value: &Temporal, out: &mut Vec<u8>) {
    let (tag, fields): (u8, [i64; 4]) = match *value {
        Temporal::Date(days) => (0, [days, 0, 0, 0]),
        Temporal::LocalTime(nanos) => (1, [nanos, 0, 0, 0]),
        Temporal::Time { nanos, offset } => (5, [nanos, 0, offset.into(), 0]),
        Temporal::LocalDateTime { seconds, nanos } => (2, [seconds, nanos.into(), 0, 0]),
        Temporal::DateTime {
            seconds,
            nanos,
            offset,
            zone,
        } => (
            3,
            [
                seconds,
                nanos.into(),
                offset.into(),
                zone.map_or(0, Zone::id),
            ],
        ),
        Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } => (4, [seconds, nanos.into(), months, days]),
    };
    out.push(tag);
    for field in fields {
        out.extend_from_slice(&field.to_le_bytes());
    }
}

pub(super) fn decode(raw: &[u8]) -> Option<Temporal> {
    let (tag, rest) = raw.split_first()?;
    let field = |i: usize| -> Option<i64> {
        Some(i64::from_le_bytes(
            rest.get(i * 8..i * 8 + 8)?.try_into().ok()?,
        ))
    };
    let (a, nanos) = (field(0)?, u32::try_from(field(1)?).ok());
    let (c, d) = (field(2)?, field(3)?);
    Some(match tag {
        0 => Temporal::Date(a),
        1 => Temporal::LocalTime(a),
        2 => Temporal::LocalDateTime {
            seconds: a,
            nanos: nanos?,
        },
        3 => Temporal::DateTime {
            seconds: a,
            nanos: nanos?,
            offset: c.try_into().ok()?,
            zone: match d {
                0 => None,
                id => Some(Zone::from_id(id.try_into().ok()?)?),
            },
        },
        5 => Temporal::Time {
            nanos: a,
            offset: c.try_into().ok()?,
        },
        4 => Temporal::Duration {
            months: c,
            days: d,
            seconds: a,
            nanos: nanos?,
        },
        _ => return None,
    })
}
