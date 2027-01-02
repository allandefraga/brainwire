//! Temporal values: dates, times, datetimes and durations.
//!
//! The row codec stores them (`codec`), a named zone by its name. The calendar is the proleptic
//! Gregorian one, years -999999999 to 999999999, as Neo4j. A zone is an offset (`+03:00`) or, for
//! a datetime, a name of the IANA database, which is part of the binary. All arithmetic is
//! checked: a value out of range is an error message, never a wrap or a panic.
use crate::value::Value;
use jiff::tz::{AmbiguousOffset, TimeZone, TimeZoneDatabase};
use jiff::Timestamp;
use std::cmp::Ordering;
use std::fmt;
use std::num::NonZeroU16;
use std::sync::{OnceLock, RwLock};

const SECOND: i64 = 1_000_000_000;
/// Nanoseconds in a day.
pub const DAY: i64 = 86_400 * SECOND;
const FIRST_YEAR: i64 = -999_999_999;
const LAST_YEAR: i64 = 999_999_999;
/// The first day of `FIRST_YEAR` and the last of `LAST_YEAR`, in days since 1970-01-01.
const FIRST_DAY: i64 = -365_243_219_162;
const LAST_DAY: i64 = 365_241_780_471;
/// The most months, and the most days, of a duration: more than lie between any two dates, and
/// small enough that no sum over them leaves an i64.
pub const LONGEST: i64 = 1 << 40;
/// The mean Gregorian month, used where a fraction of a month needs a length (as Neo4j).
const MONTH_SECONDS: i64 = 2_629_746;

pub type Res<T> = Result<T, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Temporal {
    /// Days since 1970-01-01.
    Date(i64),
    /// Nanoseconds since midnight.
    LocalTime(i64),
    /// Nanoseconds since midnight on the local clock, and the offset in seconds.
    Time { nanos: i64, offset: i32 },
    /// Seconds since 1970-01-01T00:00:00 on the local clock, and nanoseconds.
    LocalDateTime { seconds: i64, nanos: u32 },
    /// Seconds since the epoch in UTC, nanoseconds, and the offset in seconds. A named `zone`
    /// owns the offset: it is the one in force at that instant.
    DateTime {
        seconds: i64,
        nanos: u32,
        offset: i32,
        zone: Option<Zone>,
    },
    /// Months, days and seconds are kept apart: a month has no fixed number of days.
    /// `nanos` is always positive, so half a second before is `-1 s + 500_000_000 ns`.
    Duration {
        months: i64,
        days: i64,
        seconds: i64,
        nanos: u32,
    },
}

/// The five instant types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Date,
    LocalTime,
    Time,
    LocalDateTime,
    DateTime,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Date => "date",
            Kind::LocalTime => "localtime",
            Kind::Time => "time",
            Kind::LocalDateTime => "localdatetime",
            Kind::DateTime => "datetime",
        }
    }
    pub fn has_date(self) -> bool {
        !matches!(self, Kind::LocalTime | Kind::Time)
    }
    pub fn has_time(self) -> bool {
        self != Kind::Date
    }
    pub fn has_offset(self) -> bool {
        matches!(self, Kind::Time | Kind::DateTime)
    }
}

/// A named time zone, as its place (from 1) in the sorted names of the bundled IANA database.
/// The runtime image has no tzdata, so the data is in the binary. A name read from disk that
/// this release does not know (see [`Zone::stored`]) takes a place after them; a place is
/// good for this process only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Zone(NonZeroU16);

fn zones() -> &'static (TimeZoneDatabase, Vec<String>) {
    static ZONES: OnceLock<(TimeZoneDatabase, Vec<String>)> = OnceLock::new();
    ZONES.get_or_init(|| {
        let db = TimeZoneDatabase::bundled();
        let mut names: Vec<String> = db.available().map(|n| n.as_str().to_string()).collect();
        names.sort();
        (db, names)
    })
}

/// Names of stored zones that the bundled database lacks: written by another release.
static UNKNOWN: RwLock<Vec<&'static str>> = RwLock::new(Vec::new());

const OUT_OF_RANGE: &str = "date out of range: years go from -999999999 to 999999999";

/// The moment to ask the rules of a zone about. They cover the years -9999 to 9999: past them
/// it is the same moment of a 400-year cycle inside, as the calendar repeats, the last rule
/// holds for ever and the first offset always held.
fn covered(seconds: i64) -> Timestamp {
    const CYCLE: i64 = 146_097 * 86_400;
    Timestamp::from_second(seconds).unwrap_or_else(|_| {
        Timestamp::from_second(seconds % CYCLE + seconds.signum() * 15 * CYCLE)
            .expect("a year near 8000 or -4000")
    })
}

impl Zone {
    /// The zone of an exact name such as `America/Sao_Paulo`.
    pub fn read(name: &str) -> Option<Zone> {
        let at = zones().1.binary_search_by(|n| n.as_str().cmp(name)).ok()?;
        NonZeroU16::new(at as u16 + 1).map(Zone)
    }

    /// The zone of a name found on disk. One this release does not know keeps its name, so the
    /// value still reads, compares and is written back; only arithmetic on it is an error.
    /// `None` when there is no room for one more unknown name.
    // ponytail: each unknown name is leaked once. They come from the IANA database of another
    // release, a handful at most.
    pub fn stored(name: &str) -> Option<Zone> {
        if let Some(zone) = Zone::read(name) {
            return Some(zone);
        }
        let known = zones().1.len();
        let place = |names: &[&str]| {
            let at = names.iter().position(|n| *n == name)?;
            NonZeroU16::new(u16::try_from(known + at + 1).ok()?).map(Zone)
        };
        if let Some(zone) = place(&UNKNOWN.read().unwrap_or_else(|e| e.into_inner())) {
            return Some(zone);
        }
        let mut names = UNKNOWN.write().unwrap_or_else(|e| e.into_inner());
        if place(&names).is_none() && known + names.len() < usize::from(u16::MAX) {
            names.push(Box::leak(name.into()));
        }
        place(&names)
    }

    /// A number for a spill file, and the way back.
    pub fn id(self) -> i64 {
        self.0.get().into()
    }

    pub fn from_id(id: u16) -> Option<Zone> {
        let zone = NonZeroU16::new(id).map(Zone)?;
        zone.find().map(|_| zone)
    }

    fn find(self) -> Option<&'static str> {
        let (at, known) = (usize::from(self.0.get()) - 1, &zones().1);
        match known.get(at) {
            Some(name) => Some(name),
            None => UNKNOWN
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(at - known.len())
                .copied(),
        }
    }

    pub fn name(self) -> &'static str {
        self.find().expect("a zone is one of the names")
    }

    fn rules(self) -> Res<TimeZone> {
        let name = self.name();
        zones()
            .0
            .get(name)
            .map_err(|_| format!("this release does not know the time zone {name:?}"))
    }

    /// The offset in seconds in force at an instant, in seconds since the epoch.
    pub fn offset_at(self, utc: i64) -> Res<i32> {
        Ok(self.rules()?.to_offset(covered(utc)).seconds())
    }

    /// The instant a local clock reading is, and the offset in force then. A reading the clock
    /// skips moves forward by the length of the gap; one it shows twice takes `prefer` when that
    /// is one of its two offsets, else the earlier (as Neo4j).
    fn at_local(self, local: i64, prefer: Option<i32>) -> Res<(i64, i32)> {
        let rules = self.rules()?;
        let clock = TimeZone::UTC.to_datetime(covered(local));
        let offset = match rules.to_ambiguous_timestamp(clock).offset() {
            AmbiguousOffset::Unambiguous { offset } => offset,
            AmbiguousOffset::Gap { before, .. } => before,
            AmbiguousOffset::Fold { before, after } => {
                if prefer == Some(after.seconds()) {
                    after
                } else {
                    before
                }
            }
        };
        // In a gap the offset before the change lands past it: the offset there is the other.
        let utc = local - i64::from(offset.seconds());
        Ok((utc, self.offset_at(utc)?))
    }
}

/// The zone of a value: a fixed offset in seconds, or a named one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tz {
    Fixed(i32),
    Named(Zone),
}

/// An instant split into what its local calendar and clock show.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Parts {
    pub days: Option<i64>,
    pub nanos: Option<i64>,
    pub offset: Option<i32>,
    /// A named zone; its offset is worked out when the value is built.
    pub zone: Option<Zone>,
}

impl Parts {
    /// The same instant on the clock of `offset`; a value without an offset only gains it.
    pub fn at_offset(self, offset: i32) -> Parts {
        let (Some(from), Some(nanos)) = (self.offset, self.nanos) else {
            return Parts {
                offset: Some(offset),
                zone: None,
                ..self
            };
        };
        let moved = nanos + i64::from(offset - from) * SECOND;
        Parts {
            days: self.days.map(|d| d + moved.div_euclid(DAY)),
            nanos: Some(moved.rem_euclid(DAY)),
            offset: Some(offset),
            zone: None,
        }
    }

    /// The same instant on the clock of `zone`; a value without an offset only gains it.
    pub fn at_zone(self, zone: Zone) -> Res<Parts> {
        let (Some(days), Some(nanos), Some(from)) = (self.days, self.nanos, self.offset) else {
            return Ok(Parts {
                zone: Some(zone),
                ..self
            });
        };
        let utc = days * 86_400 + nanos.div_euclid(SECOND) - i64::from(from);
        Ok(Parts {
            zone: Some(zone),
            ..self.at_offset(zone.offset_at(utc)?)
        })
    }

    pub fn at(self, tz: Tz) -> Res<Parts> {
        match tz {
            Tz::Fixed(offset) => Ok(self.at_offset(offset)),
            Tz::Named(zone) => self.at_zone(zone),
        }
    }

    /// The value of `kind` these parts describe; parts it does not use are dropped.
    pub fn build(self, kind: Kind) -> Res<Temporal> {
        let no = |what: &str| format!("{} needs a {what}", kind.name());
        if !kind.has_date() {
            let nanos = self.nanos.ok_or_else(|| no("time"))?;
            return Ok(if kind == Kind::Time {
                Temporal::Time {
                    nanos,
                    offset: self.offset.unwrap_or(0),
                }
            } else {
                Temporal::LocalTime(nanos)
            });
        }
        let days = self.days.ok_or_else(|| no("date"))?;
        check_day(days)?;
        let nanos = self.nanos.unwrap_or(0);
        let (seconds, rest) = (days * 86_400 + nanos / SECOND, (nanos % SECOND) as u32);
        Ok(match kind {
            Kind::Date => Temporal::Date(days),
            Kind::LocalDateTime => Temporal::LocalDateTime {
                seconds,
                nanos: rest,
            },
            _ => {
                let (seconds, offset) = match self.zone {
                    Some(zone) => zone.at_local(seconds, self.offset)?,
                    None => {
                        let offset = self.offset.unwrap_or(0);
                        (seconds - i64::from(offset), offset)
                    }
                };
                // The instant must also have a date in UTC: drivers carry it that way.
                check_day(seconds.div_euclid(86_400))?;
                Temporal::DateTime {
                    seconds,
                    nanos: rest,
                    offset,
                    zone: self.zone,
                }
            }
        })
    }
}

fn check_day(days: i64) -> Res<()> {
    if (FIRST_DAY..=LAST_DAY).contains(&days) {
        Ok(())
    } else {
        Err(OUT_OF_RANGE.into())
    }
}

// ---- calendar -------------------------------------------------------------------------

/// Days since 1970-01-01 of a civil date (H. Hinnant's algorithm). `month` is 1 to 12.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

/// `(year, month, day)` of a day number.
pub fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, doy - (153 * mp + 2) / 5 + 1)
}

fn month_length(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Monday is 1, Sunday is 7.
pub fn weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

/// The Monday of ISO week 1.
fn first_week(year: i64) -> i64 {
    let fourth = days_from_civil(year, 1, 4);
    fourth - weekday(fourth) + 1
}

/// ISO `(week year, week)`.
pub fn iso_week(days: i64) -> (i64, i64) {
    let thursday = days - weekday(days) + 4;
    let year = civil(thursday).0;
    (year, (thursday - days_from_civil(year, 1, 1)) / 7 + 1)
}

fn within(what: &str, value: i64, from: i64, to: i64) -> Res<i64> {
    if (from..=to).contains(&value) {
        Ok(value)
    } else {
        Err(format!("{what} must be from {from} to {to}, found {value}"))
    }
}

pub fn date_of_month(year: i64, month: i64, day: i64) -> Res<i64> {
    within("year", year, FIRST_YEAR, LAST_YEAR)?;
    within("month", month, 1, 12)?;
    within("day", day, 1, 31)?;
    if day > month_length(year, month) {
        return Err(format!("there is no day {day} in {year:04}-{month:02}"));
    }
    Ok(days_from_civil(year, month, day))
}

pub fn date_of_week(year: i64, week: i64, day: i64) -> Res<i64> {
    within("year", year, FIRST_YEAR, LAST_YEAR)?;
    within("week", week, 1, 53)?;
    within("dayOfWeek", day, 1, 7)?;
    let days = first_week(year) + (week - 1) * 7 + day - 1;
    if iso_week(days).0 != year {
        return Err(format!("the year {year:04} has no week 53"));
    }
    Ok(days)
}

pub fn date_of_quarter(year: i64, quarter: i64, day: i64) -> Res<i64> {
    within("year", year, FIRST_YEAR, LAST_YEAR)?;
    within("quarter", quarter, 1, 4)?;
    let first = quarter * 3 - 2;
    let length: i64 = (first..first + 3).map(|m| month_length(year, m)).sum();
    within("dayOfQuarter", day, 1, length)?;
    Ok(days_from_civil(year, first, 1) + day - 1)
}

pub fn date_of_year(year: i64, day: i64) -> Res<i64> {
    within("year", year, FIRST_YEAR, LAST_YEAR)?;
    within("ordinalDay", day, 1, 337 + month_length(year, 2))?;
    Ok(days_from_civil(year, 1, 1) + day - 1)
}

pub fn time_of_day(hour: i64, minute: i64, second: i64, nanos: i64) -> Res<i64> {
    within("hour", hour, 0, 23)?;
    within("minute", minute, 0, 59)?;
    within("second", second, 0, 59)?;
    Ok((hour * 3600 + minute * 60 + second) * SECOND + within("nanosecond", nanos, 0, SECOND - 1)?)
}

/// `months` later (or earlier), on the same day or the month's last one. Years are unchecked.
pub fn add_months(days: i64, months: i64) -> i64 {
    if months == 0 {
        return days;
    }
    let (year, month, day) = civil(days);
    let at = year * 12 + month - 1 + months;
    let (year, month) = (at.div_euclid(12), at.rem_euclid(12) + 1);
    days_from_civil(year, month, day.min(month_length(year, month)))
}

// ---- reading text ---------------------------------------------------------------------

/// `n` leading digits.
fn digits(s: &mut &[u8], n: usize) -> Option<i64> {
    if s.len() < n || !s[..n].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = s[..n]
        .iter()
        .fold(0, |sum, b| sum * 10 + i64::from(b - b'0'));
    *s = &s[n..];
    Some(value)
}

fn eat(s: &mut &[u8], byte: u8) -> bool {
    let found = s.first() == Some(&byte);
    if found {
        *s = &s[1..];
    }
    found
}

/// `.123` or `,123`: up to nine digits, as nanoseconds. Nothing when there is no point.
fn fraction(s: &mut &[u8]) -> Option<i64> {
    if !eat(s, b'.') && !eat(s, b',') {
        return Some(0);
    }
    let n = s.iter().take_while(|b| b.is_ascii_digit()).count();
    if !(1..=9).contains(&n) {
        return None;
    }
    Some(digits(s, n)? * 10i64.pow(9 - n as u32))
}

/// `Ok(None)`: not a date at all.
fn read_date(mut s: &[u8]) -> Res<Option<i64>> {
    let s = &mut s;
    // `-0044-03-15`, `+12026-01-01`: with a sign the year may be longer, and a `-` ends it.
    let sign = match s.first() {
        Some(b'-') => -1,
        Some(b'+') => 1,
        _ => 0,
    };
    let mut width = 4;
    if sign != 0 {
        *s = &s[1..];
        width = s.iter().take_while(|b| b.is_ascii_digit()).count();
    }
    let Some(year) = digits(s, width).filter(|_| (4..=9).contains(&width)) else {
        return Ok(None);
    };
    let year = if sign < 0 { -year } else { year };
    let dash = eat(s, b'-');
    if sign != 0 && !dash {
        return Ok(None);
    }
    // The day after a month, week or quarter: `-DD`, or `DD` in the basic form.
    let day = |s: &mut &[u8], n: usize| match (s.is_empty(), dash) {
        (true, _) => Some(1),
        (false, true) if !eat(s, b'-') => None,
        // `2026-1-5`: a separated part may drop its leading zero.
        (false, true) if n == 2 && s.len() == 1 => digits(s, 1),
        _ => digits(s, n),
    };
    let days = match s.first() {
        None if !dash => Some(date_of_month(year, 1, 1)),
        None => None,
        Some(b'W') => {
            *s = &s[1..];
            digits(s, 2)
                .and_then(|week| day(s, 1).map(|d| (week, d)))
                .map(|(week, d)| date_of_week(year, week, d))
        }
        Some(b'Q') => {
            *s = &s[1..];
            digits(s, 1)
                .and_then(|quarter| day(s, 2).map(|d| (quarter, d)))
                .map(|(quarter, d)| date_of_quarter(year, quarter, d))
        }
        Some(_) if s.len() == 3 && s.iter().all(u8::is_ascii_digit) => {
            digits(s, 3).map(|d| date_of_year(year, d))
        }
        Some(_) => {
            let one = dash && (s.len() == 1 || s[1] == b'-');
            digits(s, if one { 1 } else { 2 })
                .and_then(|month| day(s, 2).map(|d| (month, d)))
                .map(|(month, d)| date_of_month(year, month, d))
        }
    };
    match days {
        Some(days) if s.is_empty() => days.map(Some),
        _ => Ok(None),
    }
}

fn read_time(mut s: &[u8]) -> Res<Option<i64>> {
    let s = &mut s;
    let Some(hour) = digits(s, 2) else {
        return Ok(None);
    };
    let colon = s.first() == Some(&b':');
    let mut parts = [0i64; 2];
    let mut nanos = 0;
    for (i, part) in parts.iter_mut().enumerate() {
        if s.is_empty() {
            break;
        }
        if colon && !eat(s, b':') {
            return Ok(None);
        }
        let Some(value) = digits(s, 2) else {
            return Ok(None);
        };
        *part = value;
        if i == 1 {
            let Some(value) = fraction(s) else {
                return Ok(None);
            };
            nanos = value;
        }
    }
    if !s.is_empty() {
        return Ok(None);
    }
    time_of_day(hour, parts[0], parts[1], nanos).map(Some)
}

fn is_utc(text: &str) -> bool {
    ["z", "utc", "gmt", "etc/utc"]
        .iter()
        .any(|utc| text.eq_ignore_ascii_case(utc))
}

/// `Z`, `UTC`, `+03:00`, `+0300`, `+03` or `+03:00:30`, in seconds.
pub fn read_offset(text: &str) -> Res<i32> {
    if is_utc(text) {
        return Ok(0);
    }
    let mut s = text.as_bytes();
    let s = &mut s;
    let sign = if eat(s, b'-') {
        -1
    } else if eat(s, b'+') {
        1
    } else {
        return Err(format!(
            "{} is not a time zone offset: use '+00:00', 'Z' or a name such as 'America/Sao_Paulo'",
            quoted(text)
        ));
    };
    let hours = digits(s, 2);
    let mut small = [Some(0); 2];
    for part in &mut small {
        if !s.is_empty() {
            eat(s, b':');
            *part = digits(s, 2);
        }
    }
    match (hours, small) {
        (Some(h), [Some(m), Some(sec)])
            if s.is_empty() && m < 60 && sec < 60 && h * 3600 + m * 60 + sec <= 18 * 3600 =>
        {
            Ok(sign * (h * 3600 + m * 60 + sec) as i32)
        }
        _ => Err(format!(
            "{} is not a time zone offset from -18:00 to +18:00",
            quoted(text)
        )),
    }
}

/// `text` as an error message shows it: a caller's text may be many megabytes long.
fn quoted(text: &str) -> String {
    match text.char_indices().nth(100) {
        None => format!("{text:?}"),
        Some((end, _)) => format!("{:?}...", &text[..end]),
    }
}

/// An offset as `read_offset` takes it, or the name of a zone of the IANA database.
pub fn read_zone(text: &str) -> Res<Tz> {
    if text.starts_with(['+', '-']) || is_utc(text) {
        return read_offset(text).map(Tz::Fixed);
    }
    Zone::read(text).map(Tz::Named).ok_or_else(|| {
        format!(
            "unknown time zone {}: use a name such as 'America/Sao_Paulo' or an offset",
            quoted(text)
        )
    })
}

/// The value of `kind` an ISO 8601 text describes. A space may stand for the `T`. A date takes
/// the date part of a datetime text; a datetime without an offset is UTC.
pub fn parse(kind: Kind, text: &str) -> Res<Temporal> {
    let wrong = || {
        format!(
            "{} is not a {}: use ISO 8601 text",
            quoted(text),
            kind.name()
        )
    };
    let bytes = text.as_bytes();
    if !text.is_ascii() {
        return Err(wrong());
    }
    let split = if !kind.has_date() {
        Some(0)
    } else {
        bytes.iter().position(|b| matches!(b, b'T' | b't' | b' '))
    };
    let mut parts = Parts::default();
    if kind.has_date() {
        parts.days = read_date(&bytes[..split.unwrap_or(bytes.len())])?;
        if parts.days.is_none() {
            return Err(wrong());
        }
    }
    if let Some(at) = split {
        let time = &text[if kind.has_date() { at + 1 } else { at }..];
        let clock = time
            .bytes()
            .position(|b| !matches!(b, b'0'..=b'9' | b':' | b'.' | b','))
            .unwrap_or(time.len());
        parts.nanos = read_time(&time.as_bytes()[..clock])?;
        if parts.nanos.is_none() {
            return Err(wrong());
        }
        let zone = &time[clock..];
        // `+01:00[Europe/Paris]`: the offset is where the text puts the instant, the name is
        // the zone it is shown in.
        let (offset, name) = zone.split_once('[').map_or((zone, None), |(offset, name)| {
            (offset, Some(name.trim_end_matches(']')))
        });
        let named = name.map(read_zone).transpose()?;
        if !offset.is_empty() {
            parts.offset = Some(read_offset(offset)?);
        } else if let Some(Tz::Fixed(fixed)) = named {
            parts.offset = Some(fixed);
        }
        let zoned = matches!(named, Some(Tz::Named(_)));
        if (parts.offset.is_some() || zoned) && !kind.has_offset() && kind != Kind::Date {
            return Err(format!(
                "{} has a time zone and a {} has none: use datetime()",
                quoted(text),
                kind.name()
            ));
        }
        match named {
            Some(Tz::Named(_)) if kind == Kind::Time => {
                return Err("a time takes an offset, not a named time zone: use datetime()".into())
            }
            Some(Tz::Named(zone)) if kind == Kind::DateTime => parts = parts.at_zone(zone)?,
            _ => {}
        }
    }
    parts.build(kind)
}

// ---- durations ------------------------------------------------------------------------

/// Adds up the parts of a duration. Whole numbers stay exact; fractions cascade to the next
/// smaller unit once, at the end (half a month is 15.2184375 days).
#[derive(Debug, Default, Clone, Copy)]
pub struct DurationSum {
    whole: [i128; 4],
    part: [f64; 4],
}

/// `(slot, how many of the slot's unit)`: months, days, seconds, nanoseconds.
fn duration_unit(name: &str) -> Option<(usize, i64)> {
    const UNITS: [(&str, usize, i64); 11] = [
        ("years", 0, 12),
        ("quarters", 0, 3),
        ("months", 0, 1),
        ("weeks", 1, 7),
        ("days", 1, 1),
        ("hours", 2, 3600),
        ("minutes", 2, 60),
        ("seconds", 2, 1),
        ("milliseconds", 3, 1_000_000),
        ("microseconds", 3, 1_000),
        ("nanoseconds", 3, 1),
    ];
    UNITS
        .iter()
        .find(|(unit, ..)| unit.eq_ignore_ascii_case(name))
        .map(|(_, slot, times)| (*slot, *times))
}

impl DurationSum {
    fn of(slots: [i128; 4]) -> Self {
        DurationSum {
            whole: slots,
            part: [0.0; 4],
        }
    }

    fn add_slot(&mut self, slot: usize, times: i64, value: &Value) -> Res<()> {
        match value {
            Value::Int(v) => self.whole[slot] += i128::from(*v) * i128::from(times),
            Value::Float(v) if v.abs() < 1e18 => {
                self.whole[slot] += v.trunc() as i128 * i128::from(times);
                self.part[slot] += v.fract() * times as f64;
            }
            Value::Float(_) => return Err(TOO_LONG.into()),
            _ => return Err("the parts of a duration must be numbers".into()),
        }
        Ok(())
    }

    /// Adds `value` of a unit named as in `duration({hours: 1})`.
    pub fn add(&mut self, unit: &str, value: &Value) -> Res<()> {
        let (slot, times) =
            duration_unit(unit).ok_or_else(|| format!("unknown duration component {unit}"))?;
        self.add_slot(slot, times, value)
    }

    pub fn build(self) -> Res<Temporal> {
        let DurationSum {
            mut whole,
            mut part,
        } = self;
        let lengths = [MONTH_SECONDS as f64 / 86_400.0, 86_400.0, 1e9];
        for (slot, length) in lengths.into_iter().enumerate() {
            whole[slot] += part[slot].trunc() as i128;
            part[slot + 1] += part[slot].fract() * length;
        }
        // A nanosecond is not split: the rest is dropped, as Neo4j does. The tenth is for what a
        // float misses (0.7 s is 699,999,999.9999993 ns).
        whole[3] += ((part[3].abs() + 0.1).floor() * part[3].signum()) as i128;
        let second = i128::from(SECOND);
        let small = |v: i128| match i64::try_from(v) {
            Ok(v) if (-LONGEST..=LONGEST).contains(&v) => Ok(v),
            _ => Err(TOO_LONG.to_string()),
        };
        Ok(Temporal::Duration {
            months: small(whole[0])?,
            days: small(whole[1])?,
            seconds: i64::try_from(whole[2] + whole[3].div_euclid(second))
                .map_err(|_| TOO_LONG.to_string())?,
            nanos: whole[3].rem_euclid(second) as u32,
        })
    }
}

const TOO_LONG: &str = "duration out of range";

/// A duration from whole parts, as a driver sends it.
pub fn duration(months: i64, days: i64, seconds: i64, nanos: i64) -> Res<Temporal> {
    DurationSum::of([months, days, seconds, nanos].map(i128::from)).build()
}

/// `P1Y2M3W4DT5H6M7.8S`. Any part may be negative or have a fraction; a leading `-` negates all.
pub fn parse_duration(text: &str) -> Res<Temporal> {
    let wrong = || {
        format!(
            "{} is not a duration: use ISO 8601 text such as 'P1M2DT3H'",
            quoted(text)
        )
    };
    let mut s = text.as_bytes();
    let s = &mut s;
    let all = if eat(s, b'-') { -1i64 } else { 1 };
    if all == 1 {
        eat(s, b'+');
    }
    if !eat(s, b'P') || s.is_empty() {
        return Err(wrong());
    }
    // Four digits first: `P-1DT-1S` has a dash there too.
    if s.get(4) == Some(&b'-') && s[..4].iter().all(u8::is_ascii_digit) {
        let [years, months, days, hours, minutes, seconds, nanos] =
            duration_as_date(s).ok_or_else(wrong)?;
        return duration(
            all * (years * 12 + months),
            all * days,
            all * (hours * 3600 + minutes * 60 + seconds),
            all * nanos,
        );
    }
    let mut sum = DurationSum::default();
    // Each unit once and in this order; `T` starts the clock ones.
    const UNITS: [(u8, bool, usize, i64); 7] = [
        (b'Y', false, 0, 12),
        (b'M', false, 0, 1),
        (b'W', false, 1, 7),
        (b'D', false, 1, 1),
        (b'H', true, 2, 3600),
        (b'M', true, 2, 60),
        (b'S', true, 2, 1),
    ];
    let (mut next, mut clock) = (0, false);
    while !s.is_empty() {
        if !clock && eat(s, b'T') {
            clock = true;
            if s.is_empty() {
                return Err(wrong());
            }
        }
        let sign = if eat(s, b'-') {
            -all
        } else {
            eat(s, b'+');
            all
        };
        let n = s.iter().take_while(|b| b.is_ascii_digit()).count();
        if n == 0 {
            return Err(wrong());
        }
        if n > 18 {
            return Err(TOO_LONG.into());
        }
        let whole = digits(s, n).ok_or_else(wrong)?;
        let part = fraction(s).ok_or_else(wrong)?;
        let unit = *s.first().ok_or_else(wrong)?;
        *s = &s[1..];
        let at = UNITS[next..]
            .iter()
            .position(|(name, time, ..)| *name == unit && *time == clock)
            .ok_or_else(wrong)?;
        let (_, _, slot, times) = UNITS[next + at];
        next += at + 1;
        sum.whole[slot] += i128::from(sign * whole) * i128::from(times);
        if unit == b'S' {
            sum.whole[3] += i128::from(sign * part);
        } else {
            sum.part[slot] += (sign * part) as f64 / 1e9 * times as f64;
        }
    }
    sum.build()
}

/// The other form of ISO 8601, after the `P`: `2012-02-02T14:37:21.545`, two years, two
/// months, two days and so on.
fn duration_as_date(s: &mut &[u8]) -> Option<[i64; 7]> {
    let mut parts = [0; 7];
    for (i, (width, after)) in [
        (4, b'-'),
        (2, b'-'),
        (2, b'T'),
        (2, b':'),
        (2, b':'),
        (2, 0),
    ]
    .into_iter()
    .enumerate()
    {
        parts[i] = digits(s, width)?;
        if i == 2 && s.is_empty() {
            return Some(parts);
        }
        if after != 0 && !eat(s, after) {
            return None;
        }
    }
    parts[6] = fraction(s)?;
    s.is_empty().then_some(parts)
}

/// Which parts `duration.between` keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Between {
    All,
    Months,
    Days,
    Seconds,
}

/// The duration from `a` to `b`. Two values with a date compare on `a`'s clock; when one has
/// no date only the times of day count.
pub fn between(how: Between, a: &Temporal, b: &Temporal) -> Res<Temporal> {
    let (Some(mut a), Some(mut b)) = (a.parts(), b.parts()) else {
        return Err("duration.between needs two dates, times or datetimes".into());
    };
    // A value with no offset is read in the zone of the other: the day the clock changes has
    // 23 or 25 hours.
    if let Some(zone) = a.zone.or(b.zone) {
        let days = [a.days, b.days];
        for (part, day) in [(&mut a, days[1]), (&mut b, days[0])] {
            if part.offset.is_none() {
                part.days = part.days.or(day);
                part.zone = Some(zone);
                *part = part.build(Kind::DateTime)?.parts().unwrap_or_default();
            }
        }
    }
    let on_clock_of_a = match (a.offset, b.offset) {
        (Some(offset), Some(_)) => b.at_offset(offset),
        _ => b,
    };
    let (from, mut to) = (a.nanos.unwrap_or(0), on_clock_of_a.nanos.unwrap_or(0));
    let (Some(mut start), Some(end)) = (a.days, on_clock_of_a.days) else {
        // With no day to carry to, the change of clock may pass midnight.
        if let (Some(ours), Some(theirs), Some(nanos)) = (a.offset, b.offset, b.nanos) {
            to = nanos + i64::from(ours - theirs) * SECOND;
        }
        return match how {
            Between::Months | Between::Days => duration(0, 0, 0, 0),
            _ => duration(0, 0, 0, to - from),
        };
    };
    // Whole days between two moments, towards zero.
    let whole_days = |start: i64| {
        let days = end - start;
        match days {
            1.. if to < from => days - 1,
            ..=-1 if to > from => days + 1,
            _ => days,
        }
    };
    let months = if matches!(how, Between::All | Between::Months) {
        let packed = |days: i64| {
            let (year, month, day) = civil(days);
            (year * 12 + month) * 32 + day
        };
        (packed(start + whole_days(start)) - packed(start)) / 32
    } else {
        0
    };
    if how == Between::Months {
        return duration(months, 0, 0, 0);
    }
    start = add_months(start, months);
    let days = if how == Between::Seconds {
        0
    } else {
        whole_days(start)
    };
    if how == Between::Days {
        return duration(0, days, 0, 0);
    }
    duration(months, days, (end - start - days) * 86_400, to - from)
}

/// The start of the `unit` a value is in; for `truncate`.
pub fn truncate(unit: &str, parts: Parts) -> Res<Parts> {
    let time = |nanos: i64| {
        let step = match () {
            _ if unit.eq_ignore_ascii_case("hour") => 3600 * SECOND,
            _ if unit.eq_ignore_ascii_case("minute") => 60 * SECOND,
            _ if unit.eq_ignore_ascii_case("second") => SECOND,
            _ if unit.eq_ignore_ascii_case("millisecond") => 1_000_000,
            _ if unit.eq_ignore_ascii_case("microsecond") => 1_000,
            _ => return None,
        };
        Some(nanos - nanos % step)
    };
    if let Some(nanos) = parts.nanos.and_then(time) {
        return Ok(Parts {
            nanos: Some(nanos),
            ..parts
        });
    }
    let day = unit.eq_ignore_ascii_case("day");
    let Some(days) = parts.days else {
        return if day {
            Ok(Parts {
                nanos: Some(0),
                ..parts
            })
        } else {
            Err(format!("cannot truncate a time to {}", quoted(unit)))
        };
    };
    let (year, month, _) = civil(days);
    let years = |n: i64| days_from_civil(year - year.rem_euclid(n), 1, 1);
    let days = match () {
        _ if day => days,
        _ if unit.eq_ignore_ascii_case("week") => days - weekday(days) + 1,
        _ if unit.eq_ignore_ascii_case("month") => days_from_civil(year, month, 1),
        _ if unit.eq_ignore_ascii_case("quarter") => {
            days_from_civil(year, (month - 1) / 3 * 3 + 1, 1)
        }
        _ if unit.eq_ignore_ascii_case("year") => years(1),
        _ if unit.eq_ignore_ascii_case("weekyear") => first_week(iso_week(days).0),
        _ if unit.eq_ignore_ascii_case("decade") => years(10),
        _ if unit.eq_ignore_ascii_case("century") => years(100),
        _ if unit.eq_ignore_ascii_case("millennium") => years(1000),
        _ => return Err(format!("cannot truncate this value to {}", quoted(unit))),
    };
    Ok(Parts {
        days: Some(days),
        nanos: parts.nanos.map(|_| 0),
        ..parts
    })
}

// ---- values ---------------------------------------------------------------------------

impl Temporal {
    /// The instant `seconds` and `nanos` (below one second) after the epoch, as `kind` shows it
    /// on the clock of `tz`.
    pub fn from_epoch(kind: Kind, seconds: i64, nanos: u32, tz: Tz) -> Res<Temporal> {
        Parts {
            days: Some(seconds.div_euclid(86_400)),
            nanos: Some(seconds.rem_euclid(86_400) * SECOND + i64::from(nanos)),
            offset: Some(0),
            zone: None,
        }
        .at(tz)?
        .build(kind)
    }

    /// The local date, time and offset; `None` for a duration.
    pub fn parts(&self) -> Option<Parts> {
        let local = |seconds: i64, nanos: u32, offset: Option<i32>| Parts {
            days: Some(seconds.div_euclid(86_400)),
            nanos: Some(seconds.rem_euclid(86_400) * SECOND + i64::from(nanos)),
            offset,
            zone: None,
        };
        Some(match *self {
            Temporal::Date(days) => Parts {
                days: Some(days),
                ..Parts::default()
            },
            Temporal::LocalTime(nanos) => Parts {
                nanos: Some(nanos),
                ..Parts::default()
            },
            Temporal::Time { nanos, offset } => Parts {
                nanos: Some(nanos),
                offset: Some(offset),
                ..Parts::default()
            },
            Temporal::LocalDateTime { seconds, nanos } => local(seconds, nanos, None),
            Temporal::DateTime {
                seconds,
                nanos,
                offset,
                zone,
            } => Parts {
                zone,
                ..local(seconds + i64::from(offset), nanos, Some(offset))
            },
            Temporal::Duration { .. } => return None,
        })
    }

    pub fn kind(&self) -> Option<Kind> {
        Some(match self {
            Temporal::Date(_) => Kind::Date,
            Temporal::LocalTime(_) => Kind::LocalTime,
            Temporal::Time { .. } => Kind::Time,
            Temporal::LocalDateTime { .. } => Kind::LocalDateTime,
            Temporal::DateTime { .. } => Kind::DateTime,
            Temporal::Duration { .. } => return None,
        })
    }

    pub fn type_name(&self) -> &'static str {
        self.kind().map_or("duration", Kind::name)
    }

    fn slots(&self) -> Option<[i128; 4]> {
        match *self {
            Temporal::Duration {
                months,
                days,
                seconds,
                nanos,
            } => Some([months.into(), days.into(), seconds.into(), nanos.into()]),
            _ => None,
        }
    }

    /// `self + other` (`sign` 1) or `self - other` (`sign` -1). At least one side is a duration;
    /// `None` for operands that do not add up, such as two dates.
    pub fn plus(&self, other: &Temporal, sign: i128) -> Option<Res<Temporal>> {
        let Some(by) = other.slots().map(|slots| slots.map(|v| v * sign)) else {
            // `duration + date` is `date + duration`; `duration - date` means nothing.
            return (sign == 1 && self.slots().is_some())
                .then(|| other.plus(self, 1))
                .flatten();
        };
        if let Some(own) = self.slots() {
            return Some(
                DurationSum::of([0, 1, 2, 3].map(|slot: usize| own[slot] + by[slot])).build(),
            );
        }
        let (kind, parts) = (self.kind()?, self.parts()?);
        let day = i128::from(DAY);
        if let (Some(zone), Some(days)) = (parts.zone, parts.days) {
            // Months and days move the clock of the zone, seconds move the instant.
            let moved = i128::from(add_months(days, by[0] as i64)) + by[1];
            let local = Parts {
                days: Some(i64::try_from(moved).unwrap_or(i64::MAX)),
                ..parts
            }
            .build(kind);
            return Some(local.and_then(|local| {
                let Temporal::DateTime { seconds, nanos, .. } = local else {
                    return Ok(local);
                };
                let total = i128::from(nanos) + by[2] * i128::from(SECOND) + by[3];
                let seconds = i128::from(seconds) + total.div_euclid(i128::from(SECOND));
                let seconds = i64::try_from(seconds).map_err(|_| OUT_OF_RANGE.to_string())?;
                let nanos = total.rem_euclid(i128::from(SECOND)) as u32;
                Temporal::from_epoch(kind, seconds, nanos, Tz::Named(zone))
            }));
        }
        let nanos = i128::from(parts.nanos.unwrap_or(0)) + by[2] * i128::from(SECOND) + by[3];
        // Months and days fit: neither is over LONGEST.
        let days = parts.days.map(|d| {
            i128::from(add_months(d, by[0] as i64))
                + by[1]
                + if kind == Kind::Date {
                    nanos / day
                } else {
                    nanos.div_euclid(day)
                }
        });
        Some(
            Parts {
                days: days.map(|d| i64::try_from(d).unwrap_or(i64::MAX)),
                nanos: Some(nanos.rem_euclid(day) as i64),
                ..parts
            }
            .build(kind),
        )
    }

    /// A duration times (or divided by) a number; `None` when `self` is not a duration.
    pub fn times(&self, by: &Value, divide: bool) -> Option<Res<Temporal>> {
        let slots = self.slots()?;
        let factor = match by {
            Value::Int(n) if !divide => {
                return Some(DurationSum::of(slots.map(|v| v * i128::from(*n))).build())
            }
            Value::Int(n) => *n as f64,
            Value::Float(f) => *f,
            _ => return None,
        };
        let mut sum = DurationSum::default();
        for (slot, value) in slots.into_iter().enumerate() {
            let value = if divide {
                value as f64 / factor
            } else {
                value as f64 * factor
            };
            if let Err(e) = sum.add_slot(slot, 1, &Value::Float(value)) {
                return Some(Err(e));
            }
        }
        Some(sum.build())
    }

    /// Order of two values of one type. Durations have none (a month is no number of days),
    /// only equality. Datetimes order by instant, then by offset, as Neo4j.
    pub fn compare(&self, other: &Temporal) -> Option<Ordering> {
        match (self, other) {
            (Temporal::Duration { .. }, _) => (self == other).then_some(Ordering::Equal),
            _ if self.kind() == other.kind() => Some(self.sort_key().cmp(&other.sort_key())),
            _ => None,
        }
    }

    /// The total order of `ORDER BY`, `min` and `max`: by type, then by value. Durations order
    /// by their mean length.
    pub fn sort(&self, other: &Temporal) -> Ordering {
        self.sort_key()
            .cmp(&other.sort_key())
            // Two durations of the same length (`P1D`, `PT24H`) still have one fixed order.
            .then_with(|| self.slots().cmp(&other.slots()))
    }

    /// Type, value, then what tells two equal instants apart: the offset and the zone.
    fn sort_key(&self) -> (u8, i128, i32, &'static str) {
        let instant =
            |seconds: i64, nanos: u32| i128::from(seconds) * i128::from(SECOND) + i128::from(nanos);
        match *self {
            Temporal::DateTime {
                seconds,
                nanos,
                offset,
                zone,
            } => (
                0,
                instant(seconds, nanos),
                offset,
                zone.map_or("", Zone::name),
            ),
            Temporal::LocalDateTime { seconds, nanos } => (1, instant(seconds, nanos), 0, ""),
            Temporal::Date(days) => (2, days.into(), 0, ""),
            // By the instant in UTC: `nanos` is the local reading.
            Temporal::Time { nanos, offset } => (
                3,
                i128::from(nanos) - i128::from(offset) * i128::from(SECOND),
                offset,
                "",
            ),
            Temporal::LocalTime(nanos) => (4, nanos.into(), 0, ""),
            Temporal::Duration {
                months,
                days,
                seconds,
                nanos,
            } => {
                let whole = i128::from(months) * i128::from(MONTH_SECONDS)
                    + i128::from(days) * 86_400
                    + i128::from(seconds);
                (5, whole * i128::from(SECOND) + i128::from(nanos), 0, "")
            }
        }
    }

    /// A component such as `.year` or `.minutesOfHour`, in any letter case.
    pub fn component(&self, name: &str) -> Option<Value> {
        let is = |names: &[&str]| names.iter().any(|n| n.eq_ignore_ascii_case(name));
        let int = |v: i64| Some(Value::Int(v));
        if let Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } = *self
        {
            let nanos = i64::from(nanos);
            let small = |unit: i64| {
                let total = i128::from(seconds) * i128::from(SECOND) + i128::from(nanos);
                // ponytail: saturates past 292 years of nanoseconds, as an i64 result must.
                int((total.div_euclid(unit.into())).clamp(i64::MIN.into(), i64::MAX.into()) as i64)
            };
            return match () {
                _ if is(&["years"]) => int(months / 12),
                _ if is(&["quarters"]) => int(months / 3),
                _ if is(&["months"]) => int(months),
                _ if is(&["weeks"]) => int(days / 7),
                _ if is(&["days"]) => int(days),
                _ if is(&["hours"]) => int(seconds / 3600),
                _ if is(&["minutes"]) => int(seconds / 60),
                _ if is(&["seconds"]) => int(seconds),
                _ if is(&["milliseconds"]) => small(1_000_000),
                _ if is(&["microseconds"]) => small(1_000),
                _ if is(&["nanoseconds"]) => small(1),
                _ if is(&["quartersOfYear"]) => int(months / 3 % 4),
                _ if is(&["monthsOfQuarter"]) => int(months % 3),
                _ if is(&["monthsOfYear"]) => int(months % 12),
                _ if is(&["daysOfWeek"]) => int(days % 7),
                _ if is(&["minutesOfHour"]) => int(seconds / 60 % 60),
                _ if is(&["secondsOfMinute"]) => int(seconds % 60),
                _ if is(&["millisecondsOfSecond"]) => int(nanos / 1_000_000),
                _ if is(&["microsecondsOfSecond"]) => int(nanos / 1_000),
                _ if is(&["nanosecondsOfSecond"]) => int(nanos),
                _ => None,
            };
        }
        let parts = self.parts()?;
        if let Some(days) = parts.days {
            let (year, month, day) = civil(days);
            let quarter = (month + 2) / 3;
            let value = match () {
                _ if is(&["year"]) => year,
                _ if is(&["quarter"]) => quarter,
                _ if is(&["month"]) => month,
                _ if is(&["week"]) => iso_week(days).1,
                _ if is(&["weekYear"]) => iso_week(days).0,
                _ if is(&["day"]) => day,
                _ if is(&["dayOfWeek", "weekDay"]) => weekday(days),
                _ if is(&["dayOfQuarter", "quarterDay"]) => {
                    days - days_from_civil(year, quarter * 3 - 2, 1) + 1
                }
                _ if is(&["ordinalDay"]) => days - days_from_civil(year, 1, 1) + 1,
                _ => i64::MIN,
            };
            if value != i64::MIN {
                return int(value);
            }
        }
        if let Some(nanos) = parts.nanos {
            let value = match () {
                _ if is(&["hour"]) => nanos / SECOND / 3600,
                _ if is(&["minute"]) => nanos / SECOND / 60 % 60,
                _ if is(&["second"]) => nanos / SECOND % 60,
                _ if is(&["millisecond"]) => nanos % SECOND / 1_000_000,
                _ if is(&["microsecond"]) => nanos % SECOND / 1_000,
                _ if is(&["nanosecond"]) => nanos % SECOND,
                _ => i64::MIN,
            };
            if value != i64::MIN {
                return int(value);
            }
        }
        let (offset, zone, instant) = match *self {
            Temporal::DateTime {
                seconds,
                nanos,
                offset,
                zone,
            } => (offset, zone, Some((seconds, nanos))),
            Temporal::Time { offset, .. } => (offset, None, None),
            _ => return None,
        };
        match () {
            _ if is(&["timezone"]) => Some(Value::Str(zone.map_or_else(
                || Offset(offset).to_string(),
                |zone| zone.name().to_string(),
            ))),
            _ if is(&["offset"]) => Some(Value::Str(Offset(offset).to_string())),
            _ if is(&["offsetMinutes"]) => int(i64::from(offset / 60)),
            _ if is(&["offsetSeconds"]) => int(i64::from(offset)),
            _ if is(&["epochSeconds"]) => instant.and_then(|(seconds, _)| int(seconds)),
            _ if is(&["epochMillis"]) => {
                // The first and last years have more milliseconds than an integer holds.
                let (s, nanos) = instant?;
                let millis = i128::from(s) * 1000 + i128::from(nanos / 1_000_000);
                int(millis.try_into().ok()?)
            }
            _ => None,
        }
    }
}

struct Offset(i32);
impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == 0 {
            return f.write_str("Z");
        }
        let minutes = self.0.abs() / 60;
        let sign = if self.0 < 0 { '-' } else { '+' };
        write!(f, "{sign}{:02}:{:02}", minutes / 60, minutes % 60)?;
        // A driver may send an offset with seconds.
        match self.0.abs() % 60 {
            0 => Ok(()),
            seconds => write!(f, ":{seconds:02}"),
        }
    }
}

/// `.25` for a quarter of a second; nothing for none.
fn write_fraction(f: &mut fmt::Formatter<'_>, nanos: u64) -> fmt::Result {
    let (mut value, mut width) = (nanos, 9);
    if value == 0 {
        return Ok(());
    }
    while value.is_multiple_of(10) {
        value /= 10;
        width -= 1;
    }
    write!(f, ".{value:0width$}")
}

/// ISO 8601 text, which the constructor of the same type reads back.
impl fmt::Display for Temporal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } = *self
        {
            if (months, days, seconds, nanos) == (0, 0, 0, 0) {
                return f.write_str("PT0S");
            }
            f.write_str("P")?;
            for (value, unit) in [(months / 12, 'Y'), (months % 12, 'M'), (days, 'D')] {
                if value != 0 {
                    write!(f, "{value}{unit}")?;
                }
            }
            let total = i128::from(seconds) * i128::from(SECOND) + i128::from(nanos);
            if total == 0 {
                return Ok(());
            }
            let sign = if total < 0 { "-" } else { "" };
            let whole = total.unsigned_abs() / SECOND as u128;
            let rest = (total.unsigned_abs() % SECOND as u128) as u64;
            f.write_str("T")?;
            for (value, unit) in [(whole / 3600, 'H'), (whole / 60 % 60, 'M')] {
                if value != 0 {
                    write!(f, "{sign}{value}{unit}")?;
                }
            }
            if !whole.is_multiple_of(60) || rest != 0 {
                write!(f, "{sign}{}", whole % 60)?;
                write_fraction(f, rest)?;
                f.write_str("S")?;
            }
            return Ok(());
        }
        let parts = self.parts().unwrap_or_default();
        if let Some(days) = parts.days {
            let (year, month, day) = civil(days);
            // ISO 8601: a year of more than four digits, or before 0000, has a sign.
            match year {
                0..=9999 => write!(f, "{year:04}")?,
                _ => write!(f, "{year:+05}")?,
            }
            write!(f, "-{month:02}-{day:02}")?;
        }
        if let Some(nanos) = parts.nanos {
            if parts.days.is_some() {
                f.write_str("T")?;
            }
            let s = nanos / SECOND;
            write!(f, "{:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60)?;
            write_fraction(f, (nanos % SECOND) as u64)?;
        }
        if let Some(offset) = parts.offset {
            Offset(offset).fmt(f)?;
        }
        match parts.zone {
            Some(zone) => write!(f, "[{}]", zone.name()),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(kind: Kind, text: &str) -> Temporal {
        parse(kind, text).unwrap_or_else(|e| panic!("{e}"))
    }
    fn date(text: &str) -> Temporal {
        at(Kind::Date, text)
    }
    fn long(text: &str) -> Temporal {
        parse_duration(text).unwrap_or_else(|e| panic!("{e}"))
    }

    #[test]
    fn every_day_of_the_range_round_trips() {
        assert_eq!(days_from_civil(FIRST_YEAR, 1, 1), FIRST_DAY);
        assert_eq!(days_from_civil(LAST_YEAR, 12, 31), LAST_DAY);
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        // Every day of -0400 to 9999, and of the first and last 400 years.
        let mut before = (FIRST_YEAR - 1, 12, 31);
        let cycle = 146_097;
        for days in (FIRST_DAY..FIRST_DAY + cycle)
            .chain(days_from_civil(-400, 1, 1)..days_from_civil(10_000, 1, 1))
            .chain(LAST_DAY - cycle..=LAST_DAY)
        {
            let (y, m, d) = civil(days);
            assert!((y, m, d) > before, "{before:?} then {:?}", (y, m, d));
            before = (y, m, d);
            assert_eq!(date_of_month(y, m, d), Ok(days));
            let (wy, w) = iso_week(days);
            if (FIRST_YEAR..=LAST_YEAR).contains(&wy) {
                assert_eq!(date_of_week(wy, w, weekday(days)), Ok(days));
            }
        }
        assert_eq!(weekday(0), 4); // 1970-01-01 was a Thursday.
    }

    #[test]
    fn reads_iso_text() {
        for (text, want) in [
            ("2015-07-21", "2015-07-21"),
            ("20150721", "2015-07-21"),
            ("2015-07", "2015-07-01"),
            ("201507", "2015-07-01"),
            ("2015-W30-2", "2015-07-21"),
            ("2015W302", "2015-07-21"),
            ("2015-W30", "2015-07-20"),
            ("2015-Q2-60", "2015-05-30"),
            ("2015-Q2", "2015-04-01"),
            ("2015-202", "2015-07-21"),
            ("2015202", "2015-07-21"),
            ("2015", "2015-01-01"),
            ("2026-1-5", "2026-01-05"),
            ("2026-01-10T10:00:00+00:00", "2026-01-10"),
            ("2026-01-10 23:59:59.123456-03", "2026-01-10"),
        ] {
            assert_eq!(date(text).to_string(), want, "{text}");
        }
        for (text, want) in [
            (
                "2015-07-21T21:40:32.142+0100",
                "2015-07-21T21:40:32.142+01:00",
            ),
            ("2015-07-21 21:40:32Z", "2015-07-21T21:40:32Z"),
            ("20150721T2140-02", "2015-07-21T21:40:00-02:00"),
            ("2015-07-21", "2015-07-21T00:00:00Z"),
            ("2015-07-21T21[UTC]", "2015-07-21T21:00:00Z"),
        ] {
            assert_eq!(at(Kind::DateTime, text).to_string(), want, "{text}");
        }
        assert_eq!(
            at(Kind::LocalTime, "214032.142").to_string(),
            "21:40:32.142"
        );
        assert_eq!(at(Kind::LocalTime, "21").to_string(), "21:00:00");
    }

    #[test]
    fn refuses_what_is_not_a_date() {
        for text in [
            "",
            "x",
            "2026-02-30",
            "2025-02-29",
            "2026-13-01",
            "2026-00-01",
            "2026-",
            "2026-01-10T",
            "2026-01-10Tx",
            "2026-01-10T25:00",
            "2026-01-101",
            "10000-01-01",
            "2026-W54-1",
            "2025-W53-1",
            "2026-366",
            "2026-Q5-1",
            "２026-01-01",
            "2026-01-10 10:00:00x",
            "2026-01-10T10:00:00+19:00",
            "2026-01-10T10:00:00.1234567891",
        ] {
            assert!(parse(Kind::Date, text).is_err(), "{text}");
        }
        for text in [
            "2026-01-10T10:00:00[Europe/Nowhere]",
            "2026-01-10T10:00:00[america/sao_paulo]",
        ] {
            let unknown = parse(Kind::DateTime, text).unwrap_err();
            assert!(unknown.contains("unknown time zone"), "{unknown}");
        }
        assert!(parse(Kind::LocalDateTime, "2026-01-10T10:00[Europe/Paris]").is_err());
        assert!(parse(Kind::Time, "10:00[Europe/Paris]").is_err());
        assert!(parse(Kind::LocalDateTime, "2026-01-10T10:00:00Z").is_err());
        // In range on the local clock, out of it in UTC.
        assert!(parse(Kind::DateTime, "-999999999-01-01T00:00:00+01:00").is_err());
    }

    fn zoned(text: &str) -> String {
        at(Kind::DateTime, text).to_string()
    }

    #[test]
    fn named_zones_resolve_the_offset() {
        for (text, want) in [
            (
                "2026-01-10T10:00:00[America/Sao_Paulo]",
                "2026-01-10T10:00:00-03:00[America/Sao_Paulo]",
            ),
            (
                "2026-01-10T10:00-03:00[America/Sao_Paulo]",
                "2026-01-10T10:00:00-03:00[America/Sao_Paulo]",
            ),
            // The offset is where the text puts the instant; the zone only shows it.
            (
                "2015-07-21T21:40:32.142+0100[Europe/Stockholm]",
                "2015-07-21T22:40:32.142+02:00[Europe/Stockholm]",
            ),
            ("2026-01-10T10:00[UTC]", "2026-01-10T10:00:00Z"),
            // A zone's history is in the data: Eucla in 2015, and Stockholm before time zones
            // (the clock of Berlin, which the data it is built from links it to).
            (
                "2015-07-21T21:40:32.142+0845[Australia/Eucla]",
                "2015-07-21T21:40:32.142+08:45[Australia/Eucla]",
            ),
            (
                "1818-07-21T21:40:32.142[Europe/Stockholm]",
                "1818-07-21T21:40:32.142+00:53:28[Europe/Stockholm]",
            ),
            // A reading the clock skips moves forward by the gap.
            (
                "2024-03-10T02:30[America/New_York]",
                "2024-03-10T03:30:00-04:00[America/New_York]",
            ),
            // One it shows twice is the earlier, unless the text gives the other offset.
            (
                "2024-11-03T01:30[America/New_York]",
                "2024-11-03T01:30:00-04:00[America/New_York]",
            ),
            (
                "2024-11-03T01:30-05:00[America/New_York]",
                "2024-11-03T01:30:00-05:00[America/New_York]",
            ),
        ] {
            assert_eq!(zoned(text), want, "{text}");
            assert_eq!(zoned(want), want, "{want}");
        }
        let (a, b) = (
            at(Kind::DateTime, "2026-01-10T10:00[Europe/Paris]"),
            at(Kind::DateTime, "2026-01-10T10:00+01:00"),
        );
        // The same instant, but not the same value.
        assert_ne!(a, b);
        assert_ne!(a.compare(&b), Some(Ordering::Equal));
        assert_eq!(
            a.component("timezone"),
            Some(Value::Str("Europe/Paris".into()))
        );
        assert_eq!(b.component("timezone"), Some(Value::Str("+01:00".into())));
        assert_eq!(a.component("offset"), Some(Value::Str("+01:00".into())));
        assert_eq!(a.component("offsetMinutes"), Some(Value::Int(60)));
        assert_eq!(
            read_zone("Europe/Paris"),
            Ok(Tz::Named(Zone::read("Europe/Paris").unwrap()))
        );
        assert_eq!(read_zone("-03:00"), Ok(Tz::Fixed(-10_800)));
        assert_eq!(read_zone("Z"), Ok(Tz::Fixed(0)));
        assert!(read_zone("Mars/Olympus").is_err());
        assert_eq!(read_offset("+02:05:59"), Ok(7559));
        assert_eq!(
            Zone::from_id(Zone::read("Europe/Paris").unwrap().id() as u16)
                .unwrap()
                .name(),
            "Europe/Paris"
        );
        assert!(Zone::from_id(u16::MAX).is_none());
    }

    /// Years outside 0000 to 9999, as Neo4j reads and writes them.
    #[test]
    fn far_years_are_exact() {
        for text in [
            "-999999999-01-01",
            "+999999999-12-31",
            "-0044-03-15",
            "+10000-01-01",
        ] {
            assert_eq!(date(text).to_string(), text);
        }
        for (text, want) in [
            ("+2026-W01-1", "2025-12-29"),
            ("-0001-02", "-0001-02-01"),
            ("+12026-060", "+12026-03-01"),
            ("-0000-01-01", "0000-01-01"),
        ] {
            assert_eq!(date(text).to_string(), want, "{text}");
        }
        for text in [
            "+20260101",
            "+2026",
            "+1000000000-01-01",
            "-44-01-01",
            "10000-01-01",
            "+",
            "--2026-01-01",
        ] {
            assert!(parse(Kind::Date, text).is_err(), "{text}");
        }
        let (first, last) = (date("-999999999-01-01"), date("+999999999-12-31"));
        assert_eq!(first.compare(&last), Some(Ordering::Less));
        let span = |how, a: &Temporal, b: &Temporal| between(how, a, b).unwrap();
        let all = span(Between::All, &first, &last);
        assert_eq!(all.to_string(), "P1999999998Y11M30D");
        assert_eq!(first.plus(&all, 1), Some(Ok(last)));
        let days = span(Between::Days, &last, &first);
        assert_eq!(days.to_string(), "P-730484999633D");
        assert_eq!(last.plus(&days, 1), Some(Ok(first)));
        let local = |text| at(Kind::LocalDateTime, text);
        let (first, last) = (
            local("-999999999-01-01"),
            local("+999999999-12-31T23:59:59"),
        );
        let seconds = span(Between::Seconds, &first, &last);
        assert_eq!(seconds.to_string(), "PT17531639991215H59M59S");
        assert_eq!(first.plus(&seconds, 1), Some(Ok(last)));
        // The start of a unit is never after the value.
        let start = |text: &str, unit| {
            let parts = truncate(unit, date(text).parts().unwrap()).unwrap();
            parts.build(Kind::Date).map(|t| t.to_string())
        };
        assert_eq!(start("-0044-03-15", "century").unwrap(), "-0100-01-01");
        assert_eq!(start("0005-03-15", "decade").unwrap(), "0000-01-01");
        assert!(start("-999999999-03-15", "decade").is_err());
        // Zone rules go on for ever, and an instant past the data shows the offset of the same
        // day in a 400-year cycle that has it.
        for (text, want) in [
            (
                "+12026-07-01T12:00[Europe/Paris]",
                "+12026-07-01T12:00:00+02:00[Europe/Paris]",
            ),
            (
                "+999999999-01-01T12:00[Europe/Paris]",
                "+999999999-01-01T12:00:00+01:00[Europe/Paris]",
            ),
            (
                "-999999999-02-01T12:00[Europe/Paris]",
                "-999999999-02-01T12:00:00+00:09:21[Europe/Paris]",
            ),
        ] {
            assert_eq!(zoned(text), want);
        }
        let far = at(Kind::DateTime, "+999999999-01-01T00:00Z");
        assert!(far.component("epochSeconds").is_some());
        assert_eq!(far.component("epochMillis"), None);
    }

    #[test]
    fn zoned_arithmetic_keeps_the_zone() {
        let plus = |a: &str, d: &str, sign| {
            at(Kind::DateTime, a)
                .plus(&long(d), sign)
                .unwrap()
                .unwrap()
                .to_string()
        };
        let ny = "2024-03-09T12:00[America/New_York]";
        // A day moves the clock, 24 hours move the instant; the offset follows.
        assert_eq!(
            plus(ny, "P1D", 1),
            "2024-03-10T12:00:00-04:00[America/New_York]"
        );
        assert_eq!(
            plus(ny, "PT24H", 1),
            "2024-03-10T13:00:00-04:00[America/New_York]"
        );
        assert_eq!(
            plus(ny, "P1M", 1),
            "2024-04-09T12:00:00-04:00[America/New_York]"
        );
        assert_eq!(
            plus("2024-03-10T12:00[America/New_York]", "P1D", -1),
            "2024-03-09T12:00:00-05:00[America/New_York]"
        );
        let both = |a: &str, b: &str| {
            between(Between::All, &at(Kind::DateTime, a), &at(Kind::DateTime, b))
                .unwrap()
                .to_string()
        };
        // The clock change makes the day 25 hours long, for a value with no zone too.
        let stockholm = at(Kind::DateTime, "2017-10-29T00:00[Europe/Stockholm]");
        let local = at(Kind::LocalDateTime, "2017-10-29T04:00");
        assert_eq!(
            between(Between::Seconds, &stockholm, &local)
                .unwrap()
                .to_string(),
            "PT5H"
        );
        assert_eq!(
            between(Between::Seconds, &local, &stockholm)
                .unwrap()
                .to_string(),
            "PT-5H"
        );
        assert_eq!(
            both(
                "2017-10-28T23:00+02:00[Europe/Stockholm]",
                "2017-10-29T04:00+01:00[Europe/Stockholm]"
            ),
            "PT6H"
        );
    }

    #[test]
    fn a_time_has_an_offset() {
        let t = |text: &str| at(Kind::Time, text);
        for (text, want) in [
            ("21:40:32.142+0100", "21:40:32.142+01:00"),
            ("214032.142Z", "21:40:32.142Z"),
            ("2140-02", "21:40:00-02:00"),
            ("22+18:00", "22:00:00+18:00"),
            ("21:40", "21:40:00Z"),
        ] {
            assert_eq!(t(text).to_string(), want, "{text}");
        }
        // By the instant in UTC, then by offset.
        assert_eq!(
            t("10:00+01:00").compare(&t("09:35:14Z")),
            Some(Ordering::Less)
        );
        assert_ne!(
            t("10:00+01:00").compare(&t("09:00Z")),
            Some(Ordering::Equal)
        );
        assert_eq!(t("10:00Z").compare(&at(Kind::LocalTime, "10:00")), None);
        let later = t("23:00+01:00").plus(&long("PT2H"), 1).unwrap().unwrap();
        assert_eq!(later.to_string(), "01:00:00+01:00");
        assert_eq!(later.component("hour"), Some(Value::Int(1)));
        assert_eq!(later.component("offsetSeconds"), Some(Value::Int(3600)));
        assert_eq!(later.component("epochSeconds"), None);
        let from = |text: &str| between(Between::All, &t("14:30"), &at(Kind::DateTime, text));
        assert_eq!(
            from("2015-07-21T21:40:32.142+0100").unwrap().to_string(),
            "PT6H10M32.142S"
        );
        assert!(parse(Kind::Time, "21:40:32+19:00").is_err());
        assert!(parse(Kind::Time, "2026-01-10T21:40").is_err());
    }

    #[test]
    fn durations_read_and_print() {
        for (text, want) in [
            ("P14DT16H12M", "P14DT16H12M"),
            ("P5M1.5D", "P5M1DT12H"),
            ("P0.75M", "P22DT19H51M49.5S"),
            ("PT0.75M", "PT45S"),
            ("P2.5W", "P17DT12H"),
            ("P12Y5M14DT16H12M70S", "P12Y5M14DT16H13M10S"),
            ("PT-0.5S", "PT-0.5S"),
            ("-P1DT1S", "P-1DT-1S"),
            ("P0D", "PT0S"),
            ("PT1.000000001S", "PT1.000000001S"),
            ("P2012-02-02T14:37:21.545", "P2012Y2M2DT14H37M21.545S"),
            ("-P0001-00-02", "P-1Y-2D"),
        ] {
            assert_eq!(long(text).to_string(), want, "{text}");
            assert_eq!(long(want), long(text), "{text}");
        }
        for text in [
            "",
            "P",
            "PT",
            "1D",
            "P1",
            "P1H",
            "P1D1Y",
            "P1DT",
            "P99999999999Y",
            "P1DP1D",
            "P2012-02",
            "P2012-02-02T14",
            "P2012-02-02T14:37:21Z",
        ] {
            assert!(parse_duration(text).is_err(), "{text}");
        }
    }

    #[test]
    fn adding_clamps_to_the_end_of_the_month() {
        let plus =
            |a: &str, d: &str, sign| date(a).plus(&long(d), sign).unwrap().map(|t| t.to_string());
        assert_eq!(plus("2026-01-31", "P1M", 1).unwrap(), "2026-02-28");
        assert_eq!(plus("2024-02-29", "P1Y", 1).unwrap(), "2025-02-28");
        assert_eq!(plus("2026-03-31", "P1M", -1).unwrap(), "2026-02-28");
        // The Cypher TCK: whole days of the clock part count, both ways.
        let odd = "P12.5Y5.5M14.5DT16.5H12.5M70.5S";
        assert_eq!(plus("1984-10-11", odd, 1).unwrap(), "1997-10-11");
        assert_eq!(plus("1984-10-11", odd, -1).unwrap(), "1971-10-12");
        assert_eq!(plus("9999-12-31", "P1D", 1).unwrap(), "+10000-01-01");
        assert_eq!(plus("0000-01-01", "P1D", -1).unwrap(), "-0001-12-31");
        assert!(plus("+999999999-12-31", "P1D", 1).is_err());
        assert!(plus("-999999999-01-01", "P1D", -1).is_err());
        assert!(plus("9999-12-31", "P999999999Y", 1).is_err());
        let time = at(Kind::LocalTime, "23:00").plus(&long("PT2H"), 1).unwrap();
        assert_eq!(time.unwrap().to_string(), "01:00:00");
        assert!(date("2026-01-01").plus(&date("2026-01-01"), -1).is_none());
        assert!(long("P1D").plus(&date("2026-01-01"), -1).is_none());
        assert!(long("P1D").plus(&date("2026-01-01"), 1).is_some());
        let max = duration(LONGEST, -LONGEST, i64::MIN, 0).unwrap();
        assert!(duration(LONGEST + 1, 0, 0, 0).is_err());
        assert!(duration(0, -LONGEST - 1, 0, 0).is_err());
        for sign in [1, -1] {
            assert!(max.plus(&max, sign).unwrap().is_ok() == (sign == -1));
            assert!(date("2026-01-01").plus(&max, sign).unwrap().is_err());
        }
        assert!(max.times(&Value::Int(i64::MIN), false).unwrap().is_err());
        assert!(max.times(&Value::Int(0), true).unwrap().is_err());
        assert!(max.times(&Value::Float(f64::NAN), false).unwrap().is_err());
    }

    #[test]
    fn between_counts_months_then_days_then_seconds() {
        let how = |how, a: (Kind, &str), b: (Kind, &str)| {
            between(how, &at(a.0, a.1), &at(b.0, b.1))
                .unwrap()
                .to_string()
        };
        use Kind::{Date as D, DateTime as Z, LocalDateTime as L, LocalTime as T};
        for (a, b, want) in [
            ((D, "1984-10-11"), (D, "2015-06-24"), "P30Y8M13D"),
            ((D, "2015-06-24"), (D, "1984-10-11"), "P-30Y-8M-13D"),
            (
                (D, "1984-10-11"),
                (L, "2016-07-21T21:45:22.142"),
                "P31Y9M10DT21H45M22.142S",
            ),
            ((D, "1984-10-11"), (T, "16:30"), "PT16H30M"),
            (
                (T, "14:30"),
                (Z, "2015-07-21T21:40:32.142+0100"),
                "PT7H10M32.142S",
            ),
            ((L, "2026-01-31T12:00"), (L, "2026-02-28T11:00"), "P27DT23H"),
            (
                (Z, "2026-01-01T00:00+02:00"),
                (Z, "2026-01-01T00:00Z"),
                "PT2H",
            ),
            ((L, "2026-01-02T00:00"), (L, "2026-01-01T12:00"), "PT-12H"),
        ] {
            assert_eq!(how(Between::All, a, b), want, "{a:?} {b:?}");
        }
        let (a, b) = ((D, "1984-10-11"), (L, "2016-07-21T21:45:22.142"));
        assert_eq!(how(Between::Months, a, b), "P31Y9M");
        assert_eq!(how(Between::Days, a, b), "P11606D");
        assert_eq!(how(Between::Seconds, a, b), "PT278565H45M22.142S");
    }

    #[test]
    fn order_is_by_instant_and_durations_only_sort() {
        let z = |text| at(Kind::DateTime, text);
        let (a, b) = (z("2026-01-01T10:00+02:00"), z("2026-01-01T09:00Z"));
        assert_eq!(a.compare(&b), Some(Ordering::Less));
        assert_eq!(date("2026-01-01").compare(&a), None);
        assert_eq!(long("P1M").compare(&long("P30D")), None);
        assert_eq!(long("P12M").compare(&long("P1Y")), Some(Ordering::Equal));
        assert_eq!(long("P1M").sort(&long("P30D")), Ordering::Greater);
    }
}
