//! Temporal values as Bolt structures, the way the official drivers send and read them. Every
//! offered protocol version is 5.1 or later, so a datetime always travels in UTC.
use brainwire_bolt::packstream::PackValue;
use brainwire_core::temporal::{duration, read_zone, Kind, Temporal, Tz, DAY};

const DATE: u8 = 0x44;
const TIME: u8 = 0x54;
const LOCAL_TIME: u8 = 0x74;
const LOCAL_DATETIME: u8 = 0x64;
const DATETIME: u8 = 0x49;
const DATETIME_ZONE_ID: u8 = 0x69;
const DURATION: u8 = 0x45;

pub(crate) fn to_pack(value: &Temporal) -> PackValue {
    let (tag, fields) = match *value {
        Temporal::Date(days) => (DATE, vec![days]),
        Temporal::LocalTime(nanos) => (LOCAL_TIME, vec![nanos]),
        Temporal::Time { nanos, offset } => (TIME, vec![nanos, offset.into()]),
        Temporal::LocalDateTime { seconds, nanos } => (LOCAL_DATETIME, vec![seconds, nanos.into()]),
        Temporal::DateTime {
            seconds,
            nanos,
            offset,
            zone: None,
        } => (DATETIME, vec![seconds, nanos.into(), offset.into()]),
        Temporal::DateTime {
            seconds,
            nanos,
            zone: Some(zone),
            ..
        } => {
            return PackValue::Struct {
                tag: DATETIME_ZONE_ID,
                fields: vec![
                    PackValue::Int(seconds),
                    PackValue::Int(nanos.into()),
                    PackValue::String(zone.name().into()),
                ],
            }
        }
        Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } => (DURATION, vec![months, days, seconds, nanos.into()]),
    };
    PackValue::Struct {
        tag,
        fields: fields.into_iter().map(PackValue::Int).collect(),
    }
}

/// `None` when the structure is not a temporal one.
pub(crate) fn from_pack(tag: u8, fields: &[PackValue]) -> Option<Result<Temporal, String>> {
    use PackValue::{Int, String as Text};
    let wrong = || Err("malformed temporal parameter".to_string());
    let nanos = |n: i64| {
        u32::try_from(n)
            .ok()
            .filter(|n| *n < 1_000_000_000)
            .ok_or_else(|| "nanoseconds must be from 0 to 999999999".to_string())
    };
    let offset = |offset: i64| {
        i32::try_from(offset)
            .ok()
            .filter(|o| o.abs() <= 18 * 3600)
            .ok_or_else(|| "a time zone offset goes from -18:00 to +18:00".to_string())
    };
    let at =
        |kind, seconds: i64, n: i64, tz: Tz| Temporal::from_epoch(kind, seconds, nanos(n)?, tz);
    Some(match (tag, fields) {
        (DATE, [Int(days)]) => days
            .checked_mul(86_400)
            .ok_or_else(|| "date out of range".to_string())
            .and_then(|seconds| at(Kind::Date, seconds, 0, Tz::Fixed(0))),
        (LOCAL_TIME, [Int(n)]) if (0..DAY).contains(n) => Ok(Temporal::LocalTime(*n)),
        (TIME, [Int(n), Int(o)]) if (0..DAY).contains(n) => {
            offset(*o).map(|offset| Temporal::Time { nanos: *n, offset })
        }
        (LOCAL_DATETIME, [Int(s), Int(n)]) => at(Kind::LocalDateTime, *s, *n, Tz::Fixed(0)),
        (DATETIME, [Int(s), Int(n), Int(o)]) => {
            offset(*o).and_then(|o| at(Kind::DateTime, *s, *n, Tz::Fixed(o)))
        }
        (DATETIME_ZONE_ID, [Int(s), Int(n), Text(zone)]) => {
            read_zone(zone).and_then(|tz| at(Kind::DateTime, *s, *n, tz))
        }
        (DURATION, [Int(months), Int(days), Int(s), Int(n)]) => duration(*months, *days, *s, *n),
        (DATE | TIME | LOCAL_TIME | LOCAL_DATETIME | DATETIME | DATETIME_ZONE_ID | DURATION, _) => {
            wrong()
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_core::temporal::{parse, parse_duration};

    #[test]
    fn every_type_round_trips() {
        for value in [
            parse(Kind::Date, "0001-01-01"),
            parse(Kind::Date, "-999999999-01-01"),
            parse(Kind::Date, "+999999999-12-31"),
            parse(Kind::DateTime, "+999999999-12-31T23:59:59.999999999Z"),
            parse(Kind::LocalTime, "23:59:59.999999999"),
            parse(Kind::LocalDateTime, "1969-12-31T23:59:59.5"),
            parse(Kind::DateTime, "2026-01-10T10:00:00.25-03:30"),
            parse(Kind::DateTime, "2026-01-10T10:00:00.25[America/Sao_Paulo]"),
            parse(
                Kind::DateTime,
                "2024-11-03T01:30:00-05:00[America/New_York]",
            ),
            parse(Kind::Time, "23:59:59.999999999-03:30"),
            parse(Kind::Time, "00:00+18:00"),
            parse_duration("P-1Y2M-3DT4H5M-6.5S"),
            parse_duration("P1999999998Y11M730484999633D"),
        ] {
            let value = value.unwrap();
            let PackValue::Struct { tag, fields } = to_pack(&value) else {
                unreachable!()
            };
            assert_eq!(from_pack(tag, &fields), Some(Ok(value)), "{value}");
        }
    }

    #[test]
    fn hostile_structures_are_errors() {
        let ints = |values: &[i64]| {
            values
                .iter()
                .copied()
                .map(PackValue::Int)
                .collect::<Vec<_>>()
        };
        for (tag, values) in [
            (DATE, &[i64::MAX][..]),
            (DATE, &[365_241_780_472]),
            (DATE, &[]),
            (LOCAL_TIME, &[DAY]),
            (LOCAL_TIME, &[-1]),
            (LOCAL_DATETIME, &[i64::MIN, 0]),
            (LOCAL_DATETIME, &[0, 1_000_000_000]),
            (DATETIME, &[0, 0, i64::MAX]),
            (DATETIME, &[0, 0, 80_000]),
            (DATETIME, &[i64::MAX, 0, 0]),
            (DURATION, &[i64::MAX, 0, 0, 0]),
            (DURATION, &[0, 0, i64::MAX, i64::MAX]),
            (TIME, &[0]),
            (TIME, &[DAY, 0]),
            (TIME, &[-1, 0]),
            (TIME, &[0, 80_000]),
            (TIME, &[0, 0, 0]),
        ] {
            assert!(
                matches!(from_pack(tag, &ints(values)), Some(Err(_))),
                "{tag:x} {values:?}"
            );
        }
        let zoned = |zone: &str| {
            from_pack(
                DATETIME_ZONE_ID,
                &[
                    PackValue::Int(0),
                    PackValue::Int(0),
                    PackValue::String(zone.into()),
                ],
            )
            .unwrap()
        };
        assert_eq!(zoned("UTC").unwrap().to_string(), "1970-01-01T00:00:00Z");
        let paris = zoned("Europe/Paris").unwrap();
        assert_eq!(paris.to_string(), "1970-01-01T01:00:00+01:00[Europe/Paris]");
        // The text a driver sends is the name, exact.
        assert!(zoned("europe/paris")
            .unwrap_err()
            .contains("unknown time zone"));
        assert!(zoned("Mars/Olympus")
            .unwrap_err()
            .contains("unknown time zone"));
        // A zone is a datetime's: nothing else is read from a zone name.
        let PackValue::Struct { tag, fields } = to_pack(&paris) else {
            unreachable!()
        };
        assert_eq!(tag, DATETIME_ZONE_ID);
        assert_eq!(fields[2], PackValue::String("Europe/Paris".into()));
        assert_eq!(from_pack(0x4e, &[]), None);
    }
}
