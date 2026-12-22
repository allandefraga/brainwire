//! Temporal values as Bolt structures, the way the official drivers send and read them. Every
//! offered protocol version is 5.1 or later, so a datetime always travels in UTC.
use brainwire_bolt::packstream::PackValue;
use brainwire_core::temporal::{duration, read_offset, Kind, Temporal, DAY};

const DATE: u8 = 0x44;
const TIME: u8 = 0x54;
const LOCAL_TIME: u8 = 0x74;
const LOCAL_DATETIME: u8 = 0x64;
const DATETIME: u8 = 0x49;
const DATETIME_ZONE_ID: u8 = 0x69;
const DURATION: u8 = 0x45;

pub(crate) fn to_pack(value: &Temporal) -> PackValue {
    let (tag, fields) = match *value {
        Temporal::Date(days) => (DATE, vec![days.into()]),
        Temporal::LocalTime(nanos) => (LOCAL_TIME, vec![nanos]),
        Temporal::LocalDateTime { seconds, nanos } => (LOCAL_DATETIME, vec![seconds, nanos.into()]),
        Temporal::DateTime {
            seconds,
            nanos,
            offset,
        } => (DATETIME, vec![seconds, nanos.into(), offset.into()]),
        Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } => (
            DURATION,
            vec![months.into(), days.into(), seconds, nanos.into()],
        ),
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
    let at = |kind, seconds: i64, n: i64, offset: i64| {
        let offset = i32::try_from(offset)
            .ok()
            .filter(|o| o.abs() <= 18 * 3600)
            .ok_or("a time zone offset goes from -18:00 to +18:00")?;
        Temporal::from_epoch(kind, seconds, nanos(n)?, offset)
    };
    Some(match (tag, fields) {
        (DATE, [Int(days)]) => days
            .checked_mul(86_400)
            .ok_or_else(|| "date out of range".to_string())
            .and_then(|seconds| at(Kind::Date, seconds, 0, 0)),
        (LOCAL_TIME, [Int(n)]) if (0..DAY).contains(n) => Ok(Temporal::LocalTime(*n)),
        (LOCAL_DATETIME, [Int(s), Int(n)]) => at(Kind::LocalDateTime, *s, *n, 0),
        (DATETIME, [Int(s), Int(n), Int(offset)]) => at(Kind::DateTime, *s, *n, *offset),
        // A named zone is taken only when it has one offset, which is UTC.
        (DATETIME_ZONE_ID, [Int(s), Int(n), Text(zone)]) => {
            read_offset(zone).and_then(|offset| at(Kind::DateTime, *s, *n, offset.into()))
        }
        (DURATION, [Int(months), Int(days), Int(s), Int(n)]) => duration(*months, *days, *s, *n),
        (TIME, _) => Err(
            "a time with an offset is not supported: use a local time or a datetime".to_string(),
        ),
        (DATE | LOCAL_TIME | LOCAL_DATETIME | DATETIME | DATETIME_ZONE_ID | DURATION, _) => wrong(),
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
            parse(Kind::Date, "9999-12-31"),
            parse(Kind::LocalTime, "23:59:59.999999999"),
            parse(Kind::LocalDateTime, "1969-12-31T23:59:59.5"),
            parse(Kind::DateTime, "2026-01-10T10:00:00.25-03:30"),
            parse_duration("P-1Y2M-3DT4H5M-6.5S"),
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
            (DATE, &[3_000_000]),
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
            (TIME, &[0, 0]),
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
        assert!(zoned("Europe/Paris").unwrap_err().contains("fixed offset"));
        assert_eq!(from_pack(0x4e, &[]), None);
    }
}
