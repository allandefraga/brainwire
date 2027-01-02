//! `datetime_utc`: an instant as ISO-8601 UTC text, `2026-08-31T09:00:00+00:00` (with
//! `.ffffff` when it has microseconds), the spelling a stored timeline edge holds. A naive
//! value is UTC, a DATE is its midnight, a value with an offset is converted, and a number (or
//! a string of nine or more ASCII digits) is an epoch: seconds below 10^11, milliseconds from
//! it on. `None` when the value is not an instant: a row with no instant has no edge.

/// From this magnitude on, an epoch counts milliseconds; below it, seconds.
const EPOCH_MILLISECONDS_FROM: i128 = 100_000_000_000;
/// The fewest digits a string needs to be read as an epoch (eight are a `YYYYMMDD` date).
const EPOCH_MIN_DIGITS: usize = 9;
const MICROS_PER_DAY: i128 = 86_400_000_000;

/// Days since 1970-01-01 of a proleptic Gregorian date (Hinnant).
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = i64::from((m + 9) % 12);
    let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// (year, month, day) of days since 1970-01-01.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        2 if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Microseconds since the epoch (UTC) as the text; `None` outside years 1 to 9999.
pub fn from_micros(us: i128) -> Option<String> {
    let days = i64::try_from(us.div_euclid(MICROS_PER_DAY)).ok()?;
    let rem = us.rem_euclid(MICROS_PER_DAY);
    let (y, m, d) = civil(days);
    if !(1..=9999).contains(&y) {
        return None;
    }
    let (secs, frac) = (rem / 1_000_000, rem % 1_000_000);
    let mut out = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    );
    if frac != 0 {
        out += &format!(".{frac:06}");
    }
    out += "+00:00";
    Some(out)
}

/// An integer epoch.
pub fn from_epoch(n: i128) -> Option<String> {
    let unit = if n.abs() >= EPOCH_MILLISECONDS_FROM {
        1_000
    } else {
        1_000_000
    };
    from_micros(n.checked_mul(unit)?)
}

/// A floating-point epoch, rounded to the microsecond.
pub fn from_float(f: f64) -> Option<String> {
    if !f.is_finite() {
        return None;
    }
    if f.fract() == 0.0 && f.abs() < 1e30 {
        return from_epoch(f as i128);
    }
    let unit = if f.abs() >= EPOCH_MILLISECONDS_FROM as f64 {
        1e3
    } else {
        1e6
    };
    let us = (f * unit).round_ties_even();
    (us.abs() < 1e30).then(|| from_micros(us as i128)).flatten()
}

/// Leading ASCII digits of `s` as a number, exactly `n` of them.
fn digits(s: &[u8], n: usize) -> Option<i64> {
    let d = s.get(..n)?;
    d.iter()
        .all(u8::is_ascii_digit)
        .then(|| d.iter().fold(0i64, |a, c| a * 10 + i64::from(c - b'0')))
}

/// `HH[:MM[:SS[.f…]]]` or `HHMM[SS[.f…]]`: microseconds into the day.
fn time(s: &[u8]) -> Option<i128> {
    let h = digits(s, 2)?;
    let mut rest = &s[2..];
    let colon = rest.first() == Some(&b':');
    let field = |rest: &mut &[u8]| -> Option<i64> {
        if rest.is_empty() {
            return Some(0);
        }
        if colon {
            *rest = rest.strip_prefix(b":")?;
        }
        let v = digits(rest, 2)?;
        *rest = &rest[2..];
        Some(v)
    };
    let mi = field(&mut rest)?;
    let se = if rest.is_empty() || matches!(rest[0], b'.' | b',') {
        0
    } else {
        field(&mut rest)?
    };
    let mut us = 0i64;
    if let Some(f) = rest.strip_prefix(b".").or_else(|| rest.strip_prefix(b",")) {
        if f.is_empty() || !f.iter().all(u8::is_ascii_digit) {
            return None;
        }
        for i in 0..6 {
            us = us * 10 + f.get(i).map_or(0, |c| i64::from(c - b'0'));
        }
    } else if !rest.is_empty() {
        return None;
    }
    if h > 23 || mi > 59 || se > 59 {
        return None;
    }
    Some(i128::from(((h * 60 + mi) * 60 + se) * 1_000_000 + us))
}

/// An ISO-8601 date, date-time or epoch string, as Python's `datetime.fromisoformat` reads it.
pub fn from_text(text: &str) -> Option<String> {
    let t = text.trim();
    if t.len() >= EPOCH_MIN_DIGITS && t.bytes().all(|b| b.is_ascii_digit()) {
        return from_epoch(t.parse().ok()?);
    }
    from_micros(iso_micros(t)?)
}

/// An ISO-8601 date or date-time as microseconds since the epoch (UTC).
pub(crate) fn iso_micros(t: &str) -> Option<i128> {
    let b = t.as_bytes();
    let (y, m, d, rest) = if b.get(4) == Some(&b'-') {
        if b.get(7) != Some(&b'-') {
            return None;
        }
        (
            digits(b, 4)?,
            digits(&b[5..], 2)?,
            digits(&b[8..], 2)?,
            &b[10..],
        )
    } else {
        (
            digits(b, 4)?,
            digits(&b[4..], 2)?,
            digits(&b[6..], 2)?,
            &b[8..],
        )
    };
    let (m, d) = (m as u32, d as u32);
    if !(1..=12).contains(&m) || d == 0 || d > days_in_month(y, m) || y == 0 {
        return None;
    }
    let mut us = i128::from(days_from_civil(y, m, d)) * MICROS_PER_DAY;
    if !rest.is_empty() {
        // One separator (`T`, a space, or any single character), then the time and a zone.
        let s = std::str::from_utf8(rest).ok()?;
        let sep = s.chars().next()?.len_utf8();
        let rest = &rest[sep..];
        let zone = rest
            .iter()
            .position(|c| matches!(c, b'Z' | b'z' | b'+' | b'-'))
            .unwrap_or(rest.len());
        us += time(&rest[..zone])?;
        match &rest[zone..] {
            [] | [b'Z' | b'z'] => {}
            [sign @ (b'+' | b'-'), off @ ..] => {
                let off = time(off)?;
                us += if *sign == b'+' { -off } else { off };
            }
            _ => return None,
        }
    }
    Some(us)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn python_instant_iso() {
        let t = |s: &str| from_text(s);
        let z = Some("2026-08-31T09:00:00+00:00".to_string());
        for s in [
            "2026-08-31T09:00:00Z",
            "2026-08-31T09:00:00+00:00",
            "2026-08-31 09:00:00",
            "2026-08-31T11:00:00+02:00",
            "2026-08-31T04:30:00-04:30",
            " 2026-08-31T09:00 ",
            "2026-08-31 09:00:00+00",
            "20260831T090000",
            "1788166800",
            "1788166800000",
        ] {
            assert_eq!(t(s), z, "{s}");
        }
        assert_eq!(t("2026-08-31"), Some("2026-08-31T00:00:00+00:00".into()));
        assert_eq!(t("20260831"), Some("2026-08-31T00:00:00+00:00".into()));
        assert_eq!(
            t("2026-08-31T09:00:00.5Z"),
            Some("2026-08-31T09:00:00.500000+00:00".into())
        );
        assert_eq!(
            t("2026-08-31T09:00:00.123456789"),
            Some("2026-08-31T09:00:00.123456+00:00".into())
        );
        assert_eq!(
            t("2026-01-01T00:30:00+01:00"),
            Some("2025-12-31T23:30:00+00:00".into())
        );
        for bad in [
            "",
            "soon",
            "2026-02-30",
            "2026-13-01",
            "2026",
            "2026-08-31T25:00",
            "12345678x",
        ] {
            assert_eq!(t(bad), None, "{bad}");
        }
        assert_eq!(from_epoch(0), Some("1970-01-01T00:00:00+00:00".into()));
        assert_eq!(
            from_epoch(20260831),
            Some("1970-08-23T12:00:31+00:00".into())
        );
        assert_eq!(
            from_float(1.5),
            Some("1970-01-01T00:00:01.500000+00:00".into())
        );
        assert_eq!(from_epoch(i128::from(i64::MAX)), None);
        assert_eq!(from_float(f64::NAN), None);
    }
}
