//! Row codec for node, edge and event rows (spec 1.2). Columns are keyed by
//! column id, so no property name is stored per row; properties outside the
//! ontology go to the `extra` map.

use std::collections::BTreeMap;

use crate::temporal::{Temporal, Zone, DAY, LONGEST};
use crate::value::Value;

pub const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Row {
    pub schema_version: u32,
    pub acl_set: u32,
    pub columns: BTreeMap<u16, Value>,
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    #[error("row is truncated")]
    Truncated,
    #[error("unknown value tag {0}")]
    UnknownTag(u8),
    #[error("invalid UTF-8 in a string")]
    BadUtf8,
    #[error("varint overflow")]
    VarintOverflow,
    #[error("invalid date, time or duration")]
    BadTemporal,
    #[error("value nested deeper than 64 levels")]
    TooDeep,
    #[error("row allocation estimate exceeds addressable capacity")]
    AllocationOverflow,
}

const T_NULL: u8 = 0;
const T_FALSE: u8 = 1;
const T_TRUE: u8 = 2;
const T_INT: u8 = 3;
const T_FLOAT: u8 = 4;
const T_STR: u8 = 5;
const T_LIST: u8 = 6;
const T_MAP: u8 = 7;
// Dates, times and durations: varints in the field order of `Temporal`, signed ones in zigzag
// (a date of this century takes 4 bytes with its tag). A server older than these tags cannot
// read them, see `Database::ensure_temporal_format`. A tag never changes meaning: another
// layout takes another tag.
const T_DATE: u8 = 8;
const T_LOCAL_TIME: u8 = 9;
const T_TIME: u8 = 10;
const T_LOCAL_DATETIME: u8 = 11;
const T_DATETIME: u8 = 12;
/// `T_DATETIME`, then the name of the zone. The name, not its place in the zone table, which
/// another release may number otherwise. The offset is for a release that lacks the zone.
const T_ZONED_DATETIME: u8 = 13;
const T_DURATION: u8 = 14;

/// How many varints a temporal value has after its tag; `None` for the other tags.
fn temporal_varints(tag: u8) -> Option<usize> {
    Some(match tag {
        T_DATE | T_LOCAL_TIME => 1,
        T_TIME | T_LOCAL_DATETIME => 2,
        T_DATETIME | T_ZONED_DATETIME => 3,
        T_DURATION => 4,
        _ => return None,
    })
}

pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub fn get_varint(input: &mut &[u8]) -> Result<u64, CodecError> {
    // Nearly every one: a column id, a count or a short length.
    if let [byte @ ..0x80, rest @ ..] = *input {
        *input = rest;
        return Ok(u64::from(*byte));
    }
    get_long_varint(input)
}

fn get_long_varint(input: &mut &[u8]) -> Result<u64, CodecError> {
    let mut result = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or(CodecError::Truncated)?;
        *input = rest;
        result |= u64::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
    }
    Err(CodecError::VarintOverflow)
}

fn put_zigzag(out: &mut Vec<u8>, i: i64) {
    put_varint(out, ((i << 1) ^ (i >> 63)) as u64);
}

fn get_zigzag(input: &mut &[u8]) -> Result<i64, CodecError> {
    let z = get_varint(input)?;
    Ok(((z >> 1) as i64) ^ -((z & 1) as i64))
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_varint(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn get_str(input: &mut &[u8]) -> Result<String, CodecError> {
    let len = get_varint(input)? as usize;
    if input.len() < len {
        return Err(CodecError::Truncated);
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    String::from_utf8(head.to_vec()).map_err(|_| CodecError::BadUtf8)
}

fn put_value(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => out.push(T_NULL),
        Value::Bool(false) => out.push(T_FALSE),
        Value::Bool(true) => out.push(T_TRUE),
        Value::Int(i) => {
            out.push(T_INT);
            put_zigzag(out, *i);
        }
        Value::Float(f) => {
            out.push(T_FLOAT);
            out.extend_from_slice(&f.to_le_bytes());
        }
        Value::Str(s) => {
            out.push(T_STR);
            put_str(out, s);
        }
        // The store refuses these first. The row format has no tag for them: one that slipped
        // through is kept as its numbers.
        Value::Bytes(bytes) => {
            out.push(T_LIST);
            put_varint(out, bytes.len() as u64);
            for byte in bytes {
                put_value(out, &Value::Int((*byte).into()));
            }
        }
        Value::List(items) => {
            out.push(T_LIST);
            put_varint(out, items.len() as u64);
            for item in items {
                put_value(out, item);
            }
        }
        Value::Map(map) => {
            out.push(T_MAP);
            put_varint(out, map.len() as u64);
            for (k, item) in map {
                put_str(out, k);
                put_value(out, item);
            }
        }
        Value::Temporal(t) => put_temporal(out, t),
    }
}

fn put_temporal(out: &mut Vec<u8>, value: &Temporal) {
    match *value {
        Temporal::Date(days) => {
            out.push(T_DATE);
            put_zigzag(out, days);
        }
        Temporal::LocalTime(nanos) => {
            out.push(T_LOCAL_TIME);
            put_zigzag(out, nanos);
        }
        Temporal::Time { nanos, offset } => {
            out.push(T_TIME);
            put_zigzag(out, nanos);
            put_zigzag(out, offset.into());
        }
        Temporal::LocalDateTime { seconds, nanos } => {
            out.push(T_LOCAL_DATETIME);
            put_zigzag(out, seconds);
            put_varint(out, nanos.into());
        }
        Temporal::DateTime {
            seconds,
            nanos,
            offset,
            zone,
        } => {
            out.push(zone.map_or(T_DATETIME, |_| T_ZONED_DATETIME));
            put_zigzag(out, seconds);
            put_varint(out, nanos.into());
            put_zigzag(out, offset.into());
            if let Some(zone) = zone {
                put_str(out, zone.name());
            }
        }
        Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } => {
            out.push(T_DURATION);
            put_zigzag(out, months);
            put_zigzag(out, days);
            put_zigzag(out, seconds);
            put_varint(out, nanos.into());
        }
    }
}

fn get_temporal(tag: u8, input: &mut &[u8]) -> Result<Temporal, CodecError> {
    fn small(input: &mut &[u8]) -> Result<i32, CodecError> {
        i32::try_from(get_zigzag(input)?).map_err(|_| CodecError::BadTemporal)
    }
    fn long(input: &mut &[u8]) -> Result<i64, CodecError> {
        Some(get_zigzag(input)?)
            .filter(|v| (-LONGEST..=LONGEST).contains(v))
            .ok_or(CodecError::BadTemporal)
    }
    fn time_of_day(input: &mut &[u8]) -> Result<i64, CodecError> {
        Some(get_zigzag(input)?)
            .filter(|nanos| (0..DAY).contains(nanos))
            .ok_or(CodecError::BadTemporal)
    }
    fn fraction(input: &mut &[u8]) -> Result<u32, CodecError> {
        u32::try_from(get_varint(input)?)
            .ok()
            .filter(|nanos| *nanos < 1_000_000_000)
            .ok_or(CodecError::BadTemporal)
    }
    Ok(match tag {
        T_DATE => Temporal::Date(long(input)?),
        T_LOCAL_TIME => Temporal::LocalTime(time_of_day(input)?),
        T_TIME => Temporal::Time {
            nanos: time_of_day(input)?,
            offset: small(input)?,
        },
        T_LOCAL_DATETIME => Temporal::LocalDateTime {
            seconds: get_zigzag(input)?,
            nanos: fraction(input)?,
        },
        T_DATETIME | T_ZONED_DATETIME => {
            let (seconds, nanos) = (get_zigzag(input)?, fraction(input)?);
            let mut offset = small(input)?;
            let zone = match tag {
                T_ZONED_DATETIME => Zone::stored(&get_str(input)?),
                _ => None,
            };
            // The rules of a zone may have changed since the row was written.
            if let Some(Ok(now)) = zone.map(|zone| zone.offset_at(seconds)) {
                offset = now;
            }
            Temporal::DateTime {
                seconds,
                nanos,
                offset,
                zone,
            }
        }
        T_DURATION => Temporal::Duration {
            months: long(input)?,
            days: long(input)?,
            seconds: get_zigzag(input)?,
            nanos: fraction(input)?,
        },
        other => return Err(CodecError::UnknownTag(other)),
    })
}

fn get_value(input: &mut &[u8]) -> Result<Value, CodecError> {
    get_value_at(input, 0)
}

fn get_value_at(input: &mut &[u8], depth: usize) -> Result<Value, CodecError> {
    if depth > MAX_DEPTH {
        return Err(CodecError::TooDeep);
    }
    let (&tag, rest) = input.split_first().ok_or(CodecError::Truncated)?;
    *input = rest;
    Ok(match tag {
        T_NULL => Value::Null,
        T_FALSE => Value::Bool(false),
        T_TRUE => Value::Bool(true),
        T_INT => Value::Int(get_zigzag(input)?),
        T_FLOAT => {
            if input.len() < 8 {
                return Err(CodecError::Truncated);
            }
            let (head, rest) = input.split_at(8);
            *input = rest;
            Value::Float(f64::from_le_bytes(head.try_into().expect("length checked")))
        }
        T_STR => Value::Str(get_str(input)?),
        T_LIST => {
            let n = get_varint(input)?;
            let mut items = Vec::new();
            for _ in 0..n {
                items.push(get_value_at(input, depth + 1)?);
            }
            Value::List(items)
        }
        T_MAP => {
            let n = get_varint(input)?;
            let mut map = BTreeMap::new();
            for _ in 0..n {
                let k = get_str(input)?;
                map.insert(k, get_value_at(input, depth + 1)?);
            }
            Value::Map(map)
        }
        other => Value::Temporal(get_temporal(other, input)?),
    })
}

pub fn encode_row(row: &Row) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint(&mut out, u64::from(row.schema_version));
    put_varint(&mut out, u64::from(row.acl_set));
    put_varint(&mut out, row.columns.len() as u64);
    for (id, v) in &row.columns {
        put_varint(&mut out, u64::from(*id));
        put_value(&mut out, v);
    }
    put_varint(&mut out, row.extra.len() as u64);
    for (k, v) in &row.extra {
        put_str(&mut out, k);
        put_value(&mut out, v);
    }
    out
}

/// Whether a row holds a date, a time or a duration, at any depth.
pub fn row_has_temporal(bytes: &[u8]) -> Result<bool, CodecError> {
    let mut input = bytes;
    get_varint(&mut input)?;
    get_varint(&mut input)?;
    let mut found = false;
    for _ in 0..get_varint(&mut input)? {
        get_varint(&mut input)?;
        found |= skip_value(&mut input, 0)?;
    }
    for _ in 0..get_varint(&mut input)? {
        let len = get_varint(&mut input)? as usize;
        input = input.get(len..).ok_or(CodecError::Truncated)?;
        found |= skip_value(&mut input, 0)?;
    }
    Ok(found)
}

/// Skip one encoded value without allocating; returns whether it holds a temporal one.
fn skip_value(input: &mut &[u8], depth: usize) -> Result<bool, CodecError> {
    if depth > MAX_DEPTH {
        return Err(CodecError::TooDeep);
    }
    let (&tag, rest) = input.split_first().ok_or(CodecError::Truncated)?;
    *input = rest;
    let skip = |n: usize, input: &mut &[u8]| -> Result<(), CodecError> {
        if input.len() < n {
            return Err(CodecError::Truncated);
        }
        *input = &input[n..];
        Ok(())
    };
    let mut temporal = false;
    match tag {
        T_NULL | T_FALSE | T_TRUE => {}
        T_INT => {
            get_varint(input)?;
        }
        T_FLOAT => skip(8, input)?,
        T_STR => {
            let len = get_varint(input)? as usize;
            skip(len, input)?;
        }
        T_LIST => {
            for _ in 0..get_varint(input)? {
                temporal |= skip_value(input, depth + 1)?;
            }
        }
        T_MAP => {
            for _ in 0..get_varint(input)? {
                let len = get_varint(input)? as usize;
                skip(len, input)?;
                temporal |= skip_value(input, depth + 1)?;
            }
        }
        other => {
            temporal = true;
            for _ in 0..temporal_varints(other).ok_or(CodecError::UnknownTag(other))? {
                get_varint(input)?;
            }
            if other == T_ZONED_DATETIME {
                let len = get_varint(input)? as usize;
                skip(len, input)?;
            }
        }
    }
    Ok(temporal)
}

/// Decode one property of an encoded row: the `extra` entry named `name`
/// wins over column `column`, matching the full decode's precedence.
/// Returns `None` when the row holds neither.
pub fn decode_row_field(
    bytes: &[u8],
    column: Option<u16>,
    name: &str,
) -> Result<Option<Value>, CodecError> {
    let mut input = bytes;
    get_varint(&mut input)?;
    get_varint(&mut input)?;
    let mut found = None;
    for _ in 0..get_varint(&mut input)? {
        let id = get_varint(&mut input)? as u16;
        if Some(id) == column {
            found = Some(get_value(&mut input)?);
        } else {
            skip_value(&mut input, 0)?;
        }
    }
    for _ in 0..get_varint(&mut input)? {
        let len = get_varint(&mut input)? as usize;
        if input.len() < len {
            return Err(CodecError::Truncated);
        }
        let (key, rest) = input.split_at(len);
        input = rest;
        if key == name.as_bytes() {
            return Ok(Some(get_value(&mut input)?));
        }
        skip_value(&mut input, 0)?;
    }
    Ok(found)
}

/// Nonallocating admission estimate for the values decoded by `decode_row_field`.
/// Include matching columns as well as the overriding extra value: both can be
/// alive while the decoder evaluates the replacement. Unrelated fields are skipped.
pub fn estimate_row_field_allocation(
    bytes: &[u8],
    column: Option<u16>,
    name: &str,
) -> Result<Option<usize>, CodecError> {
    let mut input = bytes;
    get_varint(&mut input)?;
    get_varint(&mut input)?;
    let mut found = false;
    let mut total = 0usize;
    for _ in 0..get_varint(&mut input)? {
        let id = get_varint(&mut input)? as u16;
        if Some(id) == column {
            found = true;
            estimate_add(&mut total, std::mem::size_of::<Value>())?;
            estimate_value(&mut input, 0, &mut total)?;
        } else {
            skip_value(&mut input, 0)?;
        }
    }
    for _ in 0..get_varint(&mut input)? {
        let len = get_varint(&mut input)? as usize;
        if input.len() < len {
            return Err(CodecError::Truncated);
        }
        let (key, rest) = input.split_at(len);
        input = rest;
        if key == name.as_bytes() {
            estimate_add(&mut total, std::mem::size_of::<Value>())?;
            estimate_value(&mut input, 0, &mut total)?;
            return Ok(Some(total));
        }
        skip_value(&mut input, 0)?;
    }
    Ok(found.then_some(total))
}

/// One pass over a row that finds a field, prices its decoding and remembers
/// where its values start, so `estimate_row_field_allocation` followed by
/// `decode_row_field` (two passes over the same bytes) costs one pass plus the
/// decode. The estimate is the same number the two-call form gives.
pub struct LocatedField<'a> {
    /// `estimate_row_field_allocation`'s answer for the same arguments.
    pub estimate: Option<usize>,
    column: Option<&'a [u8]>,
    extra: Option<&'a [u8]>,
}

pub fn locate_row_field<'a>(
    bytes: &'a [u8],
    column: Option<u16>,
    name: &str,
) -> Result<LocatedField<'a>, CodecError> {
    let mut input = bytes;
    get_varint(&mut input)?;
    get_varint(&mut input)?;
    let mut found = None;
    let mut total = 0usize;
    for _ in 0..get_varint(&mut input)? {
        let id = get_varint(&mut input)? as u16;
        if Some(id) == column {
            found = Some(input);
            estimate_add(&mut total, std::mem::size_of::<Value>())?;
            estimate_value(&mut input, 0, &mut total)?;
        } else {
            skip_value(&mut input, 0)?;
        }
    }
    for _ in 0..get_varint(&mut input)? {
        let len = get_varint(&mut input)? as usize;
        if input.len() < len {
            return Err(CodecError::Truncated);
        }
        let (key, rest) = input.split_at(len);
        input = rest;
        if key == name.as_bytes() {
            let start = input;
            estimate_add(&mut total, std::mem::size_of::<Value>())?;
            estimate_value(&mut input, 0, &mut total)?;
            return Ok(LocatedField {
                estimate: Some(total),
                column: found,
                extra: Some(start),
            });
        }
        skip_value(&mut input, 0)?;
    }
    Ok(LocatedField {
        estimate: found.map(|_| total),
        column: found,
        extra: None,
    })
}

impl LocatedField<'_> {
    /// Whether the declared or the extra property holds something other than null.
    pub fn has_value(&self) -> bool {
        [self.column, self.extra]
            .into_iter()
            .flatten()
            .any(|start| start.first() != Some(&T_NULL))
    }

    /// What `decode_row_field` returns for the same arguments.
    pub fn decode(&self) -> Result<Option<Value>, CodecError> {
        let column = match self.column {
            Some(mut start) => Some(get_value(&mut start)?),
            None => None,
        };
        match self.extra {
            Some(mut start) => Ok(Some(get_value(&mut start)?)),
            None => Ok(column),
        }
    }
}

pub fn decode_row(bytes: &[u8]) -> Result<Row, CodecError> {
    let mut input = bytes;
    let schema_version = get_varint(&mut input)? as u32;
    let acl_set = get_varint(&mut input)? as u32;
    let mut columns = BTreeMap::new();
    for _ in 0..get_varint(&mut input)? {
        let id = get_varint(&mut input)? as u16;
        columns.insert(id, get_value(&mut input)?);
    }
    let mut extra = BTreeMap::new();
    for _ in 0..get_varint(&mut input)? {
        let k = get_str(&mut input)?;
        extra.insert(k, get_value(&mut input)?);
    }
    Ok(Row {
        schema_version,
        acl_set,
        columns,
        extra,
    })
}

fn estimate_add(total: &mut usize, bytes: usize) -> Result<(), CodecError> {
    *total = total
        .checked_add(bytes)
        .ok_or(CodecError::AllocationOverflow)?;
    Ok(())
}
fn estimate_take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], CodecError> {
    if input.len() < len {
        return Err(CodecError::Truncated);
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}
fn estimate_string(input: &mut &[u8], total: &mut usize) -> Result<(), CodecError> {
    let len = usize::try_from(get_varint(input)?).map_err(|_| CodecError::AllocationOverflow)?;
    let raw = estimate_take(input, len)?;
    std::str::from_utf8(raw).map_err(|_| CodecError::BadUtf8)?;
    estimate_add(total, len)
}
fn estimate_count(input: &mut &[u8], minimum: usize) -> Result<usize, CodecError> {
    let count = usize::try_from(get_varint(input)?).map_err(|_| CodecError::AllocationOverflow)?;
    if count
        .checked_mul(minimum)
        .is_none_or(|bytes| bytes > input.len())
    {
        return Err(CodecError::Truncated);
    }
    Ok(count)
}
fn estimate_map(total: &mut usize, count: usize) -> Result<(), CodecError> {
    if count != 0 {
        estimate_add(total, 1024)?;
        estimate_add(
            total,
            count
                .checked_mul(256)
                .ok_or(CodecError::AllocationOverflow)?,
        )?;
    }
    Ok(())
}
fn estimate_value(input: &mut &[u8], depth: usize, total: &mut usize) -> Result<(), CodecError> {
    if depth > MAX_DEPTH {
        return Err(CodecError::TooDeep);
    }
    let tag = estimate_take(input, 1)?[0];
    match tag {
        T_NULL | T_FALSE | T_TRUE => {}
        T_INT => {
            get_varint(input)?;
        }
        T_FLOAT => {
            estimate_take(input, 8)?;
        }
        T_STR => estimate_string(input, total)?,
        T_LIST => {
            let count = estimate_count(input, 1)?;
            if count != 0 {
                let slots = count
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(4))
                    .ok_or(CodecError::AllocationOverflow)?;
                estimate_add(
                    total,
                    slots
                        .checked_mul(std::mem::size_of::<Value>())
                        .ok_or(CodecError::AllocationOverflow)?,
                )?;
            }
            for _ in 0..count {
                estimate_value(input, depth + 1, total)?;
            }
        }
        T_MAP => {
            let count = estimate_count(input, 2)?;
            estimate_map(total, count)?;
            for _ in 0..count {
                estimate_string(input, total)?;
                estimate_value(input, depth + 1, total)?;
            }
        }
        // They live inside the `Value`; the name of a zone is one of a static table.
        other => {
            for _ in 0..temporal_varints(other).ok_or(CodecError::UnknownTag(other))? {
                get_varint(input)?;
            }
            if other == T_ZONED_DATETIME {
                estimate_string(input, total)?;
            }
        }
    }
    Ok(())
}

/// Nonallocating preflight of owned decoded Row storage. Strings, list growth
/// and conservative BTreeMap backing storage are charged using checked sums.
/// Input bytes, allocator metadata/reallocation peaks and later clones are excluded.
/// Like decode_row, trailing bytes after a complete row are ignored.
pub fn estimate_row_allocation(bytes: &[u8]) -> Result<usize, CodecError> {
    let mut input = bytes;
    let mut total = std::mem::size_of::<Row>();
    get_varint(&mut input)?;
    get_varint(&mut input)?;
    let columns = estimate_count(&mut input, 2)?;
    estimate_map(&mut total, columns)?;
    for _ in 0..columns {
        get_varint(&mut input)?;
        estimate_value(&mut input, 0, &mut total)?;
    }
    let extra = estimate_count(&mut input, 2)?;
    estimate_map(&mut total, extra)?;
    for _ in 0..extra {
        estimate_string(&mut input, &mut total)?;
        estimate_value(&mut input, 0, &mut total)?;
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    /// The one-pass lookup answers exactly what the two-call form answers:
    /// estimate, value and errors, for present, absent, overridden and
    /// truncated fields.
    #[test]
    fn located_field_matches_estimate_then_decode() {
        use super::*;
        let mut row = Row::default();
        row.columns.insert(1, Value::Int(7));
        row.columns.insert(2, Value::Str("a".repeat(300)));
        row.columns
            .insert(3, Value::List(vec![Value::Float(1.5), Value::Null]));
        row.columns.insert(4, Value::Bool(true));
        row.extra.insert("x".into(), Value::Str("over".into()));
        row.extra.insert(
            "y".into(),
            Value::Map(BTreeMap::from([("k".into(), Value::Int(1))])),
        );
        row.extra.insert("z".into(), Value::Int(-4));
        let bytes = encode_row(&row);
        let mut inputs: Vec<Vec<u8>> = vec![bytes.clone()];
        for cut in 0..bytes.len() {
            inputs.push(bytes[..cut].to_vec());
        }
        for input in &inputs {
            for column in [None, Some(1), Some(2), Some(3), Some(4), Some(9)] {
                for name in ["x", "y", "z", "q", "k"] {
                    let old = estimate_row_field_allocation(input, column, name)
                        .and_then(|e| Ok((e, decode_row_field(input, column, name)?)));
                    let new = locate_row_field(input, column, name)
                        .and_then(|l| Ok((l.estimate, l.decode()?)));
                    assert_eq!(old.is_ok(), new.is_ok(), "{input:?} {column:?} {name}");
                    if let (Ok(old), Ok(new)) = (old, new) {
                        assert_eq!(old, new);
                    }
                }
            }
        }
    }

    #[test]
    fn field_admission_estimates_only_decoded_values_and_override_overlap() {
        use super::*;
        let mut row = Row::default();
        row.columns.insert(1, Value::Int(7));
        row.columns.insert(2, Value::Str("a".repeat(10_000)));
        row.extra
            .insert("chosen".into(), Value::Str("b".repeat(20_000)));
        row.extra
            .insert("unrelated".into(), Value::Str("x".repeat(1_000_000)));
        let bytes = encode_row(&row);
        assert!(
            estimate_row_field_allocation(&bytes, Some(1), "small")
                .unwrap()
                .unwrap()
                < 1024
        );
        assert!(
            estimate_row_field_allocation(&bytes, Some(2), "chosen")
                .unwrap()
                .unwrap()
                >= 30_000
        );
        assert_eq!(
            estimate_row_field_allocation(&bytes, None, "missing").unwrap(),
            None
        );
        assert_eq!(
            decode_row_field(&bytes, Some(2), "chosen").unwrap(),
            row.extra.get("chosen").cloned()
        );
        let nested = Row {
            extra: BTreeMap::from([("list".into(), Value::List(vec![Value::Null; 1024]))]),
            ..Row::default()
        };
        let estimate = estimate_row_field_allocation(&encode_row(&nested), None, "list")
            .unwrap()
            .unwrap();
        assert!(estimate >= 1024 * std::mem::size_of::<Value>());
    }

    #[test]
    fn field_admission_preserves_decoder_errors_and_early_return() {
        use super::*;
        let row = Row {
            extra: BTreeMap::from([("field".into(), Value::Str("abc".into()))]),
            ..Row::default()
        };
        let mut truncated = encode_row(&row);
        truncated.pop();
        let unknown = vec![0, 0, 1, 7, 255, 0];
        let mut deep = vec![0, 0, 1, 7];
        for _ in 0..MAX_DEPTH + 2 {
            deep.extend_from_slice(&[T_LIST, 1]);
        }
        deep.extend_from_slice(&[T_NULL, 0]);
        for (bytes, column, name) in [
            (&truncated, None, "field"),
            (&unknown, Some(7), "field"),
            (&deep, Some(7), "field"),
        ] {
            assert_eq!(
                estimate_row_field_allocation(bytes, column, name).unwrap_err(),
                decode_row_field(bytes, column, name).unwrap_err()
            );
        }
        let mut duplicate = vec![0, 0, 2];
        put_varint(&mut duplicate, 7);
        put_value(&mut duplicate, &Value::Str("a".repeat(100)));
        put_varint(&mut duplicate, 7);
        put_value(&mut duplicate, &Value::Str("b".repeat(200)));
        put_varint(&mut duplicate, 0);
        assert!(
            estimate_row_field_allocation(&duplicate, Some(7), "field")
                .unwrap()
                .unwrap()
                >= 300
        );
        assert_eq!(
            decode_row_field(&duplicate, Some(7), "field").unwrap(),
            Some(Value::Str("b".repeat(200)))
        );
        let mut early = vec![0, 0, 0, 2];
        put_str(&mut early, "field");
        put_value(&mut early, &Value::Str("ok".into()));
        early.push(255); // Corrupt next-extra suffix remains ignored after a match.
        assert!(estimate_row_field_allocation(&early, None, "field")
            .unwrap()
            .is_some());
        assert_eq!(
            decode_row_field(&early, None, "field").unwrap(),
            Some(Value::Str("ok".into()))
        );
    }

    #[test]
    fn single_field_decode_matches_the_full_decode() {
        let mut row = super::Row::default();
        row.columns.insert(
            3,
            Value::List(vec![Value::Str("x".into()), Value::Map(Default::default())]),
        );
        row.columns.insert(7, Value::Int(-9));
        row.extra
            .insert("name".into(), Value::Str("extra wins".into()));
        row.extra.insert("f".into(), Value::Float(1.5));
        let bytes = super::encode_row(&row);
        assert_eq!(
            super::decode_row_field(&bytes, Some(7), "seven").unwrap(),
            Some(Value::Int(-9))
        );
        assert_eq!(
            super::decode_row_field(&bytes, Some(3), "name").unwrap(),
            Some(Value::Str("extra wins".into()))
        );
        assert_eq!(
            super::decode_row_field(&bytes, None, "f").unwrap(),
            Some(Value::Float(1.5))
        );
        assert_eq!(
            super::decode_row_field(&bytes, Some(9), "missing").unwrap(),
            None
        );
        assert!(super::decode_row_field(&bytes[..bytes.len() - 3], None, "name").is_err());
    }

    use super::*;
    use proptest::prelude::*;

    fn arb_temporal() -> impl Strategy<Value = Temporal> {
        let nanos = 0..1_000_000_000u32;
        let offset = -64_800..=64_800i32;
        // Every year there is, with a day to spare for the offset.
        let seconds = -31_557_014_135_510_400..=31_556_889_832_608_000i64;
        prop_oneof![
            (-365_243_219_162..=365_241_780_471i64).prop_map(Temporal::Date),
            (0..DAY).prop_map(Temporal::LocalTime),
            (0..DAY, offset.clone()).prop_map(|(nanos, offset)| Temporal::Time { nanos, offset }),
            (seconds.clone(), nanos.clone())
                .prop_map(|(seconds, nanos)| Temporal::LocalDateTime { seconds, nanos }),
            (seconds.clone(), nanos.clone(), offset).prop_map(|(seconds, nanos, offset)| {
                Temporal::DateTime {
                    seconds,
                    nanos,
                    offset,
                    zone: None,
                }
            }),
            (seconds, nanos.clone(), 1..590u16).prop_map(|(seconds, nanos, zone)| {
                let zone = Zone::from_id(zone).unwrap();
                Temporal::DateTime {
                    seconds,
                    nanos,
                    offset: zone.offset_at(seconds).unwrap(),
                    zone: Some(zone),
                }
            }),
            (-LONGEST..=LONGEST, -LONGEST..=LONGEST, any::<i64>(), nanos).prop_map(
                |(months, days, seconds, nanos)| Temporal::Duration {
                    months,
                    days,
                    seconds,
                    nanos,
                }
            ),
        ]
    }

    /// The bytes on disk are a contract: a change here breaks every store that has one.
    #[test]
    fn temporal_values_have_fixed_bytes() {
        let read = |kind, text| crate::temporal::parse(kind, text).unwrap();
        use crate::temporal::{parse_duration, Kind};
        for (value, bytes) in [
            (read(Kind::Date, "1970-01-01"), vec![8, 0]),
            (read(Kind::Date, "1969-12-31"), vec![8, 1]),
            (read(Kind::Date, "2026-12-23"), vec![8, 0x94, 0xc5, 0x02]),
            (
                read(Kind::Date, "-999999999-01-01"),
                vec![8, 0xb3, 0xf3, 0x89, 0xa3, 0xa1, 0x15],
            ),
            (read(Kind::LocalTime, "00:00:00.000000001"), vec![9, 2]),
            (
                read(Kind::Time, "00:00:00.000000001-00:01"),
                vec![10, 2, 119],
            ),
            (
                read(Kind::LocalDateTime, "1970-01-01T00:00:01.000000003"),
                vec![11, 2, 3],
            ),
            (
                read(Kind::DateTime, "1970-01-01T00:01:01.000000003+00:01"),
                vec![12, 2, 3, 120],
            ),
            (
                read(Kind::DateTime, "1970-01-01T01:00:01[Europe/Rome]"),
                [&[13, 2, 0, 0xa0, 0x38, 11], b"Europe/Rome".as_slice()].concat(),
            ),
            (
                parse_duration("P1M-1DT2.000000003S").unwrap(),
                vec![14, 2, 1, 4, 3],
            ),
        ] {
            let mut out = Vec::new();
            put_value(&mut out, &Value::Temporal(value));
            assert_eq!(out, bytes, "{value}");
            assert_eq!(
                get_value(&mut out.as_slice()),
                Ok(Value::Temporal(value)),
                "{value}"
            );
        }
    }

    #[test]
    fn a_zone_of_another_release_reads_with_its_name_and_offset() {
        // 2026-06-01T12:00:00+05:30 in a zone the bundled database lacks.
        let mut value = vec![T_ZONED_DATETIME];
        put_zigzag(&mut value, 1_780_295_400);
        put_varint(&mut value, 0);
        put_zigzag(&mut value, 19_800);
        put_str(&mut value, "Mars/Olympus");
        let row = [&[1, 0, 1, 0], value.as_slice(), &[0]].concat();
        let read = decode_row(&row).unwrap();
        assert_eq!(encode_row(&read), row, "written back as it was");
        assert!(estimate_row_allocation(&row).is_ok());
        assert!(row_has_temporal(&row).unwrap());
        let Value::Temporal(t) = &read.columns[&0] else {
            panic!()
        };
        assert_eq!(t.to_string(), "2026-06-01T12:00:00+05:30[Mars/Olympus]");
        assert_eq!(t.component("hour"), Some(Value::Int(12)));
        assert_eq!(decode_row(&row).unwrap(), read, "equal to itself");
        // Adding needs the rules of the zone.
        let day = crate::temporal::parse_duration("P1D").unwrap();
        let error = t.plus(&day, 1).unwrap().unwrap_err();
        assert!(error.contains("Mars/Olympus"), "{error}");
        // An offset the zone no longer has is worked out again; the instant stays.
        let mut old = vec![T_ZONED_DATETIME];
        put_zigzag(&mut old, 1_780_295_400);
        put_varint(&mut old, 0);
        put_zigzag(&mut old, 60);
        put_str(&mut old, "Europe/Paris");
        let Value::Temporal(t) = get_value(&mut old.as_slice()).unwrap() else {
            panic!()
        };
        assert_eq!(t.to_string(), "2026-06-01T08:30:00+02:00[Europe/Paris]");
    }

    #[test]
    fn a_temporal_value_that_cannot_be_is_an_error() {
        for (value, error) in [
            (vec![T_DATE], CodecError::Truncated),
            (vec![T_LOCAL_TIME, 1], CodecError::BadTemporal),
            (
                [&[T_DATE][..], &[0xff; 9], &[1]].concat(),
                CodecError::BadTemporal,
            ),
            (
                [&[T_LOCAL_DATETIME, 0][..], &[0xff, 0xff, 0xff, 0xff, 0x0f]].concat(),
                CodecError::BadTemporal,
            ),
            (vec![T_DURATION + 1, 0], CodecError::UnknownTag(15)),
        ] {
            assert_eq!(get_value(&mut value.as_slice()), Err(error), "{value:?}");
        }
    }

    fn arb_value() -> impl Strategy<Value = crate::value::Value> {
        let leaf = prop_oneof![
            Just(crate::value::Value::Null),
            any::<bool>().prop_map(crate::value::Value::Bool),
            any::<i64>().prop_map(crate::value::Value::Int),
            any::<f64>()
                .prop_filter("NaN never equals itself", |f| !f.is_nan())
                .prop_map(crate::value::Value::Float),
            ".{0,16}".prop_map(crate::value::Value::Str),
            arb_temporal().prop_map(Value::Temporal),
        ];
        leaf.prop_recursive(3, 32, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(crate::value::Value::List),
                prop::collection::btree_map(".{0,8}", inner, 0..4)
                    .prop_map(crate::value::Value::Map),
            ]
        })
    }

    #[test]
    fn empty_row_round_trips() {
        let row = Row::default();
        assert_eq!(decode_row(&encode_row(&row)).unwrap(), row);
    }

    #[test]
    fn unknown_tag_is_an_error() {
        // schema_version 1, acl_set 0, one column: id 0 with tag 99.
        let bytes = [1u8, 0, 1, 0, 99];
        assert_eq!(decode_row(&bytes), Err(CodecError::UnknownTag(99)));
    }

    #[test]
    fn truncated_row_is_an_error() {
        let mut row = Row::default();
        row.columns
            .insert(3, crate::value::Value::Str("hello".into()));
        let bytes = encode_row(&row);
        assert_eq!(
            decode_row(&bytes[..bytes.len() - 2]),
            Err(CodecError::Truncated)
        );
    }

    #[test]
    fn max_depth_64_nested_lists_round_trip() {
        // Build a row with 64 nested single-element lists ending in Null.
        let mut value = Value::Null;
        for _ in 0..MAX_DEPTH {
            value = Value::List(vec![value]);
        }
        let mut row = Row::default();
        row.columns.insert(0, value);
        let encoded = encode_row(&row);
        let decoded = decode_row(&encoded);
        assert!(decoded.is_ok(), "64-level nesting should succeed");
        assert_eq!(decoded.unwrap(), row);
    }

    #[test]
    fn depth_65_returns_too_deep() {
        // Build a row with 65 nested single-element lists ending in Null.
        let mut value = Value::Null;
        for _ in 0..=MAX_DEPTH {
            value = Value::List(vec![value]);
        }
        let mut row = Row::default();
        row.columns.insert(0, value);
        let encoded = encode_row(&row);
        let decoded = decode_row(&encoded);
        assert_eq!(decoded, Err(CodecError::TooDeep));
    }

    #[test]
    fn extreme_nesting_100k_levels_does_not_crash() {
        // Build bytes for a row with 100,000 nested single-element lists.
        // Manually construct: schema_version=1, acl_set=0, 1 column (id=0),
        // then 100,000 nested single-element lists all containing Null.
        // Each list: tag(1 byte) + count(1 byte, value 1) + element.
        // We don't recursively construct the Value; we craft the bytes directly.
        let mut bytes = Vec::new();
        put_varint(&mut bytes, 1u64); // schema_version = 1
        put_varint(&mut bytes, 0u64); // acl_set = 0
        put_varint(&mut bytes, 1u64); // 1 column
        put_varint(&mut bytes, 0u64); // column id = 0

        // Manually write 100,000 nested list tags + counts
        for _ in 0..100_000 {
            bytes.push(6u8); // T_LIST tag
            bytes.push(1u8); // list has 1 element (encoded as varint = 0x01)
        }
        bytes.push(0u8); // T_NULL (innermost value)
        put_varint(&mut bytes, 0u64); // 0 extra fields

        let result = decode_row(&bytes);
        // Must not panic; must return TooDeep, never stack overflow crash.
        assert_eq!(result, Err(CodecError::TooDeep));
    }

    #[test]
    fn invalid_utf8_in_string_returns_bad_utf8() {
        // Manually construct a row with a string containing invalid UTF-8.
        // Tag 5 (T_STR), varint length 2, then 0xFF 0xFE (invalid UTF-8).
        let mut bytes = Vec::new();
        put_varint(&mut bytes, 1u64); // schema_version = 1
        put_varint(&mut bytes, 0u64); // acl_set = 0
        put_varint(&mut bytes, 1u64); // 1 column
        put_varint(&mut bytes, 0u64); // column id = 0
        bytes.push(5u8); // T_STR tag
        put_varint(&mut bytes, 2u64); // string length = 2
        bytes.extend_from_slice(&[0xFF, 0xFE]); // invalid UTF-8
        put_varint(&mut bytes, 0u64); // 0 extra fields

        let result = decode_row(&bytes);
        assert_eq!(result, Err(CodecError::BadUtf8));
    }

    #[test]
    fn varint_11_continuation_bytes_returns_overflow() {
        // Manually construct a row with an 11-byte varint (overflow).
        // Tag 3 (T_INT), then 11 continuation bytes (0x80 repeated, then 0x01).
        let mut bytes = Vec::new();
        put_varint(&mut bytes, 1u64); // schema_version = 1
        put_varint(&mut bytes, 0u64); // acl_set = 0
        put_varint(&mut bytes, 1u64); // 1 column
        put_varint(&mut bytes, 0u64); // column id = 0
        bytes.push(3u8); // T_INT tag
        bytes.extend_from_slice(&[0x80u8; 11]); // 11 continuation bytes
        put_varint(&mut bytes, 0u64); // 0 extra fields

        let result = decode_row(&bytes);
        assert_eq!(result, Err(CodecError::VarintOverflow));
    }

    proptest! {
        #[test]
        fn rows_round_trip(
            schema_version: u32,
            acl_set: u32,
            columns in prop::collection::btree_map(any::<u16>(), arb_value(), 0..8),
            extra in prop::collection::btree_map(".{0,8}", arb_value(), 0..4),
        ) {
            let row = Row { schema_version, acl_set, columns, extra };
            let bytes = encode_row(&row);
            let temporal = row.columns.values().chain(row.extra.values()).any(|v| v.temporal().is_some());
            prop_assert_eq!(row_has_temporal(&bytes).unwrap(), temporal);
            prop_assert_eq!(decode_row(&bytes).unwrap(), row);
        }
    }
    #[test]
    fn allocation_preflight_covers_null_lists_nested_singletons_maps_and_long_strings() {
        let mut row = Row::default();
        row.extra
            .insert("values".into(), Value::List(vec![Value::Null; 4097]));
        let bytes = encode_row(&row);
        let estimate = estimate_row_allocation(&bytes).unwrap();
        assert!(estimate > bytes.len() * 4);
        let decoded = decode_row(&bytes).unwrap();
        let Value::List(items) = &decoded.extra["values"] else {
            panic!()
        };
        assert!(estimate >= items.capacity() * std::mem::size_of::<Value>());
        let mut nested = Value::Str("x".repeat(200_000));
        for _ in 0..64 {
            nested = Value::List(vec![nested]);
        }
        row.extra.insert("nested".into(), nested);
        row.columns
            .insert(1, Value::Map(BTreeMap::from([("key".into(), Value::Null)])));
        assert!(estimate_row_allocation(&encode_row(&row)).unwrap() > 200_000 + estimate);
        assert!(
            estimate_row_allocation(&encode_row(&Row::default())).unwrap()
                >= std::mem::size_of::<Row>()
        );
    }
    #[test]
    fn allocation_preflight_matches_decoder_errors_without_allocating_announced_storage() {
        for bytes in [
            vec![1, 0, 1, 0, 99],
            vec![1, 0, 1, 0, 5, 1, 255],
            vec![
                1, 0, 1, 0, 6, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1,
            ],
        ] {
            assert_eq!(
                estimate_row_allocation(&bytes).unwrap_err(),
                decode_row(&bytes).unwrap_err()
            );
        }
        let mut bytes = vec![1, 0, 1, 0];
        for _ in 0..65 {
            bytes.extend([T_LIST, 1]);
        }
        bytes.extend([T_NULL, 0]);
        assert_eq!(estimate_row_allocation(&bytes), Err(CodecError::TooDeep));
    }
    fn decoded_value_backing(value: &Value) -> usize {
        match value {
            Value::Str(value) => value.capacity(),
            Value::List(items) => {
                items.capacity() * std::mem::size_of::<Value>()
                    + items.iter().map(decoded_value_backing).sum::<usize>()
            }
            Value::Map(items) => {
                items.len() * std::mem::size_of::<(String, Value)>()
                    + items
                        .iter()
                        .map(|(key, value)| key.capacity() + decoded_value_backing(value))
                        .sum::<usize>()
            }
            _ => 0,
        }
    }
    proptest! {
        #[test]
        fn allocation_preflight_covers_decoded_recursive_value_backing(value in arb_value()) {
            let row=Row{extra:BTreeMap::from([("value".into(),value)]),..Row::default()};
            let bytes=encode_row(&row);let decoded=decode_row(&bytes).unwrap();
            let estimate=estimate_row_allocation(&bytes).unwrap();
            let lower_bound=std::mem::size_of::<Row>()+decoded.extra.iter().map(|(key,value)|key.capacity()+decoded_value_backing(value)).sum::<usize>();
            prop_assert!(estimate>=lower_bound);
        }
    }
}
