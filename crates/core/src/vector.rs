//! Dense vectors: what a vector index accepts, Neo4j's scores, the distances, and the one-byte-per-dimension code the index scans.
//!
//! A code only ranks candidates. The scores a query returns are computed from
//! the stored property, so quantization never changes a score.
//! See docs/design/2026-12-23-vector-index.md.

use crate::value::Value;
use serde::{Deserialize, Serialize};

/// Neo4j's limit too.
pub const MAX_DIMENSIONS: usize = 4096;
pub const MAX_INDEXES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Similarity {
    Cosine,
    Euclidean,
}

impl Similarity {
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::Cosine, Self::Euclidean]
            .into_iter()
            .find(|s| s.name().eq_ignore_ascii_case(name))
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Cosine => "COSINE",
            Self::Euclidean => "EUCLIDEAN",
        }
    }

    /// Whether `v` can be indexed or searched for: its squared length is finite in 32
    /// bits, and for cosine it is not zero, which has no direction.
    pub fn accepts(self, v: &[f32]) -> bool {
        let norm2 = norm2(v);
        (norm2 as f32).is_finite() && (self == Self::Euclidean || norm2 > 0.0)
    }

    /// Neo4j's score in `0..=1`: `(1 + cos) / 2`, or `1 / (1 + d^2)`.
    pub fn score(self, a: &[f32], b: &[f32]) -> f64 {
        match self {
            Self::Cosine => (1.0 + cosine(a, b)) / 2.0,
            Self::Euclidean => 1.0 / (1.0 + distance2(a, b)),
        }
    }

    /// What orders the neighbours, nearest first: `1 - cos`, or the squared Euclidean distance.
    pub fn distance(self, a: &[f32], b: &[f32]) -> f64 {
        match self {
            Self::Cosine => 1.0 - cosine(a, b),
            Self::Euclidean => distance2(a, b),
        }
    }
}

fn norm2(v: &[f32]) -> f64 {
    v.iter().map(|&x| f64::from(x) * f64::from(x)).sum()
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a
        .iter()
        .zip(b)
        .map(|(&x, &y)| f64::from(x) * f64::from(y))
        .sum();
    (dot / (norm2(a) * norm2(b)).sqrt()).clamp(-1.0, 1.0)
}

fn distance2(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| (f64::from(x) - f64::from(y)).powi(2))
        .sum()
}

/// One coordinate; `None` unless it is a number that is finite in 32 bits.
pub fn coordinate(x: f64) -> Option<f32> {
    let x = x as f32;
    x.is_finite().then_some(x)
}

/// The vector a stored property holds: a list of `dimensions` numbers.
pub fn coordinates(value: &Value, dimensions: usize) -> Option<Vec<f32>> {
    let Value::List(items) = value else {
        return None;
    };
    if items.len() != dimensions {
        return None;
    }
    items
        .iter()
        .map(|item| match item {
            Value::Int(n) => coordinate(*n as f64),
            Value::Float(x) => coordinate(*x),
            _ => None,
        })
        .collect()
}

/// Bytes before the codes: the scale and the squared norm, little-endian `f32`.
const HEADER: usize = 8;

/// Bytes of one stored code.
pub const fn code_bytes(dimensions: usize) -> usize {
    HEADER + dimensions
}

/// `v` (its direction only, for cosine) as signed bytes: coordinate = byte * scale.
fn quantize(similarity: Similarity, v: &[f32]) -> (f32, f32, Vec<i8>) {
    let norm2 = norm2(v);
    let unit = match similarity {
        Similarity::Cosine => 1.0 / norm2.sqrt(),
        Similarity::Euclidean => 1.0,
    };
    let largest = v.iter().fold(0.0f32, |m, x| m.max(x.abs()));
    let step = f64::from(largest) / 127.0;
    let inverse = if step > 0.0 { 1.0 / step } else { 0.0 };
    let codes = v
        .iter()
        .map(|&x| (f64::from(x) * inverse).round() as i8)
        .collect();
    let norm2 = match similarity {
        // Every direction has the same length, so it does not rank.
        Similarity::Cosine => 0.0,
        Similarity::Euclidean => norm2 as f32,
    };
    ((step * unit) as f32, norm2, codes)
}

/// The index entry of `v`.
pub fn encode(similarity: Similarity, v: &[f32]) -> Vec<u8> {
    let (scale, norm2, codes) = quantize(similarity, v);
    let mut out = Vec::with_capacity(code_bytes(v.len()));
    out.extend(scale.to_le_bytes());
    out.extend(norm2.to_le_bytes());
    out.extend(codes.iter().map(|&c| c as u8));
    out
}

/// A query vector ready to be compared with stored codes.
pub struct Probe {
    scale: f32,
    codes: Vec<i8>,
    dot: Dot,
}

impl Probe {
    pub fn new(similarity: Similarity, v: &[f32]) -> Self {
        let (scale, _, codes) = quantize(similarity, v);
        Self {
            scale,
            codes,
            dot: dot_kernel(),
        }
    }

    /// Higher is nearer: `2ab - b^2`, which orders like cosine and like minus
    /// the squared distance. `None` for an entry of another size.
    pub fn estimate(&self, entry: &[u8]) -> Option<f32> {
        if entry.len() != code_bytes(self.codes.len()) {
            return None;
        }
        let (header, codes) = entry.split_at(HEADER);
        let scale = f32::from_le_bytes(header[..4].try_into().ok()?);
        let norm2 = f32::from_le_bytes(header[4..].try_into().ok()?);
        let dot = (self.dot)(&self.codes, codes);
        let product = f64::from(self.scale) * f64::from(scale) * f64::from(dot);
        Some((2.0 * product - f64::from(norm2)) as f32)
    }
}

type Dot = fn(&[i8], &[u8]) -> i32;

/// The stored bytes are signed codes. 4096 products of 127 * 127 fit in 27 bits.
#[inline(always)]
fn dot_plain(a: &[i8], b: &[u8]) -> i32 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| i32::from(x) * i32::from(y as i8))
        .sum()
}

/// The same loop, compiled for the widest instructions this processor has.
fn dot_kernel() -> Dot {
    #[cfg(target_arch = "x86_64")]
    {
        #[target_feature(enable = "avx2")]
        fn avx2(a: &[i8], b: &[u8]) -> i32 {
            dot_plain(a, b)
        }
        if std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: the processor has AVX2, checked just above.
            return |a, b| unsafe { avx2(a, b) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        #[target_feature(enable = "dotprod")]
        fn dotprod(a: &[i8], b: &[u8]) -> i32 {
            dot_plain(a, b)
        }
        if std::arch::is_aarch64_feature_detected!("dotprod") {
            // SAFETY: the processor has the dot-product instructions, checked just above.
            return |a, b| unsafe { dotprod(a, b) };
        }
    }
    dot_plain
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wave(seed: u32, dimensions: usize) -> Vec<f32> {
        (0..dimensions as u32)
            .map(|i| {
                let x = (seed.wrapping_mul(31) ^ i).wrapping_mul(2_654_435_769);
                (x >> 8) as f32 / (1 << 23) as f32 - 1.0
            })
            .collect()
    }

    #[test]
    fn scores_are_neo4js_and_distances_order_alike() {
        let (a, b) = ([3.0, 0.0], [0.0, 4.0]);
        assert_eq!(Similarity::Cosine.score(&a, &a), 1.0);
        assert_eq!(Similarity::Cosine.score(&a, &b), 0.5);
        assert_eq!(Similarity::Cosine.score(&a, &[-1.0, 0.0]), 0.0);
        assert_eq!(Similarity::Euclidean.score(&a, &b), 1.0 / 26.0);
        assert_eq!(Similarity::Cosine.distance(&a, &b), 1.0);
        assert_eq!(Similarity::Euclidean.distance(&a, &b), 25.0);
    }

    #[test]
    fn the_wide_kernel_equals_the_plain_loop() {
        let kernel = dot_kernel();
        for n in [0, 1, 7, 15, 16, 17, 31, 33, 64, 100, 768, MAX_DIMENSIONS] {
            let a: Vec<i8> = (0..n).map(|i| (i * 37 % 255) as u8 as i8).collect();
            let b: Vec<u8> = (0..n).map(|i| (i * 91 % 256) as u8).collect();
            let expected: i64 = a
                .iter()
                .zip(&b)
                .map(|(&x, &y)| i64::from(x) * i64::from(y as i8))
                .sum();
            assert_eq!(i64::from(kernel(&a, &b)), expected, "{n}");
        }
        let extreme = kernel(&[-128; MAX_DIMENSIONS], &[0x80; MAX_DIMENSIONS]);
        assert_eq!(extreme, 128 * 128 * MAX_DIMENSIONS as i32);
    }

    #[test]
    fn estimates_are_close_to_the_exact_values() {
        let q = wave(1, 768);
        for seed in 2..40 {
            let v = wave(seed, 768);
            let estimate = |s| f64::from(Probe::new(s, &q).estimate(&encode(s, &v)).unwrap());
            let cos = cosine(&q, &v);
            assert!((estimate(Similarity::Cosine) / 2.0 - cos).abs() < 2e-3);
            let d2 = norm2(&q) - estimate(Similarity::Euclidean);
            assert!((d2 - distance2(&q, &v)).abs() < 1.0);
        }
    }

    #[test]
    fn only_finite_vectors_of_the_right_size_are_indexed() {
        let list = |items: &[f64]| Value::List(items.iter().map(|&x| Value::Float(x)).collect());
        assert_eq!(coordinates(&list(&[1.0, 2.0]), 2), Some(vec![1.0, 2.0]));
        assert_eq!(
            coordinates(&Value::List(vec![Value::Int(1), Value::Float(0.5)]), 2),
            Some(vec![1.0, 0.5])
        );
        for bad in [
            list(&[1.0]),
            list(&[1.0, 2.0, 3.0]),
            list(&[1.0, f64::NAN]),
            list(&[1.0, 1e300]),
            Value::List(vec![Value::Int(1), Value::Str("2".into())]),
            Value::List(vec![Value::Int(1), Value::Null]),
            Value::Str("ab".into()),
            Value::Null,
        ] {
            assert_eq!(coordinates(&bad, 2), None, "{bad:?}");
        }
        assert!(!Similarity::Cosine.accepts(&[0.0, 0.0]));
        assert!(Similarity::Euclidean.accepts(&[0.0, 0.0]));
        assert!(!Similarity::Euclidean.accepts(&[1e20, 0.0]));
        let zero = encode(Similarity::Euclidean, &[0.0, 0.0]);
        let probe = Probe::new(Similarity::Euclidean, &[1.0, 1.0]);
        assert_eq!(probe.estimate(&zero), Some(0.0));
        assert_eq!(probe.estimate(&zero[1..]), None);
    }
}
