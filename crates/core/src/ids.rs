//! Node and edge ids (spec 1.3). Node: partition (10) · type (12) · seq (42).
//! Edge: partition (10) · seq (54).

const PARTITION_BITS: u32 = 10;
const TYPE_BITS: u32 = 12;
const NODE_SEQ_BITS: u32 = 42;
const EDGE_SEQ_BITS: u32 = 54;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    #[error("partition out of range")]
    PartitionOutOfRange,
    #[error("type id out of range")]
    TypeOutOfRange,
    #[error("sequence out of range")]
    SequenceOutOfRange,
    #[error("malformed element id")]
    BadElementId,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct TypeId(pub u16);

impl TypeId {
    pub const UNTYPED: TypeId = TypeId(0);
    pub const MAX: u16 = (1 << TYPE_BITS) - 1;
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct EdgeTypeId(pub u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u64);

impl NodeId {
    pub fn new(partition: u16, ty: TypeId, seq: u64) -> Result<NodeId, IdError> {
        if u32::from(partition) >= 1 << PARTITION_BITS {
            return Err(IdError::PartitionOutOfRange);
        }
        if ty.0 > TypeId::MAX {
            return Err(IdError::TypeOutOfRange);
        }
        if seq >= 1 << NODE_SEQ_BITS {
            return Err(IdError::SequenceOutOfRange);
        }
        Ok(NodeId(
            (u64::from(partition) << (TYPE_BITS + NODE_SEQ_BITS))
                | (u64::from(ty.0) << NODE_SEQ_BITS)
                | seq,
        ))
    }

    pub fn partition(self) -> u16 {
        (self.0 >> (TYPE_BITS + NODE_SEQ_BITS)) as u16
    }

    pub fn type_id(self) -> TypeId {
        TypeId(((self.0 >> NODE_SEQ_BITS) & u64::from(TypeId::MAX)) as u16)
    }

    pub fn seq(self) -> u64 {
        self.0 & ((1 << NODE_SEQ_BITS) - 1)
    }

    /// Returns the inclusive id interval of one type in one partition.
    pub fn type_range(partition: u16, ty: TypeId) -> Result<(NodeId, NodeId), IdError> {
        let lo = NodeId::new(partition, ty, 0)?;
        let hi = NodeId::new(partition, ty, (1 << NODE_SEQ_BITS) - 1)?;
        Ok((lo, hi))
    }

    pub fn element_id(self) -> String {
        format!("n:{}", self.0)
    }

    pub fn parse_element_id(s: &str) -> Result<NodeId, IdError> {
        s.strip_prefix("n:")
            .and_then(|n| n.parse::<u64>().ok())
            .map(NodeId)
            .ok_or(IdError::BadElementId)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EdgeId(pub u64);

impl EdgeId {
    /// Id of an edge created by MERGE: it is identified by (source, type, target).
    pub const MERGED: EdgeId = EdgeId(0);

    pub fn new(partition: u16, seq: u64) -> Result<EdgeId, IdError> {
        if u32::from(partition) >= 1 << PARTITION_BITS {
            return Err(IdError::PartitionOutOfRange);
        }
        if seq >= 1 << EDGE_SEQ_BITS {
            return Err(IdError::SequenceOutOfRange);
        }
        Ok(EdgeId((u64::from(partition) << EDGE_SEQ_BITS) | seq))
    }
}

/// Shows ids without their order: a keyed permutation of the integers, for readers who may not
/// learn from an id how many nodes or relationships there are, or which came first. The key
/// stays in the store, so an id is the same for as long as the store lives, and
/// [`IdKey::open`] takes one back to the stored id.
///
/// The low [`IdKey::BITS`] bits are permuted and the rest kept, so an id a JavaScript number
/// holds exactly stays one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct IdKey([u64; 2]);

/// The key is a secret: not in a log or a panic message.
impl std::fmt::Debug for IdKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IdKey(..)")
    }
}

impl IdKey {
    const HALF: u32 = 26;
    pub const BITS: u32 = 2 * Self::HALF;
    const ROUNDS: u64 = 6;

    pub fn new(bytes: [u8; 16]) -> Self {
        let raw = u128::from_be_bytes(bytes);
        Self([(raw >> 64) as u64, raw as u64])
    }

    pub fn to_bytes(self) -> [u8; 16] {
        (u128::from(self.0[0]) << 64 | u128::from(self.0[1])).to_be_bytes()
    }

    /// One round of the Feistel network: SipHash, a keyed function made for short input.
    #[allow(deprecated)] // `SipHasher` is stable and has no other keyed form in std.
    fn round(self, round: u64, half: u64) -> u64 {
        use std::hash::Hasher;
        let mut hash = std::hash::SipHasher::new_with_keys(self.0[0], self.0[1]);
        hash.write_u64(round << Self::HALF | half);
        hash.finish() & ((1 << Self::HALF) - 1)
    }

    /// The id shown for a stored one.
    pub fn seal(self, id: u64) -> u64 {
        let mask = (1 << Self::HALF) - 1;
        let (mut left, mut right) = (id >> Self::HALF & mask, id & mask);
        for round in 0..Self::ROUNDS {
            (left, right) = (right, left ^ self.round(round, right));
        }
        id >> Self::BITS << Self::BITS | left << Self::HALF | right
    }

    /// The stored id behind a shown one.
    pub fn open(self, id: u64) -> u64 {
        let mask = (1 << Self::HALF) - 1;
        let (mut left, mut right) = (id >> Self::HALF & mask, id & mask);
        for round in (0..Self::ROUNDS).rev() {
            (left, right) = (right ^ self.round(round, left), left);
        }
        id >> Self::BITS << Self::BITS | left << Self::HALF | right
    }
}

pub fn edge_element_id(src: NodeId, ty: EdgeTypeId, dst: NodeId, id: EdgeId) -> String {
    format!("e:{}:{}:{}:{}", src.0, ty.0, dst.0, id.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_round_trip() {
        let id = NodeId::new(3, TypeId(42), 123_456).unwrap();
        assert_eq!(id.partition(), 3);
        assert_eq!(id.type_id(), TypeId(42));
        assert_eq!(id.seq(), 123_456);
    }

    #[test]
    fn a_shown_id_says_nothing_of_order_and_goes_back() {
        let key = IdKey::new(*b"0123456789abcdef");
        assert_eq!(IdKey::new(key.to_bytes()), key);
        assert_eq!(format!("{key:?}"), "IdKey(..)");
        let first = NodeId::new(0, TypeId(1), 0).unwrap().0;
        let shown: Vec<u64> = (first..first + 20_000).map(|id| key.seal(id)).collect();
        for (at, &id) in shown.iter().enumerate() {
            assert_eq!(key.open(id), first + at as u64);
            assert!(id < 1 << 53, "a JavaScript number holds it");
        }
        let distinct: std::collections::HashSet<_> = shown.iter().collect();
        assert_eq!(distinct.len(), shown.len());
        // Neighbours are as far apart as any two, and as often above as below.
        let rising = shown.windows(2).filter(|w| w[0] < w[1]).count();
        assert!((9_600..10_400).contains(&rising), "{rising}");
        let near = shown.windows(2).filter(|w| w[0].abs_diff(w[1]) < 1 << 42);
        assert!(near.count() < 100);
        // What does not fit is kept, and another key shows other ids.
        for id in [0, 1 << 52, u64::MAX, first | 511 << 54] {
            assert_eq!(key.open(key.seal(id)), id);
            assert_eq!(key.seal(id) >> 52, id >> 52);
        }
        assert_ne!(IdKey::new([7; 16]).seal(first), key.seal(first));
    }

    #[test]
    fn bounds_are_enforced() {
        assert_eq!(
            NodeId::new(1024, TypeId(1), 0),
            Err(IdError::PartitionOutOfRange)
        );
        assert_eq!(
            NodeId::new(0, TypeId(4096), 0),
            Err(IdError::TypeOutOfRange)
        );
        assert_eq!(
            NodeId::new(0, TypeId(1), 1 << 42),
            Err(IdError::SequenceOutOfRange)
        );
    }

    #[test]
    fn a_label_scan_is_one_contiguous_range() {
        let (lo, hi) = NodeId::type_range(0, TypeId(7)).unwrap();
        let inside = NodeId::new(0, TypeId(7), 99).unwrap();
        let other = NodeId::new(0, TypeId(8), 0).unwrap();
        assert!(lo.0 <= inside.0 && inside.0 <= hi.0);
        assert!(other.0 > hi.0);
        assert!(lo.0.to_be_bytes() <= inside.0.to_be_bytes());
    }

    #[test]
    fn element_ids_round_trip() {
        let id = NodeId::new(0, TypeId(5), 77).unwrap();
        assert_eq!(NodeId::parse_element_id(&id.element_id()).unwrap(), id);
        assert_eq!(NodeId::parse_element_id("x:1"), Err(IdError::BadElementId));
        let src = NodeId::new(0, TypeId(1), 1).unwrap();
        let dst = NodeId::new(0, TypeId(2), 2).unwrap();
        let e = edge_element_id(src, EdgeTypeId(9), dst, EdgeId::MERGED);
        assert_eq!(e, format!("e:{}:9:{}:0", src.0, dst.0));
    }

    #[test]
    fn edge_id_new_success() {
        let id = EdgeId::new(5, 1000).unwrap();
        assert_eq!(id.0, (5u64 << 54) | 1000);
    }

    #[test]
    fn edge_id_new_partition_out_of_range() {
        assert_eq!(EdgeId::new(1024, 0), Err(IdError::PartitionOutOfRange));
    }

    #[test]
    fn edge_id_new_sequence_out_of_range() {
        assert_eq!(EdgeId::new(0, 1u64 << 54), Err(IdError::SequenceOutOfRange));
    }

    #[test]
    fn edge_id_merged_constant() {
        assert_eq!(EdgeId::MERGED.0, 0);
    }

    #[test]
    fn type_id_constants() {
        assert_eq!(TypeId::UNTYPED.0, 0);
        assert_eq!(TypeId::MAX, (1u16 << 12) - 1);
        assert_eq!(TypeId::MAX, 4095);
    }

    #[test]
    fn parse_element_id_invalid_formats() {
        assert_eq!(NodeId::parse_element_id(""), Err(IdError::BadElementId));
        assert_eq!(NodeId::parse_element_id("n:"), Err(IdError::BadElementId));
        assert_eq!(
            NodeId::parse_element_id("n:not-a-number"),
            Err(IdError::BadElementId)
        );
    }

    #[test]
    fn type_range_invalid_type_id() {
        assert_eq!(
            NodeId::type_range(0, TypeId(4096)),
            Err(IdError::TypeOutOfRange)
        );
    }

    #[test]
    fn type_range_invalid_partition() {
        assert_eq!(
            NodeId::type_range(1024, TypeId(1)),
            Err(IdError::PartitionOutOfRange)
        );
    }
}
