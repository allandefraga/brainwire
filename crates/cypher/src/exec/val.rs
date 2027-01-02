//! Runtime values: stored property values plus graph entities and paths.
use super::*;
use brainwire_core::temporal::Temporal;
use std::cmp::Ordering;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::{self, AtomicU64, AtomicUsize};
use std::sync::OnceLock;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(List),
    Map(BTreeMap<String, Val>),
    Node(NodeId),
    Rel(Relationship),
    Path(Box<PathVal>),
    Temporal(Temporal),
}

/// The elements of a list value, shared by every row that holds it: a row is copied for each
/// match, and a list collected before a `MATCH` is the same one in all of them. What is worked
/// out from all of the elements is kept with them.
#[derive(Clone, Default)]
pub(crate) struct List(Arc<Items>);

#[derive(Default)]
struct Items {
    vals: Vec<Val>,
    /// [`Val::bytes`] and the hash of all of them, 0 until asked.
    bytes: AtomicUsize,
    hash: AtomicU64,
}

impl Clone for Items {
    fn clone(&self) -> Self {
        List::items(self.vals.clone())
    }
}

/// Tells a list from every other one, without keeping its elements.
pub(crate) struct ListId(std::sync::Weak<Items>);

impl List {
    fn items(vals: Vec<Val>) -> Items {
        Items {
            vals,
            bytes: AtomicUsize::new(0),
            hash: AtomicU64::new(0),
        }
    }
    /// The elements, copied only when another value holds the list too.
    pub fn into_vec(self) -> Vec<Val> {
        Arc::try_unwrap(self.0).map_or_else(|shared| shared.vals.clone(), |own| own.vals)
    }
    pub fn id(&self) -> ListId {
        ListId(Arc::downgrade(&self.0))
    }
    pub fn is(&self, id: &ListId) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.0), id.0.as_ptr())
    }
    fn bytes(&self) -> usize {
        let known = self.0.bytes.load(atomic::Ordering::Relaxed);
        if known > 0 {
            return known;
        }
        let own = std::mem::size_of::<Items>();
        let vals = self.0.vals.iter();
        let bytes = vals.fold(own, |sum, v| sum.saturating_add(v.bytes()));
        self.0.bytes.store(bytes, atomic::Ordering::Relaxed);
        bytes
    }
    fn hash(&self) -> u64 {
        static HASHER: OnceLock<std::hash::RandomState> = OnceLock::new();
        let known = self.0.hash.load(atomic::Ordering::Relaxed);
        if known > 0 {
            return known;
        }
        let mut state = HASHER.get_or_init(Default::default).build_hasher();
        self.0.vals.iter().for_each(|v| hash_val(v, &mut state));
        let hash = state.finish();
        self.0.hash.store(hash, atomic::Ordering::Relaxed);
        hash
    }
}

impl std::ops::Deref for List {
    type Target = Vec<Val>;
    fn deref(&self) -> &Vec<Val> {
        &self.0.vals
    }
}
/// Copies the elements first when another value holds the list too, and is a new list to every
/// [`ListId`].
impl std::ops::DerefMut for List {
    fn deref_mut(&mut self) -> &mut Vec<Val> {
        let items = Arc::make_mut(&mut self.0);
        (items.bytes, items.hash) = Default::default();
        &mut items.vals
    }
}
impl From<Vec<Val>> for List {
    fn from(vals: Vec<Val>) -> Self {
        List(Arc::new(List::items(vals)))
    }
}
impl FromIterator<Val> for List {
    fn from_iter<I: IntoIterator<Item = Val>>(vals: I) -> Self {
        Vec::from_iter(vals).into()
    }
}
impl IntoIterator for List {
    type Item = Val;
    type IntoIter = std::vec::IntoIter<Val>;
    fn into_iter(self) -> Self::IntoIter {
        self.into_vec().into_iter()
    }
}
impl<'a> IntoIterator for &'a List {
    type Item = &'a Val;
    type IntoIter = std::slice::Iter<'a, Val>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.vals.iter()
    }
}
impl PartialEq for List {
    fn eq(&self, other: &Self) -> bool {
        self.0.vals == other.0.vals
    }
}
impl std::fmt::Debug for List {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.vals.fmt(f)
    }
}

/// A path: `rels[i]` joins `nodes[i]` and `nodes[i + 1]`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PathVal {
    pub nodes: Vec<NodeId>,
    pub rels: Vec<Relationship>,
}

impl From<Value> for Val {
    fn from(value: Value) -> Self {
        match value {
            Value::Null => Val::Null,
            Value::Bool(b) => Val::Bool(b),
            Value::Int(i) => Val::Int(i),
            Value::Float(f) => Val::Float(f),
            Value::Str(s) => Val::Str(s),
            Value::Bytes(b) => Val::Bytes(b),
            Value::List(items) => Val::List(items.into_iter().map(Val::from).collect()),
            Value::Map(map) => Val::Map(map.into_iter().map(|(k, v)| (k, Val::from(v))).collect()),
            Value::Temporal(t) => Val::Temporal(t),
        }
    }
}

impl From<&Value> for Val {
    fn from(value: &Value) -> Self {
        Val::from(value.clone())
    }
}

impl Val {
    pub fn is_null(&self) -> bool {
        matches!(self, Val::Null)
    }

    /// The plain value, as a property or a procedure takes it; graph entities have none.
    pub fn into_value(self) -> Result<Value, ExecError> {
        Ok(match self {
            Val::Null => Value::Null,
            Val::Bool(b) => Value::Bool(b),
            Val::Int(i) => Value::Int(i),
            Val::Float(f) => Value::Float(f),
            Val::Str(s) => Value::Str(s),
            Val::Bytes(b) => Value::Bytes(b),
            Val::List(items) => Value::List(
                items
                    .into_iter()
                    .map(Val::into_value)
                    .collect::<Result<_, _>>()?,
            ),
            Val::Map(map) => Value::Map(
                map.into_iter()
                    .map(|(k, v)| Ok((k, v.into_value()?)))
                    .collect::<Result<_, ExecError>>()?,
            ),
            Val::Temporal(t) => Value::Temporal(t),
            Val::Node(_) | Val::Rel(_) | Val::Path(_) => {
                return Err(ExecError::Semantic(
                    "nodes, relationships and paths cannot be used as property values".into(),
                ));
            }
        })
    }

    pub fn has_entity(&self) -> bool {
        match self {
            Val::Node(_) | Val::Rel(_) | Val::Path(_) => true,
            Val::List(items) => items.iter().any(Val::has_entity),
            Val::Map(map) => map.values().any(Val::has_entity),
            _ => false,
        }
    }

    /// Conservative retained size for the query guard.
    pub fn bytes(&self) -> usize {
        std::mem::size_of::<Val>().saturating_add(match self {
            Val::Str(s) => s.len(),
            Val::Bytes(b) => b.len(),
            Val::List(items) => items.bytes(),
            Val::Map(map) => map.iter().fold(0usize, |sum, (k, v)| {
                sum.saturating_add(64)
                    .saturating_add(k.len())
                    .saturating_add(v.bytes())
            }),
            Val::Path(path) => path.nodes.len().saturating_mul(8).saturating_add(
                path.rels
                    .len()
                    .saturating_mul(std::mem::size_of::<Relationship>()),
            ),
            _ => 0,
        })
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Val::Null => "null",
            Val::Bool(_) => "boolean",
            Val::Int(_) => "integer",
            Val::Float(_) => "float",
            Val::Str(_) => "string",
            Val::Bytes(_) => "byte array",
            Val::List(_) => "list",
            Val::Map(_) => "map",
            Val::Node(_) => "node",
            Val::Rel(_) => "relationship",
            Val::Path(_) => "path",
            Val::Temporal(t) => t.type_name(),
        }
    }
}

/// Order of two comparable values, or `None` when Cypher leaves it undefined
/// (different types, or NaN).
pub(crate) fn compare(a: &Val, b: &Val) -> Option<Ordering> {
    match (a, b) {
        (Val::Int(a), Val::Int(b)) => Some(a.cmp(b)),
        (Val::Int(a), Val::Float(b)) => int_float(*a, *b),
        (Val::Float(a), Val::Int(b)) => int_float(*b, *a).map(Ordering::reverse),
        (Val::Float(a), Val::Float(b)) => a.partial_cmp(b),
        (Val::Str(a), Val::Str(b)) => Some(a.cmp(b)),
        (Val::Bytes(a), Val::Bytes(b)) => Some(a.cmp(b)),
        (Val::Bool(a), Val::Bool(b)) => Some(a.cmp(b)),
        (Val::Node(a), Val::Node(b)) => Some(a.cmp(b)),
        (Val::Rel(a), Val::Rel(b)) => Some(a.cmp(b)),
        (Val::Temporal(a), Val::Temporal(b)) => a.compare(b),
        (Val::List(a), Val::List(b)) => {
            for (x, y) in a.iter().zip(b.iter()) {
                match compare(x, y)? {
                    Ordering::Equal => continue,
                    other => return Some(other),
                }
            }
            Some(a.len().cmp(&b.len()))
        }
        _ => None,
    }
}

/// Cypher equality: `Some(true/false)`, or `None` (unknown) when null is involved.
pub(crate) fn equals(a: &Val, b: &Val) -> Option<bool> {
    match (a, b) {
        (Val::Null, _) | (_, Val::Null) => None,
        (Val::List(a), Val::List(b)) => {
            if a.len() != b.len() {
                return Some(false);
            }
            let mut unknown = false;
            for (x, y) in a.iter().zip(b) {
                match equals(x, y) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown {
                None
            } else {
                Some(true)
            }
        }
        (Val::Map(a), Val::Map(b)) => {
            if a.len() != b.len() || a.keys().ne(b.keys()) {
                return Some(false);
            }
            let mut unknown = false;
            for (x, y) in a.values().zip(b.values()) {
                match equals(x, y) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown {
                None
            } else {
                Some(true)
            }
        }
        (Val::Path(a), Val::Path(b)) => Some(a == b),
        _ => Some(compare(a, b) == Some(Ordering::Equal)),
    }
}

// Compare an integer with an IEEE float without rounding the integer to f64.
// The cast is safe only inside these explicit i64 bounds; Rust truncates toward zero.
fn int_float(i: i64, f: f64) -> Option<Ordering> {
    if f.is_nan() {
        return None;
    }
    if f >= 9223372036854775808.0 {
        return Some(Ordering::Less);
    }
    if f < -9223372036854775808.0 {
        return Some(Ordering::Greater);
    }
    let truncated = f as i64;
    Some(i.cmp(&truncated).then_with(|| {
        if f.fract() > 0.0 {
            Ordering::Less
        } else if f.fract() < 0.0 {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }))
}

/// `ORDER BY` order across types: map < node < relationship < list < path <
/// temporal < string < boolean < number < bytes, and null last ascending.
fn rank(v: &Val) -> u8 {
    match v {
        Val::Map(_) => 0,
        Val::Node(_) => 1,
        Val::Rel(_) => 2,
        Val::List(_) => 3,
        Val::Path(_) => 4,
        Val::Temporal(_) => 5,
        Val::Str(_) => 6,
        Val::Bool(_) => 7,
        Val::Int(_) | Val::Float(_) => 8,
        Val::Bytes(_) => 9,
        Val::Null => 10,
    }
}

/// Total order used by `ORDER BY`, `min` and `max`. NaN sorts above every number.
pub(crate) fn sort_cmp(a: &Val, b: &Val) -> Ordering {
    match (a, b) {
        (Val::Float(x), Val::Float(y)) if x.is_nan() || y.is_nan() => x.is_nan().cmp(&y.is_nan()),
        (Val::Float(x), Val::Int(_)) if x.is_nan() => Ordering::Greater,
        (Val::Int(_), Val::Float(y)) if y.is_nan() => Ordering::Less,
        (Val::Temporal(x), Val::Temporal(y)) => x.sort(y),
        (Val::List(x), Val::List(y)) => {
            for (p, q) in x.iter().zip(y) {
                match sort_cmp(p, q) {
                    Ordering::Equal => continue,
                    other => return other,
                }
            }
            x.len().cmp(&y.len())
        }
        (Val::Map(x), Val::Map(y)) => x.len().cmp(&y.len()).then_with(|| {
            for ((ka, va), (kb, vb)) in x.iter().zip(y) {
                let ord = ka.cmp(kb).then_with(|| sort_cmp(va, vb));
                if ord.is_ne() {
                    return ord;
                }
            }
            Ordering::Equal
        }),
        _ => compare(a, b).unwrap_or_else(|| rank(a).cmp(&rank(b))),
    }
}

/// Grouping/DISTINCT key: equal values (1 and 1.0 included) hash and compare
/// alike; null equals null here, unlike Cypher's `=`.
#[derive(Debug, Clone)]
pub(crate) struct Key(pub Vec<Val>);

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len() && self.0.iter().zip(&other.0).all(|(a, b)| same(a, b))
    }
}
impl Eq for Key {}
impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for v in &self.0 {
            hash_val(v, state);
        }
    }
}

pub(crate) fn same(a: &Val, b: &Val) -> bool {
    match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Float(x), Val::Float(y)) if x.is_nan() && y.is_nan() => true,
        (Val::List(x), Val::List(y)) => {
            Arc::ptr_eq(&x.0, &y.0)
                || x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q))
        }
        (Val::Map(x), Val::Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|((ka, va), (kb, vb))| ka == kb && same(va, vb))
        }
        (Val::Path(x), Val::Path(y)) => x == y,
        _ => compare(a, b) == Some(Ordering::Equal),
    }
}

/// The first float past every integer.
const TWO_63: f64 = 9223372036854775808.0;

/// [`hash_val`] of the string `s`.
pub(crate) fn hash_str<H: Hasher>(s: &str, state: &mut H) {
    (4u8, s).hash(state);
}

/// Values that Cypher finds equal, and those [`same`] does, hash alike.
pub(crate) fn hash_val<H: Hasher>(v: &Val, state: &mut H) {
    match v {
        Val::Null => 0u8.hash(state),
        Val::Bool(b) => (1u8, b).hash(state),
        // Integral floats hash as their integer so 1 and 1.0 group together.
        Val::Int(i) => (2u8, i).hash(state),
        Val::Float(f) if f.fract() == 0.0 && (-TWO_63..TWO_63).contains(f) => {
            (2u8, *f as i64).hash(state)
        }
        Val::Float(f) if f.is_nan() => 3u8.hash(state),
        Val::Float(f) => (3u8, f.to_bits()).hash(state),
        Val::Str(s) => hash_str(s, state),
        Val::Bytes(b) => (11u8, b).hash(state),
        Val::List(items) => (5u8, items.len(), items.hash()).hash(state),
        Val::Map(map) => {
            (6u8, map.len()).hash(state);
            for (k, item) in map {
                k.hash(state);
                hash_val(item, state);
            }
        }
        Val::Node(id) => (7u8, id.0).hash(state),
        Val::Rel(rel) => (8u8, rel).hash(state),
        Val::Temporal(t) => (10u8, t).hash(state),
        Val::Path(path) => {
            9u8.hash(state);
            for id in &path.nodes {
                id.0.hash(state);
            }
            for rel in &path.rels {
                rel.hash(state);
            }
        }
    }
}
