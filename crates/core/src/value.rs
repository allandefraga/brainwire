//! Property values.

use crate::temporal::Temporal;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    /// Lives in queries, parameters and results only: the store refuses to write it.
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    Temporal(Temporal),
}

// A duration as wide as two far dates need still fits: a wider value would cost every query.
const _: () = assert!(std::mem::size_of::<Value>() == 32);

impl Value {
    /// The first temporal value in `self`, at any depth.
    pub fn temporal(&self) -> Option<&Temporal> {
        match self {
            Value::Temporal(t) => Some(t),
            Value::List(items) => items.iter().find_map(Value::temporal),
            Value::Map(map) => map.values().find_map(Value::temporal),
            _ => None,
        }
    }
}
