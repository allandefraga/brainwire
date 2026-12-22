//! Property values, and the temporal values a query computes with.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    /// Lives in queries, parameters and results only: writing one to a property is refused.
    Temporal(crate::temporal::Temporal),
}
