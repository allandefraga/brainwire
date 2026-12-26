//! Procedures a table answers, for the openCypher TCK: its scenarios declare their own.
//!
//! Only a debug build has this module. `crates/server/tests/opencypher_tck.py` writes the
//! tables of a scenario to the file `OPENCYPHER_TCK_PROCEDURES` names, a JSON list of
//! `{"name", "in": [[name, type]], "out": [name], "rows": [[inputs and outputs]]}`. The file is
//! read again by every query that calls a procedure the engine does not have.
use crate::procnames::{ArgType, Argument};
use brainwire_core::value::Value;
use serde_json::Value as Json;

pub(crate) struct Table {
    pub arguments: &'static [Argument],
    pub fields: &'static [&'static str],
    rows: Vec<Vec<Value>>,
}

/// The table of `name`, if the file declares it.
// ponytail: leaks the few names of a table each time, which a test server does not live to notice.
pub(crate) fn table(name: &str) -> Option<Table> {
    let file = std::env::var_os("OPENCYPHER_TCK_PROCEDURES")?;
    let tables: Vec<Json> = serde_json::from_slice(&std::fs::read(file).ok()?).ok()?;
    let table = tables.into_iter().find(|t| t["name"] == name)?;
    let text = |v: &Json| -> &'static str { v.as_str().unwrap_or_default().to_string().leak() };
    let list = |key: &str| table[key].as_array().cloned().unwrap_or_default();
    let arguments: Vec<Argument> = list("in")
        .iter()
        .map(|argument| {
            let kind = match text(&argument[1]) {
                "STRING" => ArgType::String,
                "INTEGER" => ArgType::Integer,
                "FLOAT" | "NUMBER" => ArgType::Number,
                other => panic!("no such argument type: {other}"),
            };
            (text(&argument[0]), kind)
        })
        .collect();
    let fields: Vec<_> = list("out").iter().map(text).collect();
    let rows = list("rows")
        .iter()
        .map(|row| row.as_array().into_iter().flatten().map(value).collect())
        .collect();
    Some(Table {
        arguments: arguments.leak(),
        fields: fields.leak(),
        rows,
    })
}

fn value(json: &Json) -> Value {
    match json {
        Json::Bool(b) => Value::Bool(*b),
        Json::String(s) => Value::Str(s.clone()),
        Json::Number(n) => n
            .as_i64()
            .map_or_else(|| Value::Float(n.as_f64().unwrap_or(f64::NAN)), Value::Int),
        _ => Value::Null,
    }
}

impl Table {
    /// The output columns of the rows whose input columns are `args`, in the table's order. One
    /// row with no columns when the procedure has no output.
    pub(crate) fn call(&self, args: &[Value]) -> Vec<Vec<Value>> {
        if self.fields.is_empty() {
            return vec![vec![]];
        }
        let number = |v: &Value| match v {
            Value::Int(i) => Some(*i as f64),
            Value::Float(f) => Some(*f),
            _ => None,
        };
        let same = |a: &Value, b: &Value| a == b || number(a).is_some_and(|a| Some(a) == number(b));
        self.rows
            .iter()
            .filter(|row| row.iter().zip(args).all(|(a, b)| same(a, b)))
            .map(|row| row[args.len()..].to_vec())
            .collect()
    }
}
