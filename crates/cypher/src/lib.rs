//! Cypher subset parser. See docs/superpowers/specs/2026-09-24-brainwire-design.md
//! (section 3.1) and docs/superpowers/plans/2026-09-26-brainwire-mvp.md (Task 2).
//!
//! `parser::parse` turns the small Cypher subset the Neo4j driver sends
//! (CREATE, MERGE, MATCH with one hop, SET, DETACH DELETE, UNWIND, RETURN
//! with count and LIMIT, and read-only CALL ... YIELD ... RETURN analytics)
//! into the AST in `ast`. The executor (Task 4) walks
//! that AST against one atomic store transaction.

#[macro_use(eprintln)]
extern crate brainwire_core;

pub mod ast;
pub mod functions;
pub mod lexer;
pub mod parser;
pub mod procnames;
pub mod shape;
mod strict;
#[cfg(debug_assertions)]
mod tck;

pub use brainwire_core::acl::ReadVisibility;
pub use parser::{limit_query_text, parse, ParseError};

pub mod exec;
pub use exec::{
    configure_spill, execute, execute_with_limits, explain_prefix, float_text, only_reads,
    round_number, run_catalog_query, run_without_graph, spill_bytes, spill_files_created,
    ExecError, ExecutionLimits, ExternalQueryBudget, LazyRun, NodeOut, Out, Parsed, PathOut,
    PreparedReplication, QueryAccess, QueryMemoryPool, QueryMemoryUsage, QueryOutput, QueryStream,
    QueryTransaction, QueryTransactionState, RelationshipOut, RunOutput, RESULT_TOO_LARGE,
};
