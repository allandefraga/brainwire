#[cfg_attr(feature = "duckdb-engine", macro_use(eprintln))]
extern crate brainwire_core;

#[cfg(feature = "duckdb-engine")]
mod cache;
#[cfg(feature = "duckdb-engine")]
pub use cache::sweep as sweep_cache;
pub mod catalog;
#[cfg(feature = "duckdb-engine")]
mod changes;
#[cfg(feature = "duckdb-engine")]
pub mod check;
pub mod credentials;
pub mod ddl;
#[cfg(feature = "duckdb-engine")]
pub mod discovery;
#[cfg(feature = "duckdb-engine")]
pub mod draft;
#[cfg(feature = "duckdb-engine")]
pub mod duck;
pub mod error;
mod expand;
#[cfg(feature = "duckdb-engine")]
pub mod export;
#[cfg(feature = "duckdb-engine")]
pub mod graph;
pub mod hybrid;
pub mod instant;
pub mod mapping;
pub mod pushdown;
pub(crate) mod sql;
pub mod translate;
#[cfg(feature = "duckdb-engine")]
mod vend;
#[cfg(feature = "duckdb-engine")]
pub mod warehouse;
