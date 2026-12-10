#[cfg(feature = "duckdb")]
mod cache;
pub mod catalog;
#[cfg(feature = "duckdb")]
pub mod check;
pub mod credentials;
pub mod ddl;
#[cfg(feature = "duckdb")]
pub mod discovery;
#[cfg(feature = "duckdb")]
pub mod duck;
pub mod error;
mod expand;
#[cfg(feature = "duckdb")]
pub mod export;
#[cfg(feature = "duckdb")]
pub mod graph;
pub mod hybrid;
pub mod instant;
pub mod mapping;
pub mod pushdown;
pub(crate) mod sql;
pub mod translate;
#[cfg(feature = "duckdb")]
mod vend;
#[cfg(feature = "duckdb")]
pub mod warehouse;
