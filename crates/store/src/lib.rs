//! Brainwire storage core. See docs/superpowers/specs/2026-09-24-brainwire-design.md.

#[macro_use(eprintln)]
extern crate brainwire_core;

pub mod alloc;
pub mod bulk;
mod bulk_runs;
pub mod catalog;
pub mod counts;
pub mod db;
pub mod fulltext;
pub mod graph;
pub mod housekeeping;
mod intents;
mod records;
pub use records::IdHasher;
mod relationship_index;
pub mod replicated_apply;
pub mod standby;
pub mod txn;
pub mod vector;
mod wal_check;

#[cfg(test)]
mod smoke {
    #[test]
    fn builds() {}
}
