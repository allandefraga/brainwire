//! Brainwire storage core. See docs/superpowers/specs/2026-09-24-brainwire-design.md.

pub mod acl;
pub mod admission;
pub mod codec;
pub mod fulltext;
pub mod ids;
pub mod keys;
pub mod schema;
pub mod sparse;
pub mod temporal;
pub mod threads;
pub mod value;
pub mod vector;

#[cfg(test)]
mod smoke {
    #[test]
    fn builds() {}
}
