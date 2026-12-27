//! Brainwire storage core. See docs/superpowers/specs/2026-09-24-brainwire-design.md.

/// What the server says to its operator. In place of the one of `std`, which panics when nobody
/// reads the log any more: that would end the thread of a query or of the shutdown.
#[macro_export]
macro_rules! eprintln {
    ($($arg:tt)*) => {{
        let _ = ::std::io::Write::write_fmt(
            &mut ::std::io::stderr().lock(),
            ::std::format_args!("{}\n", ::std::format_args!($($arg)*)),
        );
    }};
}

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
