// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's reference model of RFC 6455: what the peer sends, built field by field, and a lenient decoder of what the implementation sends. It shares no code with any implementation.

mod accept;
mod bytes;
mod codec;
pub mod data;
pub mod deflate;
pub mod extension;
pub mod frame;
mod observation;

pub use accept::{accept, base64, base64_decode, sha1};
pub use bytes::{Bytes, Shown};
pub use codec::{Codec, encode};
pub use frame::{Fields, Frame, Mask};
pub use observation::{Head, Observation, Observed};

/// Formats `value` into a writer that fails at each of its writes in turn, so that every write's error is returned.
#[cfg(test)]
pub(crate) fn fails_at_every_write(value: &dyn std::fmt::Display) {
    struct Failing(usize);

    impl std::fmt::Write for Failing {
        fn write_str(&mut self, _: &str) -> std::fmt::Result {
            self.0 = self.0.checked_sub(1).ok_or(std::fmt::Error)?;
            Ok(())
        }
    }

    let mut writes = 0;
    while std::fmt::write(&mut Failing(writes), format_args!("{value}")).is_err() {
        writes += 1;
    }
    assert!(writes > 0, "{value} writes nothing");
}

/// Shows a value's `Debug` form as its `Display`.
#[cfg(test)]
pub(crate) struct AsDebug<'a>(pub &'a dyn std::fmt::Debug);

#[cfg(test)]
impl std::fmt::Display for AsDebug<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:?}", self.0)
    }
}
