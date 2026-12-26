// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Shared with the `server` suite.
#[path = "../support/mod.rs"]
mod shared;

pub use shared::*;

// The size of a large response, 8 MiB, more than a socket's buffers hold.
pub const LARGE: usize = 8 * 1024 * 1024;
