// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How the benchmark reads a body: into a buffer it keeps, trying each read
//! without waiting first, as consumers do.

use base_http::body::{BufferList, ReadableBody};
use base_scheduler::Cancellation;

/// A consumer of bodies, keeping its buffer across them.
pub struct Reader {
    buffer: BufferList,
}

impl Reader {
    pub fn new(read_size: usize) -> Self {
        Self {
            buffer: crate::kept_buffer(read_size),
        }
    }

    /// Read `body` to its end, handing each piece of data to `consume`.
    pub async fn drain<B: ReadableBody>(&mut self, body: &mut B, mut consume: impl FnMut(&[u8]))
    where
        B::Error: std::fmt::Debug,
    {
        let never = Cancellation::never();
        let buffer = &mut self.buffer;
        buffer.clear();
        loop {
            let next = match body.try_read(buffer, usize::MAX).unwrap() {
                Some(next) => next,
                None => body.read(buffer, usize::MAX, &never).await.unwrap(),
            };
            while !buffer.is_empty() {
                let data = buffer.front().unwrap_or_default();
                consume(data);
                let n = data.len();
                buffer.advance(n);
            }
            if next.is_end() {
                return;
            }
        }
    }
}
