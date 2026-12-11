// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! How the benchmark reads a body: into a frame it keeps, trying each read
//! without waiting first, as consumers do.

use base_http::body::{Frame, ReadableBody};
use base_scheduler::Cancellation;

/// A consumer of bodies, keeping its frame across them.
pub struct Reader {
    frame: Frame<'static>,
}

impl Reader {
    pub fn new(read_size: usize) -> Self {
        Self {
            frame: Frame::with_read_size(read_size),
        }
    }

    /// Read `body` to its end, handing each piece of data to `consume`.
    pub async fn drain<B: ReadableBody>(&mut self, body: &mut B, mut consume: impl FnMut(&[u8]))
    where
        B::Error: std::fmt::Debug,
    {
        let never = Cancellation::never();
        let frame = &mut self.frame;
        frame.reset();
        loop {
            if !body.try_read(frame).unwrap() {
                body.read(frame, &never).await.unwrap();
            }
            while !frame.is_empty() {
                let data = frame.data();
                consume(data);
                frame.advance(data.len());
            }
            if frame.is_end() {
                return;
            }
        }
    }
}
