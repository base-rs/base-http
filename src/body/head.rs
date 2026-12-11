// Released under the MIT License.
// Copyright, 2020-2026, by Samuel Williams.
// Copyright, 2025, by William T. Nelson.

use super::{Frame, ReadableBody};
use base_scheduler::{Cancellation, Cancelled};

/// An empty body retaining the representation length for a HEAD response.
#[derive(Clone, Copy, Debug, Default)]
pub struct HeadBody {
    length: Option<u64>,
}

impl HeadBody {
    pub const fn new(length: Option<u64>) -> Self {
        Self { length }
    }

    /// Capture the representation length and close the supplied body.
    pub fn for_body<B: ReadableBody + ?Sized>(body: &mut B) -> Self {
        let head = Self::new(body.length());
        body.close(None);
        head
    }
}

impl ReadableBody for HeadBody {
    type Error = Cancelled;

    fn may_have_trailers(&self) -> bool {
        false
    }

    fn is_ready(&self) -> bool {
        true
    }

    fn is_empty(&self) -> bool {
        true
    }

    fn length(&self) -> Option<u64> {
        self.length
    }

    fn close(&mut self, _error: Option<Self::Error>) {}

    async fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), Self::Error> {
        cancellation.check()?;
        frame.end(None);
        Ok(())
    }

    fn try_read(&mut self, frame: &mut Frame<'_>) -> Result<bool, Self::Error> {
        frame.end(None);
        Ok(true)
    }
}
