// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Frame, ReadableBody};
use base_scheduler::{Cancellation, Cancelled};

/// A ready body with no data and a representation length of zero.
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyBody;

impl ReadableBody for EmptyBody {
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
        Some(0)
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
