// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Available, BufferList, Read, ReadableBody};
use base_scheduler::{Cancellation, Cancelled};

/// A ready body with no data and a representation length of zero.
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyBody;

impl ReadableBody for EmptyBody {
    type Error = Cancelled;

    fn may_have_trailers(&self) -> bool {
        false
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
        _buffer: &mut BufferList,
        _limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, Self::Error> {
        cancellation.check()?;
        Ok(Read::ended())
    }

    fn try_read(
        &mut self,
        _buffer: &mut BufferList,
        _limit: usize,
    ) -> Result<Option<Read>, Self::Error> {
        Ok(Some(Read::ended()))
    }

    fn available(&self) -> Available {
        Available::last(0)
    }
}
