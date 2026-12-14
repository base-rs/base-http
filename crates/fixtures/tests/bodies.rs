// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The fixtures' own bodies at the edges of the read contract: empty steps,
//! and failures that come without waiting.

use base_http::body::{BodyBuffer, BodyError, Read, ReadableBody};
use base_http_fixtures::{
    body::collect,
    protocol::{Staged, Step},
};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;

#[test]
fn staged_bodies_skip_empty_data() {
    let mut body = Staged::new([Step::Data(Vec::new()), Step::Data(b"x".to_vec())], None);
    let collected = block_on(collect(&mut body, &Cancellation::never())).unwrap();
    assert_eq!(collected.data, b"x");
    assert_eq!(collected.reads, 1);
    // Empty data after the last data is skipped too, so the end comes with
    // it.
    let mut body = Staged::new(
        [
            Step::Data(b"y".to_vec()),
            Step::Data(Vec::new()),
            Step::Data(Vec::new()),
        ],
        None,
    );
    let mut buffer = base_http::body::BodyBuffer::new();
    let read = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert_eq!(read, base_http::body::Read::last(1, None));
}

// A body whose reads without waiting fail.
struct FailsAtOnce;

impl ReadableBody for FailsAtOnce {
    type Error = BodyError;

    fn close(&mut self, _: Option<BodyError>) {}

    async fn read(
        &mut self,
        _: &mut BodyBuffer,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, BodyError> {
        unreachable!("collect tries first")
    }

    fn try_read(&mut self, _: &mut BodyBuffer, _: usize) -> Result<Option<Read>, BodyError> {
        Err(BodyError::Abandoned)
    }
}

#[test]
fn collecting_reports_a_failure_without_waiting() {
    assert!(matches!(
        block_on(collect(&mut FailsAtOnce, &Cancellation::never())),
        Err(BodyError::Abandoned)
    ));
}
