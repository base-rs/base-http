// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The fixtures' own bodies at the edges of the read contract: empty steps,
//! full frames, and failures that come without waiting.

use base_http::body::{BodyError, BufferedBody, Frame, ReadableBody};
use base_http_fixtures::{
    body::collect,
    protocol::{Reply, Staged, Step, Zeroes},
};
use base_scheduler::Cancellation;
use futures_lite::future::block_on;

#[test]
fn staged_bodies_skip_empty_data() {
    let mut body = Staged::new([Step::Data(Vec::new()), Step::Data(b"x".to_vec())], None);
    let collected = block_on(collect(&mut body, &Cancellation::never())).unwrap();
    assert_eq!(collected.data, b"x");
    assert_eq!(collected.reads, 1);
}

#[test]
fn staged_bodies_add_nothing_to_a_full_frame() {
    let mut body = Staged::new([Step::Data(b"later".to_vec())], None);
    let mut slice = [0u8; 1];
    let mut frame = Frame::borrowing(&mut slice);
    frame.spare()[0] = b'!';
    frame.filled(1);
    assert!(frame.is_full());
    block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
    assert_eq!(frame.len(), 1);
    // The step is kept for a later read.
    assert!(!body.is_empty());
}

#[test]
fn zeroes_add_nothing_to_a_full_frame() {
    let mut body = Reply::<BufferedBody>::Zeroes(Zeroes::new(4));
    let mut slice = [0u8; 1];
    let mut frame = Frame::borrowing(&mut slice);
    assert!(body.try_read(&mut frame).unwrap());
    assert!(frame.is_full());
    assert!(!body.try_read(&mut frame).unwrap());
}

// A body whose reads without waiting fail.
struct FailsAtOnce;

impl ReadableBody for FailsAtOnce {
    type Error = BodyError;

    fn close(&mut self, _: Option<BodyError>) {}

    async fn read(&mut self, _: &mut Frame<'_>, _: &Cancellation) -> Result<(), BodyError> {
        unreachable!("collect tries first")
    }

    fn try_read(&mut self, _: &mut Frame<'_>) -> Result<bool, BodyError> {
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
