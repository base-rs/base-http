// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::body::{BoxedBody, BufferedBody, DynReadableBody, Frame, ReadableBody};
use base_scheduler::{Cancellation, Cancelled};
use futures_lite::future::block_on;

// Every observation and operation of a body, read through `B`, which hides
// a buffered body of "hello" and "world".
fn exercise<B: ReadableBody<Error = Cancelled> + ?Sized>(body: &mut B) {
    assert!(!body.is_empty());
    assert_eq!(body.length(), Some(10));
    assert!(!body.may_have_trailers());
    assert!(body.is_rewindable());

    let mut frame = Frame::new();
    assert!(body.try_read(&mut frame).unwrap());
    assert_eq!(frame.data(), b"hello");
    frame.advance(5);
    block_on(body.read(&mut frame, &Cancellation::never())).unwrap();
    assert_eq!((frame.data(), frame.is_end()), (&b"world"[..], true));
    assert!(body.is_empty());

    // A cancelled read consumes nothing.
    assert!(body.rewind());
    let cancelled = Cancellation::never().child();
    cancelled.cancel();
    let mut frame = Frame::new();
    assert!(block_on(body.read(&mut frame, &cancelled)).is_err());
    assert!(frame.is_empty());

    body.close(None);
    assert!(body.is_empty());
}

fn hello() -> BufferedBody {
    BufferedBody::new([b"hello".to_vec(), b"world".to_vec()])
}

#[test]
fn a_boxed_body_reads_as_the_body_it_hides() {
    exercise(&mut BoxedBody::new(hello()));
}

#[test]
fn a_body_already_boxed_is_wrapped_as_it_is() {
    let boxed: Box<dyn DynReadableBody<Error = Cancelled>> = Box::new(hello());
    exercise(&mut BoxedBody::from(boxed));
}

#[test]
fn a_borrowed_erased_body_reads_as_the_body_it_hides() {
    let mut buffered = hello();
    let body: &mut dyn DynReadableBody<Error = Cancelled> = &mut buffered;
    exercise(body);
}

#[test]
fn an_erased_read_is_boxed_and_sendable() {
    fn require_send<T: Send>(value: T) -> T {
        value
    }
    let mut body = hello();
    let body: &mut dyn DynReadableBody<Error = Cancelled> = &mut body;
    let mut frame = Frame::new();
    let never = Cancellation::never();
    let read = require_send(body.dyn_read(&mut frame, &never));
    block_on(read).unwrap();
    assert_eq!(frame.data(), b"hello");
}

// A body whose buffered input is invalid.
struct Invalid;
impl ReadableBody for Invalid {
    type Error = Cancelled;
    fn close(&mut self, _: Option<Cancelled>) {}
    async fn read(&mut self, _: &mut Frame<'_>, _: &Cancellation) -> Result<(), Cancelled> {
        unreachable!("the buffered input fails first")
    }
    fn try_read(&mut self, _: &mut Frame<'_>) -> Result<bool, Cancelled> {
        Err(Cancelled)
    }
}

#[test]
fn an_erased_read_reports_what_its_buffered_input_fails_with() {
    let mut body = BoxedBody::new(Invalid);
    let mut frame = Frame::new();
    assert!(block_on(body.read(&mut frame, &Cancellation::never())).is_err());
}
