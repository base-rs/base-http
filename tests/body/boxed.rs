// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::support::require_send;
use base_http::body::{
    Available, BoxedBody, BufferList, BufferedBody, DynReadableBody, End, Read, ReadableBody,
};
use base_scheduler::{Cancellation, Cancelled};
use futures_lite::future::block_on;

// Every observation and operation of a body, read through `B`, which hides
// a buffered body of "hello" and "world".
fn exercise<B: ReadableBody<Error = Cancelled> + ?Sized>(body: &mut B) {
    assert!(!body.is_empty());
    assert_eq!(body.length(), Some(10));
    assert!(!body.may_have_trailers());
    assert!(body.is_rewindable());
    assert_eq!(body.available(), Available::more(5));

    let mut buffer = BufferList::new();
    assert_eq!(
        body.try_read(&mut buffer, usize::MAX).unwrap(),
        Some(Read::more(5))
    );
    assert_eq!(buffer.front().unwrap_or_default(), b"hello");
    buffer.advance(5);
    assert_eq!(body.available(), Available::last(5));
    let read = block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).unwrap();
    assert_eq!(
        (buffer.front().unwrap_or_default(), read),
        (&b"world"[..], Read::last(5, None))
    );
    // A read with a limit of 0 after the end reports the end again.
    assert_eq!(body.try_read(&mut buffer, 0).unwrap(), Some(Read::ended()));
    assert!(body.is_empty());

    // A cancelled read consumes nothing.
    assert!(body.rewind());
    let cancelled = Cancellation::never().child();
    cancelled.cancel();
    let mut buffer = BufferList::new();
    assert!(block_on(body.read(&mut buffer, usize::MAX, &cancelled)).is_err());
    assert!(buffer.is_empty());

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
    let mut body = hello();
    let body: &mut dyn DynReadableBody<Error = Cancelled> = &mut body;
    let mut buffer = BufferList::new();
    let never = Cancellation::never();
    let read = require_send(body.dyn_read(&mut buffer, usize::MAX, &never));
    block_on(read).unwrap();
    assert_eq!(buffer.front().unwrap_or_default(), b"hello");
}

// A body whose buffered input is invalid.
struct Invalid;
impl ReadableBody for Invalid {
    type Error = Cancelled;
    fn close(&mut self, _: Option<Cancelled>) {}
    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Cancelled> {
        unreachable!("the buffered input fails first")
    }
    fn try_read(&mut self, _: &mut BufferList, _: usize) -> Result<Option<Read>, Cancelled> {
        Err(Cancelled)
    }
}

#[test]
fn an_erased_read_reports_what_its_buffered_input_fails_with() {
    let mut body = BoxedBody::new(Invalid);
    let mut buffer = BufferList::new();
    assert!(block_on(body.read(&mut buffer, usize::MAX, &Cancellation::never())).is_err());
}

// Knows its end without waiting, but reports it only from `read`, keeping the
// default `try_read`.
struct Ended;

impl ReadableBody for Ended {
    type Error = Cancelled;

    fn close(&mut self, _: Option<Cancelled>) {}

    async fn read(
        &mut self,
        _: &mut BufferList,
        _: usize,
        _: &Cancellation,
    ) -> Result<Read, Cancelled> {
        Ok(Read::ended())
    }
}

// Erasing a body does not change its answer: at a limit of 0, a body whose
// `try_read` finds nothing is read, boxed, and reports its end.
#[test]
fn an_erased_read_at_a_limit_of_0_keeps_the_body_s_answer() {
    let mut buffer = BufferList::new();
    let mut body = BoxedBody::new(Ended);
    assert_eq!(body.try_read(&mut buffer, 0).unwrap(), None);
    let read = block_on(body.read(&mut buffer, 0, &Cancellation::never())).unwrap();
    assert_eq!(read.end, Some(End::default()));
    assert!(buffer.is_empty());
}

// Implements only the erased trait, keeping its default `dyn_available`.
struct Erased;

impl DynReadableBody for Erased {
    type Error = Cancelled;

    fn dyn_is_empty(&self) -> bool {
        true
    }
    fn dyn_length(&self) -> Option<u64> {
        Some(0)
    }
    fn dyn_may_have_trailers(&self) -> bool {
        false
    }
    fn dyn_is_rewindable(&self) -> bool {
        false
    }
    fn dyn_rewind(&mut self) -> bool {
        false
    }
    fn dyn_close(&mut self, _: Option<Cancelled>) {}
    fn dyn_read<'a>(
        &'a mut self,
        _: &'a mut BufferList,
        _: usize,
        _: &'a Cancellation,
    ) -> base_http::body::BoxedRead<'a, Cancelled> {
        Box::pin(async { Ok(Read::ended()) })
    }
    fn dyn_try_read(&mut self, _: &mut BufferList, _: usize) -> Result<Option<Read>, Cancelled> {
        Ok(Some(Read::ended()))
    }
}

// A body that implements only the erased trait promises nothing of what it
// has available, even once boxed.
#[test]
fn a_body_erased_by_hand_promises_nothing_available() {
    assert_eq!(Erased.dyn_available(), Available::UNKNOWN);
    let boxed: Box<dyn DynReadableBody<Error = Cancelled>> = Box::new(Erased);
    assert_eq!(BoxedBody::from(boxed).available(), Available::UNKNOWN);
}
