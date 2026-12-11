// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The `ReadableBody` suite passes for the fixture bodies and fails for bodies which break each part of the contract.
use base_http::{
    Fields,
    body::{BodyError, BufferedBody, EmptyBody, Frame, ReadableBody},
};
use base_http_fixtures::{
    Latch,
    body::{self, Sample},
    protocol::{LARGE_BODY, Reply, Staged, Step, Zeroes},
};
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_once};
use std::pin::pin;

fn etag() -> Fields {
    let mut fields = Fields::new();
    fields.add("etag", "abcd").unwrap();
    fields
}

fn staged(test: impl AsyncFnOnce(Sample<Reply<EmptyBody>>)) {
    let released = Latch::new();
    released.release();
    let body = Staged::new(
        [
            Step::Data(b"Hello".to_vec()),
            Step::Wait(released),
            Step::Data(b" World".to_vec()),
            Step::Trailers(etag()),
        ],
        Some(11),
    );
    block_on(test(
        Sample::new(Reply::Staged(body), "Hello World").with_trailers(&etag()),
    ));
}

mod staged {
    base_http_fixtures::readable_body_tests!(run: super::staged);
}

fn buffered(test: impl AsyncFnOnce(Sample<Reply<EmptyBody>>)) {
    let body = BufferedBody::new([b"Hello".to_vec(), b" World".to_vec()]);
    block_on(test(Sample::new(Reply::Buffered(body), "Hello World")));
}

mod buffered {
    base_http_fixtures::readable_body_tests!(run: super::buffered);
}

fn echo(test: impl AsyncFnOnce(Sample<Reply<BufferedBody>>)) {
    let body = BufferedBody::new([b"Hello".as_slice(), b" World"]);
    block_on(test(Sample::new(Reply::Echo(body), "Hello World")));
}

mod echo {
    base_http_fixtures::readable_body_tests!(run: super::echo);
}

fn stream(test: impl AsyncFnOnce(Sample<Reply<BufferedBody>>)) {
    let body = BufferedBody::new([b"Hello".as_slice(), b" World"]);
    block_on(test(Sample::new(Reply::Stream(body), "Hello World")));
}

mod stream {
    base_http_fixtures::readable_body_tests!(run: super::stream);
}

fn zeroes(test: impl AsyncFnOnce(Sample<Reply<EmptyBody>>)) {
    let body = Reply::Zeroes(Zeroes::new(LARGE_BODY));
    block_on(test(Sample::new(body, vec![0; LARGE_BODY as usize])));
}

mod zeroes {
    base_http_fixtures::readable_body_tests!(run: super::zeroes);
}

#[test]
fn a_staged_wait_holds_until_released_and_observes_cancellation() {
    block_on(async {
        let latch = Latch::new();
        let mut body = Staged::new(
            [Step::Wait(latch.clone()), Step::Data(b"after".to_vec())],
            None,
        );
        assert!(!body.may_have_trailers());
        assert!(!body.is_empty());
        assert!(Staged::new([Step::Wait(Latch::new())], None).is_empty());
        let cancellation = Cancellation::new();
        {
            let mut frame = Frame::new();
            let mut read = pin!(body.read(&mut frame, &cancellation));
            assert!(poll_once(read.as_mut()).await.is_none());
            cancellation.cancel();
            assert!(read.await.is_err());
        }
        latch.release();
        let collected = body::collect(&mut body, &Cancellation::never())
            .await
            .unwrap();
        assert_eq!(collected.data, b"after");
    });
}

#[test]
fn a_reply_reports_readiness_and_trailers_by_variant() {
    let zeroes = Reply::<EmptyBody>::Zeroes(Zeroes::new(1));
    assert!(zeroes.is_ready() && !zeroes.is_empty() && !zeroes.may_have_trailers());
    assert_eq!(zeroes.length(), Some(1));
    let staged = Reply::<EmptyBody>::Staged(Staged::new([Step::Trailers(etag())], None));
    assert!(!staged.is_ready() && staged.may_have_trailers());
    let echo = Reply::Echo(EmptyBody);
    assert!(echo.is_ready() && echo.is_empty() && !echo.may_have_trailers());
    let stream = Reply::Stream(EmptyBody);
    assert!(stream.is_ready() && stream.is_empty() && stream.may_have_trailers());
    assert_eq!(stream.length(), None);
    let buffered = Reply::<EmptyBody>::Buffered(BufferedBody::default());
    assert!(buffered.is_ready());
}

/// A body which breaks one part of the `ReadableBody` contract.
#[derive(Clone, Copy, Debug)]
enum Fault {
    // Keep producing data after a close.
    DataAfterClose,
    // Claim to be non-empty after a close.
    FullAfterClose,
    // Produce different data than expected.
    WrongData,
    // Produce data while claiming to be empty.
    DataWhenEmpty,
    // Produce trailers without admitting it may.
    UndeclaredTrailers,
    // Change the reported length while reading.
    ChangingLength,
    // Produce data after the end.
    DataAfterEnd,
    // Ignore cancellation.
    IgnoresCancellation,
    // Consume data when a read is cancelled.
    CancellationConsumes,
    // Add data to the frame when a read is cancelled.
    CancellationFills,
    // Claim to be rewindable but refuse.
    RefusesRewind,
    // Rewind, but replay nothing.
    ForgetfulRewind,
    // Omit the expected trailers.
    DroppedTrailers,
    // Return from a read without adding data or ending.
    EmptyRead,
}

/// One step of a faulty body: data, or the end with trailers.
#[derive(Debug)]
enum Piece {
    Data(Vec<u8>),
    Trailers,
}

#[derive(Debug)]
struct Faulty {
    fault: Fault,
    frames: Vec<Piece>,
    closed: bool,
    rewound: bool,
    ended: bool,
}

impl Faulty {
    fn sample(fault: Fault) -> Sample<Self> {
        let data = |bytes: &[u8]| Piece::Data(bytes.to_vec());
        let frames = match fault {
            Fault::WrongData => vec![data(b"wrong")],
            Fault::UndeclaredTrailers => vec![data(b"data"), Piece::Trailers],
            _ => vec![data(b"data")],
        };
        let mut frames = frames;
        frames.reverse();
        let sample = Sample::new(
            Self {
                fault,
                frames,
                closed: false,
                rewound: false,
                ended: false,
            },
            "data",
        );
        match fault {
            Fault::DroppedTrailers => sample.with_trailers(&etag()),
            _ => sample,
        }
    }

    fn is(&self, fault: Fault) -> bool {
        std::mem::discriminant(&self.fault) == std::mem::discriminant(&fault)
    }
}

impl ReadableBody for Faulty {
    type Error = BodyError;

    fn is_empty(&self) -> bool {
        if self.closed {
            return !self.is(Fault::FullAfterClose);
        }
        self.is(Fault::DataWhenEmpty)
    }

    fn length(&self) -> Option<u64> {
        (self.is(Fault::ChangingLength) && self.frames.is_empty()).then_some(1)
    }

    fn may_have_trailers(&self) -> bool {
        !self.is(Fault::UndeclaredTrailers)
    }

    fn is_rewindable(&self) -> bool {
        self.is(Fault::RefusesRewind) || self.is(Fault::ForgetfulRewind)
    }

    fn rewind(&mut self) -> bool {
        self.rewound = true;
        self.is(Fault::ForgetfulRewind)
    }

    fn close(&mut self, _: Option<BodyError>) {
        self.closed = true;
        if !self.is(Fault::DataAfterClose) {
            self.frames.clear();
        }
    }

    async fn read(
        &mut self,
        frame: &mut Frame<'_>,
        cancellation: &Cancellation,
    ) -> Result<(), BodyError> {
        if cancellation.check().is_err() && !self.is(Fault::IgnoresCancellation) {
            if self.is(Fault::CancellationConsumes) {
                self.frames.pop();
            }
            if self.is(Fault::CancellationFills) {
                frame.extend(b"x");
            }
            return Err(BodyError::Closed);
        }
        if self.rewound {
            frame.end(None);
            return Ok(());
        }
        if self.is(Fault::EmptyRead) {
            return Ok(());
        }
        match self.frames.pop() {
            Some(Piece::Data(data)) => frame.give(data),
            Some(Piece::Trailers) => frame.end(Some(etag())),
            None if self.ended && self.is(Fault::DataAfterEnd) => frame.extend(b"more"),
            None => {
                self.ended = true;
                frame.end(None);
            }
        }
        Ok(())
    }
}

macro_rules! faults {
    ($($name:ident: $fault:ident => $assertion:ident, $message:literal;)+) => {
        $(
            #[test]
            #[should_panic(expected = $message)]
            fn $name() {
                block_on(body::$assertion(Faulty::sample(Fault::$fault)));
            }
        )+
    };
}

faults! {
    data_after_close_fails: DataAfterClose => read_after_close, "a read after close must mark the end";
    full_after_close_fails: FullAfterClose => empty_after_close, "a closed body must be empty";
    wrong_data_fails: WrongData => read_to_end, "body data";
    data_when_empty_fails: DataWhenEmpty => read_to_end, "an empty body produced data";
    undeclared_trailers_fail: UndeclaredTrailers => read_to_end, "a body without trailers produced them";
    changing_length_fails: ChangingLength => read_to_end, "body length changed while reading";
    data_after_end_fails: DataAfterEnd => end_is_terminal, "a read after the end must mark the end";
    ignored_cancellation_fails: IgnoresCancellation => cancelled_read_consumes_nothing, "a cancelled read must fail";
    consuming_cancellation_fails: CancellationConsumes => cancelled_read_consumes_nothing, "a cancelled read consumed data";
    filling_cancellation_fails: CancellationFills => cancelled_read_consumes_nothing, "a cancelled read changed its frame";
    refused_rewind_fails: RefusesRewind => rewind, "rewind must succeed exactly when the body is rewindable";
    forgetful_rewind_fails: ForgetfulRewind => rewind, "rewound body data";
    dropped_trailers_fail: DroppedTrailers => read_to_end, "body trailers";
    empty_read_fails: EmptyRead => read_to_end, "a body read added nothing and did not end";
}

#[test]
fn a_faulty_body_passes_the_assertions_it_does_not_break() {
    block_on(async {
        body::read_after_close(Faulty::sample(Fault::WrongData)).await;
        body::rewind(Faulty::sample(Fault::WrongData)).await;
    });
}
