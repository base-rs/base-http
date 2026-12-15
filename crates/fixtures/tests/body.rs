// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The `ReadableBody` suite passes for the fixture bodies and fails for bodies which break each part of the contract.
use base_http::{
    Fields,
    body::{BodyBuffer, BodyError, BufferedBody, EmptyBody, Read, ReadableBody},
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
            let mut buffer = BodyBuffer::new();
            let mut read = pin!(body.read(&mut buffer, usize::MAX, &cancellation));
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
    assert!(!zeroes.is_empty() && !zeroes.may_have_trailers());
    assert_eq!(zeroes.length(), Some(1));
    let staged = Reply::<EmptyBody>::Staged(Staged::new([Step::Trailers(etag())], None));
    assert!(staged.may_have_trailers());
    let echo = Reply::Echo(EmptyBody);
    assert!(echo.is_empty() && !echo.may_have_trailers());
    let stream = Reply::Stream(EmptyBody);
    assert!(stream.is_empty() && stream.may_have_trailers());
    assert_eq!(stream.length(), None);
    let buffered = Reply::<EmptyBody>::Buffered(BufferedBody::default());
    assert!(buffered.is_empty());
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
    // Add data to the buffer when a read is cancelled.
    CancellationFills,
    // Claim to be rewindable but refuse.
    RefusesRewind,
    // Rewind, but replay nothing.
    ForgetfulRewind,
    // Omit the expected trailers.
    DroppedTrailers,
    // Return from a read without adding data or ending.
    EmptyRead,
    // Report a size other than the data a read added.
    WrongSize,
    // Add more data than a read's limit.
    IgnoresLimit,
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
    buffers: Vec<Piece>,
    closed: bool,
    rewound: bool,
    ended: bool,
}

impl Faulty {
    fn sample(fault: Fault) -> Sample<Self> {
        let data = |bytes: &[u8]| Piece::Data(bytes.to_vec());
        let buffers = match fault {
            Fault::WrongData => vec![data(b"wrong")],
            Fault::UndeclaredTrailers => vec![data(b"data"), Piece::Trailers],
            _ => vec![data(b"data")],
        };
        let mut buffers = buffers;
        buffers.reverse();
        let sample = Sample::new(
            Self {
                fault,
                buffers,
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
        (self.is(Fault::ChangingLength) && self.buffers.is_empty()).then_some(1)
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
            self.buffers.clear();
        }
    }

    async fn read(
        &mut self,
        buffer: &mut BodyBuffer,
        limit: usize,
        cancellation: &Cancellation,
    ) -> Result<Read, BodyError> {
        if cancellation.check().is_err() && !self.is(Fault::IgnoresCancellation) {
            if self.is(Fault::CancellationConsumes) {
                self.buffers.pop();
            }
            if self.is(Fault::CancellationFills) {
                buffer.extend(b"x");
            }
            return Err(BodyError::Closed);
        }
        if self.rewound {
            return Ok(Read::ended());
        }
        if self.is(Fault::EmptyRead) {
            return Ok(Read::more(0));
        }
        if limit == 0 {
            return Ok(Read::more(0));
        }
        Ok(match self.buffers.pop() {
            Some(Piece::Data(mut data)) => {
                if data.len() > limit && !self.is(Fault::IgnoresLimit) {
                    self.buffers.push(Piece::Data(data.split_off(limit)));
                }
                let size = data.len() + usize::from(self.is(Fault::WrongSize));
                buffer.give(data);
                Read::more(size)
            }
            Some(Piece::Trailers) => Read::last(0, Some(etag())),
            None if self.ended && self.is(Fault::DataAfterEnd) => {
                buffer.extend(b"more");
                Read::last(4, None)
            }
            None => {
                self.ended = true;
                Read::ended()
            }
        })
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
    data_after_close_fails: DataAfterClose => read_after_close, "a read after close must report the end";
    full_after_close_fails: FullAfterClose => empty_after_close, "a closed body must be empty";
    wrong_data_fails: WrongData => read_to_end, "body data";
    data_when_empty_fails: DataWhenEmpty => read_to_end, "an empty body produced data";
    undeclared_trailers_fail: UndeclaredTrailers => read_to_end, "a body without trailers produced them";
    changing_length_fails: ChangingLength => read_to_end, "body length changed while reading";
    data_after_end_fails: DataAfterEnd => end_is_terminal, "a read after the end must report the end again";
    ignored_cancellation_fails: IgnoresCancellation => cancelled_read_consumes_nothing, "a cancelled read must fail";
    consuming_cancellation_fails: CancellationConsumes => cancelled_read_consumes_nothing, "a cancelled read consumed data";
    filling_cancellation_fails: CancellationFills => cancelled_read_consumes_nothing, "a cancelled read changed its buffer";
    refused_rewind_fails: RefusesRewind => rewind, "rewind must succeed exactly when the body is rewindable";
    forgetful_rewind_fails: ForgetfulRewind => rewind, "rewound body data";
    dropped_trailers_fail: DroppedTrailers => read_to_end, "body trailers";
    empty_read_fails: EmptyRead => read_to_end, "a body read added nothing and did not end";
    wrong_size_fails: WrongSize => read_to_end, "a body read added other than it reported";
    ignored_limit_fails: IgnoresLimit => read_with_small_limits, "a body read added more than its limit";
}

#[test]
fn a_faulty_body_passes_the_assertions_it_does_not_break() {
    block_on(async {
        body::read_after_close(Faulty::sample(Fault::WrongData)).await;
        body::rewind(Faulty::sample(Fault::WrongData)).await;
    });
}
