// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Body collection helpers and the [`readable_body_tests!`](crate::readable_body_tests) suite.
//!
//! The suite follows `protocol-http`'s `AReadableBody` shared behaviour and extends it with the rest of the [`ReadableBody`] contract. Every assertion is a standalone function taking a fresh [`Sample`], so an implementation which supports only part of the contract can call a subset.

use base_http::{
    Fields,
    body::{Frame, ReadableBody},
};
use base_scheduler::Cancellation;

/// What a body produced, read to its end.
#[derive(Clone, Debug, Default)]
pub struct Collected {
    /// The concatenated data.
    pub data: Vec<u8>,
    /// The trailers the body ended with, if any.
    pub trailers: Option<Fields>,
    /// The number of reads that added data.
    pub reads: usize,
}

/// Read `body` into a frame until it ends, trying each read without waiting
/// first, as consumers do, and requiring that every read adds data or marks
/// the end.
pub async fn collect<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<Collected, B::Error> {
    collect_into(body, &mut Frame::new(), true, cancellation).await
}

/// Read `body` into `frame` until it ends, as [`collect`] does, trying each
/// read without waiting first when `try_first`.
pub async fn collect_into<B: ReadableBody>(
    body: &mut B,
    frame: &mut Frame<'_>,
    try_first: bool,
    cancellation: &Cancellation,
) -> Result<Collected, B::Error> {
    let mut collected = Collected::default();
    loop {
        if !(try_first && body.try_read(frame)?) {
            body.read(frame, cancellation).await?;
        }
        assert!(
            !frame.is_empty() || frame.is_end(),
            "a body read added nothing and did not end"
        );
        if !frame.is_empty() {
            collected.reads += 1;
        }
        while !frame.is_empty() {
            let data = frame.data();
            collected.data.extend_from_slice(data);
            frame.advance(data.len());
        }
        if frame.is_end() {
            collected.trailers = frame.take_trailers();
            return Ok(collected);
        }
    }
}

/// Read `body` to its end and return its data, panicking if a read fails.
pub async fn payload<B: ReadableBody>(body: &mut B) -> Vec<u8> {
    collect(body, &Cancellation::never())
        .await
        .expect("read the body")
        .data
}

/// A fresh body and the data reading it must produce.
#[derive(Debug)]
pub struct Sample<B> {
    /// A body that has not been read.
    pub body: B,
    /// The concatenated data the body produces.
    pub data: Vec<u8>,
    /// The trailer fields the body ends with, as `(name, value)` pairs, or `None` for no trailer frame.
    pub trailers: Option<Vec<(String, Vec<u8>)>>,
}

impl<B> Sample<B> {
    /// Pair a fresh body with its expected data and no trailers.
    pub fn new(body: B, data: impl Into<Vec<u8>>) -> Self {
        Self {
            body,
            data: data.into(),
            trailers: None,
        }
    }

    /// Expect the body to end with a trailer frame holding `fields`.
    pub fn with_trailers(mut self, fields: &Fields) -> Self {
        self.trailers = Some(pairs(fields));
        self
    }
}

fn pairs(fields: &Fields) -> Vec<(String, Vec<u8>)> {
    fields
        .pairs()
        .iter()
        .map(|field| (field.name().to_owned(), field.value().to_vec()))
        .collect()
}

/// After `close(None)`, a read marks the end and adds nothing.
pub async fn read_after_close<B: ReadableBody>(mut sample: Sample<B>) {
    sample.body.close(None);
    let mut frame = Frame::new();
    let read = sample.body.read(&mut frame, &Cancellation::never()).await;
    assert!(
        read.is_ok() && frame.is_empty() && frame.is_end(),
        "a read after close must mark the end"
    );
}

/// After `close(None)`, the body is empty.
pub async fn empty_after_close<B: ReadableBody>(mut sample: Sample<B>) {
    sample.body.close(None);
    assert!(sample.body.is_empty(), "a closed body must be empty");
}

/// Reading produces the expected data and trailers, with trailers only when the body says it may have them, and its length does not change.
pub async fn read_to_end<B: ReadableBody>(mut sample: Sample<B>) {
    let length = sample.body.length();
    let empty = sample.body.is_empty();
    let trailers = sample.body.may_have_trailers();
    let collected = collect(&mut sample.body, &Cancellation::never())
        .await
        .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
    assert!(
        !empty || collected.reads == 0,
        "an empty body produced data"
    );
    assert!(
        trailers || collected.trailers.is_none(),
        "a body without trailers produced them"
    );
    assert_eq!(
        collected.trailers.as_ref().map(pairs),
        sample.trailers,
        "body trailers"
    );
    assert_eq!(
        sample.body.length(),
        length,
        "body length changed while reading"
    );
}

/// After a read ends the body, further reads keep marking the end and add nothing.
pub async fn end_is_terminal<B: ReadableBody>(mut sample: Sample<B>) {
    let never = Cancellation::never();
    collect(&mut sample.body, &never)
        .await
        .expect("read the body");
    let mut frame = Frame::new();
    for _ in 0..2 {
        frame.reset();
        let read = sample.body.read(&mut frame, &never).await;
        assert!(
            read.is_ok() && frame.is_empty() && frame.is_end(),
            "a read after the end must mark the end"
        );
    }
}

/// Reading with `read` alone, never trying first, produces the same data.
pub async fn read_without_trying<B: ReadableBody>(mut sample: Sample<B>) {
    let collected = collect_into(
        &mut sample.body,
        &mut Frame::new(),
        false,
        &Cancellation::never(),
    )
    .await
    .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
}

/// Reading into frames of one byte at a time produces the same data.
pub async fn read_into_small_frames<B: ReadableBody>(mut sample: Sample<B>) {
    let mut frame = Frame::with_read_size(1);
    let collected = collect_into(&mut sample.body, &mut frame, true, &Cancellation::never())
        .await
        .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
}

/// Reading into a frame over a caller's small slice, as a stream adapter
/// does, produces the same data.
pub async fn read_into_borrowed_frames<B: ReadableBody>(mut sample: Sample<B>) {
    let mut slice = [0u8; 3];
    let mut frame = Frame::borrowing(&mut slice);
    let collected = collect_into(&mut sample.body, &mut frame, true, &Cancellation::never())
        .await
        .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
}

/// A read with a cancelled token fails without consuming anything.
pub async fn cancelled_read_consumes_nothing<B: ReadableBody>(mut sample: Sample<B>) {
    let cancelled = Cancellation::new();
    cancelled.cancel();
    let mut frame = Frame::new();
    assert!(
        sample.body.read(&mut frame, &cancelled).await.is_err(),
        "a cancelled read must fail"
    );
    assert!(
        frame.is_empty() && !frame.is_end(),
        "a cancelled read changed its frame"
    );
    let collected = collect(&mut sample.body, &Cancellation::never())
        .await
        .expect("read the body");
    assert_eq!(
        collected.data, sample.data,
        "a cancelled read consumed data"
    );
}

/// A rewindable body replays its data after a rewind; any other body refuses to rewind.
pub async fn rewind<B: ReadableBody>(mut sample: Sample<B>) {
    let never = Cancellation::never();
    let rewindable = sample.body.is_rewindable();
    collect(&mut sample.body, &never)
        .await
        .expect("read the body");
    assert_eq!(
        sample.body.rewind(),
        rewindable,
        "rewind must succeed exactly when the body is rewindable"
    );
    if rewindable {
        let replay = collect(&mut sample.body, &never)
            .await
            .expect("read the rewound body");
        assert_eq!(replay.data, sample.data, "rewound body data");
    }
}

/// Generate `#[test]` functions checking a [`ReadableBody`] implementation, mirroring `protocol-http`'s `AReadableBody`.
///
/// The runner receives an async closure taking a fresh [`Sample`]. It constructs the body and its expected data for each case, drives the future to completion, and owns any deadline. Invoke it inside a dedicated module:
///
/// ```
/// use base_http::body::BufferedBody;
/// use base_http_fixtures::body::Sample;
///
/// fn run(test: impl AsyncFnOnce(Sample<BufferedBody>)) {
///     let body = BufferedBody::new([b"Hello".to_vec(), b" World".to_vec()]);
///     futures_lite::future::block_on(test(Sample::new(body, "Hello World")));
/// }
///
/// mod buffered {
///     base_http_fixtures::readable_body_tests!(run: super::run);
/// }
/// # fn main() {}
/// ```
#[macro_export]
macro_rules! readable_body_tests {
    (run: $run:path $(,)?) => {
        $crate::__readable_body_cases! { $run;
            read_after_close,
            empty_after_close,
            read_to_end,
            end_is_terminal,
            read_without_trying,
            read_into_small_frames,
            read_into_borrowed_frames,
            cancelled_read_consumes_nothing,
            rewind,
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __readable_body_cases {
    ($run:path; $($name:ident),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                $run(async |sample| $crate::body::$name(sample).await);
            }
        )+
    };
}
