// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Body collection helpers and the [`readable_body_tests!`](crate::readable_body_tests) suite.
//!
//! The suite follows `protocol-http`'s `AReadableBody` shared behaviour and extends it with the rest of the [`ReadableBody`] contract. Every assertion is a standalone function taking a fresh [`Sample`], so an implementation which supports only part of the contract can call a subset.

use base_http::{
    Fields,
    body::{BufferList, Read, ReadableBody},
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

/// Read `body` into a buffer until it ends, trying each read without waiting
/// first, as consumers do, and requiring that every read adds what it reports,
/// and adds data or reports the end.
pub async fn collect<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<Collected, B::Error> {
    collect_into(body, &mut BufferList::new(), usize::MAX, true, cancellation).await
}

/// Read `body` into `buffer` until it ends, at most `limit` bytes a read, as
/// [`collect`] does, trying each read without waiting first when `try_first`,
/// and requiring that no read adds more than `limit`.
///
/// # Panics
///
/// When `limit` is 0, at which a body need never end.
pub async fn collect_into<B: ReadableBody>(
    body: &mut B,
    buffer: &mut BufferList,
    limit: usize,
    try_first: bool,
    cancellation: &Cancellation,
) -> Result<Collected, B::Error> {
    assert!(limit > 0, "collecting needs a limit above 0");
    let mut collected = Collected::default();
    loop {
        let before = buffer.len();
        let tried = match try_first {
            true => body.try_read(buffer, limit)?,
            false => None,
        };
        let read = match tried {
            Some(read) => read,
            None => body.read(buffer, limit, cancellation).await?,
        };
        assert_eq!(
            buffer.len() - before,
            read.size,
            "a body read added other than it reported"
        );
        assert!(read.size <= limit, "a body read added more than its limit");
        assert!(
            read.size != 0 || read.is_end(),
            "a body read added nothing and did not end"
        );
        if read.size != 0 {
            collected.reads += 1;
        }
        while !buffer.is_empty() {
            let data = buffer.front().unwrap_or_default();
            collected.data.extend_from_slice(data);
            let n = data.len();
            buffer.advance(n);
        }
        if let Some(end) = read.end {
            collected.trailers = end.into_trailers();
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
    /// The trailer fields the body ends with, as `(name, value)` pairs, or `None` for no trailers.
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

    /// Expect the body to end with `fields` as its trailers.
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

/// After `close(None)`, a read reports the end, with no trailers, and adds
/// nothing.
pub async fn read_after_close<B: ReadableBody>(mut sample: Sample<B>) {
    sample.body.close(None);
    let mut buffer = BufferList::new();
    let read = sample
        .body
        .read(&mut buffer, usize::MAX, &Cancellation::never())
        .await;
    assert!(
        matches!(read, Ok(read) if read == Read::ended()) && buffer.is_empty(),
        "a read after close must report the end"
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

/// After a read ends the body, further reads keep reporting the end, without
/// trailers, which a body reports once, and add nothing; a try reports the
/// end too, unless the body never takes data without waiting.
pub async fn end_is_terminal<B: ReadableBody>(mut sample: Sample<B>) {
    let never = Cancellation::never();
    collect(&mut sample.body, &never)
        .await
        .expect("read the body");
    let mut buffer = BufferList::new();
    for _ in 0..2 {
        let read = sample.body.read(&mut buffer, usize::MAX, &never).await;
        assert!(
            matches!(read, Ok(read) if read == Read::ended()) && buffer.is_empty(),
            "a read after the end must report the end again"
        );
        let tried = sample.body.try_read(&mut buffer, usize::MAX);
        assert!(
            matches!(tried, Ok(None)) || matches!(tried, Ok(Some(read)) if read == Read::ended()),
            "a try after the end must report the end again"
        );
        assert!(
            buffer.is_empty(),
            "a try after the end must report the end again"
        );
    }
}

/// A read with a limit of 0 adds nothing and returns at once, reporting the
/// end only when the body knows it has ended, and the body then reads on as
/// usual.
pub async fn read_limit_zero_returns_at_once<B: ReadableBody>(mut sample: Sample<B>) {
    let never = Cancellation::never();
    let mut buffer = BufferList::new();
    let tried = sample.body.try_read(&mut buffer, 0).expect("try the body");
    assert!(
        tried.as_ref().is_none_or(|read| read.size == 0) && buffer.is_empty(),
        "a try at a limit of 0 added data"
    );
    let read = sample
        .body
        .read(&mut buffer, 0, &never)
        .await
        .expect("read the body");
    assert!(
        read.size == 0 && buffer.is_empty(),
        "a read at a limit of 0 added data"
    );
    let ended = tried.is_some_and(|read| read.is_end()) || read.is_end();
    let data = if ended {
        Vec::new()
    } else {
        collect_into(&mut sample.body, &mut buffer, usize::MAX, true, &never)
            .await
            .expect("read the body")
            .data
    };
    assert_eq!(data, sample.data, "body data");
}

/// Reading at most a byte, then three, at a time produces the same data, and
/// the same trailers.
pub async fn read_with_small_limits<B: ReadableBody>(mut sample: Sample<B>) {
    let never = Cancellation::never();
    let collected = collect_into(&mut sample.body, &mut BufferList::new(), 1, true, &never)
        .await
        .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
    assert_eq!(
        collected.trailers.as_ref().map(pairs),
        sample.trailers,
        "body trailers"
    );
    if sample.body.rewind() {
        let collected = collect_into(&mut sample.body, &mut BufferList::new(), 3, false, &never)
            .await
            .expect("read the rewound body");
        assert_eq!(collected.data, sample.data, "rewound body data");
    }
}

/// Reading with `read` alone, never trying first, produces the same data.
pub async fn read_without_trying<B: ReadableBody>(mut sample: Sample<B>) {
    let collected = collect_into(
        &mut sample.body,
        &mut BufferList::new(),
        usize::MAX,
        false,
        &Cancellation::never(),
    )
    .await
    .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
}

/// Reading into buffers of one byte at a time produces the same data.
pub async fn read_into_small_buffers<B: ReadableBody>(mut sample: Sample<B>) {
    let mut buffer = BufferList::with_read_size(1);
    let collected = collect_into(
        &mut sample.body,
        &mut buffer,
        usize::MAX,
        true,
        &Cancellation::never(),
    )
    .await
    .expect("read the body");
    assert_eq!(collected.data, sample.data, "body data");
}

/// Keeping each read's data beyond the buffer, as `take_front` hands it out,
/// while later reads go on into the same buffer, produces the same data.
pub async fn read_keeping_taken_data<B: ReadableBody>(mut sample: Sample<B>) {
    let mut buffer = BufferList::with_read_size(3);
    let never = Cancellation::never();
    let mut kept = Vec::new();
    loop {
        let read = match sample
            .body
            .try_read(&mut buffer, usize::MAX)
            .expect("read the body")
        {
            Some(read) => read,
            None => sample
                .body
                .read(&mut buffer, usize::MAX, &never)
                .await
                .expect("read the body"),
        };
        while let Some(segment) = buffer.take_front(usize::MAX) {
            kept.push(segment);
        }
        if read.is_end() {
            break;
        }
    }
    let data: Vec<u8> = kept
        .iter()
        .flat_map(|segment| segment.iter().copied())
        .collect();
    assert_eq!(data, sample.data, "body data");
}

/// A read with a cancelled token fails without consuming anything.
pub async fn cancelled_read_consumes_nothing<B: ReadableBody>(mut sample: Sample<B>) {
    let cancelled = Cancellation::new();
    cancelled.cancel();
    let mut buffer = BufferList::new();
    assert!(
        sample
            .body
            .read(&mut buffer, usize::MAX, &cancelled)
            .await
            .is_err(),
        "a cancelled read must fail"
    );
    assert!(buffer.is_empty(), "a cancelled read changed its buffer");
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
            read_limit_zero_returns_at_once,
            read_with_small_limits,
            read_into_small_buffers,
            read_keeping_taken_data,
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
