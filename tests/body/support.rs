// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http::body::{BufferList, ReadableBody};
use base_scheduler::Cancellation;

// Read the body's next data into a fresh buffer, returning it as a vector and
// whether the read marked the end, which carries no trailers.
pub async fn next_chunk<B: ReadableBody>(
    body: &mut B,
    cancellation: &Cancellation,
) -> Result<(Vec<u8>, bool), B::Error> {
    let mut buffer = BufferList::new();
    let next = body.read(&mut buffer, usize::MAX, cancellation).await?;
    assert!(next.end.as_ref().is_none_or(|end| end.trailers().is_none()));
    let mut data = Vec::new();
    while !buffer.is_empty() {
        let chunk = buffer.front().unwrap_or_default();
        data.extend_from_slice(chunk);
        buffer.advance(chunk.len());
    }
    Ok((data, next.is_end()))
}

// Pass `value` through, requiring it to be `Send`.
pub fn require_send<T: Send>(value: T) -> T {
    value
}
