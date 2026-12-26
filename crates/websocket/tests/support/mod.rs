// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! What the `websocket` suite shares with the `allocations` target.

use base_http_websocket::wire::{Encoder, MessageKind, apply_mask};

pub const KEY: [u8; 4] = [9, 8, 7, 6];

// A client's masked frame.
pub fn frame(encoder: &mut Encoder, kind: MessageKind, last: bool, payload: &[u8]) -> Vec<u8> {
    let header = encoder.data(kind, last, payload.len(), Some(KEY));
    let mut frame = header.as_ref().to_vec();
    let start = frame.len();
    frame.extend_from_slice(payload);
    apply_mask(&mut frame[start..], KEY, 0);
    frame
}
