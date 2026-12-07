// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Mask or unmask `data` in place with `key`, as RFC 6455's section 5.3
/// defines: byte `i` of a frame's payload is XORed with `key[i % 4]`.
/// `offset` is the position of `data`'s first byte within the payload, so a
/// payload can be masked in pieces.
///
/// It works on 8-byte words, which the compiler vectorises, in safe code.
pub fn apply_mask(data: &mut [u8], key: [u8; 4], offset: usize) {
    let shift = offset % 4;
    let key = [
        key[shift],
        key[(shift + 1) % 4],
        key[(shift + 2) % 4],
        key[(shift + 3) % 4],
    ];
    let word = u64::from_ne_bytes([
        key[0], key[1], key[2], key[3], key[0], key[1], key[2], key[3],
    ]);
    let (words, rest) = data.as_chunks_mut::<8>();
    for bytes in words {
        *bytes = (u64::from_ne_bytes(*bytes) ^ word).to_ne_bytes();
    }
    // Each word covers two whole keys, so the rest starts at the key's start.
    for (index, byte) in rest.iter_mut().enumerate() {
        *byte ^= key[index % 4];
    }
}

/// Append `payload` to `output`, masked with `key` from `offset` onwards, as a
/// client sends a payload it cannot mask in place because it is borrowed. It
/// copies the payload once.
pub fn mask_into(output: &mut Vec<u8>, payload: &[u8], key: [u8; 4], offset: usize) {
    let start = output.len();
    output.extend_from_slice(payload);
    apply_mask(&mut output[start..], key, offset);
}
