// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

/// Mask or unmask `data` in place with `key`, as RFC 6455's section 5.3
/// defines: byte `i` of a frame's payload is XORed with `key[i % 4]`.
/// `offset` is the position of `data`'s first byte within the payload, so a
/// payload can be masked in pieces.
///
/// It works on 32-byte blocks, which the compiler turns into vector
/// instructions, then on whole keys, in safe code.
#[inline]
pub fn apply_mask(data: &mut [u8], key: [u8; 4], offset: usize) {
    let shift = offset % 4;
    let key = [
        key[shift],
        key[(shift + 1) % 4],
        key[(shift + 2) % 4],
        key[(shift + 3) % 4],
    ];
    let mut block = [0; 32];
    for (index, byte) in block.iter_mut().enumerate() {
        *byte = key[index % 4];
    }
    let (blocks, rest) = data.as_chunks_mut::<32>();
    for bytes in blocks {
        for (byte, key) in bytes.iter_mut().zip(block) {
            *byte ^= key;
        }
    }
    // Each block covers whole keys, so the rest starts at the key's start.
    let word = u32::from_ne_bytes(key);
    let (words, rest) = rest.as_chunks_mut::<4>();
    for bytes in words {
        *bytes = (u32::from_ne_bytes(*bytes) ^ word).to_ne_bytes();
    }
    for (byte, key) in rest.iter_mut().zip(key) {
        *byte ^= key;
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
