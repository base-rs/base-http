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
    unmask_from(data, key);
}

// Unmask `data`, which starts where `key` does, as `apply_mask` does: a whole
// fragment, without working out where in the key it starts.
#[inline]
pub(crate) fn unmask_from(data: &mut [u8], key: [u8; 4]) {
    if data.len() < 32 {
        // No whole block: words, then bytes, where the caller is.
        let word = u32::from_ne_bytes(key);
        let (words, rest) = data.as_chunks_mut::<4>();
        for bytes in words {
            *bytes = (u32::from_ne_bytes(*bytes) ^ word).to_ne_bytes();
        }
        for (byte, key) in rest.iter_mut().zip(key) {
            *byte ^= key;
        }
        return;
    }
    unmask_blocks(data, key);
}

// Whole blocks, then the rest, out of line, as `unmask_ascii_blocks`.
#[inline(never)]
fn unmask_blocks(data: &mut [u8], key: [u8; 4]) {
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

// Unmask `data` as `apply_mask` does, and return whether every unmasked byte
// is ASCII, which is text without a further check: one pass over the bytes
// rather than one to unmask and one to check them.
#[inline]
pub(crate) fn unmask_ascii(data: &mut [u8], key: [u8; 4], offset: usize) -> bool {
    if data.len() < 32 {
        // No whole block: words, then bytes, where the caller is.
        let shift = offset % 4;
        let key = [
            key[shift],
            key[(shift + 1) % 4],
            key[(shift + 2) % 4],
            key[(shift + 3) % 4],
        ];
        let word = u32::from_ne_bytes(key);
        let mut any = 0;
        let (words, rest) = data.as_chunks_mut::<4>();
        for bytes in words {
            let unmasked = u32::from_ne_bytes(*bytes) ^ word;
            *bytes = unmasked.to_ne_bytes();
            any |= unmasked;
        }
        let mut any = any.to_ne_bytes().iter().fold(0, |any, byte| any | byte);
        for (byte, key) in rest.iter_mut().zip(key) {
            *byte ^= key;
            any |= *byte;
        }
        return any & 0x80 == 0;
    }
    unmask_ascii_blocks(data, key, offset)
}

// Kept out of line: inlined into a large caller, its accumulator is kept on
// the stack, and each block waits for it, which costs 1 KiB of text more than
// twice the cycles.
#[inline(never)]
fn unmask_ascii_blocks(data: &mut [u8], key: [u8; 4], offset: usize) -> bool {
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
    let mut seen = [0u8; 32];
    let (blocks, rest) = data.as_chunks_mut::<32>();
    for bytes in blocks {
        for ((byte, key), seen) in bytes.iter_mut().zip(block).zip(seen.iter_mut()) {
            *byte ^= key;
            *seen |= *byte;
        }
    }
    let mut any = seen.iter().fold(0, |any, byte| any | byte);
    let word = u32::from_ne_bytes(key);
    let (words, rest) = rest.as_chunks_mut::<4>();
    for bytes in words {
        let unmasked = u32::from_ne_bytes(*bytes) ^ word;
        *bytes = unmasked.to_ne_bytes();
        any |= unmasked
            .to_ne_bytes()
            .iter()
            .fold(0, |any, byte| any | byte);
    }
    for (byte, key) in rest.iter_mut().zip(key) {
        *byte ^= key;
        any |= *byte;
    }
    any & 0x80 == 0
}

/// Append `payload` to `output`, masked with `key` from `offset` onwards, as a
/// client sends a payload it cannot mask in place because it is borrowed. It
/// copies the payload once.
pub fn mask_into(output: &mut Vec<u8>, payload: &[u8], key: [u8; 4], offset: usize) {
    let start = output.len();
    output.extend_from_slice(payload);
    apply_mask(&mut output[start..], key, offset);
}
