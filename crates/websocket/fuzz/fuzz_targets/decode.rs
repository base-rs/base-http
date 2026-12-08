// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| base_http_websocket::fuzz_decode(input));
