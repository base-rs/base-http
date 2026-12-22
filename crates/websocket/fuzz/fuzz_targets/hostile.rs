// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Some inputs leak a read on purpose, as an application may: run it with
// `ASAN_OPTIONS=detect_leaks=0`.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: &[u8]| base_http_websocket::fuzz_hostile(input));
