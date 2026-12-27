# HPACK Fixtures

Conformance fixtures for `base-http-hpack`, imported unchanged except where noted. The source is MIT licensed; its license file is kept beside the fixtures.

## `protocol-hpack`

From [`protocol-hpack`](https://github.com/socketry/protocol-hpack) at `e572ccf0d291821915bc9d2d57425c7435b7483b` (1.5.1), the revision the [HTTP/2 requirements](../../../../design/http2.md#reference-implementation-and-its-defects) review; see `protocol-hpack/license.md`.

- `protocol-hpack/rfc7541/*.json` are `test/protocol/hpack/rfc7541/*.yaml`, the RFC 7541 Appendix C examples with the expected dynamic table after each block, converted from YAML to JSON with symbol keys and values written as strings. Their content is otherwise unchanged; `tests/hpack/rfc7541.rs` runs them as `test/protocol/hpack/rfc7541.rb` does.
- `protocol-hpack/sequence1.json` is `test/protocol/hpack/sequence1.json`, a sequence of response field lists that `tests/hpack/round_trip.rs` encodes and decodes as `test/protocol/hpack/compressor.rb` does.

## hpack-test-case

The whole of [hpack-test-case](https://github.com/http2jp/hpack-test-case) is vendored by the HPACK conformance suite, `base-http-hpack-conformance`, in `crates/hpack-conformance/fixtures/hpack-test-case`. `tests/hpack/conformance.rs` runs the suite: every implementation's encoded stories are decoded, and every `raw-data` story is encoded and decoded again by the suite's own model. `tests/hpack/hpack_test_case.rs` takes the suite's raw stories 00, 01, 03 and 15 and encodes each with every encoder configuration, decoding again by this decoder and by `fluke-hpack`.
