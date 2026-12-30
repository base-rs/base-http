# Base HTTP/2

HTTP/2 ([RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)) for Base, following the [HTTP/2 design](https://github.com/base-rs/base-http/blob/main/design/http2.md). Its core is usable without a scheduler: given input bytes and the current time, it produces events and output bytes, so fragmented, coalesced and adversarial input can be tested deterministically.

## See Also

- [`base-http-hpack`](https://docs.rs/base-http-hpack) compresses this crate's field sections.
- [`base-http`](https://docs.rs/base-http) defines the HTTP semantics that HTTP/2 carries.
- [`base-http-server`](https://docs.rs/base-http-server) and [`base-http-client`](https://docs.rs/base-http-client) serve and make calls over this crate with their `http2` feature.
