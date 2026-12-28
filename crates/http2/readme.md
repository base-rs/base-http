# Base HTTP/2

HTTP/2 ([RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)) for Base, following the [HTTP/2 design](https://github.com/base-rs/base-http/blob/main/design/http2.md). Its core is usable without a scheduler: given input bytes and the current time, it produces events and output bytes, so fragmented, coalesced and adversarial input can be tested deterministically.
