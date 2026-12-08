// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) over Base HTTP bodies. The [`wire`] module is the protocol without I/O: a frame decoder and encoder that any I/O model can drive.
#![doc = include_str!("../readme.md")]
#![forbid(unsafe_code)]

pub mod wire;
