// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// These tests bound how long a session's close takes by the wall clock, so
// they are their own target, apart from the websocket suite's other tests,
// which would otherwise run beside them and could delay them past the bounds.

mod server;
mod support;
mod tcp;
