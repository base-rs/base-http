// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

// Lingering's tests, and TLS's close tests, bound how long a close takes by the
// wall clock, so they are their own target, apart from the server suite's other
// tests, which would otherwise run beside them and could delay them past the
// bounds. The TLS tests stay together, as they share their helpers.

mod lingering;
mod support;
mod tls;
