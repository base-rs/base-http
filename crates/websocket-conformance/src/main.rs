// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's runner: `run` against the server at `--server URL`, or a client started by the command after `--`; `clients`, against a client that connects to one listener for each case; `list`; `export`; and `compare Autobahn REPORT index.json`.

fn main() -> std::process::ExitCode {
    base_conformance::runner::exit_code(base_http_websocket_conformance::runner::execute(
        std::env::args().skip(1),
        &mut std::io::stdout(),
    ))
}
