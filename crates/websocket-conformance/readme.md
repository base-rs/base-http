# Base HTTP WebSocket Conformance

A conformance suite for WebSocket ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)) servers and clients, built on [base-conformance](https://github.com/base-rs/base-conformance): the 517 cases of [Autobahn|Testsuite](https://github.com/crossbario/autobahn-testsuite)'s sections 1 to 10, 12 and 13, run against servers and against clients, the last two of which check the permessage-deflate extension ([RFC 7692](https://www.rfc-editor.org/rfc/rfc7692.html)), and cases of RFC 6455 §4's opening handshake, which Autobahn does not vary, 7 for servers and 8 for clients. A test peer speaks to the implementation over TCP and judges what it sends with a reference model of its own, which shares no code with any implementation: the suite never depends on base-http-websocket or any other Base protocol crate, as its manifest's `forbidden` list records.

## Usage

An implementation runs the suite from its own tests, as a development dependency, with a function that starts the implementation for each case. A server under test echoes every text and binary message, as it does for Autobahn's fuzzing client:

```rust,ignore
use base_conformance::{Completed, network::ServerCase};
use base_http_websocket_conformance::WebSocket;

fn run(case: ServerCase<WebSocket>) -> Completed<WebSocket> {
    let server = start_echo_server();
    case.run(server.address())
}

base_http_websocket_conformance::server_tests! { run: run }
```

A server given by its address is asked for `/`, with the address as `Host`; one serving WebSocket at another path, or checking `Host`, is given by its URL, as `case.run(ServerTarget::at(ServerUrl::parse(&format!("ws://localhost:{}/chat", server.address().port()), WebSocket::SCHEMES)?, vec![server.address()]))`.

A client under test is given the URL of each case, `ws://ADDRESS/cases/IDENTIFIER`, at a port of the case's own, as the runner's native routing names it, connects to it and echoes every message:

```rust,ignore
fn run(case: ClientCase<WebSocket>) -> Completed<WebSocket> {
    case.run(|url| run_echo_client(url))
}

base_http_websocket_conformance::client_tests! { run: run }
```

Each macro generates one test per case, in a module per section of RFC 6455, such as `section_5_5::ping_with_text`. A case is named by its role and identifier, and each case ported from Autobahn has the same identifier as a server case and as a client case, so an implementation of both invokes each macro in a module of its own, such as `conformance::server` and `conformance::client`. A test passes when the case's verdict is a pass, or informational; an implementation lists the cases it does not pass, with its reasons, as `expect: { case: non_strict("reason"), other: failing("reason") }`. The cases of permessage-deflate need the feature: an implementation that supports it declares it, as `features: [PermessageDeflate]`, and its cases are otherwise unimplemented, and not run. `server_cases`, `client_cases` and `server_and_client_cases` return the cases as values, and `case(role, identifier)` one case, built alone.

## Runner

With the `runner` feature, the `base-http-websocket-conformance` binary runs the cases against a server or client outside Rust's tests, as base-conformance's runner does: `run --server URL` against the server a `ws://` URL names, such as `ws://127.0.0.1:9001/`, whose opening handshake requests the URL's path and query with its authority as `Host`, or a `wss://` URL with the `tls` feature and `--trust-root FILE`, the certificates to trust, in PEM, which it requires, with `--server-name NAME` to verify the server as another name than the URL's host; with `--feature permessage-deflate` for one that supports it, `run -- COMMAND` against a client started once per case with the case's URL as its last argument, `--expect expect.json` to list the verdicts other than a pass it expects, by role, as `{"server": {"case": {"non_strict": "reason"}}, "client": {...}}`, `list` to print every case with its reference and steps, and `export` for the cases in a language-independent form, the server cases' frames encoded for `ws://localhost/`, in which a request's target or field value that is the server's is `{"server": "request_target"}` or `{"server": "authority"}`. `clients` runs the client cases against a client that connects to the runner for each case instead, as Autobahn's fuzzing server drives one: `clients [--listen HOST:PORT] [--routing native|autobahn]`, followed by `run`'s options but the target, listens at `127.0.0.1:9001` by default, and logs the URL it listens at to standard error. Natively, `GET /cases` lists the cases as JSON, `{"version": 1, "cases": [{"id": "empty_ping", "url": "ws://127.0.0.1:9001/cases/empty_ping"}, …]}`, over plain HTTP or as a WebSocket message, `/cases/{id}` runs one, and the run ends once each has run; with `--routing autobahn`, a client written for Autobahn's fuzzing server, which asks for `/getCaseCount`, runs `/runCase?case=N&agent=NAME`, and asks for `/updateReports`, runs unchanged, with the cases numbered as Autobahn numbers them. Either ends, too, when no client connects for `--client-connect-time-limit`. The `routing` module's documentation describes both, and where the second differs from Autobahn's. `run --report report.jsonl` writes a JSON Lines report, and `compare Autobahn report.jsonl index.json` compares it with the `index.json` of an Autobahn report of one agent, listing each case on which the two disagree; a case whose `behaviorClose` fails is a failure there, as the suite judges a case's messages and its close together.

## Cases

The cases are grouped by the section of RFC 6455 each checks, each citing its requirement:

| Module | RFC 6455 | Autobahn |
| --- | --- | --- |
| `section_4` | §4, the opening handshake | none |
| `section_5_2` | §5.2, reserved bits and opcodes | 3, 4 |
| `section_5_4` | §5.4, fragmentation | 5 |
| `section_5_5` | §5.5, pings and pongs | 2 |
| `section_5_6` | §5.6, data frames | 1, 9, 10 |
| `section_7` | §7, closing | 7 |
| `section_8_1` | §8.1, UTF-8 | 6 |
| `permessage_deflate` | RFC 7692 §7.1 and §7.2, permessage-deflate | 12, 13 |

The ported cases keep Autobahn's frames, timings and expectations, judged as they arrive rather than once the connection is lost, and Autobahn's identifier as their origin; `license-autobahn.md` lists where they differ. In sections 12 and 13, the peer compresses with miniz_oxide for the default window, and with its own compressor for a smaller one, and decompresses what the implementation sends with a DEFLATE decoder of its own, which checks every back-reference against the window and context the agreed parameters allow. Their messages are taken from Autobahn's data, in `data/`, which `data/readme.md` describes, but for a photograph and a paper that cannot be redistributed, for which the suite generates data of the same size and character. A full run of either role sends 11 GB of payload, from the 1,000 echoes of each case. `scripts/cases.py` writes the case list, `src/list.rs`, from its table; run `python3 -I scripts/cases.py` in this directory after changing it, and `python3 -I scripts/cases.py --autobahn index.json` to check the table against the cases of an Autobahn report.

The suite's own tests run every case against a reference server and client in `tests/reference`, written for them over blocking TCP with framing of their own and permessage-deflate through flate2 and zlib-rs, and selected cases against variants of it that each break one requirement, which the suite must grade as RFC 6455, RFC 7692 and Autobahn do. In a debug build they run a selection of the permessage-deflate cases; `cargo test --release --test reference -- --ignored` runs all of them.

## License

The suite is MIT, as `license.md` says, but for the cases ported from Autobahn|Testsuite, which are Apache-2.0, as `license-autobahn.md` says: the crate is `MIT AND Apache-2.0`. `.contributors.toml` records those files as coming from the origin `autobahn`, so `cargo bake license:update` gives their Rust sources the Apache License's header and writes the license, their copyright and their list at the top of `license-autobahn.md`, keeping the notes below it. The forms of the extension model's permessage-deflate offers and responses, and the arguments of Autobahn's requests of an offer, come from Autobahn|Python, which is MIT, as `license-autobahn.md` says, and `license.md` lists its holder.

## See Also

- [`base-conformance`](https://docs.rs/base-conformance), the scaffolding the suite is built on: cases, verdicts, transcripts and the test macros.
- [`base-http-websocket`](https://docs.rs/base-http-websocket), Base's WebSocket implementation, whose tests run this suite.
- [Autobahn|Testsuite](https://github.com/crossbario/autobahn-testsuite), whose cases the suite ports.
