# Migrating from Autobahn

This guide moves a WebSocket server's conformance job from Autobahn|Testsuite's `fuzzingclient`, run in Docker, to this suite's runner: one binary, without Docker or Python 2, that runs the same cases and a few more, and fails the job when a verdict is not the one the implementation expects.

The suite ports Autobahn's sections 1 to 10, 12 and 13, and keeps Autobahn's number as each case's origin, so a report can be compared with Autobahn's case by case. It adds cases of RFC 6455 §4's opening handshake, which Autobahn does not vary. `license-autobahn.md` lists where the port differs from Autobahn.

## Install the runner

The runner is the crate's binary, behind its `runner` feature, and its `tls` feature for a server at a `wss://` URL, as `--features runner,tls`, which builds rustls with aws-lc-rs. The crate is not yet published; until it is, install it from a checkout of base-http:

```sh
cargo install --locked --path crates/websocket-conformance --features runner
```

Once it is published:

```sh
cargo install --locked base-http-websocket-conformance --features runner
```

`base-http-websocket-conformance list` prints every case with its identifier, its Autobahn number, the requirement it checks and its steps.

## Run it against a server

A server under test echoes every text and binary message, as it does for Autobahn's fuzzing client: the same echo server serves both. Start it, then run every server case against its URL:

```sh
base-http-websocket-conformance run --server ws://127.0.0.1:9001/ --feature permessage-deflate \
	--report report.jsonl --transcripts transcripts
```

The server is given by its URL, as Autobahn's `url` gives it: `ws://HOST:PORT/PATH`, or `wss://` for a server that speaks TLS, with a runner built with `tls`. The runner trusts no certificates of its own: `--trust-root FILE` gives those to trust, in PEM, and the server's certificate is verified as the URL's host, or as the name `--server-name NAME` gives. The opening handshake requests the URL's path and query, `/` when it has none, with the URL's host and port as its `Host`, the port left out when it is the scheme's, 80 or 443.

`--feature permessage-deflate` declares that the server supports permessage-deflate (RFC 7692), for sections 12 and 13. Without it, those cases are not run, and their verdict is unimplemented. With it, a server that declines the default offer fails 12, 13.1 and 13.7; one that declines 13.2's `server_no_context_takeover` is non-strict, and one that declines a window in 13.3 to 13.6 informational, as RFC 7692 lets it.

## Map `fuzzingclient.json`

Autobahn's specification selects the cases to run; the suite runs every case, and the implementation lists the verdicts it expects other than a pass, each with its reason, in an expectations file given with `--expect`.

| `fuzzingclient.json` | The runner |
| --- | --- |
| `servers`, each `agent` and `url` | one `run --server URL` for each server, with the same URL |
| `cases: ["*"]` | the default: every case |
| `cases` of a few | `--case NAME`, once for each; the report is then partial |
| `exclude-cases` | an entry in the expectations file for each case that does not pass |
| `exclude-agent-cases` | the same, in that implementation's expectations file |
| `outdir` | `--report`, `--transcripts` and `--junit` |

An expectations file lists the cases of each role by the suite's identifiers:

```json
{
	"server": {
		"surrogate_in_text": {"failing": "closes with 1002, where RFC 6455 §8.1 requires 1007"},
		"invalid_byte_in_pieces": {"non_strict": "checks UTF-8 once the message is whole"}
	}
}
```

An entry is `failing` or `non_strict`. A case that is informational need not be listed, and a case that is unimplemented cannot be: an implementation leaves out a feature by not declaring it. The runner checks every entry against the suite: a case that does not exist, or one listed as failing that passes, fails the run, with `listed as failing (…), but passes: remove the entry`. Where an excluded Autobahn case is never seen again, an entry is removed as soon as the implementation is fixed.

To find the suite's identifiers for an Autobahn pattern, read them from a report's origins:

```sh
jq -r 'select(.record == "case" and ((.origin.identifier // "") | test("^(6\\.|7\\.13\\.)"))) | .identifier' report.jsonl
```

To start an expectations file from a first run, list every case that did not pass, then replace each `TODO` with the reason:

```sh
jq -s '{server: (map(select(.record == "case" and (.verdict.kind == "fail" or .verdict.kind == "non-strict")))
	| map({key: .identifier, value: {(if .verdict.kind == "fail" then "failing" else "non_strict" end): "TODO"}})
	| from_entries)}' report.jsonl > expect.json
```

Autobahn excludes a case by not running it, so an excluded case may pass, or fail for a reason nobody recorded. Run without the old exclusions first, and list only what still does not pass.

## Read the results

The runner prints a summary by verdict, then each unexpected verdict with the step that decided it, what was expected and what was observed, and Autobahn's grade for the same observation:

```text
websocket: 524 cases against a server
pass: 442, non-strict: 0, informational: 3, unimplemented: 0, fail: 79, not applicable: 0
79 unexpected

surrogate_in_text: verdict fail, not listed in the implementation's expectations
  surrogate_in_text (Autobahn 6.3.1, RFC 6455 §8.1)
    step 3: expect within 1 s, one of: a close with the code 1007 or no code, captured as `close`; the transport closing, ending with pass
      no alternative matched
        the close code: expected the code 1007, observed 1002
        the records: expected the transport closing, observed the frame close 0x8 1002 "invalid UTF-8 in text frame!"
    Autobahn's grade: WRONG CODE
```

It exits with failure when any verdict is unexpected. The verdicts are Autobahn's: `OK` is a pass; `NON-STRICT`, `INFORMATIONAL` and `UNIMPLEMENTED` are non-strict, informational and unimplemented; `FAILED`, `WRONG CODE`, `UNCLEAN` and `FAILED BY CLIENT` are each a failure. A job that, like many, fails on anything but `OK` and `INFORMATIONAL` in either of Autobahn's `behavior` and `behaviorClose` keeps its meaning, but for a server that declines a window in 13.3 to 13.6, which Autobahn grades `UNIMPLEMENTED` and the suite informational, as RFC 7692 lets it decline.

`--report` writes JSON Lines: a first record of the run, then one record for each case, with its identifier, origin, the requirement it checks, its verdict and the verdict's reasons. `--transcripts DIRECTORY` keeps every case's transcript, the bytes each side sent with their times, in a directory for each role; `--junit FILE` writes JUnit XML, for a CI system that shows it.

While migrating, compare a report with an Autobahn run's `index.json` of the same server, which must be of one agent:

```sh
base-http-websocket-conformance compare Autobahn report.jsonl reports/index.json
```

It lists every case on which the two disagree, by Autobahn's number, and every case Autobahn did not run, as `no verdict upstream`. A partial report, from a run with `--case`, cannot be compared.

## Run it in CI

A job installs the runner, starts the echo server, and runs the cases with the implementation's expectations. For a Ruby server, as with GitHub Actions:

```yaml
name: WebSocket Conformance

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v4
    - uses: ruby/setup-ruby@v1
      with:
        ruby-version: "3.4"
        bundler-cache: true
    - uses: dtolnay/rust-toolchain@stable
    - uses: actions/cache@v4
      with:
        path: ~/.cargo
        key: websocket-conformance-${{ runner.os }}
    - name: Install the runner
      run: cargo install --locked base-http-websocket-conformance --features runner
    - name: Run the server cases
      timeout-minutes: 30
      run: ruby conformance/server.rb
    - uses: actions/upload-artifact@v4
      if: always()
      with:
        name: conformance
        path: conformance/report
```

where `conformance/server.rb` starts the server, waits for its port, runs `base-http-websocket-conformance run --server ws://127.0.0.1:9001/ --feature permessage-deflate --expect conformance/expect.json --report conformance/report/report.jsonl --junit conformance/report/junit.xml`, stops the server, and exits with the runner's status. The report is enough to read the verdicts; add `--transcripts DIRECTORY` locally for the bytes of each case, which for every server case with permessage-deflate come to some 370 MB, too much to upload on every run.

A Rust implementation runs the suite from its own tests instead, as a development dependency, with `server_tests!` and `client_tests!` and their `expect` entries, which the readme describes; the runner is then only for comparing with Autobahn, or for a server outside the test process.

## Clients

Autobahn tests a client with its `fuzzingserver`: the client asks it for `getCaseCount`, runs each case at `runCase?case=N&agent=NAME`, and asks for `updateReports`. The runner's `clients` command takes the fuzzing server's place, listening as it does, and with `--routing autobahn` answers the same URLs, so that the same client runs unchanged against it:

```sh
base-http-websocket-conformance clients --routing autobahn --listen 127.0.0.1:9001 --feature permessage-deflate \
	--report report.jsonl
```

It takes `run`'s options but the target, and ends the run when the client asks for `updateReports` or `stopServer`, or when no connection arrives for `--client-connect-time-limit`, 10 s by default; a case the client has not run then fails. Autobahn's own client, `wstest -m testeeclient -w ws://127.0.0.1:9001`, runs unchanged this way. Where the routing differs from Autobahn's server:

- `updateReports` ends the run, whatever `shutdownOnComplete` says, where Autobahn's server goes on, and `stopServer` writes the report, as the runner must finish to write it: a client that asks for `updateReports` before its last case, or for `getCaseStatus` after it, does not run as under Autobahn.
- `getCaseCount` counts the cases the run offers: Autobahn's, in Autobahn's order, then the 8 cases of RFC 6455 §4. `case=N` is the Nth of those, which is Autobahn's case N with `--feature permessage-deflate`, and without it for Autobahn's sections 1 to 10, as sections 12 and 13, which need permessage-deflate, are Autobahn's last. `casetuple=6.4.1` names a case by its Autobahn number.
- Each case runs once: a case that has run is refused with 409, a case out of range, or a `casetuple` the run does not offer, with 404, and `getCaseStatus` of a case that has not run with 404.
- `agent` is required, as Autobahn requires it, but not used: the report has one target.
- A request that is not an opening handshake is refused in the order Autobahn 0.10.9's server checks it with its status page off (`"options": {"webStatus": false}`), before the path is read, whatever the path, `runCase` too, but not byte for byte as Autobahn refuses it: a method other than `GET` with 405, a `GET` without `Upgrade`, such as a browser's, with 426, and any other opening handshake the suite's own RFC 6455 check finds invalid with 400. One refused for its `Sec-WebSocket-Version`, missing or other than 13, names the version the routing speaks, `Sec-WebSocket-Version: 13`, as RFC 6455 §4.2.2 requires, where Autobahn names `13,8,0`, the versions it speaks, only for a version it reads but does not speak; no other refusal names it. Speaking version 13 alone is the suite's choice as well as RFC 6455's, since RFC 6455 has long been the standard and every browser speaks it: where Autobahn's server also accepts version 8, the last draft before RFC 6455, and a handshake naming version 0 with Hixie-76's keys, the routing refuses both, as any version other than 13. With its status page on, its default, Autobahn's server serves a page for a `GET` without `Upgrade` instead. Autobahn's server makes checks of its own beyond the method and `Upgrade`, in an order and with reasons of its own, and sends its reason as the reason phrase; the routing sends the standard reason phrase and says why in the body. So a `runCase` that is not a valid opening handshake does not run its case.
- A path that is not one of the fuzzing server's URLs is answered 404 once the opening handshake is valid, where Autobahn's server accepts the handshake and sends nothing, or answers 500 when the parameters are wrong.

Without `--routing`, the runner routes natively: `GET /cases` lists the cases, with the URL of each, `/cases/{id}`, and the run ends once each has run. Alternatively, the runner starts the client once for each case, with the case's URL as its last argument: `run -- COMMAND ARGUMENTS`.
