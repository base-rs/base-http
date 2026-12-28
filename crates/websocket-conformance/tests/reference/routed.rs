// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Self-tests of the routed client mode: the reference client connecting to one listener for each case, through each routing, with the routing's answers read by a client of these tests' own, with framing of its own.

use crate::implementation;

use base_conformance::runner::ClientRun;
use base_http_websocket_conformance::WebSocket;
use base_http_websocket_conformance::routing::{Routing, serve};
use base_http_websocket_conformance::runner::runner;
use implementation::{Faults, client};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

/// A client case of RFC 6455 §4, which Autobahn does not have.
const OPENING: &str = "response_with_wrong_accept";
/// Autobahn 3.1.
const RESERVED: &str = "text_with_rsv_1";
/// Autobahn 2.1.
const PING: &str = "empty_ping";
/// Autobahn 12.1.1, which needs permessage-deflate, so that a run that does not declare it does not offer it.
const DEFLATE: &str = "compressed_json_of_16_bytes";

/// A directory of this test's own, emptied.
fn directory(name: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

/// What a routed run ended with.
struct Ended<T> {
    /// What the client returned.
    client: T,
    success: bool,
    summary: String,
    logged: Vec<String>,
    report: Vec<Value>,
}

/// A routed run of `cases`, with `arguments` too, writing its transcripts to a directory of its own unless `arguments` give one, listening on a port of its own, and the path of its report.
fn prepare(
    name: &str,
    routing: Routing,
    cases: &[&str],
    arguments: &[&str],
) -> (ClientRun<WebSocket>, TcpListener, PathBuf) {
    let directory = directory(name);
    let report = directory.join("report.jsonl");
    let mut all = vec!["--report".to_owned(), report.display().to_string()];
    if !arguments.contains(&"--transcripts") {
        all.extend([
            "--transcripts".to_owned(),
            directory.join("transcripts").display().to_string(),
        ]);
    }
    for case in cases {
        all.extend(["--case".to_owned(), (*case).to_owned()]);
    }
    all.extend(arguments.iter().map(|argument| (*argument).to_owned()));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let run = runner().clients(all, &authority, routing.name()).unwrap();
    (run, listener, report)
}

/// Routes a run of `cases` by `routing`, with `arguments` too, while `client` runs against the listener's URL on a thread of its own, until the run ends.
fn routed<T: Send + 'static>(
    name: &str,
    routing: Routing,
    cases: &[&str],
    arguments: &[&str],
    client: impl FnOnce(String) -> T + Send + 'static,
) -> Ended<T> {
    let (mut run, listener, report) = prepare(name, routing, cases, arguments);
    let url = run.url().to_owned();
    let client = thread::spawn(move || client(url));
    let mut logged = Vec::new();
    serve(&mut run, &listener, routing, &mut |reason| {
        logged.push(reason.to_string());
    })
    .unwrap();
    let mut summary = Vec::new();
    let success = run.finish(&mut summary).unwrap();
    let report = std::fs::read_to_string(report)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    Ended {
        client: client.join().unwrap(),
        success,
        summary: String::from_utf8(summary).unwrap(),
        logged,
        report,
    }
}

/// The authority of a `ws://` or `wss://` URL.
fn authority(url: &str) -> &str {
    url.split_once("://").unwrap().1
}

/// Opens a WebSocket at `target` and reads what the routing sends, lossily as text, until it closes the connection, without answering its close.
fn exchange_until_closed(url: &str, target: &str) -> String {
    exchange(
        url,
        &format!(
            "GET {target} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
            authority(url)
        ),
    )
}

/// Sends `request` and reads the response until the routing closes the connection.
fn exchange(url: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(authority(url)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8_lossy(&response).into_owned()
}

/// `GET target`, as a plain HTTP request.
fn get(url: &str, target: &str) -> String {
    exchange(
        url,
        &format!("GET {target} HTTP/1.1\r\nHost: {}\r\n\r\n", authority(url)),
    )
}

/// What the routing answered to an opening handshake.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    /// The response's head, or the whole response when it did not switch protocols.
    response: String,
    /// The text messages that followed.
    messages: Vec<String>,
    /// The payload of the close that followed, if any, before the connection ended.
    close: Option<Vec<u8>>,
}

/// The frames whole at the start of `read`, each its opcode and payload, and how many bytes they take.
fn frames(read: &[u8]) -> (Vec<(u8, Vec<u8>)>, usize) {
    let mut frames = Vec::new();
    let mut used = 0;
    loop {
        let rest = &read[used..];
        if rest.len() < 2 {
            break;
        }
        let (length, start) = match rest[1] & 0x7f {
            126 if rest.len() >= 4 => (usize::from(u16::from_be_bytes([rest[2], rest[3]])), 4),
            127 if rest.len() >= 10 => (
                usize::try_from(u64::from_be_bytes(rest[2..10].try_into().unwrap())).unwrap(),
                10,
            ),
            126 | 127 => break,
            length => (usize::from(length), 2),
        };
        if rest.len() < start + length {
            break;
        }
        frames.push((rest[0] & 0x0f, rest[start..start + length].to_vec()));
        used += start + length;
    }
    (frames, used)
}

/// Opens a WebSocket at `target`, reads what the routing sends, answers its close with one of its own, as a client does, and reads until the routing closes the connection.
fn open(url: &str, target: &str) -> Answer {
    let mut stream = TcpStream::connect(authority(url)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let request = format!(
        "GET {target} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        authority(url)
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut read = Vec::new();
    let mut answer = Answer {
        response: String::new(),
        messages: Vec::new(),
        close: None,
    };
    let mut buffer = [0; 4096];
    loop {
        let count = stream.read(&mut buffer).unwrap_or_default();
        read.extend_from_slice(&buffer[..count]);
        if answer.response.is_empty()
            && let Some(end) = read.windows(4).position(|window| window == b"\r\n\r\n")
        {
            answer.response = String::from_utf8_lossy(&read[..end + 4]).into_owned();
            read.drain(..end + 4);
        }
        if !answer.response.is_empty() && answer.response.starts_with("HTTP/1.1 101 ") {
            let (frames, used) = frames(&read);
            read.drain(..used);
            for (opcode, payload) in frames {
                match opcode {
                    1 => answer.messages.push(String::from_utf8(payload).unwrap()),
                    8 => {
                        answer.close = Some(payload);
                        // An empty close, masked with a key of zeros.
                        let _ = stream.write_all(&[0x88, 0x80, 0, 0, 0, 0]);
                    }
                    opcode => panic!("an unexpected frame of opcode {opcode}"),
                }
            }
        }
        if count == 0 {
            break;
        }
    }
    if !answer.response.starts_with("HTTP/1.1 101 ") {
        // A refusal: the whole response.
        answer.response =
            String::from_utf8_lossy(&[answer.response.as_bytes(), &read].concat()).into_owned();
    }
    answer
}

/// The response's status line.
fn status(response: &str) -> &str {
    response.lines().next().unwrap_or_default()
}

/// The response's body.
fn body(response: &str) -> &str {
    response.split_once("\r\n\r\n").map_or("", |(_, body)| body)
}

/// The verdicts the report records, by case.
fn verdicts(report: &[Value]) -> Vec<(String, String)> {
    report[1..]
        .iter()
        .map(|record| {
            (
                record["identifier"].as_str().unwrap().to_owned(),
                record["verdict"]["kind"]
                    .as_str()
                    .unwrap_or("none")
                    .to_owned(),
            )
        })
        .collect()
}

#[test]
fn routes_natively() {
    let ended = routed(
        "routes_natively",
        Routing::Native,
        &[OPENING, PING, DEFLATE],
        &[],
        |url| {
            let listed = get(&url, "/cases");
            let opened = open(&url, "/cases");
            let posted = exchange(
                &url,
                &format!("POST /cases HTTP/1.1\r\nHost: {}\r\n\r\n", authority(&url)),
            );
            let invalid = exchange(
                &url,
                &format!(
                    "GET /cases HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\n\r\n",
                    authority(&url)
                ),
            );
            let unversioned = exchange(
                &url,
                &format!(
                    "GET /cases HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
                    authority(&url)
                ),
            );
            let elsewhere = get(&url, "/elsewhere");
            let unknown = get(&url, "/cases/no_such_case");
            let not_offered = get(&url, &format!("/cases/{DEFLATE}"));
            client(&format!("{url}/cases/{PING}"), Faults::default());
            let again = open(&url, &format!("/cases/{PING}"));
            // The last case ends the run.
            client(&format!("{url}/cases/{OPENING}"), Faults::default());
            (
                url,
                listed,
                opened,
                posted,
                (invalid, unversioned),
                elsewhere,
                unknown,
                not_offered,
                again,
            )
        },
    );
    let (
        url,
        listed,
        opened,
        posted,
        (invalid, unversioned),
        elsewhere,
        unknown,
        not_offered,
        again,
    ) = ended.client;
    let list = format!(
        r#"{{"version":1,"cases":[{{"id":"{OPENING}","url":"{url}/cases/{OPENING}"}},{{"id":"{PING}","url":"{url}/cases/{PING}"}}]}}"#
    );
    assert_eq!(status(&listed), "HTTP/1.1 200 OK");
    assert!(
        listed.contains("\r\nContent-Type: application/json\r\n"),
        "{listed}"
    );
    assert_eq!(body(&listed), list);
    assert!(
        opened
            .response
            .starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
        "{opened:?}"
    );
    assert!(
        opened
            .response
            .contains("\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n")
    );
    assert_eq!(opened.messages, [list]);
    assert_eq!(opened.close, Some(vec![0x03, 0xe8]));
    assert_eq!(status(&posted), "HTTP/1.1 404 Not Found");
    assert_eq!(
        body(&posted),
        "`POST /cases` is not a route: `GET /cases` lists the cases, and `/cases/{id}` runs one\n"
    );
    assert_eq!(status(&invalid), "HTTP/1.1 400 Bad Request");
    // A refusal of the version names the one the routing speaks, as RFC 6455 §4.2.2 requires, and no other refusal does.
    assert!(!invalid.contains("Sec-WebSocket-Version"), "{invalid}");
    assert!(
        unversioned.starts_with("HTTP/1.1 400 Bad Request\r\nSec-WebSocket-Version: 13\r\n"),
        "{unversioned}"
    );
    assert_eq!(status(&elsewhere), "HTTP/1.1 404 Not Found");
    for refused in [&unknown, &not_offered] {
        assert_eq!(status(refused), "HTTP/1.1 404 Not Found");
    }
    assert_eq!(
        body(&not_offered),
        format!("the run offers no case `{DEFLATE}`: `GET /cases` lists the cases it offers\n")
    );
    assert_eq!(status(&again.response), "HTTP/1.1 409 Conflict");
    assert_eq!(again.close, None);
    assert!(ended.success, "{}", ended.summary);
    // Each refusal is logged, with the request and why.
    let refusals = [
        "refused `POST /cases` with 404 Not Found: `POST /cases` is not a route".to_owned(),
        "refused `GET /cases` with 400 Bad Request: a WebSocket opening handshake was expected: "
            .to_owned(),
        "refused `GET /cases` with 400 Bad Request: a WebSocket opening handshake was expected: `Sec-WebSocket-Version`"
            .to_owned(),
        "refused `GET /elsewhere` with 404 Not Found: `GET /elsewhere` is not a route".to_owned(),
        "refused `GET /cases/no_such_case` with 404 Not Found: the run offers no case `no_such_case`"
            .to_owned(),
        format!("refused `GET /cases/{DEFLATE}` with 404 Not Found: the run offers no case `{DEFLATE}`"),
        format!("refused `GET /cases/{PING}` with 409 Conflict: the case `{PING}` has run, and runs only once"),
    ];
    assert_eq!(ended.logged.len(), refusals.len(), "{:?}", ended.logged);
    for (logged, refusal) in ended.logged.iter().zip(&refusals) {
        assert!(logged.starts_with(refusal), "{logged}");
    }
    assert!(
        ended.summary.starts_with(&format!(
            "websocket: 3 cases against a client connecting to {url}\npass: 2, non-strict: 0, informational: 0, unimplemented: 1, fail: 0,"
        )),
        "{}",
        ended.summary
    );
    assert_eq!(
        ended.report[0]["target"],
        serde_json::json!({"role": "client", "url": url, "routing": "native"})
    );
    let mut verdicts = verdicts(&ended.report);
    verdicts.sort();
    let owned = |identifier: &str, kind: &str| (identifier.to_owned(), kind.to_owned());
    assert_eq!(
        verdicts,
        [
            owned(DEFLATE, "unimplemented"),
            owned(PING, "pass"),
            owned(OPENING, "pass")
        ]
    );
}

#[test]
fn ends_a_native_run_when_the_client_stops_connecting() {
    let ended = routed(
        "ends_a_native_run_when_the_client_stops_connecting",
        Routing::Native,
        &[OPENING, PING],
        &["--client-connect-time-limit", "1"],
        |url| client(&format!("{url}/cases/{PING}"), Faults::default()),
    );
    assert!(!ended.success);
    assert_eq!(
        verdicts(&ended.report),
        [
            (PING.to_owned(), "pass".to_owned()),
            (OPENING.to_owned(), "fail".to_owned())
        ]
    );
    assert!(
        ended.summary.contains(&format!(
            "\n{OPENING}: verdict fail, not listed in the implementation's expectations\n"
        )),
        "{}",
        ended.summary
    );
    assert!(
        ended.report[2]["verdict"]["reason"]
            .to_string()
            .contains("none before the run ended"),
        "{}",
        ended.report[2]
    );
}

#[test]
fn logs_a_connection_that_fails_and_goes_on() {
    let ended = routed(
        "logs_a_connection_that_fails_and_goes_on",
        Routing::Native,
        &[PING],
        &[],
        |url| {
            // Closes before it has sent a whole head.
            let mut stream = TcpStream::connect(authority(&url)).unwrap();
            stream.write_all(b"GET /cases HTTP/1.1\r\n").unwrap();
            stream.shutdown(Shutdown::Both).unwrap();
            // Sends more than a head may hold, without ending it.
            let mut stream = TcpStream::connect(authority(&url)).unwrap();
            let _ = stream.write_all(&vec![b'x'; 20 * 1024]);
            let mut rest = Vec::new();
            let _ = stream.read_to_end(&mut rest);
            client(&format!("{url}/cases/{PING}"), Faults::default());
        },
    );
    assert!(ended.success, "{}", ended.summary);
    assert_eq!(ended.logged.len(), 2, "{:?}", ended.logged);
    assert!(
        ended.logged[0].contains("the client closed the connection"),
        "{:?}",
        ended.logged
    );
    assert!(
        ended.logged[1].contains("what was awaited within 16384 bytes"),
        "{:?}",
        ended.logged
    );
}

/// What a test expects the Autobahn routing to answer.
enum Expected {
    /// The opening handshake accepted, then these text messages, and an empty close.
    Accepted(Vec<String>),
    /// 500, with this reason, as Autobahn's server refuses a request.
    Raised(&'static str),
    /// 404, with this reason.
    NotFound(String),
}

fn expect(answer: &Answer, expected: &Expected, target: &str) {
    let refused = |line: &str, why: &str| {
        assert_eq!(status(&answer.response), line, "{target}: {answer:?}");
        assert_eq!(
            body(&answer.response),
            format!("{why}\n"),
            "{target}: {answer:?}"
        );
    };
    match expected {
        Expected::Accepted(messages) => {
            assert!(
                answer.response.starts_with("HTTP/1.1 101 "),
                "{target}: {answer:?}"
            );
            assert_eq!(&answer.messages, messages, "{target}: {answer:?}");
            // Autobahn's server sends its replies' closes without a code.
            assert_eq!(answer.close, Some(Vec::new()), "{target}: {answer:?}");
        }
        Expected::Raised(why) => refused("HTTP/1.1 500 Internal Server Error", why),
        Expected::NotFound(why) => refused("HTTP/1.1 404 Not Found", why),
    }
}

#[test]
fn routes_as_autobahn_s_fuzzing_server_does() {
    use Expected::{Accepted, NotFound, Raised};
    // Numbered as Autobahn numbers them: 2.1, 3.1, then the suite's own case.
    let info = |id: &str, description: &str| {
        Accepted(vec![format!(
            r#"{{"id":"{id}","description":"{description}"}}"#
        )])
    };
    let ping = info("2.1", &format!("{PING} (Autobahn 2.1, RFC 6455 §5.5.2)"));
    let reserved = || info("3.1", &format!("{RESERVED} (Autobahn 3.1, RFC 6455 §5.2)"));
    let range = |number: &str| {
        NotFound(format!(
            "case {number} not found: the run offers cases 1 to 3, which `/getCaseCount` counts"
        ))
    };
    let elsewhere = NotFound(
        "`/elsewhere` is not one of Autobahn's routes: `/getCaseCount`, `/runCase`, `/getCaseInfo`, `/getCaseStatus`, `/updateReports` and `/stopServer`".into(),
    );
    let own = format!("/runCase?casetuple={OPENING}&agent=a");
    let before: Vec<(&str, Expected)> = vec![
        ("/getCaseCount", Accepted(vec!["3".into()])),
        ("/getCaseInfo?case=1", ping),
        ("/getCaseInfo?case=2", reserved()),
        ("/getCaseInfo?case=3", info(OPENING, &format!("{OPENING} (RFC 6455 §4.1)"))),
        ("/getCaseInfo?casetuple=%203.1%20", reserved()),
        // A case overrides a casetuple, and a case of 0 is none.
        ("/getCaseInfo?casetuple=2.1&case=2", reserved()),
        ("/getCaseInfo?casetuple=2.1&case=0", Raised("need case to get info")),
        ("/getCaseInfo", Raised("need case to get info")),
        (
            "/getCaseStatus?case=2&agent=a",
            NotFound("the case 3.1 has not run, so it has no status yet".into()),
        ),
        ("/getCaseStatus?case=2", Raised("need agent to get status")),
        ("/getCaseStatus?agent=a", Raised("need case to get status")),
        ("/runCase?case=2", Raised("need agent to run case")),
        ("/runCase?agent=a", Raised("need case to run")),
        ("/runCase?case=0&agent=a", Raised("need case to run")),
        ("/runCase?case=4&agent=a", range("4")),
        ("/runCase?case=-1&agent=a", range("-1")),
        ("/runCase?case=%2B0099999999999999999999%20&agent=a", range("99999999999999999999")),
        ("/runCase?case=-99999999999999999999&agent=a", range("-99999999999999999999")),
        // Autobahn checks the range once it has read every parameter.
        (
            "/runCase?case=99999999999999999999&agent=a&shutdownOnComplete=1&shutdownOnComplete=2",
            Raised("shutdownOnComplete only supports a single Boolean value"),
        ),
        ("/runCase?case=two&agent=a", Raised("invalid test case ID two")),
        // Python reads a sign and whitespace after it, and leading zeros.
        ("/getCaseInfo?case=%2B%202", reserved()),
        ("/runCase?case=-%201&agent=a", range("-1")),
        ("/runCase?case=000&agent=a", Raised("need case to run")),
        ("/runCase?case=-&agent=a", Raised("invalid test case ID -")),
        ("/runCase?case=1L&agent=a", Raised("invalid test case ID 1L")),
        // Python reads an integer of any size, but only of digits.
        (
            "/runCase?case=99999999999999999999x&agent=a",
            Raised("invalid test case ID 99999999999999999999x"),
        ),
        (
            "/runCase?case=99999999999999999999+1&agent=a",
            Raised("invalid test case ID 99999999999999999999 1"),
        ),
        (
            "/runCase?case=--99999999999999999999&agent=a",
            Raised("invalid test case ID --99999999999999999999"),
        ),
        ("/runCase?case=1&case=2&agent=a", Raised("multiple test cases specified")),
        ("/runCase?case=2&agent=a&agent=b", Raised("multiple agents specified")),
        (
            "/runCase?case=2&agent=a&shutdownOnComplete=true&shutdownOnComplete=false",
            Raised("shutdownOnComplete only supports a single Boolean value"),
        ),
        (
            "/runCase?casetuple=12.1.1&agent=a",
            NotFound("the run offers no case of Autobahn's 12.1.1: `/getCaseCount` counts the cases it offers".into()),
        ),
        ("/runCase?casetuple=2.1&casetuple=3.1&agent=a", Raised("multiple test cases specified")),
        // The suite's own cases have no Autobahn number.
        (
            &own,
            NotFound(format!("the run offers no case of Autobahn's {OPENING}: `/getCaseCount` counts the cases it offers")),
        ),
        ("/updateReports", Raised("need agent to update reports for")),
        // Any other path is answered 404, whatever its parameters.
        ("/elsewhere", elsewhere),
        (
            "/elsewhere?agent=a&agent=b&case=99",
            NotFound("`/elsewhere` is not one of Autobahn's routes: `/getCaseCount`, `/runCase`, `/getCaseInfo`, `/getCaseStatus`, `/updateReports` and `/stopServer`".into()),
        ),
    ];
    let targets: Vec<String> = before
        .iter()
        .map(|(target, _)| (*target).to_owned())
        .collect();
    let ended = routed(
        "routes_as_autobahn_s_fuzzing_server_does",
        Routing::Autobahn,
        &[OPENING, RESERVED, PING, DEFLATE],
        &[],
        move |url| {
            let answers: Vec<Answer> = targets.iter().map(|target| open(&url, target)).collect();
            client(&format!("{url}/runCase?case=2&agent=a"), Faults::default());
            let again = open(&url, "/runCase?case=2&agent=a");
            let status = open(&url, "/getCaseStatus?case=2&agent=a");
            client(
                &format!("{url}/runCase?casetuple=2.1&agent=a&shutdownOnComplete=true"),
                Faults::default(),
            );
            client(&format!("{url}/runCase?case=3&agent=a"), Faults::default());
            // Every case has run, and the run goes on.
            let statuses = [
                open(&url, "/getCaseStatus?case=1&agent=a"),
                open(&url, "/getCaseStatus?case=3&agent=a"),
            ];
            let host = authority(&url).to_owned();
            let upgrade = "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
            let plain: Vec<String> = [
                format!("GET /getCaseCount HTTP/1.1\r\nHost: {host}\r\n\r\n"),
                // Refused before it is read, so it does not end the run.
                format!("GET /updateReports?agent=a HTTP/1.1\r\nHost: {host}\r\n\r\n"),
                format!("GET /elsewhere HTTP/1.1\r\nHost: {host}\r\n\r\n"),
                // `Upgrade` before the case, which has run.
                format!("GET /runCase?case=1&agent=a HTTP/1.1\r\nHost: {host}\r\n\r\n"),
                format!("POST /getCaseCount HTTP/1.1\r\nHost: {host}\r\n{upgrade}\r\n"),
                format!("POST /elsewhere HTTP/1.1\r\nHost: {host}\r\n\r\n"),
                // The method before parameters Autobahn raises for.
                format!("POST /runCase?case=two HTTP/1.1\r\nHost: {host}\r\n{upgrade}\r\n"),
                // The rest of the opening handshake before the path.
                format!("GET /elsewhere HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\n\r\n"),
            ]
            .iter()
            .map(|request| exchange(&url, request))
            .collect();
            let updated = open(&url, "/updateReports?agent=a");
            (answers, again, status, statuses, plain, updated)
        },
    );
    let (answers, again, status_, statuses, plain, updated) = ended.client;
    for ((target, expected), answer) in before.iter().zip(&answers) {
        expect(answer, expected, target);
    }
    assert_eq!(
        status(&again.response),
        "HTTP/1.1 409 Conflict",
        "{again:?}"
    );
    let ok = Accepted(vec![r#"{"behavior":"OK"}"#.into()]);
    expect(&status_, &ok, "/getCaseStatus?case=2");
    for answer in &statuses {
        expect(answer, &ok, "/getCaseStatus");
    }
    // A request that is not an opening handshake is refused in the order Autobahn's server checks it, before its path is read, whatever the path.
    assert_eq!(
        plain[0],
        "HTTP/1.1 426 Upgrade Required\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 28\r\nConnection: close\r\n\r\nHTTP Upgrade header missing\n"
    );
    let upgrade_missing = (
        "HTTP/1.1 426 Upgrade Required",
        "HTTP Upgrade header missing",
    );
    let post = (
        "HTTP/1.1 405 Method Not Allowed",
        "HTTP method 'POST' not allowed",
    );
    for (response, (line, why)) in plain.iter().zip([
        upgrade_missing,
        upgrade_missing,
        upgrade_missing,
        upgrade_missing,
        post,
        post,
        post,
        (
            "HTTP/1.1 400 Bad Request",
            "a WebSocket opening handshake was expected: `Connection`: expected the token upgrade, observed none",
        ),
    ]) {
        assert_eq!(status(response), line, "{response}");
        assert_eq!(body(response), format!("{why}\n"), "{response}");
        // Only a refusal of the version names the version the routing speaks.
        assert!(!response.contains("Sec-WebSocket-Version"), "{response}");
    }
    expect(&updated, &Accepted(Vec::new()), "/updateReports?agent=a");
    assert!(ended.success, "{}", ended.summary);
    // Each refusal is logged: those expected, the case asked for again, and those that are not opening handshakes.
    let refused = before
        .iter()
        .filter(|(_, expected)| !matches!(expected, Accepted(_)))
        .count();
    assert_eq!(
        ended.logged.len(),
        refused + 1 + plain.len(),
        "{:?}",
        ended.logged
    );
    assert!(
        ended
            .logged
            .iter()
            .all(|line| line.starts_with("refused `")),
        "{:?}",
        ended.logged
    );
    assert!(
        ended.logged.contains(&"refused `POST /elsewhere` with 405 Method Not Allowed: HTTP method 'POST' not allowed".to_owned())
            && ended.logged.contains(&"refused `GET /runCase?case=4&agent=a` with 404 Not Found: case 4 not found: the run offers cases 1 to 3, which `/getCaseCount` counts".to_owned()),
        "{:?}",
        ended.logged
    );
    assert!(
        ended.logged.contains(
            &"refused `GET /runCase?case=2` with 500 Internal Server Error: need agent to run case"
                .to_owned()
        ),
        "{:?}",
        ended.logged
    );
    assert_eq!(ended.report[0]["target"]["routing"], "autobahn");
}

#[test]
fn numbers_the_cases_as_autobahn_does() {
    let ended = routed(
        "numbers_the_cases_as_autobahn_does",
        Routing::Autobahn,
        &[],
        &[
            "--feature",
            "permessage-deflate",
            "--client-connect-time-limit",
            "5",
        ],
        |url| {
            let count: usize = open(&url, "/getCaseCount").messages[0].parse().unwrap();
            let identifiers: Vec<String> = (1..=count)
                .map(|case| {
                    let info = &open(&url, &format!("/getCaseInfo?case={case}")).messages[0];
                    let info: Value = serde_json::from_str(info).unwrap();
                    info["id"].as_str().unwrap().to_owned()
                })
                .collect();
            open(&url, "/updateReports?agent=a");
            identifiers
        },
    );
    let identifiers = ended.client;
    assert_eq!(identifiers.len(), 525);
    // Autobahn's 517, sorted by their numbers as Autobahn sorts them, then the suite's own.
    let tuple = |identifier: &str| -> Vec<u32> {
        identifier
            .split('.')
            .map(|part| part.parse().unwrap())
            .collect()
    };
    let mut autobahn: Vec<&str> = base_http_websocket_conformance::AUTOBAHN
        .iter()
        .map(|(_, autobahn)| *autobahn)
        .collect();
    autobahn.sort_by_key(|identifier| tuple(identifier));
    assert_eq!(identifiers[..517], autobahn[..]);
    assert_eq!(identifiers[..3], ["1.1.1", "1.1.2", "1.1.3"]);
    assert_eq!(identifiers[516], "13.7.18");
    let own: Vec<String> = base_http_websocket_conformance::client_cases()
        .iter()
        .map(base_conformance::Case::metadata)
        .filter(|case| !matches!(case.origin, base_conformance::Origin::Upstream { .. }))
        .map(|case| case.identifier.to_string())
        .collect();
    assert_eq!(own.len(), 8);
    assert_eq!(identifiers[517..], own[..]);
}

#[test]
fn ends_an_autobahn_run_at_update_reports_waiting_a_while_for_the_client_s_close() {
    let ended = routed(
        "ends_an_autobahn_run_at_update_reports_waiting_a_while_for_the_client_s_close",
        Routing::Autobahn,
        &[PING, RESERVED],
        &[],
        |url| {
            client(&format!("{url}/runCase?case=1&agent=a"), Faults::default());
            let started = std::time::Instant::now();
            // Does not answer the close.
            let answer = exchange_until_closed(&url, "/updateReports?agent=a");
            (answer, started.elapsed())
        },
    );
    let (answer, waited) = ended.client;
    assert!(answer.starts_with("HTTP/1.1 101 "), "{answer}");
    // An empty close, 0x88 0x00, the first byte of which is not UTF-8 alone.
    assert!(answer.ends_with("\r\n\r\n\u{fffd}\0"), "{answer:?}");
    assert!(
        waited >= Duration::from_millis(900) && waited < Duration::from_secs(4),
        "{waited:?}"
    );
    // The case not run fails.
    assert!(!ended.success);
    assert_eq!(
        verdicts(&ended.report),
        [
            (PING.to_owned(), "pass".to_owned()),
            (RESERVED.to_owned(), "fail".to_owned())
        ]
    );
}

#[test]
fn ends_an_autobahn_run_at_stop_server() {
    let ended = routed(
        "ends_an_autobahn_run_at_stop_server",
        Routing::Autobahn,
        &[PING],
        &[],
        |url| open(&url, "/stopServer"),
    );
    // Autobahn's server stops at once, without a close.
    assert!(
        ended.client.response.starts_with("HTTP/1.1 101 "),
        "{:?}",
        ended.client
    );
    assert_eq!(
        (ended.client.messages.len(), ended.client.close.clone()),
        (0, None)
    );
    assert!(!ended.success);
    assert_eq!(
        verdicts(&ended.report),
        [(PING.to_owned(), "fail".to_owned())]
    );
}

#[test]
fn ends_a_native_run_of_no_cases_when_the_client_stops_connecting() {
    // A run that declares no permessage-deflate offers none of its cases.
    let ended = routed(
        "ends_a_native_run_of_no_cases_when_the_client_stops_connecting",
        Routing::Native,
        &[DEFLATE],
        &["--client-connect-time-limit", "1"],
        |url| get(&url, "/cases"),
    );
    assert_eq!(body(&ended.client), r#"{"version":1,"cases":[]}"#);
    assert!(ended.success, "{}", ended.summary);
    assert_eq!(
        verdicts(&ended.report),
        [(DEFLATE.to_owned(), "unimplemented".to_owned())]
    );
}

// Linux reads what arrived before a reset, then fails the write; another system may fail the read.
#[cfg(target_os = "linux")]
#[test]
fn logs_a_reply_the_client_does_not_take() {
    let ended = routed(
        "logs_a_reply_the_client_does_not_take",
        Routing::Native,
        &[PING],
        &[],
        |url| {
            // Holds the routing reading its head, while the next client connects, sends its whole head, and resets the connection, before the routing reads it.
            let mut holding = TcpStream::connect(authority(&url)).unwrap();
            holding.write_all(b"GET /elsewhere HTTP/1.1\r\n").unwrap();
            thread::sleep(Duration::from_millis(100));
            let resetting = socket2::Socket::from(TcpStream::connect(authority(&url)).unwrap());
            let request = format!("GET /cases HTTP/1.1\r\nHost: {}\r\n\r\n", authority(&url));
            std::io::Write::write_all(&mut &resetting, request.as_bytes()).unwrap();
            resetting.set_linger(Some(Duration::ZERO)).unwrap();
            drop(resetting);
            thread::sleep(Duration::from_millis(100));
            holding.write_all(b"\r\n").unwrap();
            let mut held = String::new();
            holding.read_to_string(&mut held).unwrap();
            client(&format!("{url}/cases/{PING}"), Faults::default());
            held
        },
    );
    assert_eq!(status(&ended.client), "HTTP/1.1 404 Not Found");
    assert!(ended.success, "{}", ended.summary);
    assert_eq!(ended.logged.len(), 2, "{:?}", ended.logged);
    assert!(
        ended.logged[0].starts_with("refused `GET /elsewhere` with 404 Not Found: "),
        "{:?}",
        ended.logged
    );
    assert!(
        ended.logged[1].starts_with("writing ")
            && ended.logged[1].contains(" bytes to the client under test: observed "),
        "{:?}",
        ended.logged
    );
}

#[test]
fn ends_a_run_whose_record_cannot_be_written() {
    let directory = directory("ends_a_run_whose_record_cannot_be_written");
    let file = directory.join("file");
    std::fs::write(&file, "").unwrap();
    let transcripts = file.join("transcripts").display().to_string();
    let (mut run, listener, _) = prepare(
        "ends_a_run_whose_record_cannot_be_written_report",
        Routing::Native,
        &[OPENING, PING],
        &["--transcripts", &transcripts],
    );
    let url = run.url().to_owned();
    let client = thread::spawn(move || client(&format!("{url}/cases/{PING}"), Faults::default()));
    let served = serve(&mut run, &listener, Routing::Native, &mut |reason| {
        panic!("{reason}")
    });
    client.join().unwrap();
    let reason = served.unwrap_err().to_string();
    assert!(reason.contains("transcript"), "{reason}");
    assert_eq!(run.finish(&mut Vec::new()).unwrap_err().to_string(), reason);
}

/// The routing over TLS, at `wss://` URLs.
#[cfg(feature = "tls")]
mod tls {
    use super::{PING, Routing, authority, body, routed, status};
    use rustls::pki_types::ServerName;
    use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::Arc;

    #[test]
    fn lists_the_cases_at_wss_urls() {
        let certificate = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let directory = super::directory("lists_the_cases_at_wss_urls_files");
        let (certificate_file, key_file) =
            (directory.join("certificate.pem"), directory.join("key.pem"));
        std::fs::write(&certificate_file, certificate.cert.pem()).unwrap();
        std::fs::write(&key_file, certificate.signing_key.serialize_pem()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate.cert.der().clone()).unwrap();
        let ended = routed(
            "lists_the_cases_at_wss_urls",
            Routing::Native,
            &[PING],
            &[
                "--tls",
                "--certificate",
                certificate_file.to_str().unwrap(),
                "--key",
                key_file.to_str().unwrap(),
                "--client-connect-time-limit",
                "1",
            ],
            move |url| {
                // A client that does not speak TLS fails its handshake, and the run goes on.
                let mut plain = TcpStream::connect(authority(&url)).unwrap();
                plain
                    .write_all(b"GET /cases HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .unwrap();
                let mut refused = Vec::new();
                let _ = plain.read_to_end(&mut refused);
                let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
                let configuration = ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                let connection = ClientConnection::new(
                    Arc::new(configuration),
                    ServerName::try_from("localhost").unwrap(),
                )
                .unwrap();
                let mut stream =
                    StreamOwned::new(connection, TcpStream::connect(authority(&url)).unwrap());
                stream
                    .write_all(b"GET /cases HTTP/1.1\r\nHost: localhost\r\n\r\n")
                    .unwrap();
                let mut listed = String::new();
                let _ = stream.read_to_string(&mut listed);
                (url, listed)
            },
        );
        let (url, listed) = ended.client;
        assert!(url.starts_with("wss://127.0.0.1:"), "{url}");
        assert_eq!(status(&listed), "HTTP/1.1 200 OK", "{listed}");
        assert_eq!(
            body(&listed),
            format!(r#"{{"version":1,"cases":[{{"id":"{PING}","url":"{url}/cases/{PING}"}}]}}"#)
        );
        assert_eq!(ended.logged.len(), 1, "{:?}", ended.logged);
        assert!(!ended.success);
    }
}

#[test]
fn runs_a_case_on_a_request_that_is_not_an_opening_handshake_and_fails_it() {
    let run = format!("/cases/{PING}");
    let ended = routed(
        "runs_a_case_on_a_plain_request_native",
        Routing::Native,
        &[PING, RESERVED],
        &["--client-connect-time-limit", "1"],
        move |url| (get(&url, &run), get(&url, &run)),
    );
    let (plain, again) = ended.client;
    // The case judges the request, and sends no response to one it fails.
    assert!(!plain.starts_with("HTTP/1.1 "), "{plain}");
    assert_eq!(status(&again), "HTTP/1.1 409 Conflict", "{again}");
    assert_eq!(
        verdicts(&ended.report),
        [
            (PING.to_owned(), "fail".to_owned()),
            (RESERVED.to_owned(), "fail".to_owned())
        ]
    );
    assert!(
        ended.report[1]["verdict"]["reason"]
            .to_string()
            .contains("Upgrade"),
        "{}",
        ended.report[1]
    );
}

#[test]
fn refuses_a_run_case_that_is_not_an_opening_handshake_before_its_case_runs() {
    let target = "/runCase?case=1&agent=a";
    let ended = routed(
        "refuses_a_plain_run_case",
        Routing::Autobahn,
        &[PING, RESERVED],
        &["--client-connect-time-limit", "1"],
        move |url| {
            let plain = get(&url, target);
            // Version 8, which Autobahn's server speaks, and the suite's check of an opening handshake does not.
            let eight = exchange(
                &url,
                &format!(
                    "GET {target} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 8\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
                    authority(&url)
                ),
            );
            let status = exchange_until_closed(&url, "/getCaseStatus?case=1&agent=a");
            (plain, eight, status)
        },
    );
    let (plain, eight, status_) = ended.client;
    // Refused before the parameters are read, so that the case does not run.
    assert_eq!(status(&plain), "HTTP/1.1 426 Upgrade Required", "{plain}");
    assert_eq!(body(&plain), "HTTP Upgrade header missing\n", "{plain}");
    assert!(
        eight.starts_with("HTTP/1.1 400 Bad Request\r\nSec-WebSocket-Version: 13\r\n"),
        "{eight}"
    );
    assert!(
        body(&eight)
            .starts_with("a WebSocket opening handshake was expected: `Sec-WebSocket-Version`"),
        "{eight}"
    );
    assert_eq!(status(&status_), "HTTP/1.1 404 Not Found", "{status_}");
    assert_eq!(
        verdicts(&ended.report),
        [
            (RESERVED.to_owned(), "fail".to_owned()),
            (PING.to_owned(), "fail".to_owned())
        ]
    );
    assert_eq!(ended.logged.len(), 3, "{:?}", ended.logged);
    assert_eq!(
        ended.logged[0],
        format!("refused `GET {target}` with 426 Upgrade Required: HTTP Upgrade header missing")
    );
}

/// The suite's binary, running `clients`.
mod binary {
    use super::{Faults, PING, client, directory, get, open};
    use std::io::{BufRead, BufReader, Read};
    use std::process::{Child, Command, Stdio};

    fn spawn(arguments: &[&str]) -> Child {
        Command::new(env!("CARGO_BIN_EXE_base-http-websocket-conformance"))
            .args(arguments)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// The URL the binary says it listens at, from the first line it logs.
    fn listening(child: &mut Child) -> (String, String) {
        let mut line = String::new();
        BufReader::new(child.stderr.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        let url = line
            .strip_prefix("listening at ")
            .and_then(|rest| rest.split_once(", with the "))
            .map(|(url, _)| url.to_owned())
            .unwrap_or_else(|| panic!("{line}"));
        (url, line)
    }

    /// What the binary printed, and whether it succeeded, once it has exited.
    fn ended(mut child: Child) -> (bool, String) {
        let status = child.wait().unwrap();
        let mut text = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        (status.success(), text)
    }

    #[test]
    fn runs_a_client_through_each_routing() {
        let directory = directory("binary_routes");
        let report = directory.join("report.jsonl");
        let report = report.to_str().unwrap();
        let mut native = spawn(&[
            "clients",
            "--listen",
            "localhost:0",
            "--case",
            PING,
            "--report",
            report,
        ]);
        let (url, line) = listening(&mut native);
        // The host stays as it was given, with the port the listener has.
        assert!(
            url.starts_with("ws://localhost:") && !url.ends_with(":0"),
            "{line}"
        );
        assert!(line.ends_with(", with the native routing\n"), "{line}");
        get(&url, "/cases/pong");
        client(&format!("{url}/cases/{PING}"), Faults::default());
        let (success, text) = ended(native);
        assert!(success, "{text}");
        // A refusal is logged to standard error.
        assert!(
            text.contains(
                "\nrefused `GET /cases/pong` with 404 Not Found: the run offers no case `pong`: "
            ),
            "{text}"
        );
        assert!(
            text.contains("websocket: 1 case against a client connecting to ws://localhost:"),
            "{text}"
        );
        let mut autobahn = spawn(&[
            "clients",
            "--routing=autobahn",
            "--listen=127.0.0.1:0",
            "--case",
            PING,
            "--report",
            report,
        ]);
        let (url, line) = listening(&mut autobahn);
        assert!(line.ends_with(", with the autobahn routing\n"), "{line}");
        assert_eq!(open(&url, "/getCaseCount").messages, ["1"]);
        client(&format!("{url}/runCase?case=1&agent=a"), Faults::default());
        assert_eq!(open(&url, "/updateReports?agent=a").close, Some(Vec::new()));
        let (success, text) = ended(autobahn);
        assert!(success, "{text}");
    }

    #[test]
    fn logs_a_connection_that_fails_and_ends_a_run_whose_record_cannot_be_written() {
        let directory = directory("binary_record");
        let file = directory.join("file");
        std::fs::write(&file, "").unwrap();
        let transcripts = file.join("transcripts");
        let mut child = spawn(&[
            "clients",
            "--listen",
            "127.0.0.1:0",
            "--case",
            PING,
            "--transcripts",
            transcripts.to_str().unwrap(),
            "--report",
            directory.join("report.jsonl").to_str().unwrap(),
        ]);
        let (url, _) = listening(&mut child);
        // Closes before it has sent a whole head.
        drop(std::net::TcpStream::connect(url.strip_prefix("ws://").unwrap()).unwrap());
        client(&format!("{url}/cases/{PING}"), Faults::default());
        let (success, text) = ended(child);
        assert!(!success, "{text}");
        assert!(text.contains("the client closed the connection"), "{text}");
        assert!(text.contains("transcript"), "{text}");
    }

    #[test]
    fn refuses_what_is_not_a_run_of_clients() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let taken = taken.local_addr().unwrap().to_string();
        for (arguments, refusal) in [
            (
                vec!["clients", "--routing", "fuzzing"],
                "the routing `fuzzing`: expected native or autobahn",
            ),
            (vec!["clients", "--listen"], "`--listen` needs a value"),
            (
                vec!["clients", "--listen", "127.0.0.1:0", "--listen=127.0.0.1:0"],
                "`--listen` is given more than once",
            ),
            (
                vec!["clients", "--listen", "nowhere"],
                "listening at `nowhere`: expected HOST:PORT, observed ",
            ),
            (
                vec!["clients", "--listen", &taken],
                &format!("listening at `{taken}`: expected HOST:PORT, observed "),
            ),
            (
                vec![
                    "clients",
                    "--listen",
                    "127.0.0.1:0",
                    "--server",
                    "ws://127.0.0.1:1/",
                ],
                "the target: expected none, as the suite routes the client under test",
            ),
            (
                vec!["serve"],
                "the command: expected run, clients, list, export, or compare UPSTREAM REPORT UPSTREAM_REPORT",
            ),
            (
                vec![],
                "the command: expected run, clients, list, export, or compare UPSTREAM REPORT UPSTREAM_REPORT",
            ),
        ] {
            let (success, text) = ended(spawn(&arguments));
            assert!(!success, "{arguments:?}: {text}");
            assert!(text.contains(refusal), "{arguments:?}: {text}");
        }
    }
}
