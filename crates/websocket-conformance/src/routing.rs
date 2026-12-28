// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The routed client mode: one client under test connects to one listener for each case, as Autobahn's fuzzing server drives a client, and the suite reads each connection's request and runs the case it names on the connection, or answers it itself.
//!
//! The runner's `clients` command runs it, `clients [--listen HOST:PORT] [--routing native|autobahn]` followed by `run`'s options but the target, and listens at `127.0.0.1:9001` by default, as Autobahn's fuzzing server does:
//!
//! - **Natively,** `GET /cases` lists the run's cases, in the suite's order, as JSON, `{"version": 1, "cases": [{"id": "empty_ping", "url": "ws://127.0.0.1:9001/cases/empty_ping"}, …]}`, as a plain response or, over WebSocket, as one text message followed by a close with 1000; a request for it with an `Upgrade` that is not an opening handshake is refused with 400, one refused for its `Sec-WebSocket-Version`, missing or other than 13, naming the version the routing speaks, `Sec-WebSocket-Version: 13`, as RFC 6455 §4.2.2 requires. `/cases/{id}` runs the case `{id}`, whose handshake step judges the request; it is refused before any upgrade with 404 for a case the run does not offer and 409 for one that has run. Any other request is answered 404. The run ends once every case it offers has run, or, when it offers none, once the wait below runs out.
//! - **Autobahn's URLs,** with `--routing autobahn`, so that a client written for Autobahn's fuzzing server runs unchanged: `/getCaseCount`, `/runCase?case=N&agent=A` or `casetuple=6.4.1`, `/getCaseInfo`, `/getCaseStatus`, `/updateReports` and `/stopServer`, the last two ending the run. The cases are numbered as Autobahn numbers them, in the order of their Autobahn numbers, with the suite's own cases, those of RFC 6455 §4, after them. Where this differs from Autobahn's server, `base-conformance`'s design says why: `/updateReports` ends the run, whatever `shutdownOnComplete` says, and `/stopServer` writes the report, as the runner must finish to write it, so a client that asks for `/updateReports` before its last case, or for a status after it, does not run here as under Autobahn; cases run one at a time, each once, so a case that has run is refused with 409, and its status is answered 404 before it has; a case out of range, or a `casetuple` the run does not offer, is answered 404; only the cases the run offers are counted; `agent` is required, but not used; and any other path is answered 404, whatever its parameters. A request Autobahn refuses otherwise is refused as Autobahn's server refuses it, with 500, the body saying what it raises, such as `need agent to run case`, which Autobahn's server does not send; one that is not an opening handshake is refused in the order Autobahn's server checks it, before its path is read, whatever the path, `/runCase` too, but not byte for byte as Autobahn's server refuses it: a method other than `GET` with 405, a `GET` without `Upgrade` with 426, as Autobahn's server refuses it with its status page off, where it serves a page with its status page on, its default, and any other opening handshake the suite's own check finds invalid with 400, one refused for its `Sec-WebSocket-Version`, missing or other than 13, naming the version the routing speaks, `Sec-WebSocket-Version: 13`, as RFC 6455 §4.2.2 requires.
//!
//! Under either routing, the run ends, too, when no connection arrives for `--client-connect-time-limit`, 10 s by default, after the start of the run or the end of a connection; each case not run then fails. A connection that sends no request head within the protocol's timeout, or one larger than 16 KiB, or that fails as it is answered, is logged and ends alone: the run goes on. Each request refused, with 400, 404, 405, 409, 426 or 500, is logged too, with its method and target and why, such as ``refused `GET /cases/pong` with 404 Not Found: the run offers no case `pong`: …``, so that a client asking for the wrong case can be told why. The `clients` command logs to standard error.
//!
//! The URLs the routing gives name the host as `--listen` gives it, with the listener's port, so it should be one the client connects to as it is given: not `0.0.0.0`, and not a name such as `localhost` that may resolve to another address for the client than the one listened at.

mod autobahn;
mod native;
mod reply;
mod request;

use crate::WebSocket;
use crate::model::Head;
use base_conformance::runner::{ClientRun, Runner};
use base_conformance::{Protocol, Reason};
use reply::Reply;
use std::io::Write;
use std::net::TcpListener;
use std::time::Instant;

/// The most the routing reads of a request's head: far more than an opening handshake needs.
const HEAD_LIMIT: usize = 16 * 1024;

/// Where the listener is by default, as Autobahn's fuzzing server listens.
const LISTEN: &str = "127.0.0.1:9001";

/// How the routing names the case a connection is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Routing {
    /// `/cases` and `/cases/{id}`.
    Native,
    /// Autobahn's fuzzing server's URLs.
    Autobahn,
}

impl Routing {
    /// The routing's name, as `--routing` gives it and the report records it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Autobahn => "autobahn",
        }
    }

    /// The routing named `name`.
    ///
    /// # Errors
    ///
    /// When `name` names no routing.
    pub fn named(name: &str) -> Result<Self, Reason> {
        [Self::Native, Self::Autobahn]
            .into_iter()
            .find(|routing| routing.name() == name)
            .ok_or_else(|| {
                Reason::new(format!("the routing `{name}`")).with_expected("native or autobahn")
            })
    }

    fn route(self, head: &Head, run: &ClientRun<WebSocket>) -> Route {
        match self {
            Self::Native => native::route(head, run),
            Self::Autobahn => autobahn::route(head, run),
        }
    }
}

/// What the routing does with a connection.
#[derive(Debug, PartialEq, Eq)]
enum Route {
    /// Runs the case with this identifier on it.
    Case(String),
    /// Answers it with a reply of the routing's own.
    Reply(Reply),
    /// Answers it, then ends the run.
    End(Reply),
}

/// The method and target of `head`'s request line, as the client sent them, with any character a terminal might act on escaped.
fn requested(head: &Head) -> String {
    let mut parts = head.start.split(' ');
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    format!("{method} {target}").escape_debug().to_string()
}

/// The end of a request's head, before its blank line, once it has arrived.
fn head_end(read: &[u8]) -> Option<usize> {
    read.windows(4).position(|window| window == b"\r\n\r\n")
}

/// Routes the connections of the client under test that `listener` accepts, by `routing`, one at a time, until the run ends: when the routing says so, when no connection arrives for `--client-connect-time-limit`, or, natively, once every case has run. A connection that fails is given to `log`, as is each request refused, with its method and target and why, and the run goes on.
///
/// # Errors
///
/// When a case's record or transcript cannot be written, which ends the run.
pub fn serve(
    run: &mut ClientRun<WebSocket>,
    listener: &TcpListener,
    routing: Routing,
    log: &mut dyn FnMut(&Reason),
) -> Result<(), Reason> {
    while let Some(accepted) = run.accept(listener).transpose() {
        let mut connection = match accepted {
            Ok(connection) => connection,
            Err(reason) => {
                log(&reason);
                continue;
            }
        };
        let read = connection.read_until(
            |read| head_end(read).is_some(),
            HEAD_LIMIT,
            Instant::now() + WebSocket::TIMEOUT,
        );
        let head = match read {
            Ok(read) => Head::parse(&read[..head_end(read).expect("the head has arrived")]),
            Err(reason) => {
                log(&reason);
                continue;
            }
        };
        let (reply, ends) = match routing.route(&head, run) {
            Route::Case(identifier) => {
                run.run(&identifier, connection)?;
                if routing == Routing::Native && run.complete() {
                    break;
                }
                continue;
            }
            Route::Reply(reply) => (reply, false),
            Route::End(reply) => (reply, true),
        };
        // So that a client asking for the wrong case, or the wrong URL, can be told why.
        if let Some(refusal) = reply.refused() {
            log(&Reason::new(format!(
                "refused `{}` with {refusal}",
                requested(&head)
            )));
        }
        if let Err(reason) = reply.send(connection) {
            log(&reason);
        }
        if ends {
            break;
        }
    }
    Ok(())
}

/// The `clients` command's own options, and `run`'s, which it passes on.
#[derive(Debug, PartialEq, Eq)]
struct Options {
    listen: String,
    routing: Routing,
    rest: Vec<String>,
}

impl Options {
    /// Takes `--listen` and `--routing` from `arguments`, each as `--name VALUE` or `--name=VALUE`, before any `--`, leaving the rest in order.
    fn parse(arguments: impl IntoIterator<Item = String>) -> Result<Self, Reason> {
        let mut listen = None;
        let mut routing = None;
        let mut rest = Vec::new();
        let mut arguments = arguments.into_iter();
        while let Some(argument) = arguments.next() {
            if argument == "--" {
                rest.push(argument);
                rest.extend(arguments.by_ref());
                break;
            }
            let (name, inline) = match argument.split_once('=') {
                Some((name, value)) => (name, Some(value.to_owned())),
                None => (argument.as_str(), None),
            };
            let slot = match name {
                "--listen" => &mut listen,
                "--routing" => &mut routing,
                _ => {
                    rest.push(argument);
                    continue;
                }
            };
            let value = inline
                .or_else(|| arguments.next())
                .ok_or_else(|| Reason::new(format!("`{name}` needs a value")))?;
            if slot.replace(value).is_some() {
                return Err(Reason::new(format!("`{name}` is given more than once")));
            }
        }
        Ok(Self {
            listen: listen.unwrap_or_else(|| LISTEN.to_owned()),
            routing: routing
                .as_deref()
                .map_or(Ok(Routing::Native), Routing::named)?,
            rest,
        })
    }
}

/// The runner's `clients` command: listens at `--listen`, routes the client under test's connections by `--routing`, and ends the run, writing its summary to `output`, and what it logs to standard error: whether every verdict was the one expected. The other arguments are `run`'s but the target.
///
/// # Errors
///
/// When the arguments are not those of such a run, the listener cannot listen, or the report cannot be written.
pub fn clients(
    runner: &Runner<WebSocket>,
    arguments: impl IntoIterator<Item = String>,
    output: &mut dyn Write,
) -> Result<bool, Reason> {
    let Options {
        listen,
        routing,
        rest,
    } = Options::parse(arguments)?;
    let listener = TcpListener::bind(&listen).map_err(|error| {
        Reason::new(format!("listening at `{listen}`"))
            .with_expected("HOST:PORT")
            .with_observed(error)
    })?;
    // The listener's own port, for `--listen HOST:0`, at the host as given, so that a name such as `localhost` stays in the URLs a client is given.
    let (host, _) = listen
        .rsplit_once(':')
        .expect("an address that binds has a port");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    let mut run = runner.clients(rest, &format!("{host}:{port}"), routing.name())?;
    eprintln!(
        "listening at {}, with the {} routing",
        run.url(),
        routing.name()
    );
    serve(&mut run, &listener, routing, &mut |reason| {
        eprintln!("{reason}")
    })?;
    run.finish(output)
}

#[cfg(test)]
mod tests {
    use super::{Options, Routing, head_end, requested};
    use crate::model::Head;

    #[test]
    fn names_the_request_as_the_client_sent_it() {
        let head = Head::parse(b"GET /cases/\x1b[2Jx?y HTTP/1.1\r\nHost: x");
        assert_eq!(requested(&head), "GET /cases/\\u{1b}[2Jx?y");
        assert_eq!(requested(&Head::parse(b"")), " ");
    }

    #[test]
    fn names_each_routing() {
        for routing in [Routing::Native, Routing::Autobahn] {
            assert_eq!(Routing::named(routing.name()).unwrap(), routing);
        }
        assert_eq!(
            Routing::named("fuzzing").unwrap_err().to_string(),
            "the routing `fuzzing`: expected native or autobahn"
        );
    }

    fn parse(arguments: &[&str]) -> Result<Options, String> {
        Options::parse(arguments.iter().map(|&argument| argument.to_owned()))
            .map_err(|reason| reason.to_string())
    }

    fn owned(arguments: &[&str]) -> Vec<String> {
        arguments
            .iter()
            .map(|&argument| argument.to_owned())
            .collect()
    }

    #[test]
    fn takes_its_own_options_and_passes_on_the_rest() {
        assert_eq!(
            parse(&["--case", "x"]),
            Ok(Options {
                listen: "127.0.0.1:9001".into(),
                routing: Routing::Native,
                rest: owned(&["--case", "x"]),
            })
        );
        assert_eq!(
            parse(&[
                "--routing=autobahn",
                "--report",
                "r",
                "--listen",
                "localhost:0",
                "--",
                "--listen"
            ]),
            Ok(Options {
                listen: "localhost:0".into(),
                routing: Routing::Autobahn,
                rest: owned(&["--report", "r", "--", "--listen"]),
            })
        );
        assert_eq!(
            parse(&["--routing", "fuzzing"]),
            Err("the routing `fuzzing`: expected native or autobahn".into())
        );
        assert_eq!(parse(&["--listen"]), Err("`--listen` needs a value".into()));
        assert_eq!(
            parse(&["--routing", "native", "--routing=native"]),
            Err("`--routing` is given more than once".into())
        );
    }

    #[test]
    fn finds_the_end_of_a_head() {
        assert_eq!(head_end(b"GET / HTTP/1.1\r\n\r\nrest"), Some(14));
        assert_eq!(head_end(b"GET / HTTP/1.1\r\n"), None);
    }
}
