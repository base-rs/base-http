// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::Route;
use super::reply::Reply;
use super::request::Target;
use crate::WebSocket;
use crate::autobahn::NORMAL;
use crate::model::Head;
use base_conformance::runner::{CaseState, ClientRun};
use serde::Serialize;

/// The run's cases, as `GET /cases` lists them.
#[derive(Serialize)]
struct List<'r> {
    version: u32,
    cases: Vec<Listed<'r>>,
}

/// A case in the list: its identifier, and the URL that runs it.
#[derive(Serialize)]
struct Listed<'r> {
    id: &'r str,
    url: String,
}

/// The list of the cases `run` offers, in the suite's order, as JSON: `{"version": 1, "cases": [{"id": …, "url": …}, …]}`, each URL the listener's with `/cases/{id}`.
pub(super) fn list(run: &ClientRun<WebSocket>) -> String {
    let cases = run
        .cases()
        .map(|case| Listed {
            id: &case.identifier,
            url: format!("{}/cases/{}", run.url(), case.identifier),
        })
        .collect();
    serde_json::to_string(&List { version: 1, cases })
        .expect("a list of identifiers and URLs serialises")
}

/// Routes the request `head` natively: `GET /cases` lists the run's cases, as a plain response or, over WebSocket, as one text message followed by a close with 1000, refusing with 400 a request with an `Upgrade` that is not an opening handshake, naming the version the routing speaks if it is refused for its version; `/cases/{id}` runs the case `{id}`, whose handshake step judges the request, and is refused before any upgrade with 404 for a case the run does not offer and 409 for one that has run; any other request is answered 404.
pub(super) fn route(head: &Head, run: &ClientRun<WebSocket>) -> Route {
    let target = Target::of(head);
    if target.path == "/cases" && target.method == "GET" {
        let list = list(run);
        if !head.has_token("Upgrade", "websocket") {
            return Route::Reply(Reply::json(list));
        }
        return Route::Reply(
            Reply::opening_key(head)
                .map(|key| Reply::WebSocket {
                    key,
                    message: Some(list),
                    close: Some(NORMAL.to_be_bytes().to_vec()),
                })
                .unwrap_or_else(|refusal| refusal),
        );
    }
    let Some(identifier) = target.path.strip_prefix("/cases/") else {
        return Route::Reply(Reply::not_found(format!(
            "`{} {}` is not a route: `GET /cases` lists the cases, and `/cases/{{id}}` runs one",
            target.method, target.path
        )));
    };
    match run.state(identifier) {
        CaseState::Pending => Route::Case(identifier.to_owned()),
        CaseState::Ran(_) => Route::Reply(Reply::conflict(identifier)),
        CaseState::NotOffered => Route::Reply(Reply::not_found(format!(
            "the run offers no case `{identifier}`: `GET /cases` lists the cases it offers"
        ))),
    }
}
