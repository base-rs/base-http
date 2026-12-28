// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A WebSocket echo client for the conformance suite's routed client mode,
//! natively routed: it asks the suite for its cases over WebSocket, at
//! `/cases`, then runs each at the URL the list gives, sending every text and
//! binary message back as it arrived. The suite ends the run once every case
//! has run. `BASE_HTTP_ADDRESS` sets the suite's address, 127.0.0.1:9001 by
//! default.
//!
//! ```sh
//! cargo run -p base-http-websocket-conformance --features runner -- clients &
//! cargo run --release --features client --example conformance_client
//! ```
use std::net::SocketAddr;

use base_http::{Method, RequestMetadata};
use base_http_client::{Client, Endpoint, Options};
use base_http_websocket::{
    client::{ConnectOptions, connect},
    wire::Message,
};
use base_scheduler::Cancellation;
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, zip};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn request(path: &str) -> RequestMetadata {
    let mut request = RequestMetadata::new(Method::GET);
    request.path = Some(path.to_owned().into());
    request
}

/// The path of each case's URL in the suite's list, `{"version": 1, "cases":
/// [{"id": …, "url": "ws://…/cases/…"}, …]}`: a case's identifier and URL
/// need no escapes, so each URL is the text between `"url":"` and the next
/// quote.
fn paths(list: &str) -> Result<Vec<String>> {
    if !list.starts_with(r#"{"version":1,"#) {
        return Err(format!("not a list of version 1: {list}").into());
    }
    list.split(r#""url":""#)
        .skip(1)
        .map(|rest| {
            let url = rest.split('"').next().unwrap_or_default();
            let authority = url.strip_prefix("ws://").ok_or("not a ws:// URL")?;
            Ok(authority[authority.find('/').ok_or("a URL without a path")?..].to_owned())
        })
        .collect()
}

/// Connects at `path` and echoes every data message until the session
/// closes or fails, giving the text messages it read.
async fn echo(
    client: &Client<'_>,
    scheduler: &NativeScheduler,
    path: &str,
    cancellation: &Cancellation,
) -> Result<Vec<String>> {
    let options = ConnectOptions::default();
    let mut websocket = connect(client, request(path), scheduler, &options, cancellation)
        .await
        .map_err(|error| error.to_string())?
        .websocket;
    let mut texts = Vec::new();
    // A case may fail the connection, as some cases require.
    while let Ok(message) = websocket.read(cancellation).await {
        match message {
            message @ (Message::Text(_) | Message::Binary(_)) => {
                if let Message::Text(text) = &message {
                    texts.push(text.as_str().to_owned());
                }
                let message = message.into_owned();
                if websocket.send(&message, cancellation).await.is_err() {
                    break;
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    Ok(texts)
}

async fn run(client: &Client<'_>, scheduler: &NativeScheduler) -> Result<()> {
    let never = Cancellation::never();
    // The list is one text message; the echo of it goes unread.
    let list = echo(client, scheduler, "/cases", &never).await?;
    let paths = paths(list.first().ok_or("no list of cases")?)?;
    eprintln!("Running {} cases", paths.len());
    for path in &paths {
        if let Err(error) = echo(client, scheduler, path, &never).await {
            eprintln!("{path}: {error}");
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let address: SocketAddr = std::env::var("BASE_HTTP_ADDRESS")
        .unwrap_or_else(|_| "127.0.0.1:9001".to_owned())
        .parse()?;
    let scheduler = NativeScheduler::new()?;
    let lifetime = Cancellation::new();
    let result = {
        let (client, driver) = Client::new(&scheduler, Endpoint::new(address), Options::default())?;
        let application = async {
            let result = run(&client, &scheduler).await;
            client.begin_close();
            result
        };
        let (driven, applied) = block_on(zip(driver.run(&scheduler, &lifetime), application));
        driven?;
        applied
    };
    block_on(scheduler.shutdown());
    result
}
