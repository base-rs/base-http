// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A WebSocket echo client for Autobahn's fuzzingserver: it asks the server
//! how many cases there are, runs each, sending every text and binary
//! message back as it arrived, and asks the server to update its reports.
//! `BASE_HTTP_ADDRESS` sets the server's address, 127.0.0.1:9001 by default,
//! and `BASE_HTTP_AGENT` the agent's name in the reports. With
//! `BASE_HTTP_DUPLEX=1`, each case's session runs full duplex, its reader
//! handing each message to its sender.
//!
//! ```sh
//! cargo run --release --features client --example autobahn_client
//! ```
use std::net::SocketAddr;

use base_http::{Method, RequestMetadata};
use base_http_client::{Client, Endpoint, Options};
use base_http_websocket::{
    Error,
    client::{ConnectOptions, connect},
    wire::Message,
};
use base_scheduler::Cancellation;
use base_scheduler_native::NativeScheduler;
use futures_lite::future::{block_on, zip};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn request(path: String) -> RequestMetadata {
    let mut request = RequestMetadata::new(Method::GET);
    request.path = Some(path.into());
    request
}

// Echo every data message until the session closes.
async fn echo(
    client: &Client<'_>,
    scheduler: &NativeScheduler,
    path: String,
    options: &ConnectOptions,
    cancellation: &Cancellation,
) -> Result<Option<String>> {
    let mut websocket = connect(client, request(path), scheduler, options, cancellation)
        .await
        .map_err(|error| error.to_string())?
        .websocket;
    if std::env::var_os("BASE_HTTP_DUPLEX").is_some_and(|duplex| duplex == "1") {
        return Ok(websocket
            .duplex(
                async |reader, sender| {
                    let mut last = None;
                    loop {
                        match reader.read(cancellation).await {
                            Ok(message @ (Message::Text(_) | Message::Binary(_))) => {
                                if let Message::Text(text) = &message {
                                    last = Some(text.as_str().to_owned());
                                }
                                let message = message.into_owned();
                                sender.write(&message, cancellation).await?;
                            }
                            Ok(Message::Close(_)) | Err(_) => return Ok(last),
                            Ok(_) => {}
                        }
                    }
                },
                cancellation,
            )
            .await
            .unwrap_or_default());
    }
    let mut last = None;
    loop {
        match websocket.read(cancellation).await {
            Ok(message @ (Message::Text(_) | Message::Binary(_))) => {
                if let Message::Text(text) = &message {
                    last = Some(text.as_str().to_owned());
                }
                let message = message.into_owned();
                websocket.send(&message, cancellation).await?;
            }
            Ok(Message::Close(_)) | Err(Error::Closed) => return Ok(last),
            Ok(_) => {}
            // The case failed the connection, as some cases require.
            Err(_) => return Ok(last),
        }
    }
}

async fn run(client: &Client<'_>, scheduler: &NativeScheduler, agent: &str) -> Result<()> {
    let never = Cancellation::never();
    let options = ConnectOptions::default();
    let count: usize = echo(client, scheduler, "/getCaseCount".into(), &options, &never)
        .await?
        .ok_or("no case count")?
        .parse()?;
    eprintln!("Running {count} cases");
    for case in 1..=count {
        let path = format!("/runCase?case={case}&agent={agent}");
        if let Err(error) = echo(client, scheduler, path, &options, &never).await {
            eprintln!("Case {case}: {error}");
        }
    }
    let path = format!("/updateReports?agent={agent}");
    echo(client, scheduler, path, &options, &never).await?;
    Ok(())
}

fn main() -> Result<()> {
    let address: SocketAddr = std::env::var("BASE_HTTP_ADDRESS")
        .unwrap_or_else(|_| "127.0.0.1:9001".to_owned())
        .parse()?;
    let agent = std::env::var("BASE_HTTP_AGENT").unwrap_or_else(|_| "base-http-websocket".into());
    let scheduler = NativeScheduler::new()?;
    let lifetime = Cancellation::new();
    let result = {
        let (client, driver) = Client::new(&scheduler, Endpoint::new(address), Options::default())?;
        let application = async {
            let result = run(&client, &scheduler, &agent).await;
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
