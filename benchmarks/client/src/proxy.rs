// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! A forwarding proxy, as one built on these crates would be: each downstream
//! request is read with `base-http1`'s codec and forwarded to the origin with
//! `base-http-client`, its body read into a buffer and written upstream while
//! the response streams back, both directions polled together.

use super::*;
use base_endpoint::{AddressEndpoint, BindEndpoint, BindOptions};
use base_http1::{RequestReader, ResponseWriter};
use base_scheduler::{
    HeapBufferPool, SocketAccept, SocketClose, SocketLocalAddress, SocketSetOption,
    SocketStreamReading, SocketStreamWriting, TcpNoDelay,
};
use std::{future::poll_fn, task::Poll};

/// What the proxy did: requests forwarded and connections that failed.
#[derive(Default)]
struct Counts {
    requests: AtomicU64,
    failures: AtomicU64,
}

/// Serve until a line, or the end, of standard input, then print the
/// requests forwarded and the CPU time used since the proxy was ready.
pub(crate) async fn run(scheduler: &NativeScheduler, args: &Args) -> Result<()> {
    let origin = args.origin.ok_or("missing origin")?;
    let lifetime = Cancellation::new();
    let listener = AddressEndpoint::new(args.address)
        .bind(scheduler, BindOptions::default(), &lifetime)
        .await?
        .remove(0);
    let options = Options {
        pool: base_pool::Options {
            resource_count_limit: args.concurrency * 2,
            construction_count_limit: args.concurrency,
            waiter_count_limit: args.concurrency * 4,
        },
        request_count_limit: args.concurrency * 4,
        ..Default::default()
    };
    let (client, driver) = BaseClient::new(scheduler, Endpoint::new(origin), options)?;
    let stop = lifetime.clone();
    std::thread::spawn(move || {
        let _ = std::io::stdin().read_line(&mut String::new());
        stop.cancel();
    });
    let counts = Counts::default();
    let start = Usage::now();
    println!("READY {}", scheduler.socket_local_address(&listener)?);
    std::io::stdout().flush()?;
    let serve = async {
        let mut connections = FuturesUnordered::new();
        let mut accept = Box::pin(scheduler.socket_accept(&listener, &lifetime));
        let mut accepting = true;
        poll_fn(|cx| {
            while accepting {
                match accept.as_mut().poll(cx) {
                    Poll::Ready(Ok((socket, _))) => {
                        connections
                            .push(connection(scheduler, socket, &client, &lifetime, &counts));
                        accept = Box::pin(scheduler.socket_accept(&listener, &lifetime));
                    }
                    // Stopping cancels the accept.
                    Poll::Ready(Err(_)) => accepting = false,
                    Poll::Pending => break,
                }
            }
            while let Poll::Ready(Some(())) = connections.poll_next_unpin(cx) {}
            if accepting || !connections.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        drop(accept);
        scheduler.socket_close(listener).await?;
        client.begin_close();
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    };
    let (driven, served) = join(driver.run(scheduler, &lifetime), serve).await;
    let usage = Usage::now().since(start);
    served?;
    driven?;
    println!(
        "STATS {}",
        json!({
            "requests": counts.requests.load(Ordering::Relaxed),
            "failures": counts.failures.load(Ordering::Relaxed),
            "user_seconds": usage.user,
            "system_seconds": usage.system,
        })
    );
    Ok(())
}

// Forward each request on one downstream connection until it closes or the
// proxy stops.
async fn connection<'a, 's>(
    scheduler: &'a NativeScheduler,
    socket: <NativeScheduler as base_scheduler::SocketOperation>::Socket,
    client: &'a BaseClient<'s>,
    lifetime: &'a Cancellation,
    counts: &'a Counts,
) {
    let result = async {
        // As base-http's server does, so that a response's last segment is
        // not held for the client's acknowledgement.
        scheduler
            .socket_set_option(&socket, TcpNoDelay, true, lifetime)
            .await?;
        let mut input =
            RequestReader::new(scheduler.socket_stream_reader(&socket)?, Default::default())?;
        let mut output = ResponseWriter::new(scheduler.socket_stream_writer(&socket)?);
        let result = forward(&mut input, &mut output, client, lifetime, counts).await;
        let (closed_input, closed_output) = join(input.close(), output.close()).await;
        drop((input, output));
        closed_input?;
        closed_output?;
        result
    }
    .await;
    let _ = scheduler.socket_close(socket).await;
    // A connection that the stop interrupts is not a failure.
    if result.is_err() && !lifetime.is_cancelled() {
        counts.failures.fetch_add(1, Ordering::Relaxed);
    }
}

async fn forward<R, W>(
    input: &mut RequestReader<R>,
    output: &mut ResponseWriter<W>,
    client: &BaseClient<'_>,
    lifetime: &Cancellation,
    counts: &Counts,
) -> Result<()>
where
    R: base_endpoint::stream::ReadableStream,
    W: base_endpoint::stream::WritableStream,
{
    // With `PROXY_POOL` set, each request's buffer takes its storage from a
    // pool the connection keeps.
    let pool = std::env::var_os("PROXY_POOL")
        .map(|_| HeapBufferPool::new(64, StreamBuffer::READ_SIZE).expect("a pool"));
    while let Some((mut request, exchange)) = input.read_request(lifetime).await? {
        let mut metadata = request.metadata.clone();
        metadata.authority = None;
        metadata.fields.remove("host");
        let (mut upstream, response) = client.open_request(metadata, lifetime).await?.split();
        let send = async {
            let mut buffer = match &pool {
                Some(pool) => BufferList::new().with_provider(pool.clone()),
                None => BufferList::new(),
            };
            loop {
                let next = match request.body.try_read(&mut buffer, usize::MAX)? {
                    Some(next) => next,
                    None => request.body.read(&mut buffer, usize::MAX, lifetime).await?,
                };
                let end = next.is_end();
                upstream.write(&mut buffer, next.end, lifetime).await?;
                if end {
                    break;
                }
            }
            upstream.finish(lifetime).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        };
        let receive = async {
            let mut response = response.await?;
            response.version = None;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                output
                    .write_response(&exchange, &mut response, lifetime)
                    .await?,
            )
        };
        let (sent, received) = join(send, receive).await;
        sent?;
        let persistent = received?;
        counts.requests.fetch_add(1, Ordering::Relaxed);
        drop(request);
        if !persistent {
            break;
        }
    }
    Ok(())
}
