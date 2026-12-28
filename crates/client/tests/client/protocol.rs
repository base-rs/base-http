// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The shared protocol cases, run between this client and the Base server for each HTTP version and transport.
use base_http::Version;
use base_http_fixtures::{Context, ServerFixture, protocol::App};
use base_scheduler_native::NativeScheduler;

fn serve(app: App, version: Version) -> ServerFixture<App> {
    ServerFixture::new().handler(app).version(version)
}

fn http11(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http11).run(test);
}

mod http11 {
    base_http_fixtures::protocol_tests!(run: super::http11);
    base_http_fixtures::protocol_trailer_tests!(run: super::http11);
}

// HTTP/1.0 cannot send trailers or interim responses; its interim case expects only the final response, and its trailer cases expect the trailers to be dropped.
fn http10(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http10).run(test);
}

mod http10 {
    base_http_fixtures::protocol_tests!(run: super::http10);
    base_http_fixtures::protocol_trailer_tests!(run: super::http10);
}

fn https(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http11).tls().run(test);
}

mod https {
    base_http_fixtures::protocol_tests!(run: super::https);
    base_http_fixtures::protocol_trailer_tests!(run: super::https);
}

// The same cases with the server spawned onto the scheduler's workers while the test drives the client from its own thread, so the two run in parallel.
fn http11_spawned(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http11).run_spawned(test);
}

mod http11_spawned {
    base_http_fixtures::protocol_tests!(run: super::http11_spawned);
    base_http_fixtures::protocol_trailer_tests!(run: super::http11_spawned);
}

fn http10_spawned(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http10).run_spawned(test);
}

mod http10_spawned {
    base_http_fixtures::protocol_tests!(run: super::http10_spawned);
    base_http_fixtures::protocol_trailer_tests!(run: super::http10_spawned);
}

fn https_spawned(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http11).tls().run_spawned(test);
}

mod https_spawned {
    base_http_fixtures::protocol_tests!(run: super::https_spawned);
    base_http_fixtures::protocol_trailer_tests!(run: super::https_spawned);
}

// The same cases in the spawned connection mode: the server's and the client's connections are tasks of a scope on two workers.
fn http11_scope(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http11).run_in_scope(test);
}

mod http11_scope {
    base_http_fixtures::protocol_tests!(run: super::http11_scope);
    base_http_fixtures::protocol_trailer_tests!(run: super::http11_scope);
}

fn http10_scope(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http10).run_in_scope(test);
}

mod http10_scope {
    base_http_fixtures::protocol_tests!(run: super::http10_scope);
    base_http_fixtures::protocol_trailer_tests!(run: super::http10_scope);
}

fn https_scope(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    serve(app, Version::Http11).tls().run_in_scope(test);
}

mod https_scope {
    base_http_fixtures::protocol_tests!(run: super::https_scope);
    base_http_fixtures::protocol_trailer_tests!(run: super::https_scope);
}

// HTTP/2 by prior knowledge on plain TCP, or by ALPN over TLS, with both
// ends offering it first.
#[cfg(feature = "http2")]
fn http2_serve(app: App) -> ServerFixture<App> {
    use base_http_protocol::{HttpProtocol, HttpProtocols, Plaintext};
    let protocols = HttpProtocols {
        enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
        plaintext: Plaintext::Http2,
        require_alpn: false,
    };
    serve(app, Version::Http2)
        .server_options(base_http_server::Options {
            protocols: protocols.clone(),
            ..Default::default()
        })
        .client_options(base_http_client::Options {
            protocols,
            ..Default::default()
        })
}

#[cfg(feature = "http2")]
fn http2(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    http2_serve(app).run(test);
}

#[cfg(feature = "http2")]
mod http2 {
    base_http_fixtures::protocol_tests!(run: super::http2);
    base_http_fixtures::protocol_trailer_tests!(run: super::http2);
}

#[cfg(feature = "http2")]
fn http2_spawned(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    http2_serve(app).run_spawned(test);
}

#[cfg(feature = "http2")]
mod http2_spawned {
    base_http_fixtures::protocol_tests!(run: super::http2_spawned);
    base_http_fixtures::protocol_trailer_tests!(run: super::http2_spawned);
}

#[cfg(feature = "http2")]
fn http2_scope(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    http2_serve(app).run_in_scope(test);
}

#[cfg(feature = "http2")]
mod http2_scope {
    base_http_fixtures::protocol_tests!(run: super::http2_scope);
    base_http_fixtures::protocol_trailer_tests!(run: super::http2_scope);
}

#[cfg(feature = "http2")]
fn https2(app: App, test: impl AsyncFnOnce(&Context<'_, NativeScheduler, App>)) {
    http2_serve(app).tls().run(test);
}

#[cfg(feature = "http2")]
mod https2 {
    base_http_fixtures::protocol_tests!(run: super::https2);
    base_http_fixtures::protocol_trailer_tests!(run: super::https2);
}
