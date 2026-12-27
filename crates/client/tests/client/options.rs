// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{chain, unconnected};
use base_endpoint::tls::Connector;
use base_http_client::{Client, Endpoint, Error, Options, Tls};
use base_http_protocol::{HttpProtocol, HttpProtocols};
use base_scheduler_native::NativeScheduler;

#[test]
fn invalid_limits_are_reported_by_the_layer_that_owns_them() {
    assert!(Options::default().validate().is_ok());
    let pool = Options {
        pool: base_pool::Options {
            resource_count_limit: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    let error = pool.validate().unwrap_err();
    assert!(matches!(
        error,
        Error::Pool(base_pool::Error::InvalidOptions)
    ));
    assert_eq!(
        chain(&error),
        ["resource and construction limits must be positive"]
    );
    let http1 = Options {
        http1: base_http1::Options {
            read_size: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    let error = http1.validate().unwrap_err();
    assert!(matches!(error, Error::Protocol(_)));
    assert_eq!(
        chain(&error),
        ["invalid HTTP/1 message: invalid HTTP/1 limits"]
    );
    let defaults = Options::default();
    let client = [Options {
        request_count_limit: 0,
        ..defaults.clone()
    }];
    for options in client {
        assert!(matches!(options.validate(), Err(Error::InvalidOptions)));
    }
}

#[test]
fn clients_reject_invalid_options_before_construction() {
    let scheduler = NativeScheduler::new().unwrap();
    let endpoint = Endpoint::new("127.0.0.1:1".parse().unwrap());
    let options = Options {
        request_count_limit: 0,
        ..Default::default()
    };
    assert!(matches!(
        Client::new(&scheduler, endpoint, options),
        Err(Error::InvalidOptions)
    ));
}

#[test]
fn clients_report_their_endpoint() {
    unconnected(async |client| {
        assert_eq!(client.address(), "127.0.0.1:1".parse().unwrap());
        assert_eq!(client.authority().as_str(), "127.0.0.1:1");
        assert_eq!(client.scheme(), "http");
    });
}

#[test]
fn a_disabled_plaintext_engine_fails_calls_before_connecting() {
    let scheduler = NativeScheduler::new().unwrap();
    let options = Options {
        protocols: base_http_protocol::HttpProtocols {
            enabled: Vec::new(),
            ..Default::default()
        },
        ..Default::default()
    };
    // Nothing listens on port 1, so connecting would fail; selection fails first.
    let endpoint = Endpoint::new("127.0.0.1:1".parse().unwrap());
    let (client, driver) = Client::new(&scheduler, endpoint, options).unwrap();
    let never = base_scheduler::Cancellation::never();
    let (driven, ()) = futures_lite::future::block_on(futures_lite::future::zip(
        driver.run(&scheduler, &never),
        async {
            let request =
                base_http::Request::new(base_http::Method::GET, "/", base_http::body::EmptyBody);
            let error = client.call(request, &never).await.err().unwrap();
            assert!(matches!(error, Error::Negotiation(_)), "{error:?}");
            assert_eq!(
                chain(&error),
                ["HTTP application protocol \"http/1.1\" is not enabled"]
            );
            client.begin_close();
        },
    ));
    driven.unwrap();
    futures_lite::future::block_on(scheduler.shutdown());
}

// So many short identifiers exceed the ALPN list's encoded limit.
fn oversized_protocols() -> Options {
    Options {
        protocols: HttpProtocols {
            enabled: vec![HttpProtocol::Http1; 1000],
            ..Default::default()
        },
        ..Default::default()
    }
}

fn connector() -> Connector {
    Connector::from_rustls(crate::support::configs(false).0)
}

#[test]
fn clients_reject_protocols_their_tls_connector_refuses() {
    let scheduler = NativeScheduler::new().unwrap();
    let address = "127.0.0.1:1".parse().unwrap();
    let encrypted = Endpoint::new(address).with_tls(connector(), "localhost");
    let Err(error) = Client::new(&scheduler, encrypted, oversized_protocols()) else {
        panic!("the connector accepted an oversized ALPN list");
    };
    assert!(
        matches!(&error, Error::Alpn(source) if source.kind() == std::io::ErrorKind::InvalidInput)
    );
    assert_eq!(
        error.to_string(),
        "the TLS connector refused the enabled protocols' ALPN identifiers"
    );
    let source = std::error::Error::source(&error).unwrap();
    assert_eq!(source.to_string(), "the ALPN protocol list is too long");
    let optional =
        Endpoint::new(address).with_optional_tls(Some(Tls::new(connector(), "localhost")));
    assert!(matches!(
        Client::new(&scheduler, optional, oversized_protocols()),
        Err(Error::Alpn(_))
    ));
    // Plain TCP negotiates nothing, so it has no ALPN list to refuse.
    let none = Endpoint::new(address).with_optional_tls(None::<Tls<Connector>>);
    assert!(Client::new(&scheduler, none, oversized_protocols()).is_ok());
    assert!(Client::new(&scheduler, Endpoint::new(address), oversized_protocols()).is_ok());
    futures_lite::future::block_on(scheduler.shutdown());
}

#[test]
fn endpoints_and_clients_report_the_scheme_of_their_security() {
    let scheduler = NativeScheduler::new().unwrap();
    let address = "127.0.0.1:1".parse().unwrap();
    let plain = Endpoint::new(address);
    let encrypted = Endpoint::new(address).with_tls(connector(), "localhost");
    let some = Endpoint::new(address).with_optional_tls(Some(Tls::new(connector(), "localhost")));
    let none = Endpoint::new(address).with_optional_tls(None::<Tls<Connector>>);
    assert_eq!(
        [
            plain.scheme(),
            encrypted.scheme(),
            some.scheme(),
            none.scheme()
        ],
        ["http", "https", "https", "http"]
    );
    let schemes = [
        Client::new(&scheduler, plain, Options::default()).unwrap(),
        Client::new(&scheduler, encrypted, Options::default()).unwrap(),
    ]
    .map(|(client, _)| client.scheme());
    assert_eq!(schemes, ["http", "https"]);
    let schemes = [
        Client::new(&scheduler, some, Options::default()).unwrap(),
        Client::new(&scheduler, none, Options::default()).unwrap(),
    ]
    .map(|(client, _)| client.scheme());
    assert_eq!(schemes, ["https", "http"]);
    futures_lite::future::block_on(scheduler.shutdown());
}
