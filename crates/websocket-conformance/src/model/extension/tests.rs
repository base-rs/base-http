// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Agreed, Direction, Element, Kind, Parameters, Request, accept, offers, parse};

fn element(name: &str, parameters: &[(&str, Option<&str>)]) -> Element {
    Element {
        name: name.to_owned(),
        parameters: parameters
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.map(str::to_owned)))
            .collect(),
    }
}

#[test]
fn parses_extension_lists() {
    assert_eq!(
        parse([
            "permessage-deflate; client_max_window_bits, x-foo ;a=1 ; b = \"t\\ok\"",
            " ,x-bar"
        ]),
        Ok(vec![
            element("permessage-deflate", &[("client_max_window_bits", None)]),
            element("x-foo", &[("a", Some("1")), ("b", Some("tok"))]),
            element("x-bar", &[]),
        ])
    );
    for (value, error) in [
        ("", "the list has no element"),
        (" , ", "the list has no element"),
        ("a b", "\"b\" follows an element"),
        ("a;", "a parameter's name is not a token"),
        ("a; =1", "a parameter's name is not a token"),
        ("a; b=", "a parameter's value is not a token"),
        ("\"a\"", "an extension's name is not a token"),
        ("a; b=\"1", "a quoted value is not closed"),
        ("a; b=\"1\\", "a quoted value is not closed"),
        ("a; b=\"\"", "a quoted value is not a token once unquoted"),
        (
            "a; b=\"1 2\"",
            "a quoted value is not a token once unquoted",
        ),
    ] {
        assert_eq!(parse([value]), Err(error.to_owned()), "{value:?}");
    }
}

#[test]
fn reads_permessage_deflate_s_parameters() {
    let parsed = |text: &str, kind| {
        let elements = parse([text]).unwrap();
        Parameters::parse(&elements[0], kind)
    };
    assert_eq!(
        parsed(
            "permessage-deflate; Server_No_Context_Takeover; client_no_context_takeover; server_max_window_bits=\"10\"; client_max_window_bits=9",
            Kind::Response
        ),
        Ok(Parameters {
            server_no_context_takeover: true,
            client_no_context_takeover: true,
            server_max_window_bits: Some(10),
            client_max_window_bits: true,
            client_window_bits: Some(9),
        })
    );
    assert_eq!(
        parsed("permessage-deflate; client_max_window_bits", Kind::Offer),
        Ok(Parameters {
            client_max_window_bits: true,
            ..Parameters::default()
        })
    );
    for (text, kind, error) in [
        (
            "permessage-deflate; client_max_window_bits",
            Kind::Response,
            "the parameter client_max_window_bits has no value",
        ),
        (
            "permessage-deflate; server_max_window_bits",
            Kind::Offer,
            "the parameter server_max_window_bits has no value",
        ),
        (
            "permessage-deflate; server_no_context_takeover=1",
            Kind::Offer,
            "the parameter server_no_context_takeover has the value \"1\", though it has none",
        ),
        (
            "permessage-deflate; client_no_context_takeover=0",
            Kind::Response,
            "the parameter client_no_context_takeover has the value \"0\", though it has none",
        ),
        (
            "permessage-deflate; client_no_context_takeover; client_no_context_takeover",
            Kind::Offer,
            "the parameter client_no_context_takeover is given more than once",
        ),
        (
            "permessage-deflate; x",
            Kind::Offer,
            "the parameter x is not one RFC 7692 defines",
        ),
    ] {
        assert_eq!(parsed(text, kind), Err(error.to_owned()), "{text}");
    }
    for value in ["7", "16", "08", "+9", "1a", "256"] {
        let text = format!("permessage-deflate; server_max_window_bits={value}");
        assert!(
            parsed(&text, Kind::Offer)
                .unwrap_err()
                .contains("not an integer from 8 to 15"),
            "{value}"
        );
        let text = format!("permessage-deflate; client_max_window_bits={value}");
        assert!(parsed(&text, Kind::Offer).is_err(), "{value}");
    }
    for value in ["8", "15"] {
        let text = format!("permessage-deflate; server_max_window_bits={value}");
        assert!(parsed(&text, Kind::Offer).is_ok(), "{value}");
    }
}

#[test]
fn writes_autobahn_s_offers_and_responses() {
    assert_eq!(
        Parameters::autobahn_offer(false, 0).offer(),
        "permessage-deflate; client_no_context_takeover; client_max_window_bits"
    );
    assert_eq!(
        Parameters::autobahn_offer(true, 9).offer(),
        "permessage-deflate; client_no_context_takeover; client_max_window_bits; server_no_context_takeover; server_max_window_bits=9"
    );
    let all = Parameters {
        server_no_context_takeover: true,
        client_no_context_takeover: true,
        server_max_window_bits: Some(10),
        client_max_window_bits: true,
        client_window_bits: Some(12),
    };
    assert_eq!(
        all.offer(),
        "permessage-deflate; client_no_context_takeover; client_max_window_bits=12; server_no_context_takeover; server_max_window_bits=10"
    );
    assert_eq!(
        all.response(),
        "permessage-deflate; server_no_context_takeover; server_max_window_bits=10; client_no_context_takeover; client_max_window_bits=12"
    );
    assert_eq!(Parameters::default().response(), "permessage-deflate");
    assert_eq!(Parameters::default().offer(), "permessage-deflate");
    // What is written reads back.
    for (parameters, kind) in [(all, Kind::Offer), (all, Kind::Response)] {
        let text = if kind == Kind::Offer {
            parameters.offer()
        } else {
            parameters.response()
        };
        assert_eq!(
            Parameters::parse(&parse([text.as_str()]).unwrap()[0], kind),
            Ok(parameters)
        );
    }
}

#[test]
fn checks_a_response_against_its_offer() {
    let offer = Parameters::autobahn_offer(true, 9);
    let mut response = Parameters {
        server_no_context_takeover: true,
        server_max_window_bits: Some(9),
        ..Parameters::default()
    };
    assert_eq!(response.answers(&offer), Ok(()));
    response.server_max_window_bits = Some(8);
    response.client_max_window_bits = true;
    response.client_window_bits = Some(15);
    assert_eq!(response.answers(&offer), Ok(()));
    response.server_max_window_bits = Some(10);
    assert!(
        response
            .answers(&offer)
            .unwrap_err()
            .contains("more than the 9")
    );
    response.server_max_window_bits = None;
    assert!(
        response
            .answers(&offer)
            .unwrap_err()
            .contains("omits server_max_window_bits")
    );
    response.server_no_context_takeover = false;
    assert!(
        response
            .answers(&offer)
            .unwrap_err()
            .contains("omits server_no_context_takeover")
    );
    let default = Parameters::default();
    assert!(
        response
            .answers(&default)
            .unwrap_err()
            .contains("gives client_max_window_bits")
    );
    // A server may add its own requests and limits.
    let added = Parameters {
        server_no_context_takeover: true,
        client_no_context_takeover: true,
        server_max_window_bits: Some(12),
        ..Parameters::default()
    };
    assert_eq!(added.answers(&default), Ok(()));
}

#[test]
fn agrees_each_direction_s_parameters() {
    assert_eq!(
        Parameters::default().agreed(),
        Agreed {
            server: Direction {
                window_bits: 15,
                takeover: true
            },
            client: Direction {
                window_bits: 15,
                takeover: true
            },
        }
    );
    let response = Parameters {
        server_no_context_takeover: true,
        client_no_context_takeover: false,
        server_max_window_bits: Some(9),
        client_max_window_bits: true,
        client_window_bits: Some(10),
    };
    assert_eq!(
        response.agreed(),
        Agreed {
            server: Direction {
                window_bits: 9,
                takeover: false
            },
            client: Direction {
                window_bits: 10,
                takeover: true
            },
        }
    );
}

#[test]
fn accepts_as_autobahn_s_accept_functions_do() {
    let without_window = Parameters {
        server_no_context_takeover: true,
        server_max_window_bits: Some(11),
        ..Parameters::default()
    };
    let with_window = Parameters {
        client_max_window_bits: true,
        ..Parameters::default()
    };
    let windowed = Request {
        no_context_takeover: true,
        max_window_bits: 9,
    };
    let plain = Request {
        no_context_takeover: false,
        max_window_bits: 0,
    };
    // A request for a window passes over an offer without `client_max_window_bits`.
    assert_eq!(
        accept(&[windowed], &[without_window, with_window]),
        Some((
            1,
            Parameters {
                client_no_context_takeover: true,
                client_max_window_bits: true,
                client_window_bits: Some(9),
                ..Parameters::default()
            }
        ))
    );
    assert_eq!(accept(&[windowed], &[without_window]), None);
    // Autobahn's accept7 falls back to its next request; the response keeps the offer's requests.
    assert_eq!(
        accept(&[windowed, plain], &[without_window]),
        Some((0, without_window))
    );
    assert_eq!(accept(&[plain], &[]), None);
}

#[test]
fn finds_permessage_deflate_s_offers() {
    let elements =
        parse(["x-foo; a, Permessage-Deflate; client_max_window_bits, permessage-deflate"])
            .unwrap();
    assert_eq!(
        offers(&elements),
        Ok((
            vec![
                Parameters {
                    client_max_window_bits: true,
                    ..Parameters::default()
                },
                Parameters::default()
            ],
            vec![]
        ))
    );
    // Invalid offers are set aside, each with what is wrong with it, and the valid ones after them kept.
    let elements = parse([
        "permessage-deflate; a, permessage-deflate; server_no_context_takeover; server_no_context_takeover, permessage-deflate",
    ])
    .unwrap();
    assert_eq!(
        offers(&elements),
        Ok((
            vec![Parameters::default()],
            vec![
                "the parameter a is not one RFC 7692 defines".to_owned(),
                "the parameter server_no_context_takeover is given more than once".to_owned()
            ]
        ))
    );
    assert_eq!(offers(&parse(["x-foo"]).unwrap()), Ok((vec![], vec![])));
    // A window whose value is not digits breaks the grammar a client must keep to, even when a valid offer follows; one out of range, or with leading zeros, is only declined.
    for (offer, error) in [
        (
            "permessage-deflate; client_max_window_bits=abc, permessage-deflate",
            "the parameter client_max_window_bits has the value \"abc\", though RFC 7692 §7.1.2 says it must be digits",
        ),
        (
            "permessage-deflate; server_max_window_bits",
            "the parameter server_max_window_bits has no value, though RFC 7692 §7.1.2.1 says it must be digits",
        ),
        // After a valid offer, and whatever the parameter name's case.
        (
            "permessage-deflate, permessage-deflate; Server_Max_Window_Bits=x",
            "the parameter Server_Max_Window_Bits has the value \"x\", though RFC 7692 §7.1.2 says it must be digits",
        ),
        (
            "permessage-deflate; CLIENT_MAX_WINDOW_BITS=abc",
            "the parameter CLIENT_MAX_WINDOW_BITS has the value \"abc\", though RFC 7692 §7.1.2 says it must be digits",
        ),
    ] {
        assert_eq!(offers(&parse([offer]).unwrap()), Err(error.to_owned()));
    }
    let (valid, invalid) = offers(
        &parse(["permessage-deflate; client_max_window_bits=16; server_max_window_bits=09, permessage-deflate; client_max_window_bits"]).unwrap(),
    )
    .unwrap();
    assert_eq!(valid.len(), 1);
    assert_eq!(invalid.len(), 1);
}
