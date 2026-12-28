// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_http_websocket::wire::{InvalidToken, Key, VERSION, tokens};

#[test]
fn the_rfc_example_key_produces_its_documented_accept_value() {
    // RFC 6455 §1.3.
    let key = Key::parse(b"dGhlIHNhbXBsZSBub25jZQ==").unwrap();
    let accept = key.accept();
    assert_eq!(accept.as_str(), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    assert!(accept.matches(b"s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));
    assert!(!accept.matches(b"s3pPLMBiTxaQ9kYGzzhZRbK+xOo"));
    assert_eq!(
        format!("{accept:?}"),
        r#"Accept("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")"#
    );
    assert_eq!(format!("{key:?}"), r#"Key("dGhlIHNhbXBsZSBub25jZQ==")"#);
    assert_eq!(VERSION, "13");
}

#[test]
fn a_new_key_is_base64_of_its_bytes() {
    let key = Key::new([0xff; 16]);
    assert_eq!(key.as_str(), "/////////////////////w==");
    assert_eq!(Key::parse(key.as_str().as_bytes()), Some(key));
    assert_eq!(Key::new([0; 16]).as_str(), "AAAAAAAAAAAAAAAAAAAAAA==");
}

#[test]
fn a_key_must_be_base64_of_sixteen_bytes() {
    for invalid in [
        &b""[..],
        b"dGhlIHNhbXBsZSBub25jZQ=",
        b"dGhlIHNhbXBsZSBub25jZQ===",
        b"dGhlIHNhbXBsZSBub25jZQ=A",
        b"dGhlIHNhbXBsZSBub25jZ===",
        b"dGhlIHNhbXBsZSBub25jZ-==",
        b"dGhlIHNhbXBsZSBub25j Q==",
        b"dGhlIHNhbXBsZSBub25jZQ== ",
        b"dGhlIHNhbXBsZSBub25jZQ",
    ] {
        assert_eq!(Key::parse(invalid), None, "{invalid:?}");
    }
    // Bits left over in the last character still decode to 16 bytes.
    assert!(Key::parse(b"dGhlIHNhbXBsZSBub25jZR==").is_some());
    assert!(Key::parse(b"+/+/+/+/+/+/+/+/+/+/+/==").is_some());
}

#[test]
fn tokens_skip_whitespace_and_empty_elements_across_values() {
    let values = [&b" chat ,,\tsuperchat\t"[..], b"", b",", b"v2.chat"];
    let found: Vec<_> = tokens(values).collect();
    assert_eq!(found, [Ok("chat"), Ok("superchat"), Ok("v2.chat")]);
    assert_eq!(tokens(std::iter::empty()).next(), None);
}

#[test]
fn a_list_stops_at_its_first_invalid_element() {
    let mut list = tokens([&b"chat, a/b, c"[..], b"d"]);
    assert_eq!(list.next(), Some(Ok("chat")));
    assert_eq!(list.next(), Some(Err(InvalidToken)));
    assert_eq!(list.next(), None);
    assert_eq!(
        InvalidToken.to_string(),
        "a list field's element is not a token"
    );
    let all: &[u8] = b"!#$%&'*+-.^_`|~09azAZ";
    assert_eq!(tokens([all]).next(), Some(Ok("!#$%&'*+-.^_`|~09azAZ")));
    for invalid in [&b"\"quoted\""[..], b"a;b", b"a=b", b"\xc3\xa9", b"a b"] {
        assert_eq!(
            tokens([invalid]).next(),
            Some(Err(InvalidToken)),
            "{invalid:?}"
        );
    }
}
