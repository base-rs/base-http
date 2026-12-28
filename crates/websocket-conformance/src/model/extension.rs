// Released under the MIT License.
// Copyright, 2013-2015, by Tavendo GmbH.
// Copyright, 2026, by Samuel Williams.

// The forms of permessage-deflate offers and responses are ported from Autobahn|Python's `autobahn/websocket/compress_deflate.py`, version 0.10.9, Copyright (c) Tavendo GmbH, under the MIT License, and modified by Samuel Williams in 2026, as `license-autobahn.md` says.

//! The negotiation of extensions in the opening handshake: the grammar of `Sec-WebSocket-Extensions` ([RFC 6455 §9.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-9.1)), and permessage-deflate's parameters in offers and responses ([RFC 7692 §7.1](https://www.rfc-editor.org/rfc/rfc7692.html#section-7.1)).

use super::deflate::MAXIMUM_WINDOW_BITS;
use std::fmt::Write as _;

mod request;
pub use request::{Request, accept};

/// The extension's registered name ([RFC 7692 §7](https://www.rfc-editor.org/rfc/rfc7692.html#section-7)).
pub const PERMESSAGE_DEFLATE: &str = "permessage-deflate";

/// The base-2 logarithm of the smallest LZ77 sliding window a parameter may give.
pub const MINIMUM_WINDOW_BITS: u8 = 8;

/// An element of an extension list: an extension's name and its parameters, each with its value, unquoted, if it has one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Element {
    pub name: String,
    pub parameters: Vec<(String, Option<String>)>,
}

/// Whether `byte` may appear in a token ([RFC 7230 §3.2.6](https://www.rfc-editor.org/rfc/rfc7230.html#section-3.2.6)).
fn is_token(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// Reads an extension list, the values of the fields of one name joined as one list.
struct Parser<'a> {
    input: &'a [u8],
    next: usize,
}

impl Parser<'_> {
    fn whitespace(&mut self) {
        while matches!(self.input.get(self.next), Some(b' ' | b'\t')) {
            self.next += 1;
        }
    }

    fn eat(&mut self, byte: u8) -> bool {
        self.whitespace();
        let eaten = self.input.get(self.next) == Some(&byte);
        self.next += usize::from(eaten);
        eaten
    }

    fn token(&mut self, what: &'static str) -> Result<String, String> {
        self.whitespace();
        let start = self.next;
        while self.input.get(self.next).copied().is_some_and(is_token) {
            self.next += 1;
        }
        if self.next == start {
            return Err(format!("{what} is not a token"));
        }
        Ok(String::from_utf8_lossy(&self.input[start..self.next]).into_owned())
    }

    /// A quoted string's text, unescaped, which RFC 6455 §9.1 requires to be a token.
    fn quoted(&mut self) -> Result<String, String> {
        let mut text = Vec::new();
        loop {
            match self.input.get(self.next).copied() {
                Some(b'"') => {
                    self.next += 1;
                    break;
                }
                Some(b'\\') => {
                    text.extend(self.input.get(self.next + 1));
                    self.next += 2;
                }
                Some(byte) => {
                    text.push(byte);
                    self.next += 1;
                }
                None => return Err("a quoted value is not closed".to_owned()),
            }
        }
        if text.is_empty() || !text.iter().copied().all(is_token) {
            return Err("a quoted value is not a token once unquoted".to_owned());
        }
        Ok(String::from_utf8_lossy(&text).into_owned())
    }

    fn element(&mut self) -> Result<Element, String> {
        let name = self.token("an extension's name")?;
        let mut parameters = Vec::new();
        while self.eat(b';') {
            let parameter = self.token("a parameter's name")?;
            let value = if self.eat(b'=') {
                self.whitespace();
                if self.input.get(self.next) == Some(&b'"') {
                    self.next += 1;
                    Some(self.quoted()?)
                } else {
                    Some(self.token("a parameter's value")?)
                }
            } else {
                None
            };
            parameters.push((parameter, value));
        }
        Ok(Element { name, parameters })
    }
}

/// Parses the values of `Sec-WebSocket-Extensions` fields as one extension list ([RFC 6455 §9.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-9.1)), skipping empty elements, as a list's recipient does ([RFC 7230 §7](https://www.rfc-editor.org/rfc/rfc7230.html#section-7)); an error says what is wrong.
pub fn parse<'a>(values: impl IntoIterator<Item = &'a str>) -> Result<Vec<Element>, String> {
    let joined = values.into_iter().collect::<Vec<_>>().join(",");
    let mut parser = Parser {
        input: joined.as_bytes(),
        next: 0,
    };
    let mut elements = Vec::new();
    loop {
        if !parser.eat(b',') {
            parser.whitespace();
            if parser.next == parser.input.len() {
                break;
            }
            elements.push(parser.element()?);
            parser.whitespace();
            if parser.next < parser.input.len() && parser.input[parser.next] != b',' {
                return Err(format!(
                    "{:?} follows an element",
                    String::from_utf8_lossy(&parser.input[parser.next..])
                ));
            }
        }
    }
    if elements.is_empty() {
        return Err("the list has no element".to_owned());
    }
    Ok(elements)
}

/// Whether a permessage-deflate element is a client's offer or a server's response, whose parameters RFC 7692 §7.1 defines differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Offer,
    Response,
}

/// The parameters of a permessage-deflate offer or response ([RFC 7692 §7.1](https://www.rfc-editor.org/rfc/rfc7692.html#section-7.1)).
#[cfg_attr(feature = "runner", derive(serde::Serialize))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Parameters {
    pub server_no_context_takeover: bool,
    pub client_no_context_takeover: bool,
    pub server_max_window_bits: Option<u8>,
    /// Whether `client_max_window_bits` is given, which an offer may give without a value.
    pub client_max_window_bits: bool,
    /// The value of `client_max_window_bits`, if it has one.
    pub client_window_bits: Option<u8>,
}

/// A window's base-2 logarithm, as RFC 7692 §7.1.2 writes it: a decimal integer from 8 to 15, without leading zeros.
fn window_bits(value: &str) -> Option<u8> {
    let bits: u8 = value.parse().ok()?;
    let canonical = value.len() == 1 || !value.starts_with('0');
    (canonical && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some(bits)
        .filter(|bits| (MINIMUM_WINDOW_BITS..=MAXIMUM_WINDOW_BITS).contains(bits))
}

impl Parameters {
    /// Autobahn's offer of a client that may be asked not to take over context and to use a smaller window: `client_no_context_takeover` and `client_max_window_bits`, with `server_no_context_takeover` when `no_context_takeover` and `server_max_window_bits` when `max_window_bits` is not 0, its `PerMessageDeflateOffer`.
    pub fn autobahn_offer(no_context_takeover: bool, max_window_bits: u8) -> Self {
        Self {
            server_no_context_takeover: no_context_takeover,
            client_no_context_takeover: true,
            server_max_window_bits: (max_window_bits != 0).then_some(max_window_bits),
            client_max_window_bits: true,
            client_window_bits: None,
        }
    }

    /// The parameters of a permessage-deflate element, an offer or a response as `kind` says, or what is wrong with them: a parameter RFC 7692 §7.1 does not define, given twice, or with an invalid value.
    pub fn parse(element: &Element, kind: Kind) -> Result<Self, String> {
        let mut parameters = Self::default();
        let mut seen: Vec<&str> = Vec::new();
        for (name, value) in &element.parameters {
            if seen.iter().any(|other| other.eq_ignore_ascii_case(name)) {
                return Err(format!("the parameter {name} is given more than once"));
            }
            seen.push(name);
            let flag = |set: &mut bool| match value {
                None => {
                    *set = true;
                    Ok(())
                }
                Some(value) => Err(format!(
                    "the parameter {name} has the value {value:?}, though it has none"
                )),
            };
            let bits = |value: &Option<String>| {
                value.as_deref().map(|text| {
                    window_bits(text).ok_or_else(|| {
                        format!("the parameter {name} has the value {text:?}, which is not an integer from 8 to 15 without leading zeros")
                    })
                })
            };
            match name.to_ascii_lowercase().as_str() {
                "server_no_context_takeover" => flag(&mut parameters.server_no_context_takeover)?,
                "client_no_context_takeover" => flag(&mut parameters.client_no_context_takeover)?,
                "server_max_window_bits" => match bits(value) {
                    Some(bits) => parameters.server_max_window_bits = Some(bits?),
                    None => return Err(format!("the parameter {name} has no value")),
                },
                "client_max_window_bits" => {
                    parameters.client_max_window_bits = true;
                    match bits(value) {
                        Some(bits) => parameters.client_window_bits = Some(bits?),
                        // An offer may give it without a value; a response gives one (§7.1.2.2).
                        None if kind == Kind::Offer => {}
                        None => return Err(format!("the parameter {name} has no value")),
                    }
                }
                _ => return Err(format!("the parameter {name} is not one RFC 7692 defines")),
            }
        }
        Ok(parameters)
    }

    /// The element, as Autobahn writes an offer: its client's parameters, then its server's.
    pub fn offer(&self) -> String {
        let mut text = PERMESSAGE_DEFLATE.to_owned();
        if self.client_no_context_takeover {
            text.push_str("; client_no_context_takeover");
        }
        if self.client_max_window_bits {
            text.push_str("; client_max_window_bits");
            if let Some(bits) = self.client_window_bits {
                let _ = write!(text, "={bits}");
            }
        }
        if self.server_no_context_takeover {
            text.push_str("; server_no_context_takeover");
        }
        if let Some(bits) = self.server_max_window_bits {
            let _ = write!(text, "; server_max_window_bits={bits}");
        }
        text
    }

    /// The element, as Autobahn writes a response: its server's parameters, then its client's.
    pub fn response(&self) -> String {
        let mut text = PERMESSAGE_DEFLATE.to_owned();
        if self.server_no_context_takeover {
            text.push_str("; server_no_context_takeover");
        }
        if let Some(bits) = self.server_max_window_bits {
            let _ = write!(text, "; server_max_window_bits={bits}");
        }
        if self.client_no_context_takeover {
            text.push_str("; client_no_context_takeover");
        }
        if let Some(bits) = self.client_window_bits {
            let _ = write!(text, "; client_max_window_bits={bits}");
        }
        text
    }

    /// What is wrong with this response as an acceptance of `offer`, if anything: it must keep the offer's requests of the server, and give `client_max_window_bits` only when the offer does (RFC 7692 §7.1.1.1, §7.1.2.1, §7.1.2.2).
    pub fn answers(&self, offer: &Self) -> Result<(), String> {
        if offer.server_no_context_takeover && !self.server_no_context_takeover {
            return Err("it omits server_no_context_takeover, which the offer requests, as RFC 7692 §7.1.1.1 says it must not".to_owned());
        }
        if let Some(offered) = offer.server_max_window_bits {
            match self.server_max_window_bits {
                None => {
                    return Err(format!(
                        "it omits server_max_window_bits, though the offer requests at most {offered}, as RFC 7692 §7.1.2.1 says it must not"
                    ));
                }
                Some(bits) if bits > offered => {
                    return Err(format!(
                        "its server_max_window_bits={bits} is more than the {offered} the offer requests, as RFC 7692 §7.1.2.1 says it must not be"
                    ));
                }
                Some(_) => {}
            }
        }
        if self.client_max_window_bits && !offer.client_max_window_bits {
            return Err("it gives client_max_window_bits, which the offer does not, as RFC 7692 §7.1.2.2 says it must not".to_owned());
        }
        Ok(())
    }

    /// The parameters both endpoints use, which a server's response gives: each direction's window and whether it takes over context (RFC 7692 §7.1).
    pub fn agreed(&self) -> Agreed {
        Agreed {
            server: Direction {
                window_bits: self.server_max_window_bits.unwrap_or(MAXIMUM_WINDOW_BITS),
                takeover: !self.server_no_context_takeover,
            },
            client: Direction {
                window_bits: self.client_window_bits.unwrap_or(MAXIMUM_WINDOW_BITS),
                takeover: !self.client_no_context_takeover,
            },
        }
    }
}

/// How one direction compresses, as the agreed parameters allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Direction {
    /// The base-2 logarithm of the largest window the sender may use.
    pub window_bits: u8,
    /// Whether the sender may take over the window from one message to the next.
    pub takeover: bool,
}

/// How each direction compresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Agreed {
    pub server: Direction,
    pub client: Direction,
}

/// What is wrong with an offer's window parameter whose value breaks the ABNF RFC 7692 §7.1.2.1 and §7.1.2.2 say it must conform to, `1*DIGIT`, if one does: `server_max_window_bits` without a value, or either with a value that is not digits.
fn malformed(element: &Element) -> Option<String> {
    element.parameters.iter().find_map(|(name, value)| {
        let server = name.eq_ignore_ascii_case("server_max_window_bits");
        if !server && !name.eq_ignore_ascii_case("client_max_window_bits") {
            return None;
        }
        match value {
            None if server => Some(format!(
                "the parameter {name} has no value, though RFC 7692 §7.1.2.1 says it must be digits"
            )),
            Some(value) if !value.bytes().all(|byte| byte.is_ascii_digit()) => Some(format!(
                "the parameter {name} has the value {value:?}, though RFC 7692 §7.1.2 says it must be digits"
            )),
            _ => None,
        }
    })
}

/// The valid permessage-deflate offers among `elements`, and what is wrong with each invalid one, which a server declines (RFC 7692 §7.1): RFC 7692 forbids a client none of them but an offer whose window's value is not digits, which is the error.
pub fn offers(elements: &[Element]) -> Result<(Vec<Parameters>, Vec<String>), String> {
    let deflate: Vec<&Element> = elements
        .iter()
        .filter(|element| element.name.eq_ignore_ascii_case(PERMESSAGE_DEFLATE))
        .collect();
    if let Some(error) = deflate.iter().find_map(|element| malformed(element)) {
        return Err(error);
    }
    let (valid, invalid): (Vec<_>, Vec<_>) = deflate
        .into_iter()
        .map(|element| Parameters::parse(element, Kind::Offer))
        .partition(Result::is_ok);
    Ok((
        valid.into_iter().flatten().collect(),
        invalid.into_iter().filter_map(Result::err).collect(),
    ))
}

#[cfg(test)]
mod tests;
