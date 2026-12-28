// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Received field sections: validated as RFC 9113 §8.2 and §8.3 require and
//! mapped into Base metadata as the HPACK decoder delivers each field, so a
//! section is never collected before it is checked.

use crate::{connection::Event, frame::StreamId};
use base_http::{
    Authority, Field, Fields, Method, Path, Protocol, RequestMetadata, ResponseMetadata, Scheme,
    Status, Version,
};
use base_http_hpack::{DecodedField, STATIC_TABLE};
use std::collections::VecDeque;

/// What a header block carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Request,
    Response,
    Trailers,
}

/// A section being received: pseudo-fields until the first regular field,
/// then regular fields, checked one at a time. Once malformed, later fields
/// are not interpreted, though the decoder still decodes them.
#[derive(Debug)]
pub(crate) struct Section {
    kind: Kind,
    malformed: Option<&'static str>,
    regular: bool,
    method: Option<Method>,
    scheme: Option<Scheme>,
    authority: Option<Authority>,
    path: Option<Path>,
    protocol: Option<Protocol>,
    status: Option<Status>,
    host: Option<Authority>,
    fields: Fields,
    content_length: Option<u64>,
}

// HPACK static table indices of the names this module dispatches on
// (RFC 7541 Appendix A).
const AUTHORITY: usize = 1;
const METHOD_GET: usize = 2;
const METHOD_POST: usize = 3;
const PATH_FIRST: usize = 4;
const PATH_LAST: usize = 5;
const SCHEME_FIRST: usize = 6;
const SCHEME_LAST: usize = 7;
const STATUS_FIRST: usize = 8;
const STATUS_LAST: usize = 14;
const CONTENT_LENGTH: usize = 28;
const HOST: usize = 38;
const TRANSFER_ENCODING: usize = 57;

enum Control {
    ContentLength,
    Host,
    None,
}

enum Pseudo {
    Authority,
    Method,
    Path,
    Scheme,
    Status,
    Protocol,
}

impl Section {
    pub(crate) fn new(kind: Kind) -> Self {
        Self {
            kind,
            malformed: None,
            regular: false,
            method: None,
            scheme: None,
            authority: None,
            path: None,
            protocol: None,
            status: None,
            host: None,
            fields: Fields::new(),
            content_length: None,
        }
    }

    /// Take one decoded field.
    #[inline]
    pub(crate) fn field(&mut self, field: DecodedField<'_>) {
        if self.malformed.is_none()
            && let Err(reason) = self.take(field)
        {
            self.malformed = Some(reason);
        }
    }

    fn take(&mut self, field: DecodedField<'_>) -> Result<(), &'static str> {
        let (name, value) = (field.name(), field.value());
        let pseudo = match field.static_index() {
            Some(AUTHORITY) => Some(Pseudo::Authority),
            Some(METHOD_GET | METHOD_POST) => Some(Pseudo::Method),
            Some(PATH_FIRST..=PATH_LAST) => Some(Pseudo::Path),
            Some(SCHEME_FIRST..=SCHEME_LAST) => Some(Pseudo::Scheme),
            Some(STATUS_FIRST..=STATUS_LAST) => Some(Pseudo::Status),
            Some(_) => None,
            None => match name.first() {
                Some(b':') => Some(match name {
                    b":authority" => Pseudo::Authority,
                    b":method" => Pseudo::Method,
                    b":path" => Pseudo::Path,
                    b":scheme" => Pseudo::Scheme,
                    b":status" => Pseudo::Status,
                    b":protocol" => Pseudo::Protocol,
                    _ => return Err("unknown pseudo-header field"),
                }),
                _ => None,
            },
        };
        match pseudo {
            Some(pseudo) => self.pseudo(pseudo, value),
            None => self.regular(field.static_index(), name, value),
        }
    }

    fn pseudo(&mut self, pseudo: Pseudo, value: &[u8]) -> Result<(), &'static str> {
        if self.regular {
            return Err("pseudo-header field after a regular field");
        }
        let request = !matches!(pseudo, Pseudo::Status);
        match (self.kind, request) {
            (Kind::Trailers, _) => return Err("pseudo-header field in trailers"),
            (Kind::Request, false) => return Err(":status in a request"),
            (Kind::Response, true) => return Err("request pseudo-header field in a response"),
            _ => {}
        }
        check_value(value)?;
        let duplicate = match pseudo {
            Pseudo::Authority => self
                .authority
                .replace(Authority::from(text(value)?))
                .is_some(),
            Pseudo::Method => self.method.replace(method(value)?).is_some(),
            Pseudo::Path => self.path.replace(path(value)?).is_some(),
            Pseudo::Scheme => self.scheme.replace(scheme(value)?).is_some(),
            Pseudo::Protocol => self
                .protocol
                .replace(Protocol::new(text(value)?).map_err(|_| ":protocol is not a token")?)
                .is_some(),
            Pseudo::Status => self.status.replace(status(value)?).is_some(),
        };
        if duplicate {
            return Err("repeated pseudo-header field");
        }
        Ok(())
    }

    fn regular(
        &mut self,
        index: Option<usize>,
        name: &[u8],
        value: &[u8],
    ) -> Result<(), &'static str> {
        self.regular = true;
        check_value(value)?;
        // Like HTTP/1's, the content length and a request's Host are carried in the
        // metadata rather than the fields.
        let control = match index {
            Some(CONTENT_LENGTH) => Control::ContentLength,
            Some(HOST) => Control::Host,
            Some(TRANSFER_ENCODING) => return Err("connection-specific field"),
            // Static table names are lowercase tokens.
            Some(_) => Control::None,
            None => {
                if name.iter().any(u8::is_ascii_uppercase) {
                    return Err("uppercase field name");
                }
                match name {
                    b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding"
                    | b"upgrade" => return Err("connection-specific field"),
                    b"te" if !value.eq_ignore_ascii_case(b"trailers") => {
                        return Err("te other than trailers");
                    }
                    b"content-length" => Control::ContentLength,
                    b"host" => Control::Host,
                    _ => Control::None,
                }
            }
        };
        match control {
            Control::ContentLength if self.kind != Kind::Trailers => {
                return self.content_length(value);
            }
            Control::Host if self.kind == Kind::Request => {
                let text = std::str::from_utf8(value).map_err(|_| "host is not text")?;
                if self.host.replace(Authority::from(text)).is_some() {
                    return Err("repeated host");
                }
                return Ok(());
            }
            _ => {}
        }
        // A static table name is the table's own text, a lowercase token; any
        // other name is checked as text here and as a token by the field.
        let name = match index {
            Some(index) => STATIC_TABLE[index - 1].0,
            None => std::str::from_utf8(name).map_err(|_| "invalid field name")?,
        };
        let field = Field::new(name, value).map_err(|_| "invalid field name")?;
        // Appending to raw fields never fails.
        let _ = self.fields.append(field);
        Ok(())
    }

    fn content_length(&mut self, value: &[u8]) -> Result<(), &'static str> {
        let size = decimal(value).ok_or("invalid content-length")?;
        match self.content_length.replace(size) {
            Some(previous) if previous != size => Err("conflicting content-length"),
            _ => Ok(()),
        }
    }

    /// Queue the event for `stream`'s section, once its block has ended, or
    /// return why it is malformed, queuing nothing. `connect_protocol` is
    /// whether this endpoint advertised extended CONNECT. A response may be
    /// interim; the connection decides. The head is moved once, into
    /// `events`, where the connection checks it.
    pub(crate) fn finish(
        &mut self,
        stream: StreamId,
        end_stream: bool,
        connect_protocol: bool,
        events: &mut VecDeque<Event>,
    ) -> Result<(), &'static str> {
        if let Some(reason) = self.malformed {
            return Err(reason);
        }
        match self.kind {
            Kind::Trailers => events.push_back(Event::Trailers {
                stream,
                fields: std::mem::take(&mut self.fields),
            }),
            Kind::Response => {
                let status = self.status.ok_or("missing :status")?;
                let mut head = ResponseMetadata::new(status);
                head.version = Some(Version::Http2);
                head.fields = std::mem::take(&mut self.fields);
                head.content_length = self.content_length;
                events.push_back(Event::Response {
                    stream,
                    head,
                    end_stream,
                });
            }
            Kind::Request => {
                let method = self.method.take().ok_or("missing :method")?;
                let connect = method == Method::CONNECT;
                // RFC 9113 §8.3.1: Host stands in for a missing :authority,
                // and must not name another.
                let authority = match (self.authority.take(), self.host.take()) {
                    (Some(authority), Some(host)) if authority != host => {
                        return Err(":authority and host differ");
                    }
                    (authority, host) => authority.or(host),
                };
                if self.protocol.is_some() {
                    if !connect {
                        return Err(":protocol without CONNECT");
                    }
                    if !connect_protocol {
                        return Err("extended CONNECT was not advertised");
                    }
                    if self.scheme.is_none() || self.path.is_none() || authority.is_none() {
                        return Err("incomplete extended CONNECT");
                    }
                } else if connect {
                    if authority.is_none() {
                        return Err("CONNECT without :authority");
                    }
                    if self.scheme.is_some() || self.path.is_some() {
                        return Err("CONNECT with :scheme or :path");
                    }
                } else if self.scheme.is_none() {
                    return Err("missing :scheme");
                }
                if !connect && self.path.is_none() {
                    return Err("missing :path");
                }
                if self
                    .path
                    .as_ref()
                    .is_some_and(|path| path.as_str().is_empty())
                {
                    return Err("empty :path");
                }
                let mut head = RequestMetadata::new(method);
                head.scheme = self.scheme.take();
                head.authority = authority;
                head.path = self.path.take();
                head.version = Some(Version::Http2);
                head.fields = std::mem::take(&mut self.fields);
                head.content_length = self.content_length;
                head.protocol = self.protocol.take();
                events.push_back(Event::Request {
                    stream,
                    head,
                    end_stream,
                });
            }
        }
        Ok(())
    }
}

// RFC 9113 §8.2.1, for every field: no NUL, CR or LF, and no whitespace at
// either end.
fn check_value(value: &[u8]) -> Result<(), &'static str> {
    if let (Some(first), Some(last)) = (value.first(), value.last())
        && (matches!(first, b' ' | b'\t') || matches!(last, b' ' | b'\t'))
    {
        return Err("field value begins or ends with whitespace");
    }
    if value.iter().any(|&byte| matches!(byte, 0 | b'\r' | b'\n')) {
        return Err("field value contains NUL, CR or LF");
    }
    Ok(())
}

// Return a pseudo-header field's value as text, or why it is not.
fn text(value: &[u8]) -> Result<&str, &'static str> {
    std::str::from_utf8(value).map_err(|_| "pseudo-header field is not text")
}

// The common methods are matched as bytes against constants, whose sizes the
// compiler knows, so that they are neither validated as text nor compared
// through a call, and use the shared constants, allocating nothing. Any other
// method is validated as text, then as a token.
fn method(value: &[u8]) -> Result<Method, &'static str> {
    Ok(match value {
        b"GET" => Method::GET,
        b"POST" => Method::POST,
        b"HEAD" => Method::HEAD,
        b"PUT" => Method::PUT,
        b"DELETE" => Method::DELETE,
        b"CONNECT" => Method::CONNECT,
        b"OPTIONS" => Method::OPTIONS,
        b"PATCH" => Method::PATCH,
        _ => Method::new(text(value)?).map_err(|_| ":method is not a token")?,
    })
}

// The two schemes HTTP defines are matched as the common methods are; any
// other is validated as text.
fn scheme(value: &[u8]) -> Result<Scheme, &'static str> {
    Ok(match value {
        b"http" => Scheme::HTTP,
        b"https" => Scheme::HTTPS,
        _ => Scheme::from(text(value)?),
    })
}

// The root path, the static table's common value, is matched as the common
// methods are; any other is validated as text.
fn path(value: &[u8]) -> Result<Path, &'static str> {
    Ok(match value {
        b"/" => Path::from("/"),
        _ => Path::from(text(value)?),
    })
}

// Exactly three digits, RFC 9113 §8.3.2 and RFC 9110 §15.
fn status(value: &[u8]) -> Result<Status, &'static str> {
    match value {
        [a, b, c] if value.iter().all(u8::is_ascii_digit) => {
            let code = u16::from(a - b'0') * 100 + u16::from(b - b'0') * 10 + u16::from(c - b'0');
            Status::new(code).map_err(|_| "invalid :status")
        }
        _ => Err("invalid :status"),
    }
}

/// ASCII decimal digits only, without overflow.
pub(crate) fn decimal(value: &[u8]) -> Option<u64> {
    if value.is_empty() {
        return None;
    }
    value.iter().try_fold(0u64, |number, &byte| {
        if byte.is_ascii_digit() {
            number.checked_mul(10)?.checked_add(u64::from(byte - b'0'))
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests;
