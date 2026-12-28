// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Outgoing field sections: checked against RFC 9113 §8.2 and §8.3 before any
//! of a block is encoded, since encoding changes the HPACK encoder's table,
//! then encoded with pseudo-fields first and names lowercased.

use base_http::{Field, Fields, Method, Protocol, RequestMetadata, ResponseMetadata, Status};
use base_http_hpack::{Encoder, HeaderBlockEncoder, Indexing};

/// The protocols with an extended CONNECT mapping, which a request carrying
/// one sends as extended CONNECT ([protocol switching](https://github.com/base-rs/base-http/blob/main/design/protocol-switching.md)).
pub(crate) const MAPPED_PROTOCOLS: [&str; 1] = ["websocket"];

/// How a request goes on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestForm {
    Ordinary,
    /// Traditional CONNECT: `:method` and `:authority` only.
    Connect,
    /// Extended CONNECT, RFC 8441: `:protocol` with the ordinary
    /// pseudo-fields.
    ExtendedConnect,
}

/// The form `head` is sent in, or why it cannot be sent.
pub(crate) fn request_form(head: &RequestMetadata) -> Result<RequestForm, &'static str> {
    let mapped = head.protocol.as_ref().is_some_and(|protocol| {
        MAPPED_PROTOCOLS
            .iter()
            .any(|mapped| protocol.as_str().eq_ignore_ascii_case(mapped))
    });
    let form = if head.method == Method::CONNECT {
        if head.protocol.is_some() {
            RequestForm::ExtendedConnect
        } else {
            RequestForm::Connect
        }
    } else if mapped {
        if head.method != Method::GET {
            return Err("protocol switch with a method other than GET or CONNECT");
        }
        RequestForm::ExtendedConnect
    } else {
        // An offer without an extended CONNECT mapping is dropped.
        RequestForm::Ordinary
    };
    match form {
        RequestForm::Connect => {
            if authority(head)?.is_none() {
                return Err("CONNECT without an authority");
            }
            if head.path.is_some() {
                return Err("CONNECT with a path");
            }
        }
        RequestForm::Ordinary | RequestForm::ExtendedConnect => {
            if head.scheme.is_none() {
                return Err("request without a scheme");
            }
            match &head.path {
                Some(path) if !path.as_str().is_empty() => {}
                _ => return Err("request without a path"),
            }
            if form == RequestForm::ExtendedConnect && authority(head)?.is_none() {
                return Err("extended CONNECT without an authority");
            }
        }
    }
    Ok(form)
}

/// The `:authority` a request is sent with: its authority, or else its Host
/// field, which RFC 9113 §8.3.1 lets `:authority` replace; the two must agree.
fn authority(head: &RequestMetadata) -> Result<Option<&[u8]>, &'static str> {
    let mut hosts = head.fields.values("host");
    let host = hosts.next();
    if hosts.next().is_some() {
        return Err("repeated host");
    }
    match (&head.authority, host) {
        (Some(authority), Some(host))
            if !authority.as_str().as_bytes().eq_ignore_ascii_case(host) =>
        {
            Err("authority and host differ")
        }
        (Some(authority), _) => Ok(Some(authority.as_str().as_bytes())),
        (None, host) => Ok(host),
    }
}

/// The `:status` a final or interim response is sent with, given the
/// protocol its request carried, or why it cannot be sent. A switch accepted
/// with 101 is sent as 200, since HTTP/2 never sends 101.
pub(crate) fn response_status(
    head: &ResponseMetadata,
    request_protocol: Option<&Protocol>,
) -> Result<Status, &'static str> {
    let status = head.status;
    match (&head.protocol, request_protocol) {
        (Some(protocol), Some(requested)) => {
            if protocol != requested {
                return Err("response protocol differs from the request's");
            }
            if status == Status::SWITCHING_PROTOCOLS {
                return Ok(Status::OK);
            }
            if !status.is_success() {
                return Err("protocol on a response that is neither 101 nor 2xx");
            }
        }
        (Some(_), None) => return Err("protocol on a response to a request without one"),
        (None, Some(_)) if status.is_success() => {
            return Err("2xx without the protocol to an extended CONNECT");
        }
        _ => {}
    }
    if status == Status::SWITCHING_PROTOCOLS {
        return Err("101 response");
    }
    Ok(status)
}

/// Encodes sections into a header block, keeping a buffer for lowercased
/// names.
#[derive(Debug, Default)]
pub(crate) struct SectionEncoder {
    name: Vec<u8>,
}

impl SectionEncoder {
    /// Encode a request of `form` into `block`.
    pub(crate) fn request(
        &mut self,
        encoder: &mut Encoder,
        block: &mut Vec<u8>,
        head: &RequestMetadata,
        form: RequestForm,
        content_length: Option<u64>,
    ) -> Result<(), &'static str> {
        check_fields(&head.fields, content_length)?;
        // Checked before the block begins, since an error must leave the
        // encoder's table as it was.
        let authority = authority(head)?;
        let mut fields = encoder.begin_block(block);
        let method = match form {
            RequestForm::Ordinary => head.method.as_str(),
            RequestForm::Connect | RequestForm::ExtendedConnect => "CONNECT",
        };
        fields.encode(b":method", method.as_bytes(), Indexing::Incremental);
        if form != RequestForm::Connect {
            let scheme = head.scheme.as_ref().expect("checked").as_str();
            fields.encode(b":scheme", scheme.as_bytes(), Indexing::Incremental);
        }
        if let Some(authority) = authority {
            fields.encode(b":authority", authority, Indexing::Incremental);
        }
        if form != RequestForm::Connect {
            let path = head.path.as_ref().expect("checked").as_str();
            // A path with a query is usually unique to the request.
            let indexing = if path.contains('?') {
                Indexing::NotIndexed
            } else {
                Indexing::Incremental
            };
            fields.encode(b":path", path.as_bytes(), indexing);
        }
        if form == RequestForm::ExtendedConnect {
            let protocol = head.protocol.as_ref().expect("checked").as_str();
            fields.encode(b":protocol", protocol.as_bytes(), Indexing::Incremental);
        }
        self.regular(&mut fields, &head.fields, content_length, true);
        Ok(())
    }

    /// Encode a response with `status`, from [`response_status`].
    pub(crate) fn response(
        &mut self,
        encoder: &mut Encoder,
        block: &mut Vec<u8>,
        head: &ResponseMetadata,
        status: Status,
        content_length: Option<u64>,
    ) -> Result<(), &'static str> {
        check_fields(&head.fields, content_length)?;
        let mut fields = encoder.begin_block(block);
        let mut digits = [0; 3];
        let code = status.as_u16();
        digits[0] = b'0' + (code / 100) as u8;
        digits[1] = b'0' + (code / 10 % 10) as u8;
        digits[2] = b'0' + (code % 10) as u8;
        fields.encode(b":status", &digits, Indexing::Incremental);
        self.regular(&mut fields, &head.fields, content_length, false);
        Ok(())
    }

    /// Encode a trailer section.
    pub(crate) fn trailers(
        &mut self,
        encoder: &mut Encoder,
        block: &mut Vec<u8>,
        trailers: &Fields,
    ) -> Result<(), &'static str> {
        check_fields(trailers, None)?;
        let mut fields = encoder.begin_block(block);
        self.regular(&mut fields, trailers, None, false);
        Ok(())
    }

    fn regular(
        &mut self,
        block: &mut HeaderBlockEncoder<'_>,
        fields: &Fields,
        content_length: Option<u64>,
        request: bool,
    ) {
        let mut declared = false;
        for field in fields.pairs() {
            let name = field.name().as_bytes();
            let name = if name.iter().any(u8::is_ascii_uppercase) {
                self.name.clear();
                self.name.extend(name.iter().map(u8::to_ascii_lowercase));
                &self.name[..]
            } else {
                name
            };
            // A request's Host was sent as `:authority`.
            if request && name == b"host" {
                continue;
            }
            declared |= name == b"content-length";
            block.encode(name, field.value(), indexing(name, field.value()));
        }
        if let Some(size) = content_length
            && !declared
        {
            let mut digits = [0; 20];
            block.encode(
                b"content-length",
                decimal(size, &mut digits),
                Indexing::Incremental,
            );
        }
    }
}

// RFC 7541 §7.1.3, as nghttp2 applies it: credentials are never indexed, and
// short cookies, which are easy to guess, neither.
fn indexing(name: &[u8], value: &[u8]) -> Indexing {
    match name {
        b"authorization" | b"proxy-authorization" => Indexing::NeverIndexed,
        b"cookie" if value.len() < 20 => Indexing::NeverIndexed,
        _ => Indexing::Incremental,
    }
}

// The rules RFC 9113 §8.2 sets for every field sent, checked before encoding.
fn check_fields(fields: &Fields, content_length: Option<u64>) -> Result<(), &'static str> {
    for field in fields.pairs() {
        check_field(field, content_length)?;
    }
    Ok(())
}

fn check_field(field: &Field, content_length: Option<u64>) -> Result<(), &'static str> {
    let name = field.name();
    let value = field.value();
    if field.has_dangerous_bytes() {
        return Err("field value contains NUL, CR or LF");
    }
    if let (Some(first), Some(last)) = (value.first(), value.last())
        && (matches!(first, b' ' | b'\t') || matches!(last, b' ' | b'\t'))
    {
        return Err("field value begins or ends with whitespace");
    }
    let lower = |expected: &str| name.eq_ignore_ascii_case(expected);
    if lower("connection")
        || lower("keep-alive")
        || lower("proxy-connection")
        || lower("transfer-encoding")
        || lower("upgrade")
    {
        return Err("connection-specific field");
    }
    if lower("te") && !value.eq_ignore_ascii_case(b"trailers") {
        return Err("te other than trailers");
    }
    if lower("content-length") {
        let size = crate::section::decimal(value).ok_or("invalid content-length")?;
        if content_length.is_some_and(|declared| declared != size) {
            return Err("content-length differs from the declared length");
        }
    }
    Ok(())
}

pub(crate) fn decimal(mut value: u64, digits: &mut [u8; 20]) -> &[u8] {
    let mut start = digits.len();
    loop {
        start -= 1;
        digits[start] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            return &digits[start..];
        }
    }
}

#[cfg(test)]
mod tests;
