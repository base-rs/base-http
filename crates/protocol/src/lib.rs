// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#![doc = include_str!("../readme.md")]
#![forbid(unsafe_code)]

use std::fmt;

/// Enabled HTTP engines and their establishment policy, shared by plain and
/// encrypted establishment, so the identifiers offered and those accepted
/// always agree. A client or server passes the engines it is built with,
/// since this crate's features follow every crate in a build: only an engine
/// both enabled and built is offered or selected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpProtocols {
    /// The enabled engines, most preferred first. Application-protocol offers
    /// follow this order, and only these engines are negotiated.
    pub enabled: Vec<HttpProtocol>,
    /// The engine used on a plain TCP connection, which has no negotiation.
    pub plaintext: Plaintext,
    /// Reject an encrypted peer that did not negotiate an application protocol.
    /// Otherwise such a peer uses HTTP/1, when it is enabled. Unknown or
    /// disabled negotiated protocols are rejected regardless of this setting.
    pub require_alpn: bool,
}
impl Default for HttpProtocols {
    fn default() -> Self {
        Self {
            enabled: vec![HttpProtocol::Http1],
            plaintext: Plaintext::Http1,
            require_alpn: false,
        }
    }
}
impl HttpProtocols {
    /// Opaque application-protocol names supplied to the security provider, in
    /// preference order: the enabled engines among `engines`.
    pub fn alpn_protocols(&self, engines: &[HttpProtocol]) -> Vec<Vec<u8>> {
        self.enabled
            .iter()
            .filter(|protocol| engines.contains(protocol))
            .map(|protocol| protocol.alpn().to_vec())
            .collect()
    }
    /// The plaintext policy, once the engines it needs are known enabled and
    /// among `engines`: both, for detection.
    pub fn plaintext(&self, engines: &[HttpProtocol]) -> Result<Plaintext, NegotiationError> {
        match self.plaintext {
            Plaintext::Http1 => self.enabled(HttpProtocol::Http1, engines)?,
            #[cfg(feature = "http2")]
            Plaintext::Http2 => self.enabled(HttpProtocol::Http2, engines)?,
            #[cfg(feature = "http2")]
            Plaintext::Detect => {
                self.enabled(HttpProtocol::Http1, engines)?;
                self.enabled(HttpProtocol::Http2, engines)?
            }
        };
        Ok(self.plaintext)
    }
    /// Select the engine after an authenticated transport reports
    /// negotiation, among `engines`.
    pub fn negotiated(
        &self,
        selected: Option<&[u8]>,
        engines: &[HttpProtocol],
    ) -> Result<HttpProtocol, NegotiationError> {
        match selected {
            Some(name) => self
                .enabled
                .iter()
                .copied()
                .find(|protocol| protocol.alpn() == name)
                .ok_or_else(|| NegotiationError::Unsupported(name.to_vec()))
                .and_then(|protocol| self.enabled(protocol, engines)),
            None if !self.require_alpn => self.enabled(HttpProtocol::Http1, engines),
            None => Err(NegotiationError::Missing),
        }
    }
    fn enabled(
        &self,
        protocol: HttpProtocol,
        engines: &[HttpProtocol],
    ) -> Result<HttpProtocol, NegotiationError> {
        if self.enabled.contains(&protocol) && engines.contains(&protocol) {
            Ok(protocol)
        } else {
            Err(NegotiationError::Disabled(protocol))
        }
    }
}

/// How a plain TCP connection, which negotiates nothing, chooses its engine.
/// Variants follow the engines this crate is built with, which the features
/// of every crate in a build decide together, so they are not exhaustive.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Plaintext {
    /// Use HTTP/1.
    #[default]
    Http1,
    /// Use HTTP/2 with prior knowledge (RFC 9113 §3.3): a client sends the
    /// connection preface at once, and a server expects it.
    #[cfg(feature = "http2")]
    Http2,
    /// A server inspects at most the 24 bytes of the HTTP/2 connection
    /// preface, deciding as soon as they cannot begin it, and serves HTTP/2
    /// when they are the preface and HTTP/1 otherwise, giving the selected
    /// engine every byte inspected. A client, which never sends the preface
    /// to a peer not known to expect it, uses HTTP/1.
    #[cfg(feature = "http2")]
    Detect,
}

impl Plaintext {
    /// The engine a client uses, or a server not detecting.
    pub fn engine(self) -> Option<HttpProtocol> {
        match self {
            Self::Http1 => Some(HttpProtocol::Http1),
            #[cfg(feature = "http2")]
            Self::Http2 => Some(HttpProtocol::Http2),
            #[cfg(feature = "http2")]
            Self::Detect => None,
        }
    }

    /// The engine a client uses: HTTP/1 unless configured for HTTP/2.
    pub fn client_engine(self) -> HttpProtocol {
        self.engine().unwrap_or(HttpProtocol::Http1)
    }
}

/// An HTTP engine: a wire protocol implementation selected per connection.
/// Variants follow the engines this crate is built with, which a client or
/// server built without one must refuse, so they are not exhaustive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum HttpProtocol {
    /// HTTP/1 framing over a reliable plaintext byte stream.
    Http1,
    /// HTTP/2 (RFC 9113): multiplexed streams over one connection.
    #[cfg(feature = "http2")]
    Http2,
}
impl HttpProtocol {
    /// The engine's application-protocol identifier.
    pub fn alpn(self) -> &'static [u8] {
        match self {
            Self::Http1 => b"http/1.1",
            #[cfg(feature = "http2")]
            Self::Http2 => b"h2",
        }
    }
}

/// A failure of an engine, naming the engine that produced it. Transparent: it
/// displays the engine's error and reports that error's source.
#[derive(Debug)]
#[non_exhaustive]
pub enum ProtocolError {
    Http1(base_http1::Error),
    #[cfg(feature = "http2")]
    Http2(base_http2::Error),
}
impl ProtocolError {
    /// The engine that failed.
    pub fn protocol(&self) -> HttpProtocol {
        match self {
            Self::Http1(_) => HttpProtocol::Http1,
            #[cfg(feature = "http2")]
            Self::Http2(_) => HttpProtocol::Http2,
        }
    }
}
impl From<base_http1::Error> for ProtocolError {
    fn from(error: base_http1::Error) -> Self {
        Self::Http1(error)
    }
}
#[cfg(feature = "http2")]
impl From<base_http2::Error> for ProtocolError {
    fn from(error: base_http2::Error) -> Self {
        Self::Http2(error)
    }
}
impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http1(error) => error.fmt(formatter),
            #[cfg(feature = "http2")]
            Self::Http2(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Http1(error) => error.source(),
            #[cfg(feature = "http2")]
            Self::Http2(error) => error.source(),
        }
    }
}

/// Negotiated evidence did not select an enabled HTTP engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NegotiationError {
    /// The caller required a negotiated identifier but none was supplied.
    Missing,
    /// The peer selected an unsupported identifier. Retain its opaque bytes.
    Unsupported(Vec<u8>),
    /// The engine the connection requires is not enabled, or not built.
    Disabled(HttpProtocol),
}
impl fmt::Display for NegotiationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => formatter.write_str("HTTP application protocol was not negotiated"),
            Self::Disabled(protocol) => {
                let name = protocol.alpn().escape_ascii();
                write!(
                    formatter,
                    "HTTP application protocol \"{name}\" is not enabled"
                )
            }
            Self::Unsupported(name) => {
                let name = name.escape_ascii();
                write!(
                    formatter,
                    "unsupported HTTP application protocol: \"{name}\""
                )
            }
        }
    }
}
impl std::error::Error for NegotiationError {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every engine this crate names, as a client or server built with all
    /// of them passes.
    const ALL: &[HttpProtocol] = &[
        HttpProtocol::Http1,
        #[cfg(feature = "http2")]
        HttpProtocol::Http2,
    ];

    fn http1_disabled() -> HttpProtocols {
        HttpProtocols {
            enabled: Vec::new(),
            ..HttpProtocols::default()
        }
    }

    #[test]
    fn offers_follow_the_enabled_engines_in_order() {
        assert_eq!(
            HttpProtocols::default().alpn_protocols(ALL),
            vec![b"http/1.1".to_vec()]
        );
        assert!(http1_disabled().alpn_protocols(ALL).is_empty());
    }

    #[test]
    fn unknown_or_disabled_identifiers_are_rejected() {
        for required in [false, true] {
            let protocols = HttpProtocols {
                require_alpn: required,
                ..HttpProtocols::default()
            };
            for name in [b"h2".as_slice(), b"h3", b"http/1.1\0", b"\xff"] {
                assert_eq!(
                    protocols.negotiated(Some(name), ALL),
                    Err(NegotiationError::Unsupported(name.to_vec()))
                );
            }
            assert_eq!(
                protocols.negotiated(Some(b"http/1.1"), ALL),
                Ok(HttpProtocol::Http1)
            );
            assert_eq!(protocols.plaintext(ALL), Ok(Plaintext::Http1));
        }
        let disabled = http1_disabled();
        assert_eq!(
            disabled.negotiated(Some(b"http/1.1"), ALL),
            Err(NegotiationError::Unsupported(b"http/1.1".to_vec()))
        );
        assert_eq!(
            disabled.plaintext(ALL),
            Err(NegotiationError::Disabled(HttpProtocol::Http1))
        );
    }

    #[test]
    fn an_enabled_engine_that_is_not_built_is_neither_offered_nor_selected() {
        let protocols = HttpProtocols::default();
        assert!(protocols.alpn_protocols(&[]).is_empty());
        assert_eq!(
            protocols.negotiated(Some(b"http/1.1"), &[]),
            Err(NegotiationError::Disabled(HttpProtocol::Http1))
        );
        assert_eq!(
            protocols.negotiated(None, &[]),
            Err(NegotiationError::Disabled(HttpProtocol::Http1))
        );
        assert_eq!(
            protocols.plaintext(&[]),
            Err(NegotiationError::Disabled(HttpProtocol::Http1))
        );
    }

    #[test]
    fn plain_http1_is_its_own_engine_for_clients_and_servers() {
        assert_eq!(Plaintext::Http1.engine(), Some(HttpProtocol::Http1));
        assert_eq!(Plaintext::Http1.client_engine(), HttpProtocol::Http1);
    }

    #[test]
    fn a_missing_identifier_selects_http1_only_when_allowed_and_enabled() {
        assert_eq!(
            HttpProtocols::default().negotiated(None, ALL),
            Ok(HttpProtocol::Http1)
        );
        let required = HttpProtocols {
            require_alpn: true,
            ..HttpProtocols::default()
        };
        assert_eq!(
            required.negotiated(None, ALL),
            Err(NegotiationError::Missing)
        );
        assert_eq!(
            http1_disabled().negotiated(None, ALL),
            Err(NegotiationError::Disabled(HttpProtocol::Http1))
        );
    }

    #[test]
    fn negotiation_errors_describe_the_selection() {
        assert_eq!(
            NegotiationError::Missing.to_string(),
            "HTTP application protocol was not negotiated"
        );
        assert_eq!(
            NegotiationError::Unsupported(b"h2".to_vec()).to_string(),
            "unsupported HTTP application protocol: \"h2\""
        );
        assert_eq!(
            NegotiationError::Unsupported(b"\xff\"".to_vec()).to_string(),
            r#"unsupported HTTP application protocol: "\xff\"""#
        );
        assert_eq!(
            NegotiationError::Disabled(HttpProtocol::Http1).to_string(),
            "HTTP application protocol \"http/1.1\" is not enabled"
        );
    }

    #[cfg(feature = "http2")]
    #[test]
    fn http2_is_offered_and_negotiated_as_h2_in_preference_order() {
        let protocols = HttpProtocols {
            enabled: vec![HttpProtocol::Http2, HttpProtocol::Http1],
            ..HttpProtocols::default()
        };
        assert_eq!(
            protocols.alpn_protocols(ALL),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
        assert_eq!(
            protocols.negotiated(Some(b"h2"), ALL),
            Ok(HttpProtocol::Http2)
        );
        assert_eq!(
            HttpProtocols::default().negotiated(Some(b"h2"), ALL),
            Err(NegotiationError::Unsupported(b"h2".to_vec()))
        );
        assert_eq!(
            NegotiationError::Disabled(HttpProtocol::Http2).to_string(),
            "HTTP application protocol \"h2\" is not enabled"
        );
    }

    #[cfg(feature = "http2")]
    #[test]
    fn plaintext_policies_need_their_engines_enabled() {
        let with = |enabled: Vec<HttpProtocol>, plaintext| HttpProtocols {
            enabled,
            plaintext,
            require_alpn: false,
        };
        let both = vec![HttpProtocol::Http1, HttpProtocol::Http2];
        for plaintext in [Plaintext::Http1, Plaintext::Http2, Plaintext::Detect] {
            assert_eq!(with(both.clone(), plaintext).plaintext(ALL), Ok(plaintext));
        }
        assert_eq!(
            with(vec![HttpProtocol::Http1], Plaintext::Http2).plaintext(ALL),
            Err(NegotiationError::Disabled(HttpProtocol::Http2))
        );
        // Detection needs both: either missing is refused.
        assert_eq!(
            with(vec![HttpProtocol::Http2], Plaintext::Detect).plaintext(ALL),
            Err(NegotiationError::Disabled(HttpProtocol::Http1))
        );
        assert_eq!(
            with(vec![HttpProtocol::Http1], Plaintext::Detect).plaintext(ALL),
            Err(NegotiationError::Disabled(HttpProtocol::Http2))
        );
    }

    #[cfg(feature = "http2")]
    #[test]
    fn detection_has_no_engine_of_its_own_and_clients_use_http1_for_it() {
        assert_eq!(Plaintext::Http1.engine(), Some(HttpProtocol::Http1));
        assert_eq!(Plaintext::Http2.engine(), Some(HttpProtocol::Http2));
        assert_eq!(Plaintext::Detect.engine(), None);
        assert_eq!(Plaintext::Http2.client_engine(), HttpProtocol::Http2);
        assert_eq!(Plaintext::Detect.client_engine(), HttpProtocol::Http1);
    }

    #[cfg(feature = "http2")]
    #[test]
    fn http2_errors_name_their_engine_and_are_transparent() {
        let io = std::io::Error::other("reset");
        let error = ProtocolError::from(base_http2::Error::Io(std::sync::Arc::new(io)));
        assert_eq!(error.protocol(), HttpProtocol::Http2);
        assert_eq!(error.to_string(), "HTTP/2 connection I/O failed");
        assert_eq!(
            std::error::Error::source(&error).unwrap().to_string(),
            "reset"
        );
    }

    #[test]
    fn protocol_errors_name_their_engine_and_are_transparent() {
        let io = std::io::Error::other("reset");
        let error = ProtocolError::from(base_http1::Error::Io(io));
        assert_eq!(error.protocol(), HttpProtocol::Http1);
        assert_eq!(error.to_string(), "HTTP/1 connection I/O failed");
        assert_eq!(
            std::error::Error::source(&error).unwrap().to_string(),
            "reset"
        );
    }
}
