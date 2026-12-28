// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::model::Head;

/// What a request's line asks for: its method, and its target's path and query, by which the routing chooses a route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Target<'h> {
    pub(crate) method: &'h str,
    pub(crate) path: &'h str,
    pub(crate) query: &'h str,
}

impl<'h> Target<'h> {
    /// The target of `head`'s request line, in origin form, `/cases?x`, or absolute form, `ws://localhost/cases?x`, as an HTTP/1.1 server accepts both (RFC 9112 §3.2): its path and query, without a fragment, which a request does not send. A line without a target asks for the empty path.
    pub(crate) fn of(head: &'h Head) -> Self {
        let mut parts = head.start.split(' ');
        let method = parts.next().unwrap_or_default();
        let mut target = parts.next().unwrap_or_default();
        if !target.starts_with('/')
            && let Some((_, rest)) = target.split_once("://")
        {
            target = rest.find(['/', '?']).map_or("", |start| &rest[start..]);
        }
        let target = target.split_once('#').map_or(target, |(target, _)| target);
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        Self {
            method,
            path,
            query,
        }
    }
}

/// The parameters of `query`, in order, as Autobahn's server reads them, with Python 2's `urlparse.parse_qs`: pairs separated by `&` or `;`, each a name and a value separated by the first `=`, with `+` as a space and percent-encoded bytes decoded, leaving a pair without `=` or with an empty value out.
pub(crate) fn parameters(query: &str) -> Vec<(String, String)> {
    query
        .split(['&', ';'])
        .filter_map(|pair| pair.split_once('='))
        .filter(|(_, value)| !value.is_empty())
        .map(|(name, value)| (unquote(name), unquote(value)))
        .collect()
}

/// `text` with `+` as a space and each `%` and two hexadecimal digits as the byte they encode, leaving any other `%` as it is, as Python 2's `urllib.unquote_plus` does, read as UTF-8 with any invalid sequence replaced.
fn unquote(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let encoded = bytes
            .get(index + 1..index + 3)
            .filter(|digits| digits.iter().all(u8::is_ascii_hexdigit))
            .map(|digits| {
                digits.iter().fold(0, |byte, &digit| {
                    let value = char::from(digit)
                        .to_digit(16)
                        .expect("a hexadecimal digit has a value");
                    byte * 16 + u8::try_from(value).expect("a hexadecimal digit is below 16")
                })
            });
        match (bytes[index], encoded) {
            (b'%', Some(byte)) => {
                decoded.push(byte);
                index += 3;
            }
            (b'+', _) => {
                decoded.push(b' ');
                index += 1;
            }
            (byte, _) => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

#[cfg(test)]
mod tests {
    use super::{Target, parameters, unquote};
    use crate::model::Head;

    fn target(line: &str) -> (String, String, String) {
        let head = Head::parse(line.as_bytes());
        let target = Target::of(&head);
        (
            target.method.to_owned(),
            target.path.to_owned(),
            target.query.to_owned(),
        )
    }

    #[test]
    fn reads_the_request_line_s_target() {
        let owned = |method: &str, path: &str, query: &str| {
            (method.to_owned(), path.to_owned(), query.to_owned())
        };
        assert_eq!(target("GET /cases HTTP/1.1"), owned("GET", "/cases", ""));
        assert_eq!(
            target("GET /runCase?case=1&agent=a HTTP/1.1"),
            owned("GET", "/runCase", "case=1&agent=a")
        );
        assert_eq!(
            target("GET ws://localhost:9001/cases/x?y HTTP/1.1"),
            owned("GET", "/cases/x", "y")
        );
        assert_eq!(
            target("GET http://localhost?case=1 HTTP/1.1"),
            owned("GET", "", "case=1")
        );
        assert_eq!(target("GET ws://localhost HTTP/1.1"), owned("GET", "", ""));
        assert_eq!(target("GET /a#b HTTP/1.1"), owned("GET", "/a", ""));
        assert_eq!(target("GET * HTTP/1.1"), owned("GET", "*", ""));
        assert_eq!(target("GET"), owned("GET", "", ""));
        assert_eq!(target(""), owned("", "", ""));
    }

    #[test]
    fn reads_parameters_as_python_2_does() {
        let pairs = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|&(name, value)| (name.to_owned(), value.to_owned()))
                .collect()
        };
        assert_eq!(
            parameters("case=1&agent=a+b;agent=c%2Fd&empty=&bare&=x"),
            pairs(&[("case", "1"), ("agent", "a b"), ("agent", "c/d"), ("", "x")])
        );
        assert_eq!(parameters(""), pairs(&[]));
        assert_eq!(parameters("a=b=c"), pairs(&[("a", "b=c")]));
    }

    #[test]
    fn decodes_percent_encoded_bytes_and_leaves_any_other_percent() {
        assert_eq!(unquote("%41%42"), "AB");
        assert_eq!(unquote("100%"), "100%");
        assert_eq!(unquote("%4"), "%4");
        assert_eq!(unquote("%zz"), "%zz");
        assert_eq!(unquote("%+1"), "% 1");
        assert_eq!(unquote("%e2%82%ac"), "€");
        assert_eq!(unquote("%ff"), "\u{fffd}");
    }
}
