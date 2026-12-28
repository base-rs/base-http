// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's binary: listing the cases, running them against the reference server, and comparing the report with Autobahn's.

// The reference server, which every self-test shares.
use crate::implementation;

use base_http_websocket_conformance::AUTOBAHN;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const PIECES: &str = "the reference checks text once each frame has arrived whole";

fn runner(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_base-http-websocket-conformance"))
        .args(arguments)
        .output()
        .unwrap()
}

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

/// A directory of this test's own, emptied.
fn directory(name: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

/// How Autobahn grades the reference server's cases that do not pass.
const GRADED: [(&str, &str); 5] = [
    ("6.4.3", "NON-STRICT"),
    ("6.4.4", "NON-STRICT"),
    ("7.1.6", "INFORMATIONAL"),
    ("7.13.1", "INFORMATIONAL"),
    ("7.13.2", "INFORMATIONAL"),
];

/// Autobahn's `index.json` for one agent, with every case `OK` but for `graded`, and those of sections 12 and 13 `UNIMPLEMENTED`, as Autobahn grades them for a server that declines permessage-deflate.
fn autobahn_index(graded: &[(&str, &str)]) -> String {
    let cases: Vec<String> = AUTOBAHN
        .iter()
        .map(|(_, autobahn)| {
            let deflate = autobahn.starts_with("12.") || autobahn.starts_with("13.");
            let behavior = graded.iter().find(|(case, _)| case == autobahn).map_or(
                if deflate { "UNIMPLEMENTED" } else { "OK" },
                |(_, grade)| grade,
            );
            format!("\"{autobahn}\": {{\"behavior\": \"{behavior}\", \"behaviorClose\": \"OK\"}}")
        })
        .collect();
    format!("{{\"reference\": {{{}}}}}", cases.join(", "))
}

#[test]
fn lists_every_case() {
    let output = runner(&["list"]);
    assert!(output.status.success(), "{}", text(&output));
    let listing = text(&output);
    // An Autobahn case is listed for each role, under the one name.
    for heading in [
        "request_in_another_case (RFC 6455 §4.2.1)\n  server case",
        "empty_ping (Autobahn 2.1, RFC 6455 §5.5.2)\n  server case",
        "empty_ping (Autobahn 2.1, RFC 6455 §5.5.2)\n  client case",
        "response_with_wrong_accept (RFC 6455 §4.1)\n  client case",
    ] {
        assert!(listing.contains(heading), "{heading}");
    }
}

#[test]
fn runs_the_server_cases_and_compares_the_report_with_autobahn_s() {
    let directory = directory("runner");
    let expect = directory.join("expect.json");
    std::fs::write(&expect, format!(r#"{{"server": {{"invalid_code_point_in_pieces": {{"non_strict": "{PIECES}"}}, "invalid_byte_in_pieces": {{"non_strict": "{PIECES}"}}}}}}"#)).unwrap();
    let report = directory.join("report.jsonl");
    // A server at a URL's path, which refuses any other target, and any `Host` but its address.
    let target = "/conformance?run=1";
    let address = implementation::server(implementation::Faults {
        serves_at: Some(target),
        ..implementation::Faults::default()
    });
    let url = format!("ws://{address}{target}");
    let output = runner(&[
        "run",
        "--server",
        &url,
        "--expect",
        expect.to_str().unwrap(),
        "--report",
        report.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", text(&output));
    // The cases of permessage-deflate are not run, as the server does not declare it.
    assert!(
        text(&output).contains(&format!("websocket: 524 cases against the server at {url}\npass: 303, non-strict: 2, informational: 3, unimplemented: 216, fail: 0")),
        "{}",
        text(&output)
    );
    assert_eq!(
        std::fs::read_to_string(&report).unwrap().lines().count(),
        1 + 524
    );
    // Autobahn grades the two cases the same.
    let index = directory.join("index.json");
    std::fs::write(&index, autobahn_index(&GRADED)).unwrap();
    let output = runner(&[
        "compare",
        "Autobahn",
        report.to_str().unwrap(),
        index.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", text(&output));
    assert!(
        text(&output).contains("0 disagreements with Autobahn"),
        "{}",
        text(&output)
    );
    // And a report that grades a case otherwise disagrees.
    let failed = [&GRADED[..], &[("2.1", "FAILED")]].concat();
    std::fs::write(&index, autobahn_index(&failed)).unwrap();
    let output = runner(&[
        "compare",
        "Autobahn",
        report.to_str().unwrap(),
        index.to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    assert!(
        text(&output).contains("with Autobahn\n2.1: pass here, fail upstream"),
        "{}",
        text(&output)
    );
}

/// The runner over TLS, for a server at a `wss://` URL, trusting the certificate `--trust-root` gives.
#[cfg(feature = "tls")]
mod tls {
    use super::{PIECES, directory, implementation, runner, text};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::{ServerConfig, ServerConnection, StreamOwned};
    use std::io::{self, Write};
    use std::net::{Shutdown, TcpStream};
    use std::sync::{Arc, OnceLock};

    impl implementation::Transport for StreamOwned<ServerConnection, TcpStream> {
        fn close(&mut self) {
            self.conn.send_close_notify();
            let _ = self.flush();
            let _ = self.sock.shutdown(Shutdown::Both);
        }
    }

    /// A self-signed certificate for `localhost`.
    fn certificate() -> &'static rcgen::CertifiedKey<rcgen::KeyPair> {
        static CERTIFICATE: OnceLock<rcgen::CertifiedKey<rcgen::KeyPair>> = OnceLock::new();
        CERTIFICATE
            .get_or_init(|| rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap())
    }

    /// Carries a connection over TLS, as the server of the certificate.
    fn carry(stream: TcpStream) -> io::Result<Box<dyn implementation::Transport>> {
        static CONFIGURATION: OnceLock<Arc<ServerConfig>> = OnceLock::new();
        let configuration = CONFIGURATION.get_or_init(|| {
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
                certificate().signing_key.serialize_der(),
            ));
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            Arc::new(
                ServerConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(vec![certificate().cert.der().clone()], key)
                    .unwrap(),
            )
        });
        let connection =
            ServerConnection::new(Arc::clone(configuration)).map_err(io::Error::other)?;
        Ok(Box::new(StreamOwned::new(connection, stream)))
    }

    #[test]
    fn runs_the_server_cases_over_tls() {
        let directory = directory("tls");
        let root = directory.join("root.pem");
        std::fs::write(&root, certificate().cert.pem()).unwrap();
        let expect = directory.join("expect.json");
        std::fs::write(&expect, format!(r#"{{"server": {{"invalid_code_point_in_pieces": {{"non_strict": "{PIECES}"}}, "invalid_byte_in_pieces": {{"non_strict": "{PIECES}"}}}}}}"#)).unwrap();
        let address = implementation::server_over(implementation::Faults::default(), carry);
        let report = directory.join("report.jsonl");
        // At its address, the server is verified as the name `--server-name` gives.
        let url = format!("wss://{address}/");
        let output = runner(&[
            "run",
            "--server",
            &url,
            "--server-name",
            "localhost",
            "--trust-root",
            root.to_str().unwrap(),
            "--expect",
            expect.to_str().unwrap(),
            "--report",
            report.to_str().unwrap(),
        ]);
        assert!(output.status.success(), "{}", text(&output));
        assert!(
            text(&output).contains(&format!("websocket: 524 cases against the server at {url}\npass: 303, non-strict: 2, informational: 3, unimplemented: 216, fail: 0")),
            "{}",
            text(&output)
        );
        // Otherwise, the URL's host is the name verified: the certificate's name passes, and the address fails.
        let one = |url: &str, root: &str| {
            let output = runner(&[
                "run",
                "--server",
                url,
                "--trust-root",
                root,
                "--case",
                "ping_with_text",
                "--report",
                report.to_str().unwrap(),
            ]);
            let report = std::fs::read_to_string(&report).unwrap();
            (output, report)
        };
        let named = format!("wss://localhost:{}/", address.port());
        let (output, _) = one(&named, root.to_str().unwrap());
        assert!(output.status.success(), "{}", text(&output));
        assert!(text(&output).contains("pass: 1, "), "{}", text(&output));
        let (output, report) = one(&url, root.to_str().unwrap());
        assert!(!output.status.success(), "{}", text(&output));
        assert!(
            report.contains(&format!(
                r#"certificate not valid for name \"{}\""#,
                address.ip()
            )),
            "{report}"
        );
        // A certificate of another issuer, which the run does not trust, fails the case: one of another distinguished name, since rcgen gives each the same by default.
        let other = directory.join("other.pem");
        let mut parameters = rcgen::CertificateParams::new(["localhost".to_owned()]).unwrap();
        parameters
            .distinguished_name
            .push(rcgen::DnType::CommonName, "another issuer");
        let untrusted = parameters
            .self_signed(&rcgen::KeyPair::generate().unwrap())
            .unwrap();
        std::fs::write(&other, untrusted.pem()).unwrap();
        let (output, report) = one(&named, other.to_str().unwrap());
        assert!(!output.status.success(), "{}", text(&output));
        assert!(
            report.contains("invalid peer certificate: UnknownIssuer"),
            "{report}"
        );
    }
}
