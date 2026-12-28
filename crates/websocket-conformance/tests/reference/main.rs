// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Self-tests of the suite: every case against a reference server and client, and selected cases against implementations that each break one requirement, which the suite must grade as RFC 6455 and Autobahn do.

mod implementation;
// The runner binary's and the routed client mode's tests, which need the
// `runner` feature, over the same reference implementation.
#[cfg(feature = "runner")]
mod routed;
#[cfg(feature = "runner")]
mod runner;

use base_conformance::network::{ClientCase, ServerCase, ServerTarget, ServerUrl, WireProtocol};
use base_conformance::{CaseRun, Completed, Outcome, Prepare, Role, VerdictKind};
use base_http_websocket_conformance::{Feature, WebSocket, client_cases, server_cases};
use implementation::{Faults, client, server};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Mutex, OnceLock};

/// The address of a server with `faults`, started once for all the cases that use it.
fn shared(faults: Faults) -> SocketAddr {
    static SERVERS: OnceLock<Mutex<HashMap<String, SocketAddr>>> = OnceLock::new();
    let mut servers = SERVERS.get_or_init(Default::default).lock().unwrap();
    *servers
        .entry(format!("{faults:?}"))
        .or_insert_with(|| server(faults))
}

/// Runs the case of `role` named `identifier` for an implementation in that role with `faults`, declaring `features`.
fn run(role: Role, identifier: &str, faults: Faults, features: &[Feature]) -> Outcome<WebSocket> {
    let case = base_http_websocket_conformance::case(role, identifier).expect("the case exists");
    let run = CaseRun::new(case, features.to_vec());
    match role {
        Role::Server => ServerCase::prepare(run)
            .unwrap()
            .run(shared(faults))
            .into_outcome(),
        Role::Client => ClientCase::prepare(run)
            .unwrap()
            .run(|url| client(url, faults))
            .into_outcome(),
    }
}

/// The verdict's kind and its reason, rendered, with Autobahn's grade.
fn graded(outcome: &Outcome<WebSocket>) -> (VerdictKind, String) {
    let reason = outcome
        .verdict
        .reason()
        .map(|reason| {
            format!(
                "{reason}\nAutobahn's grade: {:?}",
                reason.find_upstream_grade()
            )
        })
        .unwrap_or_default();
    (outcome.verdict.kind(), reason)
}

#[track_caller]
fn assert_graded(
    role: Role,
    identifier: &str,
    faults: Faults,
    kind: VerdictKind,
    contains: &[&str],
) {
    assert_graded_with(role, identifier, faults, &[], kind, contains);
}

/// As `assert_graded`, for an implementation that declares permessage-deflate.
#[track_caller]
fn assert_deflate_graded(
    role: Role,
    identifier: &str,
    faults: Faults,
    kind: VerdictKind,
    contains: &[&str],
) {
    assert_graded_with(
        role,
        identifier,
        faults,
        &[Feature::PermessageDeflate],
        kind,
        contains,
    );
}

#[track_caller]
fn assert_graded_with(
    role: Role,
    identifier: &str,
    faults: Faults,
    features: &[Feature],
    kind: VerdictKind,
    contains: &[&str],
) {
    let outcome = run(role, identifier, faults, features);
    let (observed, reason) = graded(&outcome);
    assert_eq!(
        observed, kind,
        "{identifier}: {reason}\n{}",
        outcome.transcript
    );
    for text in contains {
        assert!(
            reason.contains(text),
            "{identifier}: expected {text:?} in\n{reason}\n{}",
            outcome.transcript
        );
    }
}

const PIECES: &str = "the reference checks text once each frame has arrived whole, so fails a frame sent in pieces only once its last piece arrives";

/// The reference server passes every case, but for the two that send one frame in pieces.
mod reference_server {
    fn run(case: super::ServerCase<super::WebSocket>) -> super::Completed<super::WebSocket> {
        case.run(super::shared(super::Faults::default()))
    }

    base_http_websocket_conformance::server_tests! {
        run: run,
        expect: {
            invalid_code_point_in_pieces: non_strict(super::PIECES),
            invalid_byte_in_pieces: non_strict(super::PIECES),
        },
    }
}

/// The reference client passes every case, as the server does.
mod reference_client {
    fn run(case: super::ClientCase<super::WebSocket>) -> super::Completed<super::WebSocket> {
        case.run(|url| super::client(url, super::Faults::default()))
    }

    base_http_websocket_conformance::client_tests! {
        run: run,
        expect: {
            invalid_code_point_in_pieces: non_strict(super::PIECES),
            invalid_byte_in_pieces: non_strict(super::PIECES),
        },
    }
}

#[test]
fn fails_an_implementation_that_does_not_answer_pings() {
    let faults = Faults {
        no_pong: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_graded(
            role,
            "empty_ping",
            faults,
            VerdictKind::Fail,
            &[
                "within 1 s: expected a pong \"\", observed nothing that matched",
                "Autobahn 2.1",
            ],
        );
        assert_graded(
            role,
            "ping_between_fragments",
            faults,
            VerdictKind::Fail,
            &[
                "expected a pong \"ping payload\", observed a text message \"fragment1fragment2\"",
                "Some(\"FAILED\")",
            ],
        );
    }
}

#[test]
fn records_an_implementation_that_answers_only_the_last_ping() {
    let faults = Faults {
        last_pong: true,
        ..Faults::default()
    };
    assert_graded(
        Role::Server,
        "ten_pings",
        faults,
        VerdictKind::Informational,
        &["expected a pong \"payload-0\", observed a pong \"payload-9\""],
    );
}

#[test]
fn fails_an_implementation_that_fails_with_the_wrong_code() {
    let faults = Faults {
        normal_failure_code: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_graded(
            role,
            "ping_of_126_bytes",
            faults,
            VerdictKind::Fail,
            &[
                "the close code: expected the code 1002, observed 1000",
                "Some(\"WRONG CODE\")",
            ],
        );
        assert_graded(
            role,
            "utf8_single_surrogate_1",
            faults,
            VerdictKind::Fail,
            &["expected the code 1007, observed 1000"],
        );
    }
}

#[test]
fn fails_a_server_that_leaves_the_connection_open() {
    let faults = Faults {
        keeps_connection: true,
        ..Faults::default()
    };
    assert_graded(
        Role::Server,
        "close_with_valid_code_1000",
        faults,
        VerdictKind::Fail,
        &[
            "the server closing the TCP connection",
            "Some(\"FAILED BY CLIENT\")",
        ],
    );
    assert_graded(
        Role::Server,
        "text_with_rsv_1",
        faults,
        VerdictKind::Fail,
        &["FAILED BY CLIENT"],
    );
    // A client waits for the server to close, as RFC 6455 says it should.
    assert_graded(
        Role::Client,
        "close_with_valid_code_1000",
        faults,
        VerdictKind::Pass,
        &[],
    );
}

#[test]
fn fails_an_implementation_that_accepts_reserved_bits() {
    let faults = Faults {
        ignores_reserved_bits: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_graded(
            role,
            "text_with_rsv_1",
            faults,
            VerdictKind::Fail,
            &[
                "expected a close with the code 1002 or no code",
                "observed a text message \"Hello, world!\"",
            ],
        );
        // Answering the close as it is cannot be told from failing the connection with no code, which Autobahn passes too.
        assert_graded(role, "close_with_rsv_7", faults, VerdictKind::Pass, &[]);
    }
}

#[test]
fn fails_an_implementation_that_masks_wrongly() {
    let faults = Faults {
        wrong_masking: true,
        ..Faults::default()
    };
    assert_graded(
        Role::Server,
        "empty_text",
        faults,
        VerdictKind::Fail,
        &["a server masked it"],
    );
    assert_graded(
        Role::Client,
        "empty_text",
        faults,
        VerdictKind::Fail,
        &["a client did not mask it"],
    );
}

#[test]
fn fails_an_implementation_that_does_not_check_utf8() {
    let faults = Faults {
        no_utf8_check: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_graded(
            role,
            "utf8_single_surrogate_1",
            faults,
            VerdictKind::Fail,
            &["observed a text message \"\\xed\\xa0\\x80\""],
        );
        assert_graded(
            role,
            "surrogate_in_1_byte_fragments",
            faults,
            VerdictKind::Fail,
            &["expected a close with the code 1007"],
        );
        assert_graded(
            role,
            "invalid_byte_in_fragments",
            faults,
            VerdictKind::Fail,
            &[],
        );
    }
}

#[test]
fn grades_late_utf8_checks_non_strict() {
    let faults = Faults {
        late_utf8_check: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_graded(
            role,
            "invalid_byte_in_fragments",
            faults,
            VerdictKind::NonStrict,
            &["only once the message's last part arrived"],
        );
        assert_graded(
            role,
            "invalid_code_point_in_fragments",
            faults,
            VerdictKind::NonStrict,
            &[],
        );
        assert_graded(
            role,
            "utf8_single_surrogate_1",
            faults,
            VerdictKind::Pass,
            &[],
        );
    }
}

#[test]
fn grades_a_dropped_connection_as_the_case_allows() {
    let faults = Faults {
        drops_on_close: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        // A clean close is required when the peer closes with a valid code.
        assert_graded(
            role,
            "close_with_valid_code_1000",
            faults,
            VerdictKind::Fail,
            &["expected a close with the code 1000 or no code, observed the transport closed"],
        );
        // An invalid close may be answered by dropping the connection.
        assert_graded(
            role,
            "close_with_invalid_code_0",
            faults,
            VerdictKind::Pass,
            &[],
        );
    }
}

#[test]
fn fails_a_server_with_the_wrong_accept_value() {
    let faults = Faults {
        wrong_accept: true,
        ..Faults::default()
    };
    assert_graded(
        Role::Server,
        "empty_ping",
        faults,
        VerdictKind::Fail,
        &["`Sec-WebSocket-Accept`: expected s3pPLMBiTxaQ9kYGzzhZRbK+xOo="],
    );
    // A case run by a function fails at its handshake too.
    for identifier in [
        "invalid_byte_in_fragments",
        "reserved_opcode_7_after_text_in_1_byte_writes",
    ] {
        assert_graded(
            Role::Server,
            identifier,
            faults,
            VerdictKind::Fail,
            &["`Sec-WebSocket-Accept`"],
        );
    }
}

/// The cases written a byte at a time, which wait for the valid message's echo before the invalid frame.
const LOCKSTEP: [&str; 3] = [
    "text_with_rsv_4_after_text_in_1_byte_writes",
    "reserved_opcode_7_after_text_in_1_byte_writes",
    "reserved_opcode_15_after_text_in_1_byte_writes",
];

/// The reason of a connection failed before the valid message that preceded the invalid frame was echoed.
const UNECHOED: &str = "failed the connection before echoing the valid message";

#[test]
fn waits_for_the_echo_before_the_invalid_frame() {
    // An implementation that echoes only once nothing more has arrived fails the connection first when the invalid frame arrives with the message, and echoes it when the invalid frame waits for the echo.
    let faults = Faults {
        echoes_when_drained: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        for identifier in ["text_with_rsv_2_after_text", "reserved_opcode_5_after_text"] {
            assert_graded(
                role,
                identifier,
                faults,
                VerdictKind::NonStrict,
                &[UNECHOED],
            );
        }
        for identifier in LOCKSTEP {
            assert_graded(role, identifier, faults, VerdictKind::Pass, &[]);
        }
    }
}

#[test]
fn grades_a_connection_failed_without_the_echo_non_strict() {
    for role in [Role::Server, Role::Client] {
        // Failed after the invalid frame, the echo never having come.
        let faults = Faults {
            no_echo: true,
            ..Faults::default()
        };
        for identifier in LOCKSTEP {
            assert_graded(
                role,
                identifier,
                faults,
                VerdictKind::NonStrict,
                &[UNECHOED, "step after the message"],
            );
        }
        // Failed on the valid message alone, before the invalid frame was written, which Autobahn cannot tell apart.
        let faults = Faults {
            fails_on_text: true,
            ..Faults::default()
        };
        for identifier in LOCKSTEP {
            assert_graded(
                role,
                identifier,
                faults,
                VerdictKind::NonStrict,
                &[UNECHOED],
            );
        }
        let faults = Faults {
            fails_on_text: true,
            drops_on_failure: true,
            ..Faults::default()
        };
        assert_graded(
            role,
            LOCKSTEP[1],
            faults,
            VerdictKind::NonStrict,
            &[UNECHOED],
        );
    }
}

#[test]
fn passes_a_connection_failed_without_a_close_frame_where_the_case_allows() {
    let faults = Faults {
        drops_on_failure: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_graded(
            role,
            "invalid_byte_in_fragments",
            faults,
            VerdictKind::Pass,
            &[],
        );
        assert_graded(role, "text_with_rsv_1", faults, VerdictKind::Pass, &[]);
    }
}

#[test]
fn fails_a_server_that_leaves_the_connection_open_after_failing_it() {
    let faults = Faults {
        keeps_connection: true,
        ..Faults::default()
    };
    assert_graded(
        Role::Server,
        "invalid_byte_in_fragments",
        faults,
        VerdictKind::Fail,
        &["FAILED BY CLIENT"],
    );
}

#[test]
fn fails_a_server_that_accepts_any_handshake() {
    let faults = Faults {
        lax_handshake: true,
        ..Faults::default()
    };
    for identifier in [
        "request_with_post",
        "request_without_key",
        "request_with_short_key",
        "request_without_version",
    ] {
        assert_graded(
            Role::Server,
            identifier,
            faults,
            VerdictKind::Fail,
            &[
                "expected a refusal with a client error status, observed \"HTTP/1.1 101 Switching Protocols\"",
            ],
        );
    }
    assert_graded(
        Role::Server,
        "request_with_version_8",
        faults,
        VerdictKind::Fail,
        &["a refusal with a client error status"],
    );
}

#[test]
fn fails_a_client_that_accepts_any_response() {
    let faults = Faults {
        lax_handshake: true,
        ..Faults::default()
    };
    for identifier in [
        "response_without_upgrade",
        "response_upgrading_to_another_protocol",
        "response_without_connection",
        "response_without_accept",
        "response_with_wrong_accept",
        "response_with_extension_not_offered",
        "response_with_protocol_not_offered",
    ] {
        assert_graded(
            Role::Client,
            identifier,
            faults,
            VerdictKind::Fail,
            &[
                "the records: expected the transport closing, observed a text message \"Hello, world!\"",
            ],
        );
    }
}

#[test]
fn fails_a_server_that_selects_an_unknown_extension() {
    let faults = Faults {
        selects_extension: true,
        ..Faults::default()
    };
    assert_graded(
        Role::Server,
        "request_with_unknown_extension",
        faults,
        VerdictKind::Fail,
        &["`Sec-WebSocket-Extensions`: expected none"],
    );
}

/// Cases of Autobahn's sections 12 and 13, at least one of each family of data and of parameters, of messages small enough to run in a debug build: a full run sends 22 GB of payload, which `runs_every_permessage_deflate_case` does in a release build.
const DEFLATE: [&str; 12] = [
    "compressed_json_of_16_bytes",
    "compressed_bitmap_of_256_bytes",
    "compressed_german_text_of_4_kib",
    "compressed_html_of_8_kib_in_256_byte_fragments",
    "compressed_pdf_of_16_bytes",
    "compressed_json_of_16_bytes_with_default_parameters",
    "compressed_json_of_1_kib_without_context_takeover",
    "compressed_json_of_4_kib_with_9_bit_windows",
    "compressed_json_of_16_bytes_with_15_bit_windows",
    "compressed_json_of_1_kib_with_9_bit_windows_without_context_takeover",
    "compressed_json_of_64_bytes_with_15_bit_windows_without_context_takeover",
    "compressed_json_of_4_kib_with_fallback_offers",
];

#[test]
fn passes_a_server_with_permessage_deflate() {
    for identifier in DEFLATE {
        assert_deflate_graded(
            Role::Server,
            identifier,
            Faults::default(),
            VerdictKind::Pass,
            &[],
        );
    }
}

#[test]
fn passes_a_client_with_permessage_deflate() {
    for identifier in DEFLATE {
        assert_deflate_graded(
            Role::Client,
            identifier,
            Faults::default(),
            VerdictKind::Pass,
            &[],
        );
    }
}

/// Every case of sections 12 and 13 against the reference server and client: run with `cargo test --release -- --ignored`.
#[test]
#[ignore = "sends 22 GB of payload, for a release build"]
fn runs_every_permessage_deflate_case() {
    let cases: Vec<(Role, String)> = server_cases()
        .into_iter()
        .chain(client_cases())
        .filter(|case| case.metadata().feature.is_some())
        .map(|case| (case.metadata().role, case.identifier().to_owned()))
        .collect();
    assert_eq!(cases.len(), 432);
    std::thread::scope(|scope| {
        for chunk in cases.chunks(cases.len().div_ceil(8)) {
            scope.spawn(move || {
                for (role, identifier) in chunk {
                    assert_deflate_graded(
                        *role,
                        identifier,
                        Faults::default(),
                        VerdictKind::Pass,
                        &[],
                    );
                }
            });
        }
    });
}

#[test]
fn grades_an_implementation_that_declines_permessage_deflate() {
    let faults = Faults {
        declines_deflate: true,
        ..Faults::default()
    };
    // A server must support the default offer, should support server_no_context_takeover, and may decline a window.
    for identifier in [
        "compressed_json_of_16_bytes",
        "compressed_json_of_16_bytes_with_fallback_offers",
    ] {
        assert_deflate_graded(
            Role::Server,
            identifier,
            faults,
            VerdictKind::Fail,
            &[
                "`Sec-WebSocket-Extensions`: expected permessage-deflate, accepting one of the offers, observed none",
            ],
        );
    }
    assert_deflate_graded(
        Role::Server,
        "compressed_json_of_16_bytes_without_context_takeover",
        faults,
        VerdictKind::NonStrict,
        &["RFC 7692 §7.1.1.1 recommends"],
    );
    assert_deflate_graded(
        Role::Server,
        "compressed_json_of_16_bytes_with_9_bit_windows",
        faults,
        VerdictKind::Informational,
        &["RFC 7692 §7.1.2.1 lets it decline"],
    );
    // A client that declares the feature offers it.
    assert_deflate_graded(
        Role::Client,
        "compressed_json_of_16_bytes",
        faults,
        VerdictKind::Fail,
        &["expected an offer of permessage-deflate, which the client declares, observed none"],
    );
}

#[test]
fn fails_a_server_that_does_not_keep_the_offer_s_requests() {
    let faults = Faults {
        ignores_offer: true,
        ..Faults::default()
    };
    assert_deflate_graded(
        Role::Server,
        "compressed_json_of_16_bytes_without_context_takeover",
        faults,
        VerdictKind::Fail,
        &["omits server_no_context_takeover, which the offer requests"],
    );
    assert_deflate_graded(
        Role::Server,
        "compressed_json_of_16_bytes_with_9_bit_windows",
        faults,
        VerdictKind::Fail,
        &["omits server_max_window_bits, though the offer requests at most 9"],
    );
    assert_deflate_graded(
        Role::Server,
        "compressed_json_of_16_bytes",
        faults,
        VerdictKind::Pass,
        &[],
    );
}

#[test]
fn grades_a_client_s_offers_of_permessage_deflate() {
    let faults = Faults {
        offers_without_window: true,
        ..Faults::default()
    };
    assert_deflate_graded(
        Role::Client,
        "compressed_json_of_16_bytes_with_9_bit_windows",
        faults,
        VerdictKind::Informational,
        &["without client_max_window_bits, so the response cannot ask it for a smaller window"],
    );
    assert_deflate_graded(
        Role::Client,
        "compressed_json_of_16_bytes_without_context_takeover",
        faults,
        VerdictKind::Pass,
        &[],
    );
    let faults = Faults {
        invalid_offer: true,
        ..Faults::default()
    };
    assert_deflate_graded(
        Role::Client,
        "compressed_json_of_16_bytes",
        faults,
        VerdictKind::Fail,
        &[
            "the parameter client_max_window_bits has the value \"7\", which is not an integer from 8 to 15",
        ],
    );
    // An invalid offer is declined, and the valid one after it accepted.
    let faults = Faults {
        invalid_offer_first: true,
        ..Faults::default()
    };
    assert_deflate_graded(
        Role::Client,
        "compressed_json_of_16_bytes_with_9_bit_windows",
        faults,
        VerdictKind::Pass,
        &[],
    );
}

#[test]
fn fails_an_implementation_that_takes_over_context_it_must_not() {
    let faults = Faults {
        ignores_no_context_takeover: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_deflate_graded(
            role,
            "compressed_json_of_64_bytes_without_context_takeover",
            faults,
            VerdictKind::Fail,
            &["refers back before its context", "Some(\"FAILED\")"],
        );
    }
}

#[test]
fn fails_an_implementation_that_compresses_beyond_its_window() {
    let faults = Faults {
        ignores_window: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_deflate_graded(
            role,
            "compressed_json_of_4_kib_with_9_bit_windows",
            faults,
            VerdictKind::Fail,
            &["refers back further than the LZ77 sliding window the agreed parameters allow"],
        );
    }
}

#[test]
fn fails_an_implementation_that_does_not_remove_the_tail() {
    let faults = Faults {
        keeps_tail: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_deflate_graded(
            role,
            "compressed_json_of_16_bytes",
            faults,
            VerdictKind::Fail,
            &["ends with the octets 00 00 FF FF, which RFC 7692 §7.2.1 says the sender removes"],
        );
    }
}

#[test]
fn grades_how_an_implementation_frames_its_echoes() {
    let faults = Faults {
        rsv1_on_continuation: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_deflate_graded(
            role,
            "compressed_json_of_16_bytes",
            faults,
            VerdictKind::Fail,
            &["RSV1 is set on a frame other than a message's first, which RFC 7692 §6.1 forbids"],
        );
    }
    // RFC 7692 lets an endpoint send any message uncompressed.
    let faults = Faults {
        uncompressed_echoes: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_deflate_graded(
            role,
            "compressed_bitmap_of_256_bytes",
            faults,
            VerdictKind::Pass,
            &[],
        );
    }
    let faults = Faults {
        echoes_compressed_data: true,
        ..Faults::default()
    };
    for role in [Role::Server, Role::Client] {
        assert_deflate_graded(
            role,
            "compressed_bitmap_of_256_bytes",
            faults,
            VerdictKind::Fail,
            &[
                "the records: expected a binary message 256 bytes of the generated bitmap from byte 0",
            ],
        );
    }
}

#[test]
fn lists_the_cases_autobahn_has_after_those_of_the_opening_handshake() {
    for (cases, written) in [(server_cases(), 7), (client_cases(), 8)] {
        let ported: Vec<String> = cases[written..]
            .iter()
            .map(|case| case.identifier().to_owned())
            .collect();
        let listed: Vec<String> = base_http_websocket_conformance::AUTOBAHN
            .iter()
            .map(|(identifier, _)| (*identifier).to_owned())
            .collect();
        assert_eq!(ported, listed);
        for case in &cases[..written] {
            assert_eq!(
                case.metadata().origin.to_string(),
                "specification",
                "{}",
                case.identifier()
            );
        }
        for (case, (_, autobahn)) in cases[written..]
            .iter()
            .zip(base_http_websocket_conformance::AUTOBAHN)
        {
            assert_eq!(
                case.metadata().origin.to_string(),
                format!("Autobahn {autobahn}")
            );
        }
    }
}

/// The opening handshake requests the path and query of the URL naming the server, with its authority as `Host`; a server named by its address alone is asked for `/`.
#[test]
fn opens_the_connection_at_the_server_s_url() {
    let address = shared(Faults {
        serves_at: Some("/chat?room=1"),
        ..Faults::default()
    });
    let run = |target: ServerTarget| {
        let case = base_http_websocket_conformance::case(Role::Server, "request_in_another_case")
            .expect("the case exists");
        ServerCase::prepare(CaseRun::new(case, Vec::new()))
            .unwrap()
            .run(target)
            .into_outcome()
            .verdict
            .kind()
    };
    let url = |text: String| {
        ServerTarget::at(
            ServerUrl::parse(&text, WebSocket::SCHEMES).unwrap(),
            vec![address],
        )
    };
    assert_eq!(
        run(url(format!("ws://{address}/chat?room=1"))),
        VerdictKind::Pass
    );
    // At another path, or with another authority, the server refuses the request.
    assert_eq!(run(ServerTarget::new(address)), VerdictKind::Fail);
    // Named by its address alone, the server is asked for `/`, with its address as `Host`.
    let root = shared(Faults {
        serves_at: Some("/"),
        ..Faults::default()
    });
    assert_eq!(run(ServerTarget::new(root)), VerdictKind::Pass);
    assert_eq!(
        run(url(format!(
            "ws://localhost:{}/chat?room=1",
            address.port()
        ))),
        VerdictKind::Fail
    );
}
