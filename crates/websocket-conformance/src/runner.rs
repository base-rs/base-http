// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's runner: base-conformance's, given the suite's cases and a reader of Autobahn's reports, so that `compare Autobahn REPORT index.json` lists the cases on which the suite and Autobahn disagree, with the suite's own `clients` command, which routes a client under test that connects to one listener for each case.

use crate::WebSocket;
use base_conformance::runner::{Runner, UpstreamVerdict};
use base_conformance::{Reason, VerdictKind};
use serde_json::Value;
use std::io::Write;

/// The commands' usage: base-conformance's runner's, and the suite's own `clients`.
const USAGE: &str = "run, clients, list, export, or compare UPSTREAM REPORT UPSTREAM_REPORT";

/// The runner of every case, server and client. A client under test gives no report, as the suite's cases judge only what it sends, so `run -- COMMAND...` judges a client by its connection alone.
pub fn runner() -> Runner<WebSocket> {
    tls(Runner::new(crate::server_and_client_cases)
        .client_report(|_| ())
        .upstream("Autobahn", read_autobahn))
}

/// Runs the command `arguments` give, writing what it prints to `output`: `clients`, the [routed client mode](crate::routing), or any of base-conformance's runner's commands. Whether every verdict was the one expected, as [`Runner::execute`] gives it.
///
/// # Errors
///
/// When the command cannot run, such as for arguments it does not accept.
pub fn execute(
    arguments: impl IntoIterator<Item = String>,
    output: &mut dyn Write,
) -> Result<bool, Reason> {
    let mut arguments = arguments.into_iter().peekable();
    match arguments.peek().map(String::as_str) {
        Some("clients") => crate::routing::clients(&runner(), arguments.skip(1), output),
        Some("run" | "list" | "export" | "compare") => runner().execute(arguments, output),
        _ => Err(Reason::new("the command").with_expected(USAGE)),
    }
}

/// The runner, speaking TLS with rustls's aws-lc-rs provider, base-http's TLS default.
#[cfg(feature = "tls")]
fn tls(runner: Runner<WebSocket>) -> Runner<WebSocket> {
    runner.tls_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
}

/// The runner, without TLS.
#[cfg(not(feature = "tls"))]
fn tls(runner: Runner<WebSocket>) -> Runner<WebSocket> {
    runner
}

/// Autobahn's grade for a verdict of `kind`, as its fuzzing server's `/getCaseStatus` names it, `FAILED` for any failure.
pub(crate) const fn behavior(kind: VerdictKind) -> &'static str {
    match kind {
        VerdictKind::Pass => "OK",
        VerdictKind::NonStrict => "NON-STRICT",
        VerdictKind::Informational => "INFORMATIONAL",
        VerdictKind::Unimplemented => "UNIMPLEMENTED",
        VerdictKind::Fail => "FAILED",
    }
}

/// An Autobahn grade on the suite's scale: the suite fails each of Autobahn's failing grades.
fn grade(grade: &str) -> Option<VerdictKind> {
    Some(match grade {
        "OK" => VerdictKind::Pass,
        "NON-STRICT" => VerdictKind::NonStrict,
        "INFORMATIONAL" => VerdictKind::Informational,
        "UNIMPLEMENTED" => VerdictKind::Unimplemented,
        "FAILED" | "WRONG CODE" | "UNCLEAN" | "FAILED BY CLIENT" => VerdictKind::Fail,
        _ => return None,
    })
}

/// Reads the `index.json` of an Autobahn report, of one agent: each case's verdict is its `behavior`, failed when its `behaviorClose` fails, as the suite judges a case's messages and its close together.
///
/// # Errors
///
/// When the report is not JSON, does not have exactly one agent, or has a case without a grade the suite knows.
pub fn read_autobahn(report: &str) -> Result<Vec<UpstreamVerdict>, Reason> {
    let invalid = |observed: String| {
        Reason::new("Autobahn's report")
            .with_expected(
                "an index.json of one agent, each case with a behavior and a behaviorClose",
            )
            .with_observed(observed)
    };
    let report: Value = serde_json::from_str(report).map_err(|error| invalid(error.to_string()))?;
    let agents: Vec<(&String, &Value)> = report.as_object().into_iter().flatten().collect();
    let [(_, cases)] = agents[..] else {
        let names: Vec<&String> = agents.iter().map(|(name, _)| *name).collect();
        return Err(invalid(format!("the agents {names:?}")));
    };
    let cases = cases
        .as_object()
        .ok_or_else(|| invalid(format!("the agent's cases {cases}")))?;
    cases
        .iter()
        .map(|(identifier, case)| {
            let graded = |field: &str| case.get(field).and_then(Value::as_str).and_then(grade);
            match (graded("behavior"), graded("behaviorClose")) {
                (Some(behavior), Some(close)) => {
                    let verdict = if close == VerdictKind::Fail {
                        close
                    } else {
                        behavior
                    };
                    Ok(UpstreamVerdict::new(identifier.as_str(), verdict))
                }
                _ => Err(invalid(format!("the case {identifier}: {case}"))),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{behavior, grade, read_autobahn};
    use base_conformance::VerdictKind;

    #[test]
    fn names_each_verdict_by_autobahn_s_grade() {
        for kind in [
            VerdictKind::Pass,
            VerdictKind::NonStrict,
            VerdictKind::Informational,
            VerdictKind::Unimplemented,
            VerdictKind::Fail,
        ] {
            assert_eq!(grade(behavior(kind)), Some(kind));
        }
    }

    #[test]
    fn reads_autobahn_s_index() {
        let report = r#"{"base": {
            "1.1.1": {"behavior": "OK", "behaviorClose": "OK"},
            "6.4.1": {"behavior": "NON-STRICT", "behaviorClose": "OK"},
            "7.1.6": {"behavior": "INFORMATIONAL", "behaviorClose": "INFORMATIONAL"},
            "12.1.1": {"behavior": "UNIMPLEMENTED", "behaviorClose": "UNIMPLEMENTED"},
            "2.10": {"behavior": "FAILED", "behaviorClose": "OK"},
            "7.3.1": {"behavior": "OK", "behaviorClose": "WRONG CODE"},
            "7.3.2": {"behavior": "OK", "behaviorClose": "UNCLEAN"},
            "7.3.3": {"behavior": "OK", "behaviorClose": "FAILED BY CLIENT"}
        }}"#;
        let verdicts: Vec<(String, VerdictKind)> = read_autobahn(report)
            .unwrap()
            .into_iter()
            .map(|verdict| (verdict.identifier, verdict.verdict))
            .collect();
        let expected = [
            ("1.1.1", VerdictKind::Pass),
            ("12.1.1", VerdictKind::Unimplemented),
            ("2.10", VerdictKind::Fail),
            ("6.4.1", VerdictKind::NonStrict),
            ("7.1.6", VerdictKind::Informational),
            ("7.3.1", VerdictKind::Fail),
            ("7.3.2", VerdictKind::Fail),
            ("7.3.3", VerdictKind::Fail),
        ];
        assert_eq!(
            verdicts,
            expected.map(|(identifier, verdict)| (identifier.to_owned(), verdict))
        );
        assert!(
            read_autobahn(report)
                .unwrap()
                .iter()
                .all(|verdict| verdict.accepts.is_none())
        );
    }

    #[test]
    fn refuses_what_is_not_an_index_of_one_agent() {
        for (report, observed) in [
            ("not json", "expected ident at line 1 column 2"),
            (r#"{"a": {}, "b": {}}"#, r#"the agents ["a", "b"]"#),
            (r#"[]"#, "the agents []"),
            (r#"{"a": []}"#, "the agent's cases []"),
            (
                r#"{"a": {"1.1.1": {"behavior": "OK"}}}"#,
                r#"the case 1.1.1: {"behavior":"OK"}"#,
            ),
            (
                r#"{"a": {"1.1.1": {"behavior": "GOOD", "behaviorClose": "OK"}}}"#,
                "the case 1.1.1",
            ),
        ] {
            let reason = read_autobahn(report).unwrap_err().to_string();
            assert!(
                reason.starts_with("Autobahn's report: expected an index.json of one agent"),
                "{reason}"
            );
            assert!(reason.contains(observed), "{reason}");
        }
    }
}
