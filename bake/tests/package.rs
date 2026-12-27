// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

/// The workspace's root.
fn workspace() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap()
}

/// Run `package:size` with `arguments` in the project root `root`, with each variable of `environment` set to its value or, without one, removed.
fn size(root: &Path, environment: &[(&str, Option<&str>)], arguments: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_base-http-bake"));
    command
        .arg("package:size")
        .args(arguments)
        .current_dir(root)
        .env("BAKE_PROJECT_ROOT", root);
    for (name, value) in environment {
        match value {
            Some(value) => command.env(name, value),
            None => command.env_remove(name),
        };
    }
    command.output().unwrap()
}

/// Run `package:size` with `arguments`, as `size` does, and return its result as JSON.
fn success(root: &Path, environment: &[(&str, Option<&str>)], arguments: &[&str]) -> Value {
    let arguments = [arguments, &["::", "output:json"]].concat();
    let output = size(root, environment, &arguments);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Run `package:size` with `arguments`, as `size` does, and return the error it fails with.
fn failure(root: &Path, environment: &[(&str, Option<&str>)], arguments: &[&str]) -> String {
    let output = size(root, environment, arguments);
    assert!(!output.status.success());
    String::from_utf8(output.stderr).unwrap()
}

/// A new workspace named `name` in the tests' temporary directory, with one member, `inside`, and its lockfile. Each fixture packages into its own target directory, which `target` names for the task's environment, so that fixtures packaging the same package never share a `.crate` file, whatever target directory the tests themselves run with.
fn fixture(name: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("package-size")
        .join(name);
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("crates/inside/src")).unwrap();
    fs::write(
        root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/inside\"]\nresolver = \"3\"\n",
    )
    .unwrap();
    fs::write(
        root.join("crates/inside/Cargo.toml"),
        "[package]\nname = \"inside\"\nversion = \"0.1.0\"\nedition = \"2024\"\nlicense = \"MIT\"\ndescription = \"A fixture.\"\n",
    )
    .unwrap();
    fs::write(root.join("crates/inside/src/lib.rs"), "").unwrap();
    let status = Command::new(env!("CARGO"))
        .args(["generate-lockfile", "--offline"])
        .current_dir(&root)
        .status()
        .unwrap();
    assert!(status.success());
    root
}

/// The environment variable that gives the fixture at `root` its own target directory.
fn target(root: &Path) -> (&'static str, Option<String>) {
    (
        "CARGO_TARGET_DIR",
        Some(root.join("target").to_str().unwrap().to_owned()),
    )
}

/// A program named `name` in the tests' temporary directory that runs Cargo, but prints `$FAKE_METADATA` for `cargo metadata` when it is set, and succeeds without packaging for `cargo package` when `$FAKE_PACKAGE` is set.
fn fake_cargo(name: &str) -> String {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join("package-size");
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join(name);
    fs::write(
        &path,
        format!(
            "#!/bin/sh\ncase \"$1\" in\nmetadata) [ -n \"$FAKE_METADATA\" ] && {{ printf '%s\\n' \"$FAKE_METADATA\"; exit 0; }} ;;\npackage) [ -n \"$FAKE_PACKAGE\" ] && exit 0 ;;\nesac\nexec '{}' \"$@\"\n",
            env!("CARGO")
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path.to_str().unwrap().to_owned()
}

#[test]
fn hpack_conformance_fits_crates_io() {
    let result = success(workspace(), &[], &["base-http-hpack-conformance"]);
    assert_eq!(result["size_limit"], 9_961_472);
    let path = Path::new(result["path"].as_str().unwrap());
    assert!(path.ends_with(format!(
        "package-size/package/base-http-hpack-conformance-{}.crate",
        result["version"].as_str().unwrap()
    )));
    assert_eq!(result["size"], fs::metadata(path).unwrap().len());
}

#[test]
fn a_crate_over_its_size_limit_fails() {
    let root = fixture("over");
    let (name, value) = target(&root);
    let error = failure(
        &root,
        &[(name, value.as_deref())],
        &["inside", "--size-limit", "100"],
    );
    assert!(error.contains("over the limit of 100 bytes"), "{error}");
}

#[test]
fn a_crate_within_its_size_limit_reports_its_size() {
    let root = fixture("within");
    let (name, value) = target(&root);
    let environment = [(name, value.as_deref())];
    let result = success(&root, &environment, &["inside"]);
    assert_eq!(result["package"], "inside");
    assert_eq!(result["version"], "0.1.0");
    assert_eq!(
        result["path"],
        root.join("target/package-size/package/inside-0.1.0.crate")
            .to_str()
            .unwrap()
    );
    let output = size(&root, &environment, &["inside"]);
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains(&format!("inside-0.1.0.crate: {} bytes", result["size"])),
        "{text}"
    );
}

#[test]
fn a_stale_lockfile_fails_and_is_kept() {
    let root = fixture("stale");
    fs::write(root.join("Cargo.lock"), "version = 4\n").unwrap();
    let (name, value) = target(&root);
    let error = failure(&root, &[(name, value.as_deref())], &["inside"]);
    assert!(error.contains("--locked"), "{error}");
    assert_eq!(
        fs::read_to_string(root.join("Cargo.lock")).unwrap(),
        "version = 4\n"
    );
}

#[test]
fn a_crate_file_cargo_did_not_write_fails() {
    let root = fixture("unwritten");
    let cargo = fake_cargo("unwritten-cargo");
    // A file an earlier run left is not measured in place of the one Cargo did not write.
    let stale = root.join("target/package-size/package/inside-0.1.0.crate");
    fs::create_dir_all(stale.parent().unwrap()).unwrap();
    fs::write(&stale, "stale").unwrap();
    let (name, value) = target(&root);
    let error = failure(
        &root,
        &[
            ("CARGO", Some(&cargo)),
            ("FAKE_PACKAGE", Some("1")),
            (name, value.as_deref()),
        ],
        &["inside"],
    );
    assert!(error.contains("inside-0.1.0.crate"), "{error}");
}

#[test]
fn unexpected_metadata_fails() {
    let cargo = fake_cargo("metadata-cargo");
    let error = failure(
        workspace(),
        &[
            ("CARGO", Some(&cargo)),
            ("FAKE_METADATA", Some(r#"{"packages": []}"#)),
        ],
        &["base-http-hpack-conformance"],
    );
    assert!(
        error.contains("cargo metadata gave unexpected output"),
        "{error}"
    );
}

#[test]
fn a_package_the_workspace_lacks_fails() {
    let error = failure(workspace(), &[], &["base-http-unknown"]);
    assert!(
        error.contains("the workspace has no package named base-http-unknown"),
        "{error}"
    );
    // A package specification other than a name names no package.
    let error = failure(workspace(), &[], &["base-http-hpack-conformance@0.7.0"]);
    assert!(
        error.contains("the workspace has no package named base-http-hpack-conformance@0.7.0"),
        "{error}"
    );
}

#[test]
fn a_project_root_outside_a_workspace_fails() {
    // Run outside Cargo, the task runs the `cargo` on the path.
    let error = failure(
        Path::new("/"),
        &[("CARGO", None)],
        &["base-http-hpack-conformance"],
    );
    assert!(error.contains("cargo metadata"), "{error}");
}

#[test]
fn a_cargo_that_cannot_be_run_fails() {
    let error = failure(
        workspace(),
        &[("CARGO", Some("/nonexistent/cargo"))],
        &["base-http-hpack-conformance"],
    );
    assert!(
        error.contains("/nonexistent/cargo could not be run"),
        "{error}"
    );
}
