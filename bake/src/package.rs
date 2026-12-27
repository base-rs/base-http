// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The size of a package's `.crate` file, as `cargo package` writes it, so that it can be checked against crates.io's limit.

use std::fmt;
use std::fs;
use std::path::PathBuf;

use bake::{Context, Error, Result};
use serde::{Deserialize, Serialize};

const MEBIBYTE: u64 = 1024 * 1024;

/// The size of a package's `.crate` file.
#[derive(Debug, Serialize)]
pub struct Size {
    /// The package's name.
    pub package: String,
    /// The package's version.
    pub version: String,
    /// The `.crate` file `cargo package` wrote.
    pub path: PathBuf,
    /// The size of the `.crate` file, in bytes.
    pub size: u64,
    /// The size the `.crate` file must not exceed, in bytes.
    pub size_limit: u64,
}

impl fmt::Display for Size {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}-{}.crate: {} bytes ({:.2} MiB), {} bytes under the limit of {} bytes.",
            self.package,
            self.version,
            self.size,
            self.size as f64 / MEBIBYTE as f64,
            self.size_limit - self.size,
            self.size_limit,
        )
    }
}

/// Check that PACKAGE's `.crate` file stays within SIZE_LIMIT bytes: 9.5 MiB by default, half a mebibyte inside crates.io's limit of 10 MiB on the `.crate` file.
///
/// The task runs `cargo package --no-verify --locked --allow-dirty` for the package, which writes the `.crate` file without building it, into `package-size` under the workspace's target directory, so that it never waits on the lock of a build that runs it, and reads the size of the file it wrote, after removing any an earlier run left.
#[bake::task(text)]
pub fn size(
    context: &mut Context,
    #[bake(help = "The name of the workspace package whose `.crate` file to measure.")]
    package: String,
    #[bake(
        default = 9_961_472,
        help = "The size, in bytes, the `.crate` file must not exceed."
    )]
    size_limit: u64,
) -> Result<Size> {
    let metadata = cargo(context, &["metadata", "--no-deps", "--format-version", "1"])?;
    let metadata: Metadata = serde_json::from_str(&metadata)
        .map_err(|error| Error::with_source("cargo metadata gave unexpected output", error))?;
    let member = metadata
        .packages
        .iter()
        .find(|member| member.name == package)
        .ok_or_else(|| Error::new(format!("the workspace has no package named {package}")))?;
    let version = member.version.clone();
    let target = metadata.target_directory.join("package-size");
    let path = target
        .join("package")
        .join(format!("{package}-{version}.crate"));
    // A file an earlier run left is removed, so that only the one Cargo writes now is measured; there is none the first time.
    let _ = fs::remove_file(&path);
    // `--locked` keeps packaging from rewriting the lockfile; the launcher's `--offline` does not reach the task, but Cargo takes `CARGO_NET_OFFLINE` from the environment.
    cargo(
        context,
        &[
            "package",
            "--no-verify",
            "--locked",
            "--allow-dirty",
            "--target-dir",
            &target.to_string_lossy(),
            "-p",
            &package,
        ],
    )?;
    let size = fs::metadata(&path)
        .map_err(|error| Error::with_source(format!("{}", path.display()), error))?
        .len();
    let size = Size {
        package,
        version,
        path,
        size,
        size_limit,
    };
    if size.size > size_limit {
        return Err(Error::new(format!(
            "{}-{}.crate is {} bytes ({:.2} MiB), over the limit of {} bytes",
            size.package,
            size.version,
            size.size,
            size.size as f64 / MEBIBYTE as f64,
            size_limit,
        )));
    }
    Ok(size)
}

/// The part of `cargo metadata`'s output the task reads.
#[derive(Deserialize)]
struct Metadata {
    target_directory: PathBuf,
    packages: Vec<Member>,
}

/// A workspace package, as `cargo metadata` describes it.
#[derive(Deserialize)]
struct Member {
    name: String,
    version: String,
}

/// Run Cargo, the one that runs the task if any, in the project root and return its standard output.
fn cargo(context: &Context, arguments: &[&str]) -> Result<String> {
    let program = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let output = context.command(&program).args(arguments).output();
    match output {
        Ok(output) if output.status.success() => {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        }
        Ok(output) => Err(Error::new(format!(
            "cargo {} failed: {}",
            arguments.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ))),
        Err(error) => Err(Error::with_source(
            format!("{} could not be run", program.display()),
            error,
        )),
    }
}
