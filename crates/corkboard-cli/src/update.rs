//! Replace the installed CLI with a newer build while it is in use.
//!
//! The new binary is built in a staging directory and renamed over the old one.
//! The rename is atomic: a command that is already running keeps the old file,
//! and the next one starts the new file. Claims, leases, and agent runs are held
//! by the server, so none of them depend on the CLI binary being replaced.

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::SystemTime;

use serde_json::{Value, json};

use crate::error::CliError;

const BIN: &str = "corkboard-cli";

/// Secrets the build must not inherit.
const WITHHELD_ENV: [&str; 3] = [
    "CORKBOARD_CREDENTIAL",
    "CORKBOARD_OPERATOR_CREDENTIAL",
    "DATABASE_URL",
];

#[derive(Debug, clap::Args)]
#[command(after_help = "\
Needs cargo. Commands that are already running finish on the old version, and
later ones use the new version. An open monitor keeps running and offers to
reload. The server is not updated or restarted.
")]
pub struct UpdateArgs {
    /// Git repository to build from
    #[arg(long, value_name = "URL", default_value = env!("CARGO_PKG_REPOSITORY"))]
    pub git: String,
    /// Commit to install instead of the newest one on the default branch
    #[arg(long, value_name = "COMMIT")]
    pub rev: Option<String>,
}

/// Build the requested version and swap it in for the running executable.
pub fn run(args: &UpdateArgs) -> Result<Value, CliError> {
    let exe = env::current_exe()
        .and_then(fs::canonicalize)
        .map_err(|err| CliError::internal(format!("locate the running CLI: {err}")))?;
    // Kept between updates so cargo can skip the build when nothing changed.
    let staging = env::home_dir()
        .ok_or_else(|| CliError::usage("no home directory to build the update in"))?
        .join(".cache")
        .join(BIN);

    build(args, &staging)?;
    let built = staging
        .join("bin")
        .join(format!("{BIN}{}", env::consts::EXE_SUFFIX));
    check_runs(&built)?;
    let updated = replace(&built, &exe)
        .map_err(|err| CliError::internal(format!("replace {}: {err}", exe.display())))?;

    Ok(json!({
        "updated": updated,
        "path": exe.display().to_string(),
        "commit": built_commit(&staging),
    }))
}

/// Readable form of the value returned by [`run`].
pub fn render(value: &Value) -> String {
    let path = value["path"].as_str().unwrap_or(BIN);
    let commit = value["commit"]
        .as_str()
        .map(|commit| format!(" ({commit})"))
        .unwrap_or_default();
    if value["updated"] == true {
        format!("Updated {path}{commit}.\nIf a monitor is open, press u in it to reload.")
    } else {
        format!("{path} is already up to date{commit}.")
    }
}

fn cargo() -> Command {
    let mut cargo = Command::new("cargo");
    for name in WITHHELD_ENV {
        cargo.env_remove(name);
    }
    cargo
}

fn build(args: &UpdateArgs, staging: &Path) -> Result<(), CliError> {
    let mut cargo = cargo();
    cargo
        .args(["install", "--locked", "--git", &args.git])
        .arg("--root")
        .arg(staging);
    if let Some(rev) = &args.rev {
        cargo.args(["--rev", rev]);
    }
    // Otherwise cargo advises adding the staging directory to PATH.
    let mut path = env::var_os("PATH").unwrap_or_default();
    if let Ok(bin) = env::join_paths([staging.join("bin")]) {
        path.push(if cfg!(windows) { ";" } else { ":" });
        path.push(bin);
        cargo.env("PATH", path);
    }
    // Progress goes to stderr, which stays attached.
    let status = cargo
        .arg(BIN)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .status()
        .map_err(|err| {
            CliError::usage(format!("update needs cargo, which did not start: {err}"))
        })?;
    if status.success() {
        Ok(())
    } else {
        Err(CliError::internal(format!(
            "build failed, so the CLI was not changed: cargo {status}"
        )))
    }
}

/// Agents depend on this binary, so do not install one that cannot start.
fn check_runs(built: &Path) -> Result<(), CliError> {
    let failure = match Command::new(built).arg("--version").output() {
        Ok(output) if output.status.success() => return Ok(()),
        Ok(output) => output.status.to_string(),
        Err(err) => err.to_string(),
    };
    Err(CliError::internal(format!(
        "the new build does not run, so the CLI was not changed: {failure}"
    )))
}

/// Atomically replace `exe` with `built`. Returns false if they already match.
fn replace(built: &Path, exe: &Path) -> io::Result<bool> {
    if fs::read(built)? == fs::read(exe)? {
        return Ok(false);
    }
    // Rename is only atomic within a filesystem, so copy next to the target first.
    let incoming = exe.with_file_name(format!(".{BIN}-{}.new", std::process::id()));
    let result = fs::copy(built, &incoming).and_then(|_| fs::rename(&incoming, exe));
    if result.is_err() {
        let _ = fs::remove_file(&incoming);
    }
    result.map(|()| true)
}

/// Commit cargo recorded for the staged build. The crate version rarely changes.
fn built_commit(staging: &Path) -> Option<String> {
    let output = cargo()
        .args(["install", "--list", "--root"])
        .arg(staging)
        .output()
        .ok()?;
    let list = String::from_utf8(output.stdout).ok()?;
    let line = list.lines().find(|line| line.starts_with(BIN))?;
    let (_, commit) = line.rsplit_once('#')?;
    Some(commit.trim_end_matches([')', ':']).to_owned())
}

/// The executable this process started from, used to notice it being replaced.
pub struct RunningExe {
    path: PathBuf,
    modified: SystemTime,
}

impl RunningExe {
    /// Call at startup: Linux no longer reports the path once it is replaced.
    pub fn capture() -> Option<Self> {
        Self::at(env::current_exe().ok()?)
    }

    fn at(path: PathBuf) -> Option<Self> {
        let modified = modified(&path)?;
        Some(Self { path, modified })
    }

    /// True when a different build is now installed at the same path.
    pub fn replaced(&self) -> bool {
        modified(&self.path).is_some_and(|modified| modified != self.modified)
    }

    /// Start the installed build with this process's arguments, in its place.
    /// Returns only if that fails.
    pub fn restart(&self) -> CliError {
        let mut command = Command::new(&self.path);
        command.args(env::args_os().skip(1));
        #[cfg(unix)]
        let err = std::os::unix::process::CommandExt::exec(&mut command);
        #[cfg(not(unix))]
        let err = match command.status() {
            Ok(status) => std::process::exit(status.code().unwrap_or(1)),
            Err(err) => err,
        };
        CliError::internal(format!("restart {}: {err}", self.path.display()))
    }
}

fn modified(path: &Path) -> Option<SystemTime> {
    fs::metadata(path).ok()?.modified().ok()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn running_exe_notices_a_replacement_but_not_a_missing_file() {
        let path = env::temp_dir().join(format!("corkboard-exe-{}", uuid::Uuid::new_v4()));
        fs::write(&path, "old").unwrap();
        let exe = RunningExe::at(path.clone()).unwrap();
        assert!(!exe.replaced());

        fs::remove_file(&path).unwrap();
        assert!(!exe.replaced());

        let file = fs::File::create(&path).unwrap();
        file.set_modified(exe.modified + Duration::from_secs(1))
            .unwrap();
        assert!(exe.replaced());
        fs::remove_file(path).unwrap();
    }
}
