//! `update` against a stand-in cargo that installs a script as the new build.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde_json::Value;

const NEW_BUILD: &str = "#!/bin/sh\necho new build\n";

/// Another test forking while an executable is being written makes it "text file busy".
static SERIAL: Mutex<()> = Mutex::new(());

struct Install {
    _serial: MutexGuard<'static, ()>,
    dir: PathBuf,
    cli: PathBuf,
}

impl Install {
    /// Install the real CLI beside a fake cargo whose build produces `build`.
    fn new(build: &str) -> Self {
        let serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("corkboard-update-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(dir.join("bin")).unwrap();
        fs::create_dir_all(dir.join("tools")).unwrap();
        let cli = dir.join("bin/corkboard-cli");
        fs::copy(env!("CARGO_BIN_EXE_corkboard-cli"), &cli).unwrap();
        fs::write(dir.join("build"), build).unwrap();
        script(
            &dir.join("tools/cargo"),
            r#"#!/bin/sh
if [ "$2" = --list ]; then
  echo "corkboard-cli v0.1.0 (https://example.com/corkboard#abc12345):"
  exit
fi
echo "$@" > "$HOME/cargo-args"
echo "${CORKBOARD_CREDENTIAL-unset}" > "$HOME/cargo-credential"
[ -s "$HOME/build" ] || exit 101
while [ "$1" != --root ]; do shift; done
mkdir -p "$2/bin"
cp "$HOME/build" "$2/bin/corkboard-cli"
chmod +x "$2/bin/corkboard-cli"
"#,
        );
        Self {
            _serial: serial,
            dir,
            cli,
        }
    }

    fn update(&self, args: &[&str]) -> Output {
        let path = format!(
            "{}:{}",
            self.dir.join("tools").display(),
            std::env::var("PATH").unwrap()
        );
        Command::new(&self.cli)
            .arg("update")
            .args(args)
            .env("HOME", &self.dir)
            .env("PATH", path)
            .env("CORKBOARD_CREDENTIAL", "secret")
            .output()
            .unwrap()
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.dir.join(name)).unwrap()
    }

    fn assert_unchanged(&self) {
        assert!(
            fs::read(&self.cli).unwrap() == fs::read(env!("CARGO_BIN_EXE_corkboard-cli")).unwrap(),
            "the installed CLI changed"
        );
        assert_eq!(fs::read_dir(self.dir.join("bin")).unwrap().count(), 1);
    }
}

impl Drop for Install {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn script(path: &Path, text: &str) {
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn update_replaces_the_running_executable() {
    let install = Install::new(NEW_BUILD);

    let output = install.update(&["--json", "--rev", "abc12345"]);

    assert!(output.status.success(), "{output:?}");
    let body: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["updated"], true);
    assert_eq!(body["commit"], "abc12345");
    assert_eq!(install.read("bin/corkboard-cli"), NEW_BUILD);
    let next = Command::new(&install.cli).output().unwrap();
    assert_eq!(next.stdout, b"new build\n");
    assert!(install.read("cargo-args").contains("--rev abc12345"));
    assert_eq!(install.read("cargo-credential"), "unset\n");
    assert_eq!(fs::read_dir(install.dir.join("bin")).unwrap().count(), 1);
}

#[test]
fn update_reports_when_the_build_is_the_installed_one() {
    let install = Install::new("");
    fs::copy(&install.cli, install.dir.join("build")).unwrap();

    let output = install.update(&[]);

    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("already up to date (abc12345)"));
    install.assert_unchanged();
}

#[test]
fn failed_or_broken_builds_leave_the_cli_alone() {
    for build in ["", "#!/bin/sh\nexit 3\n"] {
        let install = Install::new(build);
        let output = install.update(&[]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("was not changed"));
        install.assert_unchanged();
    }
}
