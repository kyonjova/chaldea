use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=../.git/HEAD");
    println!("cargo:rerun-if-changed=../.git/refs/heads");
    println!("cargo:rerun-if-env-changed=CHALDEA_RELEASE_REPO");

    let pkg = env!("CARGO_PKG_VERSION");
    let sha = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .filter(|s| !s.is_empty());

    let version = match sha {
        Some(s) => format!("{pkg} ({s})"),
        None => pkg.to_owned(),
    };
    println!("cargo:rustc-env=CHALDEA_VERSION={version}");
}
