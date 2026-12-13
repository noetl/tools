//! **The release stamp must not re-resolve the dependency graph** (noetl/ai-meta#494).
//!
//! `ci/stamp-version.sh` runs in the release jobs before anything is built. It
//! used to end with `cargo generate-lockfile`, which re-resolves `Cargo.lock`
//! against the registry at release time — so the shipped artifact's graph was
//! not the one CI tested. It now edits only the root package's own `version`
//! line in the lock, and these tests run the real script on copies.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const STAMP: &str = include_str!("../ci/stamp-version.sh");
const ROOT: &str = "noetl-tools";

#[test]
fn the_stamp_step_does_not_re_resolve_the_graph() {
    assert!(STAMP.len() > 300, "stamp script read as {} bytes", STAMP.len());
    for line in STAMP.lines().map(str::trim).filter(|l| !l.starts_with('#')) {
        for forbidden in ["generate-lockfile", "cargo update"] {
            assert!(
                !line.contains(forbidden),
                "⚠ ci/stamp-version.sh runs `{forbidden}`, which re-resolves Cargo.lock at \
                 release time — the image would then build a graph CI never tested:\n  {line}"
            );
        }
    }
}

fn repo() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn stamp_in(dir: &Path, version: &str) -> Output {
    Command::new("bash")
        .arg(repo().join("ci/stamp-version.sh"))
        .arg(version)
        .current_dir(dir)
        .output()
        .expect("bash runs")
}

fn fresh_dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("stamp-494-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Just the two files the script edits.
fn scratch(tag: &str) -> PathBuf {
    let d = fresh_dir(tag);
    for f in ["Cargo.toml", "Cargo.lock"] {
        std::fs::copy(repo().join(f), d.join(f)).unwrap();
    }
    d
}

/// A copy of every TRACKED file of the real workspace (what a release runner
/// checks out): all member manifests, sources, build.rs and the toolchain pin,
/// so cargo sees exactly the workspace that ships.
fn workspace_copy(tag: &str) -> PathBuf {
    let d = fresh_dir(tag);
    let out = Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(repo())
        .output()
        .expect("git runs");
    assert!(out.status.success(), "git ls-files failed");
    let mut n = 0;
    for rel in out.stdout.split(|b| *b == 0).filter(|s| !s.is_empty()) {
        let rel = std::str::from_utf8(rel).unwrap();
        let src = repo().join(rel);
        if !src.is_file() {
            continue; // tracked but deleted in the working tree
        }
        let dst = d.join(rel);
        std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
        std::fs::copy(&src, &dst).unwrap();
        n += 1;
    }
    for m in [
        "Cargo.toml",
        "Cargo.lock",
        "directives/Cargo.toml",
        "noetl-locator/Cargo.toml",
        "rhai-pure/Cargo.toml",
    ] {
        assert!(d.join(m).is_file(), "workspace copy is missing {m} ({n} files copied)");
    }
    d
}

fn read(d: &Path, f: &str) -> String {
    std::fs::read_to_string(d.join(f)).unwrap()
}

/// The version on the line after `name = "noetl-tools"` in a lock.
fn lock_root_version(lock: &str) -> String {
    let mut lines = lock.lines();
    while let Some(l) = lines.next() {
        if l == format!("name = \"{ROOT}\"") {
            let v = lines.next().unwrap();
            return v
                .trim_start_matches("version = \"")
                .trim_end_matches('"')
                .to_string();
        }
    }
    panic!("no {ROOT} entry in the lock");
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// Lines that differ between two locks of the same length.
fn changed<'a>(before: &'a str, after: &'a str) -> Vec<(&'a str, &'a str)> {
    assert_eq!(
        before.lines().count(),
        after.lines().count(),
        "the lock gained or lost lines — something re-resolved"
    );
    before
        .lines()
        .zip(after.lines())
        .filter(|(a, b)| a != b)
        .collect()
}

/// The real script, on a copy: Cargo.lock changes in EXACTLY one line — the
/// root package's version — and Cargo.toml carries the stamp, for a stable and
/// a prerelease version.
#[test]
fn stamping_changes_only_the_root_version_line_of_the_lock() {
    for (i, version) in ["9.8.7", "9.8.7-rc.1"].into_iter().enumerate() {
        let d = scratch(&format!("ok{i}"));
        let before = read(&d, "Cargo.lock");
        let toml_before = read(&d, "Cargo.toml");
        let out = stamp_in(&d, version);
        assert!(out.status.success(), "stamp {version} failed: {}", stderr(&out));
        let after = read(&d, "Cargo.lock");
        let diff = changed(&before, &after);
        assert_eq!(diff.len(), 1, "lock lines changed: {diff:?}");
        assert_eq!(diff[0].1, format!("version = \"{version}\""));
        assert_eq!(lock_root_version(&after), version);
        let toml_after = read(&d, "Cargo.toml");
        let tdiff = changed(&toml_before, &toml_after);
        assert_eq!(tdiff.len(), 1, "Cargo.toml lines changed: {tdiff:?}");
        assert_eq!(tdiff[0].1, format!("version = \"{version}\""));
        let _ = std::fs::remove_dir_all(&d);
    }
}

/// ⚠ The check that matters: cargo itself accepts the stamped lock as-is
/// (`--locked`) for the REAL workspace — every member manifest, offline, so no
/// registry is consulted. A negative control proves `--locked` really
/// compares the root entry, i.e. this check is not vacuous.
#[test]
fn cargo_accepts_the_stamped_lock_for_the_real_workspace() {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let metadata = |d: &Path| {
        Command::new(&cargo)
            .args(["metadata", "--locked", "--offline", "--format-version", "1"])
            .current_dir(d)
            .output()
            .expect("cargo runs")
    };
    for (i, version) in ["9.8.7", "9.8.7-rc.1"].into_iter().enumerate() {
        let d = workspace_copy(&format!("meta{i}"));
        let before = read(&d, "Cargo.lock");
        let out = stamp_in(&d, version);
        assert!(out.status.success(), "stamp {version} failed: {}", stderr(&out));

        let out = metadata(&d);
        assert!(
            out.status.success(),
            "cargo metadata --locked --offline rejected the lock stamped to {version}:\n{}",
            stderr(&out)
        );
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let root = json["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == ROOT && p["source"].is_null())
            .expect("root package in metadata");
        assert_eq!(root["version"], version);
        assert_eq!(
            read(&d, "Cargo.lock").lines().count(),
            before.lines().count(),
            "cargo rewrote the lock"
        );

        // Negative control: a root entry that disagrees with Cargo.toml must
        // fail `--locked`, otherwise the success above proves nothing.
        let wrong = read(&d, "Cargo.lock").replacen(
            &format!("name = \"{ROOT}\"\nversion = \"{version}\""),
            &format!("name = \"{ROOT}\"\nversion = \"9.9.9\""),
            1,
        );
        std::fs::write(d.join("Cargo.lock"), wrong).unwrap();
        let out = metadata(&d);
        assert!(
            !out.status.success(),
            "cargo metadata --locked accepted a root entry that disagrees with Cargo.toml"
        );
        let _ = std::fs::remove_dir_all(&d);
    }
}

/// A lock with no entry for this package cannot be made consistent by a text
/// stamp; the release must stop rather than ship an unverified lock.
#[test]
fn a_lock_without_the_root_entry_is_refused() {
    let d = scratch("noroot");
    let lock = read(&d, "Cargo.lock");
    std::fs::write(
        d.join("Cargo.lock"),
        lock.replace(&format!("name = \"{ROOT}\"\n"), "name = \"not-this-package\"\n"),
    )
    .unwrap();
    let out = stamp_in(&d, "9.8.7");
    assert!(!out.status.success(), "a lock with no root entry was accepted");
    let err = stderr(&out);
    assert!(
        err.contains(&format!("no [[package]] entry for {ROOT} without a source")),
        "unexpected stderr: {err}"
    );
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn versions_that_are_not_strict_semver_are_refused() {
    for (i, bad) in [
        "6.4.2-rc..1",
        "6.4.2-01",
        "6.4.2-rc.",
        "01.2.3",
        "6.04.2",
        "6.4",
        "v6.4.2",
        "6.4.2-",
        "6.4.2+build",
        "",
    ]
    .into_iter()
    .enumerate()
    {
        let d = scratch(&format!("bad{i}"));
        let toml = read(&d, "Cargo.toml");
        let lock = read(&d, "Cargo.lock");
        let out = stamp_in(&d, bad);
        assert!(!out.status.success(), "'{bad}' was accepted");
        if !bad.is_empty() {
            let err = stderr(&out);
            assert!(err.contains("not strict semver"), "'{bad}': unexpected stderr: {err}");
        }
        assert_eq!(read(&d, "Cargo.toml"), toml, "'{bad}' touched Cargo.toml");
        assert_eq!(read(&d, "Cargo.lock"), lock, "'{bad}' touched Cargo.lock");
        let _ = std::fs::remove_dir_all(&d);
    }
}

/// A registry copy of the same name and version that something depends on:
/// the reference `"noetl-tools <old> (registry+…)"` cannot be stamped
/// consistently by one line, so the script must stop.
#[test]
fn a_registry_collision_with_a_stale_reference_is_refused() {
    let d = scratch("collide");
    let lock = read(&d, "Cargo.lock");
    let old = lock_root_version(&lock);
    let reg = "registry+https://github.com/rust-lang/crates.io-index";
    let fixture = format!(
        "{lock}\n[[package]]\nname = \"{ROOT}\"\nversion = \"{old}\"\nsource = \"{reg}\"\n\
         checksum = \"{zeros}\"\n\n[[package]]\nname = \"zz-consumer\"\nversion = \"0.1.0\"\n\
         dependencies = [\n \"{ROOT} {old} ({reg})\",\n]\n",
        zeros = "0".repeat(64)
    );
    std::fs::write(d.join("Cargo.lock"), &fixture).unwrap();
    let out = stamp_in(&d, "9.8.7");
    assert!(!out.status.success(), "a registry collision was accepted");
    let err = stderr(&out);
    assert!(err.contains("dependency reference"), "unexpected stderr: {err}");
    assert_eq!(read(&d, "Cargo.lock"), fixture, "a refused stamp still edited the lock");
    let _ = std::fs::remove_dir_all(&d);
}

/// A registry copy that nothing references by the root's version does not
/// make the root ambiguous: the source-less block is stamped, the copy is not.
#[test]
fn a_registry_copy_is_never_the_block_that_gets_stamped() {
    let d = scratch("regcopy");
    let lock = read(&d, "Cargo.lock");
    let reg = "registry+https://github.com/rust-lang/crates.io-index";
    // Placed BEFORE the root, so a "first name match" stamp would hit it.
    let copy = format!(
        "[[package]]\nname = \"{ROOT}\"\nversion = \"1.0.0\"\nsource = \"{reg}\"\n\
         checksum = \"{}\"\n\n",
        "0".repeat(64)
    );
    let fixture = lock.replacen("[[package]]\n", &format!("{copy}[[package]]\n"), 1);
    std::fs::write(d.join("Cargo.lock"), &fixture).unwrap();
    let out = stamp_in(&d, "9.8.7");
    assert!(out.status.success(), "stamp failed: {}", stderr(&out));
    let after = read(&d, "Cargo.lock");
    let diff = changed(&fixture, &after);
    assert_eq!(diff.len(), 1, "lock lines changed: {diff:?}");
    assert!(after.contains(&format!("name = \"{ROOT}\"\nversion = \"1.0.0\"\nsource")));
    assert_eq!(lock_root_version(&after.replacen(&copy, "", 1)), "9.8.7");
    let _ = std::fs::remove_dir_all(&d);
}

/// Two source-less blocks of the root's name: the root is ambiguous.
#[test]
fn an_ambiguous_root_is_refused() {
    let d = scratch("ambig");
    let lock = read(&d, "Cargo.lock");
    let fixture = format!("{lock}\n[[package]]\nname = \"{ROOT}\"\nversion = \"0.0.1\"\n");
    std::fs::write(d.join("Cargo.lock"), &fixture).unwrap();
    let out = stamp_in(&d, "9.8.7");
    assert!(!out.status.success(), "an ambiguous root was accepted");
    assert!(stderr(&out).contains("ambiguous"), "unexpected stderr: {}", stderr(&out));
    assert_eq!(read(&d, "Cargo.lock"), fixture);
    let _ = std::fs::remove_dir_all(&d);
}
