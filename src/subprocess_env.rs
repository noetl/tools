//! Environment filtering for tool subprocesses (noetl/noetl#84, finding F6).
//!
//! User-facing documentation: `docs/subprocess-environment.md`.
//!
//! The `shell`, `python` and `agent` (`framework: claude-code`) tools spawn
//! child processes.  Without filtering, a child inherits the worker's whole
//! environment, which includes the worker's own credentials (internal API
//! token, NATS credentials, mTLS client material, keychain-provided secrets).
//! Any playbook step could read them with `printenv`.
//!
//! This module filters only implicit **inheritance**.  It is not an isolation
//! boundary: a child running as the same UID can still read the worker's
//! original environment through `/proc/<ppid>/environ` (Linux) or
//! `ps eww <ppid>` (macOS), and can read secret files such as the target of
//! `NOETL_INTERNAL_API_TOKEN_FILE`.  Mitigations are worker-side
//! (`prctl(PR_SET_DUMPABLE, 0)`, a separate UID for tool children,
//! restrictive file permissions) and out of scope here.
//!
//! Every spawn site therefore does:
//!
//! 1. `cmd.env_clear()`
//! 2. `cmd.envs(filtered_process_env())` — this module ([`filtered_process_env`])
//! 3. tool-specific adjustments (the claude-code agent strips
//!    `ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` on top)
//! 4. the step-level `env:` entries, LAST.
//!
//! Step `env:` is explicit playbook intent and is applied after filtering, so
//! it may set any name — including one on the hard-deny list.  Filtering only
//! governs what is *inherited implicitly* from the worker.
//!
//! # Modes — `NOETL_SUBPROCESS_ENV_MODE`
//!
//! * unset, empty, `inherit-minus-deny` (or `inherit_minus_deny`; trimmed,
//!   case-insensitive) — **default**: inherit the worker environment minus
//!   the hard-deny list.  Non-breaking for existing playbooks *except* for
//!   hard-denied names: a shell/python step that read one directly from the
//!   inherited environment (e.g. `NOETL_FLIGHT_BEARER_TOKEN`, listed in
//!   `NOETL_KEYCHAIN_ENV_VARS`) now sees it unset.  A step that legitimately
//!   needs such a value must receive it through an explicit step `env:`
//!   entry filled via the keychain/secret template path.
//! * `allowlist` — start from a minimal baseline ([`BASELINE_ALLOWLIST`] plus
//!   the `LC_*` / `XDG_*` prefixes), add the names listed in
//!   `NOETL_SUBPROCESS_ENV_PASSTHROUGH` (comma and/or whitespace separated),
//!   then apply the hard-deny list (deny always wins over passthrough).
//! * anything else — a warning is logged (once per process) and the filter
//!   **fails closed** to `allowlist` (on every call).
//!
//! # Hard-deny list
//!
//! Always removed from the inherited environment, in every mode, and never
//! re-admitted by `NOETL_SUBPROCESS_ENV_PASSTHROUGH`:
//!
//! * names starting with `NOETL_INTERNAL_API_TOKEN` (covers `_FILE` etc.)
//! * names starting with `NATS_`
//! * `NOETL_SERVER_URL`
//! * names starting with `NOETL_TLS_CLIENT_`
//! * `NOETL_KEYCHAIN_ENV_VARS`, and every name listed in its value
//!   (comma and/or whitespace separated)
//! * the control variables `NOETL_SUBPROCESS_ENV_MODE` and
//!   `NOETL_SUBPROCESS_ENV_PASSTHROUGH` themselves
//!
//! The list covers *worker* credentials only.  Other secret names that can
//! appear when tools run in a combined server+worker environment (e.g.
//! `NOETL_NATS_URL`, `NOETL_ENCRYPTION_KEY`, `POSTGRES_PASSWORD`) are removed
//! only in `allowlist` mode.  `NOETL_SERVER_URL` is denied to reduce exposure,
//! not to hide the server's location (python steps still receive
//! `ctx.server_url` on stdin).
//!
//! Nuance: cloud credentials such as `GOOGLE_APPLICATION_CREDENTIALS` or
//! `AWS_*` are deliberately NOT hard-denied — existing playbooks rely on them
//! being inherited.  They are removed only in `allowlist` mode (unless listed
//! in the passthrough).  `VIRTUAL_ENV` and similar are not in the baseline
//! either; pass them through explicitly if a step needs them.
//!
//! # Case handling
//!
//! Environment names are case-sensitive on Unix and case-insensitive on
//! Windows.  The deny check is done **case-insensitively on every platform**
//! (names are ASCII-uppercased before comparison), so `nats_url` is denied as
//! well as `NATS_URL` — the safe direction.  Allowlist / passthrough
//! admission is exact-case on Unix (so `path` is not admitted as `PATH`) and
//! case-insensitive on Windows, matching how each OS resolves names.
//!
//! Non-UTF-8 names and values never panic: they are carried as `OsString`,
//! and a lossy conversion is used only for matching.  In `allowlist` mode a
//! non-UTF-8 name is never admitted (fail closed).

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicBool, Ordering};

/// Set once the unknown-mode warning has been logged (warn once per process).
static UNKNOWN_MODE_WARNED: AtomicBool = AtomicBool::new(false);

/// Selects the filtering mode.
pub const MODE_VAR: &str = "NOETL_SUBPROCESS_ENV_MODE";
/// Extra names admitted in `allowlist` mode.
pub const PASSTHROUGH_VAR: &str = "NOETL_SUBPROCESS_ENV_PASSTHROUGH";
/// Lists the names of keychain-provided secret variables; those names (and
/// this variable itself) are hard-denied.
pub const KEYCHAIN_LIST_VAR: &str = "NOETL_KEYCHAIN_ENV_VARS";

/// Hard-deny prefixes (compared against the ASCII-uppercased name).
const DENY_PREFIXES: &[&str] = &["NOETL_INTERNAL_API_TOKEN", "NATS_", "NOETL_TLS_CLIENT_"];

/// Hard-deny exact names (compared against the ASCII-uppercased name).
const DENY_EXACT: &[&str] = &[
    "NOETL_SERVER_URL",
    KEYCHAIN_LIST_VAR,
    MODE_VAR,
    PASSTHROUGH_VAR,
];

/// Baseline names kept in `allowlist` mode.
pub const BASELINE_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TERM",
    "LANG",
    "TZ",
    "TMPDIR",
    "TMP",
    "TEMP",
    "PWD",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "ALL_PROXY",
    "all_proxy",
    // Windows basics (matched case-insensitively on Windows).
    "SYSTEMROOT",
    "COMSPEC",
    "PATHEXT",
    "WINDIR",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "PROGRAMDATA",
    "SYSTEMDRIVE",
    "PROGRAMFILES",
    "USERNAME",
    "HOMEDRIVE",
    "HOMEPATH",
    "NUMBER_OF_PROCESSORS",
];

/// Baseline prefixes kept in `allowlist` mode.
pub const BASELINE_ALLOWLIST_PREFIXES: &[&str] = &["LC_", "XDG_"];

/// Filtering mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubprocessEnvMode {
    /// Inherit the parent environment minus the hard-deny list (default).
    InheritMinusDeny,
    /// Baseline allowlist + passthrough, minus the hard-deny list.
    Allowlist,
}

/// Parsed filter configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubprocessEnvConfig {
    pub mode: SubprocessEnvMode,
    /// Names from `NOETL_SUBPROCESS_ENV_PASSTHROUGH` (used in allowlist mode).
    pub passthrough: Vec<String>,
    /// Names from `NOETL_KEYCHAIN_ENV_VARS` (always denied).
    pub keychain_names: Vec<String>,
}

impl Default for SubprocessEnvConfig {
    fn default() -> Self {
        Self {
            mode: SubprocessEnvMode::InheritMinusDeny,
            passthrough: Vec::new(),
            keychain_names: Vec::new(),
        }
    }
}

/// Split a comma- and/or whitespace-separated list of names, dropping empties.
pub fn parse_name_list(raw: &str) -> Vec<String> {
    raw.split(|c: char| c == ',' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Parse a mode value. `None` means "unknown" (caller fails closed).
pub fn parse_mode(raw: Option<&str>) -> Option<SubprocessEnvMode> {
    let value = raw.map(str::trim).unwrap_or("");
    if value.is_empty()
        || value.eq_ignore_ascii_case("inherit-minus-deny")
        || value.eq_ignore_ascii_case("inherit_minus_deny")
    {
        Some(SubprocessEnvMode::InheritMinusDeny)
    } else if value.eq_ignore_ascii_case("allowlist") {
        Some(SubprocessEnvMode::Allowlist)
    } else {
        None
    }
}

impl SubprocessEnvConfig {
    /// Build the config from a name → value lookup (e.g. `std::env::var_os`
    /// or a test map).  Unknown modes fail closed to
    /// [`SubprocessEnvMode::Allowlist`] on every call; the warning is logged
    /// only once per process.
    pub fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<OsString>,
    {
        let get = |name: &str| lookup(name).map(|v| v.to_string_lossy().into_owned());
        let raw_mode = get(MODE_VAR);
        let mode = match parse_mode(raw_mode.as_deref()) {
            Some(mode) => mode,
            None => {
                if !UNKNOWN_MODE_WARNED.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        value = raw_mode.as_deref().unwrap_or_default(),
                        "{MODE_VAR} has an unknown value; failing closed to `allowlist` \
                         (expected `inherit-minus-deny` or `allowlist`); \
                         this warning is logged once per process"
                    );
                }
                SubprocessEnvMode::Allowlist
            }
        };
        Self {
            mode,
            passthrough: get(PASSTHROUGH_VAR)
                .map(|v| parse_name_list(&v))
                .unwrap_or_default(),
            keychain_names: get(KEYCHAIN_LIST_VAR)
                .map(|v| parse_name_list(&v))
                .unwrap_or_default(),
        }
    }

    /// Build the config from the current process environment.
    pub fn from_process_env() -> Self {
        Self::from_lookup(|name| std::env::var_os(name))
    }

    fn keychain_upper(&self) -> HashSet<String> {
        self.keychain_names
            .iter()
            .map(|n| n.to_ascii_uppercase())
            .collect()
    }
}

/// Whether `name` is on the hard-deny list (case-insensitive).
fn is_denied(upper: &str, keychain_upper: &HashSet<String>) -> bool {
    DENY_PREFIXES.iter().any(|p| upper.starts_with(p))
        || DENY_EXACT.contains(&upper)
        || keychain_upper.contains(upper)
}

/// Allowlist/passthrough comparison: exact on Unix, case-insensitive on Windows.
fn names_match(a: &str, b: &str) -> bool {
    if cfg!(windows) {
        a.eq_ignore_ascii_case(b)
    } else {
        a == b
    }
}

fn starts_with_name(name: &str, prefix: &str) -> bool {
    if cfg!(windows) {
        name.len() >= prefix.len()
            && name.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
    } else {
        name.starts_with(prefix)
    }
}

fn is_allowlisted(name: &OsStr, config: &SubprocessEnvConfig) -> bool {
    // Fail closed on non-UTF-8 names in allowlist mode.
    let Some(name) = name.to_str() else {
        return false;
    };
    BASELINE_ALLOWLIST.iter().any(|b| names_match(name, b))
        || BASELINE_ALLOWLIST_PREFIXES
            .iter()
            .any(|p| starts_with_name(name, p))
        || config.passthrough.iter().any(|p| names_match(name, p))
}

/// Filter `parent` according to `config`.  Pure: does not touch the process
/// environment.  Order of the input is preserved.
pub fn filter_env<I>(parent: I, config: &SubprocessEnvConfig) -> Vec<(OsString, OsString)>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    let keychain_upper = config.keychain_upper();
    parent
        .into_iter()
        .filter(|(name, _)| {
            let upper = name.to_string_lossy().to_ascii_uppercase();
            if is_denied(&upper, &keychain_upper) {
                return false;
            }
            match config.mode {
                SubprocessEnvMode::InheritMinusDeny => true,
                SubprocessEnvMode::Allowlist => is_allowlisted(name, config),
            }
        })
        .collect()
}

/// The current process environment, filtered per the current process
/// configuration.  Apply with `cmd.env_clear(); cmd.envs(filtered_process_env())`
/// BEFORE any other `.env()` call on the command.
pub fn filtered_process_env() -> Vec<(OsString, OsString)> {
    filter_env(
        std::env::vars_os(),
        &SubprocessEnvConfig::from_process_env(),
    )
}

/// Serialises tests that mutate the process environment (crate-wide).
#[cfg(test)]
/// Tests that set env vars hold this while the vars are set; they must use
/// unique names and must never set the control variables globally (other
/// tests spawn children concurrently).
pub(crate) static TEST_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// True when the ambient `NOETL_SUBPROCESS_ENV_MODE` selects the default
/// mode.  Spawn tests that expect ordinary parent vars to be visible skip
/// themselves otherwise (they would fail under `allowlist`).
#[cfg(test)]
pub(crate) fn ambient_mode_is_default() -> bool {
    let raw = std::env::var_os(MODE_VAR).map(|v| v.to_string_lossy().into_owned());
    let ok = parse_mode(raw.as_deref()) == Some(SubprocessEnvMode::InheritMinusDeny);
    if !ok {
        eprintln!("skipping: {MODE_VAR}={raw:?} is not the default mode");
    }
    ok
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
        pairs
            .iter()
            .map(|(k, v)| (OsString::from(k), OsString::from(v)))
            .collect()
    }

    fn config(pairs: &[(&str, &str)]) -> SubprocessEnvConfig {
        let map: HashMap<String, OsString> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), OsString::from(v)))
            .collect();
        SubprocessEnvConfig::from_lookup(|n| map.get(n).cloned())
    }

    /// Run the filter where the config is derived from the same pairs as the
    /// parent env (mirrors `filtered_process_env`).
    fn run(pairs: &[(&str, &str)]) -> Vec<String> {
        filter_env(env(pairs), &config(pairs))
            .into_iter()
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect()
    }

    const SECRETS: &[(&str, &str)] = &[
        ("NOETL_INTERNAL_API_TOKEN", "t"),
        ("NOETL_INTERNAL_API_TOKEN_FILE", "/run/t"),
        ("NATS_URL", "nats://x"),
        ("NATS_PASSWORD", "p"),
        ("NOETL_SERVER_URL", "http://server"),
        ("NOETL_TLS_CLIENT_CERT", "/c"),
        ("NOETL_TLS_CLIENT_KEY", "/k"),
        (
            "NOETL_KEYCHAIN_ENV_VARS",
            "OPENAI_KEY, DB_PASS\tSLACK_TOKEN",
        ),
        ("OPENAI_KEY", "o"),
        ("DB_PASS", "d"),
        ("SLACK_TOKEN", "s"),
    ];

    #[test]
    fn default_mode_strips_hard_deny_and_keeps_rest() {
        let mut pairs = SECRETS.to_vec();
        pairs.extend([("PATH", "/bin"), ("FOO", "bar")]);
        let kept = run(&pairs);
        assert_eq!(kept, vec!["PATH", "FOO"]);
    }

    #[test]
    fn explicit_inherit_mode_spellings() {
        for mode in [
            "",
            "  ",
            "inherit-minus-deny",
            " Inherit_Minus_Deny ",
            "INHERIT-MINUS-DENY",
        ] {
            let kept = run(&[(MODE_VAR, mode), ("FOO", "1"), ("NATS_URL", "x")]);
            assert_eq!(kept, vec!["FOO"], "mode {mode:?}");
        }
    }

    #[test]
    fn allowlist_strips_non_baseline_and_keeps_baseline_and_passthrough() {
        let pairs = [
            (MODE_VAR, "allowlist"),
            (PASSTHROUGH_VAR, "MY_TOOL_HOME, VIRTUAL_ENV"),
            ("AWS_SECRET_ACCESS_KEY", "a"),
            ("GOOGLE_APPLICATION_CREDENTIALS", "/g.json"),
            ("CUSTOM_SECRET", "c"),
            ("PATH", "/bin"),
            ("HOME", "/root"),
            ("LC_ALL", "C"),
            ("XDG_CONFIG_HOME", "/x"),
            ("https_proxy", "http://p"),
            ("SSL_CERT_FILE", "/ca"),
            ("MY_TOOL_HOME", "/t"),
            ("VIRTUAL_ENV", "/venv"),
        ];
        let kept = run(&pairs);
        assert_eq!(
            kept,
            vec![
                "PATH",
                "HOME",
                "LC_ALL",
                "XDG_CONFIG_HOME",
                "https_proxy",
                "SSL_CERT_FILE",
                "MY_TOOL_HOME",
                "VIRTUAL_ENV"
            ]
        );
    }

    #[test]
    fn virtual_env_not_in_baseline() {
        let kept = run(&[(MODE_VAR, "allowlist"), ("VIRTUAL_ENV", "/v")]);
        assert!(kept.is_empty(), "{kept:?}");
    }

    #[test]
    fn hard_deny_beats_passthrough() {
        let mut pairs = SECRETS.to_vec();
        pairs.extend([
            (MODE_VAR, "allowlist"),
            (
                PASSTHROUGH_VAR,
                "NATS_URL,NOETL_INTERNAL_API_TOKEN,NOETL_SERVER_URL,NOETL_TLS_CLIENT_CERT,\
                 NOETL_KEYCHAIN_ENV_VARS,OPENAI_KEY,DB_PASS,SLACK_TOKEN,\
                 NOETL_SUBPROCESS_ENV_MODE,NOETL_SUBPROCESS_ENV_PASSTHROUGH,PATH",
            ),
            ("PATH", "/bin"),
        ]);
        assert_eq!(run(&pairs), vec!["PATH"]);
    }

    #[test]
    fn deny_is_case_insensitive() {
        let kept = run(&[
            ("nats_url", "x"),
            ("Nats_Password", "x"),
            ("noetl_internal_api_token", "x"),
            ("noetl_server_url", "x"),
            ("Noetl_Tls_Client_Key", "x"),
            ("NOETL_KEYCHAIN_ENV_VARS", "my_secret"),
            ("MY_SECRET", "x"),
            ("noetl_subprocess_env_mode", "inherit-minus-deny"),
            ("FOO", "1"),
        ]);
        assert_eq!(kept, vec!["FOO"]);
    }

    #[test]
    fn empty_and_whitespace_list_entries_are_ignored() {
        assert_eq!(parse_name_list(" , ,A,, \n B\t,C , "), vec!["A", "B", "C"]);
        assert!(parse_name_list("").is_empty());
        assert!(parse_name_list(" ,\t, \n").is_empty());

        // An all-empty keychain list denies nothing but itself.
        let kept = run(&[(KEYCHAIN_LIST_VAR, " , , "), ("FOO", "1"), ("", "x")]);
        assert_eq!(kept, vec!["FOO", ""]);

        // Empty passthrough entries admit nothing extra.
        let kept = run(&[
            (MODE_VAR, "allowlist"),
            (PASSTHROUGH_VAR, " ,, \t"),
            ("FOO", "1"),
            ("PATH", "/bin"),
        ]);
        assert_eq!(kept, vec!["PATH"]);
    }

    #[test]
    fn unknown_mode_fails_closed_to_allowlist() {
        for mode in ["inherit", "off", "none", "allow-list", "garbage"] {
            let cfg = config(&[(MODE_VAR, mode)]);
            assert_eq!(cfg.mode, SubprocessEnvMode::Allowlist, "mode {mode:?}");
            let kept = run(&[(MODE_VAR, mode), ("CUSTOM_SECRET", "c"), ("PATH", "/b")]);
            assert_eq!(kept, vec!["PATH"], "mode {mode:?}");
        }
    }

    #[test]
    fn unknown_mode_fails_closed_on_every_call() {
        // The warning is logged once per process, but the fallback must
        // apply every time.
        for _ in 0..3 {
            assert_eq!(
                config(&[(MODE_VAR, "allow_list")]).mode,
                SubprocessEnvMode::Allowlist
            );
        }
        assert!(UNKNOWN_MODE_WARNED.load(Ordering::Relaxed));
    }

    #[test]
    fn allowlist_baseline_includes_windows_and_all_proxy() {
        let names = [
            "ALL_PROXY",
            "all_proxy",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
            "PROGRAMDATA",
            "SYSTEMDRIVE",
            "PROGRAMFILES",
            "USERNAME",
            "HOMEDRIVE",
            "HOMEPATH",
            "NUMBER_OF_PROCESSORS",
        ];
        let mut pairs: Vec<(&str, &str)> = names.iter().map(|n| (*n, "v")).collect();
        pairs.push((MODE_VAR, "allowlist"));
        pairs.push(("CUSTOM_SECRET", "c"));
        assert_eq!(run(&pairs), names.to_vec());
    }

    #[test]
    fn control_vars_never_reach_child() {
        for mode in ["inherit-minus-deny", "allowlist"] {
            let kept = run(&[(MODE_VAR, mode), (PASSTHROUGH_VAR, "FOO"), ("FOO", "1")]);
            assert_eq!(kept, vec!["FOO"], "mode {mode}");
        }
    }

    #[test]
    fn values_are_preserved() {
        let out = filter_env(env(&[("FOO", "a=b c")]), &SubprocessEnvConfig::default());
        assert_eq!(out, env(&[("FOO", "a=b c")]));
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_names_and_values_do_not_panic() {
        use std::os::unix::ffi::OsStringExt;
        let bad = |b: &[u8]| OsString::from_vec(b.to_vec());
        let parent = vec![
            (bad(b"NATS_\xff"), bad(b"x")),
            (bad(b"FOO_\xfe"), bad(b"\xff\xfe")),
            (OsString::from("BAR"), bad(b"\xc3\x28")),
            (bad(b"LC_\xff"), OsString::from("C")),
        ];
        let keychain = SubprocessEnvConfig {
            keychain_names: vec!["\u{fffd}".into()],
            ..Default::default()
        };
        let inherit = filter_env(parent.clone(), &keychain);
        assert_eq!(
            inherit,
            vec![
                (bad(b"FOO_\xfe"), bad(b"\xff\xfe")),
                (OsString::from("BAR"), bad(b"\xc3\x28")),
                (bad(b"LC_\xff"), OsString::from("C")),
            ]
        );
        let allow = SubprocessEnvConfig {
            mode: SubprocessEnvMode::Allowlist,
            ..Default::default()
        };
        // Non-UTF-8 names are never admitted by the allowlist.
        assert!(filter_env(parent, &allow).is_empty());

        // A non-UTF-8 control value does not panic either.
        let cfg = SubprocessEnvConfig::from_lookup(|n| {
            (n == MODE_VAR || n == KEYCHAIN_LIST_VAR).then(|| bad(b"\xffallowlist"))
        });
        assert_eq!(cfg.mode, SubprocessEnvMode::Allowlist);
    }

    /// End to end: a real child spawned with the helper applied cannot see a
    /// denied parent variable, still sees an ordinary one, and the step env
    /// applied last overrides both.
    #[cfg(unix)]
    #[tokio::test]
    async fn real_child_does_not_inherit_denied_vars() {
        if !ambient_mode_is_default() {
            return;
        }
        let tok = "NOETL_INTERNAL_API_TOKEN_F6_SUBPROC_TEST";
        let nats = "NATS_F6_SUBPROC_TEST";
        let plain = "F6_SUBPROC_PLAIN_TEST";
        let output = {
            let _guard = TEST_ENV_LOCK.lock().await;
            std::env::set_var(tok, "secret-token");
            std::env::set_var(nats, "nats://secret");
            std::env::set_var(plain, "visible");
            let mut cmd = tokio::process::Command::new("/bin/sh");
            cmd.arg("-c")
                .arg(format!(
                    "printf '%s|%s|%s' \"${{{tok}:-unset}}\" \"${{{nats}:-unset}}\" \"${{{plain}:-unset}}\""
                ))
                .env_clear()
                .envs(filtered_process_env());
            let out = cmd.output().await.unwrap();
            std::env::remove_var(tok);
            std::env::remove_var(nats);
            std::env::remove_var(plain);
            out
        };
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "unset|unset|visible"
        );
    }
}
