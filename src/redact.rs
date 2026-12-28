//! Redaction helpers for URLs and HTTP client errors (noetl#84, finding F5).
//!
//! `reqwest::Error`'s `Display` appends ` for url (<full url>)`, so a bare
//! `e.to_string()` copies query strings (`?token=...`), userinfo
//! (`user:pass@`) and fragments into step errors, the event table and logs.
//! Format reqwest errors with [`reqwest_error`], and run URLs you print
//! yourself through [`redact_url`].
//!
//! Both helpers fail closed: when in doubt they drop text rather than keep it.
//! [`redact_url`] is deliberately not URL-aware (earlier heuristic versions
//! leaked through scheme detection, authority boundaries and list
//! separators), which has these accepted consequences:
//!
//! * `@` in a URL path is treated as userinfo:
//!   `https://h/users/me@example.com/x` -> `https://REDACTED@example.com/x`,
//!   `gs://bucket/obj@v2.py` -> `gs://REDACTED@v2.py`;
//! * any `@` in prose is redacted back to the start of its whitespace-delimited
//!   token, or to the first `//` before it;
//! * the first `?` / `#` (or `%3F` / `%23`) left after userinfo redaction
//!   redacts the rest of the string, including any later prose and URLs;
//! * when the span the userinfo rule replaces contains such a marker, the
//!   `@` may be in a query or fragment rather than in userinfo (or the marker
//!   may be inside a password), so everything from the start of that span to
//!   the end of the string is dropped, host and path included:
//!   `https://h/p?email=a@b&token=x` -> `https://REDACTED@REDACTED`,
//!   `https://u:p%3Fq@host/path` -> `https://REDACTED@REDACTED`;
//! * comma-separated server lists with credentials on a later entry lose the
//!   earlier hosts: `nats://a:4222,nats://u:p@b:4222` -> `nats://REDACTED@b:4222`,
//!   `u:p@a:4222,u:p@b:4222` -> `REDACTED@b:4222`.

/// Placeholder written in place of a redacted secret.
pub const REDACTED: &str = "REDACTED";

/// A credential value held in memory.  `Debug` prints `***`; there is
/// deliberately no `Display` and no `Serialize`.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Secret(String);

impl Secret {
    pub(crate) fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value itself, for building a request.
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("***")
    }
}

/// Render a `reqwest::Error` the way `Display` does, but with the embedded
/// URL passed through [`redact_url`]. Scheme, host, port and path stay, so
/// the message is still useful for debugging.
///
/// Fails closed: if the error carries a URL but its `Display` text does not
/// contain that URL verbatim (a future reqwest formatting change), the URL
/// part of the text is dropped instead of being passed through.
pub fn reqwest_error(e: &reqwest::Error) -> String {
    let text = e.to_string();
    match e.url() {
        Some(url) => redact_error_text(&text, url.as_str(), || reqwest_kind(e)),
        None => text,
    }
}

/// [`reqwest_error`] with no URL at all: not even the redacted scheme, host
/// or path.  For callers whose request URL itself is sensitive (a templated
/// endpoint path, resource names).
pub fn reqwest_error_without_url(e: reqwest::Error) -> String {
    let text = reqwest_error(&e);
    let text = match text.find(" for url (") {
        Some(i) => text[..i].to_string(),
        None => text,
    };
    // Fail closed: if any part of the URL survived, use the kind alone.
    match e.url() {
        Some(url)
            if text.contains(url.as_str())
                || url
                    .host_str()
                    .is_some_and(|h| !h.is_empty() && text.contains(h))
                || (url.path().len() > 1 && text.contains(url.path())) =>
        {
            reqwest_kind(&e)
        }
        _ => text,
    }
}

/// Core of [`reqwest_error`], separated so the fail-closed branches are
/// testable without forging a `reqwest::Error`.
fn redact_error_text(text: &str, raw_url: &str, kind: impl FnOnce() -> String) -> String {
    let shown = redact_url(raw_url);
    // Known layout: `<head> for url (<raw_url>)` at the very end. Anything
    // else (URL elsewhere, rendered differently, or no suffix) takes the
    // fail-closed branch: keep only what precedes reqwest's URL suffix, or
    // fall back to a description built from the error kind alone.
    let suffix = format!(" for url ({raw_url})");
    let head = match text.strip_suffix(suffix.as_str()) {
        Some(head) if !raw_url.is_empty() => head.to_string(),
        _ => match text.find(" for url (") {
            Some(i) => text[..i].to_string(),
            None => kind(),
        },
    };
    // The head is reqwest's kind description; scrub it anyway so a raw URL
    // (or any other URL) can never be re-emitted from it.
    let head = if raw_url.is_empty() {
        head
    } else {
        head.replace(raw_url, &shown)
    };
    format!("{} for url ({shown})", redact_url(&head))
}

/// URL-free description of a reqwest error, used when the `Display` text
/// cannot be trusted to be redactable.
fn reqwest_kind(e: &reqwest::Error) -> String {
    if let Some(status) = e.status() {
        return format!("HTTP status {status}");
    }
    let kind = if e.is_timeout() {
        "operation timed out"
    } else if e.is_connect() {
        "error sending request (connect)"
    } else if e.is_redirect() {
        "error following redirect"
    } else if e.is_decode() {
        "error decoding response body"
    } else if e.is_body() {
        "request or response body error"
    } else if e.is_request() {
        "error sending request"
    } else if e.is_builder() {
        "builder error"
    } else {
        "HTTP client error"
    };
    kind.to_string()
}

/// Redact the secret-bearing parts of every URL in a string (fail closed;
/// see the module docs for the accepted consequences).
///
/// 1. Userinfo: in each whitespace-delimited token of the whole input,
///    everything from just after the first `//` that precedes the token's
///    last `@` (or from the token start if there is none) through that `@`
///    becomes `REDACTED@`. If that span contains a tail marker (see 2.),
///    the `@` may belong to a query or fragment, so the token is cut there
///    instead: the output ends with `REDACTED@REDACTED` and the rest of the
///    input (the text after the `@` and all later tokens) is dropped.
/// 2. Tail: in the result, from the first `?`, `#`, `%3F`/`%3f` or `%23`
///    the rest becomes that marker plus `REDACTED` (an empty
///    query/fragment, as in `https://h/p?`, is kept as is).
///
/// Invariants: no input text after the first `?`/`#` (raw or
/// percent-encoded) survives, and no text between a token's last `@` and
/// the first `//` before it survives. Running userinfo first means a
/// (percent-encoded) marker inside userinfo cannot shield the rest of the
/// password; cutting on a marker inside the userinfo span means an `@` in a
/// query or fragment cannot swallow the marker and expose the query.
///
/// Input containing none of `@`, `?`, `#`, `%3F`, `%23` is returned
/// byte-for-byte.
pub fn redact_url(s: &str) -> String {
    // Userinfo first, over the whole input, so a marker inside userinfo
    // (`user:p%3Fss@h`) cannot cut the token before its `@` is seen. The
    // replacement text holds no marker, and `REDACTED@` never follows a `%`.
    let mut out = String::with_capacity(s.len());
    // Each piece is one token plus its trailing whitespace char (if any).
    for piece in s.split_inclusive(char::is_whitespace) {
        let token = piece.trim_end_matches(char::is_whitespace);
        match token.rfind('@') {
            Some(at) => {
                let start = token[..at].find("//").map_or(0, |i| i + 2);
                out.push_str(&token[..start]);
                out.push_str(REDACTED);
                if find_marker(&token[start..=at]).is_some() {
                    // The `@` may sit in a query/fragment (or the marker in a
                    // password): drop everything after it, fail closed.
                    out.push('@');
                    out.push_str(REDACTED);
                    break;
                }
                out.push_str(&piece[at..]);
            }
            None => out.push_str(piece),
        }
    }
    if let Some((i, len)) = find_marker(&out) {
        if i + len < out.len() {
            out.truncate(i + len);
            out.push_str(REDACTED);
        }
    }
    out
}

/// Response header names whose values carry credentials or session state
/// (noetl/tools finding F17).  Matched after [`normalize_header_name`]
/// (ASCII lower-case, `_` -> `-`); see [`is_sensitive_response_header`],
/// which also applies [`SENSITIVE_RESPONSE_HEADER_SUFFIXES`].
pub const SENSITIVE_RESPONSE_HEADERS: &[&str] = &[
    "set-cookie",
    "set-cookie2",
    "cookie",
    "authorization",
    "proxy-authorization",
    "www-authenticate",
    "proxy-authenticate",
    "authentication-info",
    "proxy-authentication-info",
    "x-auth-token",
    "x-access-token",
    "x-refresh-token",
    "x-session-token",
    "x-csrf-token",
    "x-xsrf-token",
    "x-api-key",
    "apikey",
    "x-apikey",
    "x-amz-security-token",
    "x-goog-upload-url",
    "mcp-session-id",
    "session-id",
    "sessionid",
    "x-session-id",
    "x-sessionid",
];

/// Any response header whose normalised name ends in one of these, with at
/// least one character before the suffix, is sensitive too, e.g.
/// `x-goog-iam-authorization-token`, `x-client-secret`, `x_auth_token`,
/// `x-upstream-session-id`, `foo_session_id`, `x-amzn-remapped-authorization`,
/// `x-forwarded-authorization`.
pub const SENSITIVE_RESPONSE_HEADER_SUFFIXES: &[&str] = &[
    "-token",
    "-secret",
    "-password",
    "-api-key",
    "-session-id",
    "-authorization",
];

/// ASCII lower-case a header name and turn `_` into `-`, so `X_Auth_Token`
/// and `x-auth-token` are the same name for the sensitivity check.
pub fn normalize_header_name(name: &str) -> String {
    name.bytes()
        .map(|b| match b {
            b'_' => '-',
            b => b.to_ascii_lowercase() as char,
        })
        .collect()
}

/// Whether an HTTP response header's value must not be persisted: after
/// [`normalize_header_name`], an exact match against
/// [`SENSITIVE_RESPONSE_HEADERS`], or a name that ends in one of
/// [`SENSITIVE_RESPONSE_HEADER_SUFFIXES`] and is longer than the suffix.
pub fn is_sensitive_response_header(name: &str) -> bool {
    let name = normalize_header_name(name);
    SENSITIVE_RESPONSE_HEADERS.contains(&name.as_str())
        || SENSITIVE_RESPONSE_HEADER_SUFFIXES
            .iter()
            .any(|suffix| name.len() > suffix.len() && name.ends_with(suffix))
}

/// Collect response headers into a name -> value map that is safe to store
/// in step data and the event table.
///
/// * Every header name is kept (lower-case, as `HeaderMap` stores it).
/// * A header listed in `expose` (compared after [`normalize_header_name`],
///   so case-insensitive with `_` treated as `-`; surrounding whitespace
///   ignored) keeps its raw value, even if it is sensitive.  This is the
///   per-step opt-in (`expose_response_headers` in the http tool config).
///   If it is sent several times, every value is kept, in order, joined
///   with `"\n"` (not `", "`: a `Set-Cookie` value can itself contain
///   commas, e.g. in `Expires=`).
/// * Otherwise, sensitive headers ([`is_sensitive_response_header`]) map to
///   [`REDACTED`]; no part of any of their values is kept, and a repeated
///   one is a single [`REDACTED`].
/// * Otherwise the value is kept as is; a repeated header is one entry
///   holding its last value (the behaviour before F17).
/// * URL-bearing headers (`Location`, `Content-Location`, `Link`, ...) are
///   not sensitive by name and pass through unmodified.
/// * `HeaderValue::to_str` accepts only visible ASCII and tab, so a value
///   containing any other byte (including valid non-ASCII UTF-8) becomes an
///   empty string, unless the header is redacted.
pub fn redact_response_headers(
    headers: &reqwest::header::HeaderMap,
    expose: &[String],
) -> std::collections::HashMap<String, String> {
    let expose: Vec<String> = expose
        .iter()
        .map(|e| normalize_header_name(e.trim()))
        .collect();
    let mut out = std::collections::HashMap::with_capacity(headers.keys_len());
    for (name, value) in headers {
        let name = name.as_str();
        let raw = || value.to_str().unwrap_or("").to_string();
        if expose.contains(&normalize_header_name(name)) {
            // Exposed: keep every value of a repeated header.
            out.entry(name.to_string())
                .and_modify(|v: &mut String| {
                    v.push('\n');
                    v.push_str(&raw());
                })
                .or_insert_with(raw);
        } else if is_sensitive_response_header(name) {
            out.insert(name.to_string(), REDACTED.to_string());
        } else {
            // Repeated header: the last value wins.
            out.insert(name.to_string(), raw());
        }
    }
    out
}

/// Position and length of the first `?`, `#`, `%3F`/`%3f` or `%23` in `s`.
fn find_marker(s: &str) -> Option<(usize, usize)> {
    let bytes = s.as_bytes();
    (0..bytes.len()).find_map(|i| match bytes[i] {
        b'?' | b'#' => Some((i, 1)),
        b'%' if matches!(bytes.get(i + 1..i + 3), Some(b"3F" | b"3f" | b"23")) => Some((i, 3)),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Marker for secrets embedded in URLs (userinfo, query, fragment).
    const URL_SECRET: &str = "URLSECRET";
    /// Marker for bearer-style tokens.
    const BEARER_SECRET: &str = "BEARERSECRET";

    fn check(raw: &str, want: &str) {
        let out = redact_url(raw);
        assert!(
            !out.contains(URL_SECRET) && !out.contains(BEARER_SECRET),
            "{raw:?} -> {out:?}"
        );
        assert_eq!(out, want, "input {raw:?}");
    }

    #[test]
    fn query_and_fragment() {
        check("?URLSECRET", "?REDACTED");
        check(
            "https://api.example.com:8443/v1/items?token=BEARERSECRET&page=2",
            "https://api.example.com:8443/v1/items?REDACTED",
        );
        check("https://h/p#URLSECRET", "https://h/p#REDACTED");
        check("https://h/p?t=URLSECRET#URLSECRET", "https://h/p?REDACTED");
        // Percent-encoded keys are not decoded, just dropped.
        check("https://h/p?%55RLSECRET%3D=1", "https://h/p?REDACTED");
    }

    #[test]
    fn empty_query_or_fragment_kept() {
        for raw in ["https://h/p?", "https://h/p#", "https://h/o/x%3F"] {
            assert_eq!(redact_url(raw), raw);
        }
    }

    #[test]
    fn percent_encoded_markers() {
        check(
            "https://host%3Ftoken%3DURLSECRET",
            "https://host%3FREDACTED",
        );
        check("//host%23URLSECRET", "//host%23REDACTED");
        check("host%3Ftoken=URLSECRET", "host%3FREDACTED");
        check(
            "https://h/o/x%3ftoken=URLSECRET",
            "https://h/o/x%3fREDACTED",
        );
    }

    #[test]
    fn first_marker_drops_everything_after() {
        check(
            "https://h/cb?next=a https://u:URLSECRET@hooks.example/B0/URLSECRET",
            "https://h/cb?REDACTED",
        );
        // `?` inside a password: indistinguishable from an `@` in a query,
        // so the rest of the string is dropped (host included).
        check("https://user:p?ssURLSECRET@h", "https://REDACTED@REDACTED");
        check("https://h/p?t=URLSECRET", "https://h/p?REDACTED");
    }

    #[test]
    fn encoded_marker_inside_userinfo() {
        // Fails closed: host and path are dropped with the password.
        check(
            "https://user:URLSECRET%3Frest@host/path",
            "https://REDACTED@REDACTED",
        );
        check(
            "https://user:URLSECRET%23rest@host/p?t=URLSECRET",
            "https://REDACTED@REDACTED",
        );
        check(
            "https://user:URLSECRET%3frest@host/p#URLSECRET",
            "https://REDACTED@REDACTED",
        );
    }

    #[test]
    fn at_in_query_or_fragment() {
        for raw in [
            "https://h/p?email=a@b&token=URLSECRET",
            "https://api/x?email=alice@example.com&api_key=URLSECRET",
            "https://h/cb?next=//evil@x&token=URLSECRET",
            "https://h/p#a@b&access_token=URLSECRET",
            "https://h/p#x=@URLSECRET",
        ] {
            let out = redact_url(raw);
            for leak in [URL_SECRET, "a@b", "alice", "example.com", "email", "evil"] {
                assert!(!out.contains(leak), "{raw:?} -> {out:?} leaks {leak:?}");
            }
            assert_eq!(out, "https://REDACTED@REDACTED", "input {raw:?}");
        }
        // Later tokens are dropped too.
        check(
            "see https://h/p?e=a@b&t=URLSECRET and https://h2/x?t=URLSECRET",
            "see https://REDACTED@REDACTED",
        );
        // Real userinfo plus an `@` in the query.
        check(
            "https://u:URLSECRET@h/p?e=a@b&t=URLSECRET",
            "https://REDACTED@REDACTED",
        );
    }

    #[test]
    fn double_slash_after_userinfo() {
        check("https://u:URLSECRET@h/a//b", "https://REDACTED@h/a//b");
        check(
            "http://u:URLSECRET@proxy/http://target",
            "http://REDACTED@proxy/http://target",
        );
        check(
            "nats://u:URLSECRET@a:4222,nats://b:4222",
            "nats://REDACTED@a:4222,nats://b:4222",
        );
    }

    #[test]
    fn userinfo() {
        check(
            "https://user:URLSECRET@api.example.com:8443/v1",
            "https://REDACTED@api.example.com:8443/v1",
        );
        check("user:URLSECRET@nats:4222", "REDACTED@nats:4222");
        check("//user:URLSECRET@host/p", "//REDACTED@host/p");
        check("1://user:URLSECRET@host", "1://REDACTED@host");
    }

    #[test]
    fn userinfo_with_separators_slash_and_at() {
        check("https://URLSECRET,rest@host/x", "https://REDACTED@host/x");
        check("https://user:p@URLSECRET@h/x", "https://REDACTED@h/x");
        check(
            "nats://user:ab/cdURLSECRET@h:4222",
            "nats://REDACTED@h:4222",
        );
        check("https://h,//user:URLSECRET@b", "https://REDACTED@b");
    }

    #[test]
    fn server_lists() {
        // Credentials on a later entry: fails closed (earlier hosts dropped).
        check(
            "nats://a:4222,nats://u:URLSECRET@b:4222",
            "nats://REDACTED@b:4222",
        );
        // Merged scheme-less list: fails closed (first host is dropped too).
        check("u:URLSECRET@a:4222,u:URLSECRET@b:4222", "REDACTED@b:4222");
    }

    #[test]
    fn prose_and_at_in_path() {
        check(
            "connect to http://u:URLSECRET@127.0.0.1:9: refused  by //v:URLSECRET@h2/y",
            "connect to http://REDACTED@127.0.0.1:9: refused  by //REDACTED@h2/y",
        );
        check(
            "https://h/users/me@example.com/x",
            "https://REDACTED@example.com/x",
        );
        check("gs://bucket/obj@v2.py", "gs://REDACTED@v2.py");
    }

    #[test]
    fn clean_input_is_byte_identical() {
        for clean in [
            "http://noetl.svc:8082/api/execute",
            "  https://host \t\n",
            "http://[::1]:8080/x",
            "nats://a:4222,nats://b:4222",
            "https://h/a%2Fb%20c",
            "see https://h/a//b and b://c",
            "HTTP status client error (404 Not Found)",
            "",
        ] {
            assert_eq!(redact_url(clean), clean, "input {clean:?}");
        }
    }

    /// A real connection error to a closed local port: reqwest's Display
    /// carries the full URL, ours must not carry its secrets.
    #[tokio::test]
    async fn reqwest_error_redacts_url_secrets() {
        let url = "http://user:URLSECRET@127.0.0.1:9/path?token=URLSECRET";
        let err = reqwest::Client::new()
            .get(url)
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await
            .expect_err("port 9 must refuse the connection");
        assert!(
            err.to_string().contains(URL_SECRET),
            "precondition: raw Display leaks"
        );

        let msg = reqwest_error(&err);
        assert!(!msg.contains(URL_SECRET), "{msg}");
        assert!(msg.contains("127.0.0.1:9/path?REDACTED"), "{msg}");

        let tool_err: crate::ToolError = err.into();
        assert!(!tool_err.to_string().contains(URL_SECRET));
    }

    /// A percent-encoded `?` in the password, as reqwest prints it, must not
    /// shield the rest of the password. reqwest moves userinfo of the request
    /// URL into a Basic auth header, but URLs it did not strip (e.g. a
    /// redirect target) keep it; `with_url` attaches such a URL.
    #[tokio::test]
    async fn reqwest_error_redacts_encoded_marker_in_userinfo() {
        let url = "http://u:ab%3FURLSECRET@127.0.0.1:9/";
        let err = reqwest::Client::new()
            .get(url)
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await
            .expect_err("port 9 must refuse the connection")
            .with_url(reqwest::Url::parse(url).expect("valid URL"));
        assert!(
            err.to_string().contains(URL_SECRET),
            "precondition: raw Display leaks: {err}"
        );

        let msg = reqwest_error(&err);
        assert!(!msg.contains(URL_SECRET), "{msg}");
        assert!(msg.contains("for url (http://REDACTED@REDACTED)"), "{msg}");

        let tool_err: crate::ToolError = err.into();
        assert!(!tool_err.to_string().contains(URL_SECRET), "{tool_err}");
    }

    /// An unencoded `@` in the query must not swallow the `?` and expose
    /// the rest of the query.
    #[tokio::test]
    async fn reqwest_error_redacts_query_with_at() {
        let url = "http://127.0.0.1:9/p?e=a@b&token=URLSECRET";
        let err = reqwest::Client::new()
            .get(url)
            .timeout(std::time::Duration::from_secs(5))
            .send()
            .await
            .expect_err("port 9 must refuse the connection")
            .with_url(reqwest::Url::parse(url).expect("valid URL"));
        assert!(
            err.to_string().contains(URL_SECRET),
            "precondition: raw Display leaks: {err}"
        );

        let msg = reqwest_error(&err);
        assert!(!msg.contains(URL_SECRET), "{msg}");
        assert!(!msg.contains("a@b"), "{msg}");
        assert!(msg.contains("for url (http://REDACTED@REDACTED)"), "{msg}");

        let tool_err: crate::ToolError = err.into();
        let tool_msg = tool_err.to_string();
        assert!(!tool_msg.contains(URL_SECRET), "{tool_msg}");
        assert!(!tool_msg.contains("a@b"), "{tool_msg}");
    }

    /// Builder errors (an unparseable URL) carry no URL and pass through.
    #[test]
    fn reqwest_error_without_url_is_unchanged() {
        let err = reqwest::Client::new()
            .get("http://[::1")
            .build()
            .expect_err("invalid URL");
        assert_eq!(reqwest_error(&err), err.to_string());
    }

    #[test]
    fn redact_error_text_fails_closed() {
        let raw = "http://u:URLSECRET@h/p?t=URLSECRET";
        let want = "error sending request for url (http://REDACTED@h/p?REDACTED)";
        // Normal layout: URL replaced in place.
        let text = format!("error sending request for url ({raw})");
        assert_eq!(redact_error_text(&text, raw, || unreachable!()), want);
        // URL rendered differently (e.g. percent-decoded): suffix dropped.
        let encoded = "http://u:URL%53ECRET@h/p?t=URL%53ECRET";
        let odd = "error sending request for url (http://u:URLSECRET@h/p?t=URLSECRET)";
        assert_eq!(redact_error_text(odd, encoded, || unreachable!()), want);
        // No recognisable suffix: only the kind description survives.
        let kind = || "error sending request".to_string();
        assert_eq!(redact_error_text("boom: u:URLSECRET@h", raw, kind), want);
        // Raw URL repeated in the head of a well-formed message.
        let text = format!("boom {raw} for url ({raw})");
        let out = redact_error_text(&text, raw, || unreachable!());
        assert!(!out.contains(URL_SECRET), "{out}");
    }

    // --- response header redaction (F17) ---------------------------------

    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

    fn header_map(pairs: &[(&str, &[u8])]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_bytes(value).unwrap(),
            );
        }
        map
    }

    fn no_expose() -> Vec<String> {
        Vec::new()
    }

    #[test]
    fn sensitive_response_header_names_match_case_insensitively() {
        for name in SENSITIVE_RESPONSE_HEADERS {
            assert!(is_sensitive_response_header(name), "{name}");
            assert!(
                is_sensitive_response_header(&name.to_ascii_uppercase()),
                "{name}"
            );
        }
        for name in [
            "Set-Cookie",
            "SET-COOKIE2",
            "Cookie",
            "Authorization",
            "Proxy-Authorization",
            "Www-Authenticate",
            "Proxy-Authenticate",
            "Authentication-Info",
            "Proxy-Authentication-Info",
            "X-Auth-Token",
            "X-Access-Token",
            "X-Refresh-Token",
            "X-Session-Token",
            "X-CSRF-Token",
            "X-Xsrf-Token",
            "X-API-Key",
            "X-Amz-Security-Token",
            "X-Goog-Upload-URL",
        ] {
            assert!(is_sensitive_response_header(name), "{name}");
        }
    }

    #[test]
    fn session_id_and_apikey_names_are_sensitive() {
        for name in [
            "mcp-session-id",
            "Mcp-Session-Id",
            "session-id",
            "Session-ID",
            "sessionid",
            "SessionId",
            "x-session-id",
            "X-Session-Id",
            "x-sessionid",
            "X-SessionId",
            "x_sessionid",
            "apikey",
            "ApiKey",
            "x-apikey",
            "X-APIKEY",
        ] {
            assert!(is_sensitive_response_header(name), "{name}");
        }
    }

    #[test]
    fn underscore_names_are_normalised() {
        assert_eq!(normalize_header_name("X_Auth_Token"), "x-auth-token");
        for name in [
            "x_auth_token",
            "X_AUTH_TOKEN",
            "x_api_key",
            "x_csrf_token",
            "set_cookie",
            "mcp_session_id",
            "session_id",
            "x_session_id",
            "x_apikey",
            "x_client_secret",
            "x_db_password",
            "x_partner_api_key",
            "x-mixed_token",
        ] {
            assert!(is_sensitive_response_header(name), "{name}");
        }
    }

    #[test]
    fn sensitive_response_header_suffix_rule() {
        for name in [
            "x-goog-iam-authorization-token",
            "X-Custom-Token",
            "x-next-page-token",
            "x-client-secret",
            "X-Webhook-SECRET",
            "x-db-password",
            "X-Admin-Password",
            "x-partner-api-key",
            "X-Service-API-KEY",
            "x-upstream-session-id",
            "X-Upstream-Session-Id",
            "foo_session_id",
            "a-session-id",
            "x-amzn-Remapped-Authorization",
            "X-Forwarded-Authorization",
            "x_forwarded_authorization",
            "a-authorization",
        ] {
            assert!(is_sensitive_response_header(name), "{name}");
        }
    }

    #[test]
    fn ordinary_response_headers_are_not_sensitive() {
        for name in [
            "content-type",
            "Content-Length",
            "x-request-id",
            "location",
            "content-location",
            "link",
            "refresh",
            "operation-location",
            "azure-asyncoperation",
            "cookie-policy",
            "set-cookies",
            "x-auth",
            "x-tokens",
            "x-token-count",
            "token",
            "x-secrets",
            "x-password-policy",
            "x-api-keys",
            "api-key-id",
            "authorization-hint",
            // Bare suffixes need a prefix.
            "-token",
            "_token",
            "-session-id",
            "_session_id",
            "-authorization",
            "_authorization",
            // -authorization near-misses.
            "x-authorization-hint",
            "x-authorizations",
            "x-authorization-id",
            "x-forwarded-authorization-status",
            "xauthorization",
            // x-sessionid near-misses.
            "x-sessionids",
            "x-sessionid-hint",
            // session-id / apikey near-misses.
            "x-session-ids",
            "x-session-idle",
            "session-id-hint",
            "x-sessionid-count",
            "sessionids",
            "x-session",
            "session",
            "x-session-identifier",
            "apikeys",
            "x-apikey-id",
            "apikey-hint",
            "x_api_keys",
            "x_token_count",
            "",
        ] {
            assert!(!is_sensitive_response_header(name), "{name}");
        }
    }

    #[test]
    fn redact_response_headers_masks_every_sensitive_header() {
        let names: Vec<&str> = SENSITIVE_RESPONSE_HEADERS
            .iter()
            .copied()
            .chain([
                "x-custom-token",
                "x-client-secret",
                "x-db-password",
                "x-partner-api-key",
                "x-upstream-session-id",
                "x_auth_token",
                "foo_session_id",
            ])
            .collect();
        let pairs: Vec<(&str, &[u8])> = names
            .iter()
            .map(|n| (*n, b"HDRSECRET".as_slice()))
            .collect();
        let out = redact_response_headers(&header_map(&pairs), &no_expose());
        assert_eq!(out.len(), names.len());
        for name in &names {
            assert_eq!(out.get(*name).map(String::as_str), Some(REDACTED), "{name}");
        }
        assert!(!format!("{out:?}").contains("HDRSECRET"));
    }

    #[test]
    fn redact_response_headers_preserves_ordinary_headers() {
        let out = redact_response_headers(
            &header_map(&[
                ("Content-Type", b"application/json; charset=utf-8"),
                ("X-Request-Id", b"req-123"),
                ("set-cookies", b"not-a-cookie"),
                ("x-auth", b"visible"),
            ]),
            &no_expose(),
        );
        assert_eq!(out.len(), 4);
        assert_eq!(
            out.get("content-type").map(String::as_str),
            Some("application/json; charset=utf-8")
        );
        assert_eq!(out.get("x-request-id").map(String::as_str), Some("req-123"));
        assert_eq!(
            out.get("set-cookies").map(String::as_str),
            Some("not-a-cookie")
        );
        assert_eq!(out.get("x-auth").map(String::as_str), Some("visible"));
    }

    #[test]
    fn redact_response_headers_repeated_ordinary_header_keeps_last_value() {
        let out = redact_response_headers(
            &header_map(&[
                ("vary", b"Accept"),
                ("Vary", b"Origin"),
                ("x-request-id", b"r1"),
            ]),
            &no_expose(),
        );
        assert_eq!(out.get("vary").map(String::as_str), Some("Origin"));
        assert_eq!(out.get("x-request-id").map(String::as_str), Some("r1"));
    }

    #[test]
    fn redact_response_headers_collapses_repeated_sensitive_headers() {
        let out = redact_response_headers(
            &header_map(&[
                ("Set-Cookie", b"session=HDRSECRET1; HttpOnly"),
                ("set-cookie", b"csrf=HDRSECRET2"),
                ("SET-COOKIE", b"\xffHDRSECRET3"),
                ("content-type", b"text/plain"),
            ]),
            &no_expose(),
        );
        assert_eq!(out.len(), 2);
        assert_eq!(out.get("set-cookie").map(String::as_str), Some(REDACTED));
        assert_eq!(
            out.get("content-type").map(String::as_str),
            Some("text/plain")
        );
        assert!(!format!("{out:?}").contains("HDRSECRET"));
    }

    #[test]
    fn redact_response_headers_non_visible_ascii_values() {
        let out = redact_response_headers(
            &header_map(&[
                ("x-binary", b"\xff\xfe"),
                ("x-utf8", "caf\u{e9}".as_bytes()),
                ("x-auth-token", b"\xffHDRSECRET"),
            ]),
            &no_expose(),
        );
        assert_eq!(out.get("x-binary").map(String::as_str), Some(""));
        assert_eq!(out.get("x-utf8").map(String::as_str), Some(""));
        assert_eq!(out.get("x-auth-token").map(String::as_str), Some(REDACTED));
    }

    #[test]
    fn redact_response_headers_empty_map() {
        assert!(redact_response_headers(&HeaderMap::new(), &no_expose()).is_empty());
    }

    #[test]
    fn redact_response_headers_expose_opt_in() {
        let headers = header_map(&[
            ("x-csrf-token", b"CSRF123"),
            ("set-cookie", b"session=HDRSECRET"),
            ("x-auth-token", b"HDRSECRET"),
            ("content-type", b"text/plain"),
        ]);
        // Case-insensitive, surrounding whitespace ignored.
        let expose = vec![" X-CSRF-Token ".to_string()];
        let out = redact_response_headers(&headers, &expose);
        assert_eq!(out.get("x-csrf-token").map(String::as_str), Some("CSRF123"));
        assert_eq!(out.get("set-cookie").map(String::as_str), Some(REDACTED));
        assert_eq!(out.get("x-auth-token").map(String::as_str), Some(REDACTED));
        assert_eq!(
            out.get("content-type").map(String::as_str),
            Some("text/plain")
        );

        // Default: nothing exposed.
        let out = redact_response_headers(&headers, &no_expose());
        assert_eq!(out.get("x-csrf-token").map(String::as_str), Some(REDACTED));
        assert!(!format!("{out:?}").contains("HDRSECRET"));
        assert!(!format!("{out:?}").contains("CSRF123"));
    }

    #[test]
    fn redact_response_headers_expose_names_are_normalised() {
        let headers = header_map(&[
            ("x-csrf-token", b"CSRF123"),
            ("set-cookie", b"session=s1"),
            ("x-auth-token", b"HDRSECRET"),
        ]);
        // `_` is `-` and case is ignored, as in the sensitivity check.
        let expose = vec!["X_CSRF_Token".to_string(), " set_cookie ".to_string()];
        let out = redact_response_headers(&headers, &expose);
        assert_eq!(out.get("x-csrf-token").map(String::as_str), Some("CSRF123"));
        assert_eq!(
            out.get("set-cookie").map(String::as_str),
            Some("session=s1")
        );
        assert_eq!(out.get("x-auth-token").map(String::as_str), Some(REDACTED));
        assert!(!format!("{out:?}").contains("HDRSECRET"));
        // A near-miss name still exposes nothing.
        let out = redact_response_headers(&headers, &["x_csrf_tokens".to_string()]);
        assert_eq!(out.get("x-csrf-token").map(String::as_str), Some(REDACTED));
    }

    #[test]
    fn redact_response_headers_exposed_repeated_header_keeps_all_values() {
        let out = redact_response_headers(
            &header_map(&[
                (
                    "set-cookie",
                    b"SAP_SESSIONID_X=s1; Expires=Wed, 21 Oct 2026 07:28:00 GMT; HttpOnly",
                ),
                ("x-csrf-token", b"CSRF123"),
                ("Set-Cookie", b"sap-usercontext=sap-client=100; path=/"),
                ("SET-COOKIE", b"MYSAPSSO2=s2; path=/; secure"),
                ("vary", b"Accept"),
                ("vary", b"Origin"),
                ("x-auth-token", b"HDRSECRET1"),
                ("x-auth-token", b"HDRSECRET2"),
            ]),
            &["SET-COOKIE".to_string(), "x-csrf-token".to_string()],
        );
        assert_eq!(
            out.get("set-cookie").map(String::as_str),
            Some(
                "SAP_SESSIONID_X=s1; Expires=Wed, 21 Oct 2026 07:28:00 GMT; HttpOnly\n\
                 sap-usercontext=sap-client=100; path=/\n\
                 MYSAPSSO2=s2; path=/; secure"
            )
        );
        assert_eq!(out.get("x-csrf-token").map(String::as_str), Some("CSRF123"));
        // Not exposed: last value wins / single REDACTED, as before.
        assert_eq!(out.get("vary").map(String::as_str), Some("Origin"));
        assert_eq!(out.get("x-auth-token").map(String::as_str), Some(REDACTED));
        assert!(!format!("{out:?}").contains("HDRSECRET"));
    }

    #[test]
    fn redact_response_headers_exposed_single_value_has_no_separator() {
        let out = redact_response_headers(
            &header_map(&[("set-cookie", b"a=1")]),
            &["set-cookie".to_string()],
        );
        assert_eq!(out.get("set-cookie").map(String::as_str), Some("a=1"));
    }

    #[test]
    fn redact_response_headers_url_headers_pass_through() {
        let url = "https://u:p@h/x;jsessionid=1?code=2#access_token=3";
        let out = redact_response_headers(
            &header_map(&[
                ("Location", url.as_bytes()),
                ("Content-Location", b"/docs/1?v=2"),
                ("Link", b"<https://h/p?page_token=abc>; rel=\"next\""),
            ]),
            &no_expose(),
        );
        assert_eq!(out.get("location").map(String::as_str), Some(url));
        assert_eq!(
            out.get("content-location").map(String::as_str),
            Some("/docs/1?v=2")
        );
        assert_eq!(
            out.get("link").map(String::as_str),
            Some("<https://h/p?page_token=abc>; rel=\"next\"")
        );
    }
}
