//! HTTP endpoint helpers shared by tools that let a playbook override an API
//! base URL (the Pub/Sub source and the `object_store` tool).
//!
//! Every helper reports a bad value as the unit [`InvalidEndpoint`], so the
//! caller supplies its own message and the value itself can never be echoed.

// A build without a storage provider uses only part of this.
#![cfg_attr(not(any(feature = "gcs", feature = "s3")), allow(dead_code))]

/// The endpoint is not a plain `http(s)://host[:port][/path]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InvalidEndpoint;

/// Give an endpoint an explicit scheme.  A value with `://` must use
/// `http` or `https` (any case; normalized to lower case); a scheme-less
/// `host[:port]` is an emulator and gets `http://`.  Any other scheme is
/// rejected (never re-read as a host named after the scheme).
///
/// Anything starting with an RFC 3986 scheme prefix
/// (`ALPHA *(ALPHA / DIGIT / "+" / "-" / ".") ":"`) counts as a scheme, even
/// a malformed one such as `https:/host` or `ftp:host`, and must be exactly
/// `http://` or `https://`.  The exception is `host:port` (the prefix is
/// followed only by digits, then the end or `/`), which stays scheme-less,
/// unless the prefix is `http` / `https` (`https:443` is rejected).
pub(crate) fn normalize_endpoint(raw: &str) -> Result<String, InvalidEndpoint> {
    let Some((scheme, rest)) = scheme_prefix(raw) else {
        return Ok(format!("http://{}", raw));
    };
    let scheme = scheme.to_ascii_lowercase();
    if (scheme != "http" && scheme != "https") || !rest.starts_with("//") {
        return Err(InvalidEndpoint);
    }
    Ok(format!("{}:{}", scheme, rest))
}

/// Split `raw` into `(scheme, rest-after-colon)` if it starts with an RFC
/// 3986 scheme prefix that is not a `host:port`.
fn scheme_prefix(raw: &str) -> Option<(&str, &str)> {
    let colon = raw.find(':')?;
    let (scheme, rest) = (&raw[..colon], &raw[colon + 1..]);
    let mut chars = scheme.chars();
    if !chars.next()?.is_ascii_alphabetic()
        || !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    {
        return None;
    }
    if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        return Some((scheme, rest)); // `https:443` is a (malformed) scheme
    }
    let port_end = rest.find('/').unwrap_or(rest.len());
    let port = &rest[..port_end];
    if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) {
        return None; // `host:port[/path]`
    }
    Some((scheme, rest))
}

/// Parse a normalized endpoint, rejecting anything that is not a plain
/// `http(s)://host[:port][/path]`: userinfo (which reqwest would turn into a
/// Basic `Authorization` header), a query or a fragment.
pub(crate) fn check_endpoint(base: &str) -> Result<reqwest::Url, InvalidEndpoint> {
    if base.contains(['@', '?', '#']) || base.chars().any(|c| c.is_whitespace()) {
        return Err(InvalidEndpoint);
    }
    let url = reqwest::Url::parse(base).map_err(|_| InvalidEndpoint)?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none_or(str::is_empty)
        || !matches!(url.scheme(), "http" | "https")
    {
        return Err(InvalidEndpoint);
    }
    Ok(url)
}

/// `googleapis.com` or any `*.googleapis.com` host.
pub(crate) fn is_google_api_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host == "googleapis.com" || host.ends_with(".googleapis.com")
}

/// Percent-encode everything outside RFC 3986's unreserved set, keeping `/`
/// when `keep_slash` is set.  This is the encoding AWS SigV4 prescribes, and
/// the `url` crate leaves its output unchanged.
pub(crate) fn percent_encode(s: &str, keep_slash: bool) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b'/' if keep_slash => out.push('/'),
            _ => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

/// Encode `pairs` and sort them by encoded name, then value: the SigV4
/// canonical query string, also used verbatim as the request's query.
pub(crate) fn canonical_query(pairs: &[(&str, &str)]) -> String {
    let mut encoded: Vec<(String, String)> = pairs
        .iter()
        .map(|(k, v)| (percent_encode(k, false), percent_encode(v, false)))
        .collect();
    encoded.sort();
    encoded
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_schemes_and_bare_hosts() {
        for (raw, want) in [
            ("localhost:4443", "http://localhost:4443"),
            ("HTTPS://h/s3", "https://h/s3"),
            ("minio", "http://minio"),
            ("127.0.0.1:9000/base", "http://127.0.0.1:9000/base"),
        ] {
            assert_eq!(normalize_endpoint(raw).as_deref(), Ok(want));
        }
        for raw in ["ftp://h", "https:/h", "https:443", "http:h", "ftp:h"] {
            assert_eq!(normalize_endpoint(raw), Err(InvalidEndpoint), "{raw}");
        }
    }

    #[test]
    fn rejects_userinfo_query_fragment_and_whitespace() {
        assert_eq!(
            check_endpoint("https://h:8443/s3").unwrap().host_str(),
            Some("h")
        );
        for raw in [
            "http://u:p@h",
            "http://h?x=1",
            "http://h#f",
            "http://h /x",
            "ftp://h",
            "http://",
        ] {
            assert_eq!(check_endpoint(raw), Err(InvalidEndpoint), "{raw}");
        }
    }

    #[test]
    fn encoded_text_survives_the_url_crate() {
        let key = "a b+c%2F?#&=é🚀//x/'\"<>[]{}|\\^`!*()$@:;,/";
        let path = format!("/{}", percent_encode(key, true));
        let query = canonical_query(&[("z", key), ("a", "1")]);
        let url = reqwest::Url::parse(&format!("http://h{path}?{query}")).unwrap();
        assert_eq!(url.path(), path);
        assert_eq!(url.query(), Some(query.as_str()));
        assert!(query.starts_with("a=1&z="));
        assert_eq!(percent_encode("a/b", false), "a%2Fb");
    }
}
