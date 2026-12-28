//! AWS Signature Version 4 for S3, shared by the spool's S3 backend and the
//! `object_store` tool.
//!
//! The signer works on the [`reqwest::Url`] that is about to be sent, so the
//! signed host, path and query cannot differ from the ones on the wire.  The
//! caller builds that URL with [`crate::http_endpoint::percent_encode`] and
//! [`crate::http_endpoint::canonical_query`]: S3's canonical URI is the path
//! encoded once, and its canonical query is encoded and sorted.

use chrono::{DateTime, Utc};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use sha2::{Digest, Sha256};

use crate::error::ToolError;

/// SHA-256 of an empty payload, in lower-case hex.
pub(crate) const EMPTY_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Borrowed signing credentials.  Deliberately not `Debug`.
#[derive(Clone, Copy)]
pub(crate) struct Credentials<'a> {
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
    /// Session token of temporary credentials.
    pub session_token: Option<&'a str>,
}

/// One request to sign.
pub(crate) struct SigningRequest<'a> {
    pub method: &'a str,
    /// The exact URL to send; its query must already be canonical.
    pub url: &'a reqwest::Url,
    /// Extra headers to sign, with lower-case names.  The caller sends them.
    pub headers: &'a [(String, String)],
    /// Lower-case hex SHA-256 of the payload.
    pub payload_sha256: &'a str,
}

/// Sign `r` and return the headers to add to it: `x-amz-content-sha256`,
/// `x-amz-date`, `x-amz-security-token` (temporary credentials only) and
/// `authorization`.  Secret-bearing values are marked sensitive.
pub(crate) fn sign(
    r: &SigningRequest<'_>,
    credentials: &Credentials<'_>,
    region: &str,
    now: DateTime<Utc>,
) -> Result<HeaderMap, ToolError> {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let datestamp = now.format("%Y%m%d").to_string();

    let mut signed: Vec<(&str, String)> = vec![
        ("host", host_header(r.url)),
        ("x-amz-content-sha256", r.payload_sha256.to_string()),
        ("x-amz-date", amz_date.clone()),
    ];
    if let Some(token) = credentials.session_token {
        signed.push(("x-amz-security-token", token.to_string()));
    }
    for (name, value) in r.headers {
        signed.push((name, canonical_value(value)));
    }
    signed.sort();
    let canonical_headers: String = signed.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers = signed.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(";");

    let canonical_request = format!(
        "{}\n{}\n{}\n{canonical_headers}\n{signed_headers}\n{}",
        r.method,
        r.url.path(),
        r.url.query().unwrap_or_default(),
        r.payload_sha256,
    );
    let scope = format!("{datestamp}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let key = signing_key(credentials.secret_access_key, &datestamp, region, "s3");
    let signature = hex_lower(&hmac_sha256(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, \
         Signature={signature}",
        credentials.access_key_id
    );

    let mut out = HeaderMap::new();
    out.insert("x-amz-content-sha256", header(r.payload_sha256, false)?);
    out.insert("x-amz-date", header(&amz_date, false)?);
    if let Some(token) = credentials.session_token {
        out.insert("x-amz-security-token", header(token, true)?);
    }
    out.insert(AUTHORIZATION, header(&authorization, true)?);
    Ok(out)
}

fn header(value: &str, sensitive: bool) -> Result<HeaderValue, ToolError> {
    let mut value = HeaderValue::from_str(value).map_err(|_| {
        ToolError::Configuration(
            "S3 credentials contain a character that is not allowed in an HTTP header".into(),
        )
    })?;
    value.set_sensitive(sensitive);
    Ok(value)
}

/// The `Host` header the HTTP client sends for `url`: the port only when it
/// is not the scheme's default, and never a path.
pub(crate) fn host_header(url: &reqwest::Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    }
}

/// Trim a header value and collapse inner runs of spaces.
fn canonical_value(value: &str) -> String {
    value
        .split(' ')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// HMAC-SHA256 of `data` under `key`.
fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let mut mac =
        <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC accepts a key of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// Derive the signing key (the four-step HMAC chain).
fn signing_key(secret: &str, datestamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), datestamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

/// Lower-case hex of `bytes`.
pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Lower-case hex SHA-256 of `bytes`.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex_lower(&Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_endpoint::{canonical_query, percent_encode};
    use chrono::TimeZone;

    /// The credentials, host and time of AWS's published S3 examples
    /// ("Authenticating Requests: Using the Authorization Header").
    const AWS: Credentials<'static> = Credentials {
        access_key_id: "AKIAIOSFODNN7EXAMPLE",
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        session_token: None,
    };

    fn signature(method: &str, url: &str, headers: &[(&str, &str)], body: &[u8]) -> String {
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let out = sign(
            &SigningRequest {
                method,
                url: &reqwest::Url::parse(url).unwrap(),
                headers: &headers,
                payload_sha256: &sha256_hex(body),
            },
            &AWS,
            "us-east-1",
            Utc.with_ymd_and_hms(2013, 5, 24, 0, 0, 0).unwrap(),
        )
        .unwrap();
        assert!(out[AUTHORIZATION].is_sensitive());
        let auth = out[AUTHORIZATION].to_str().unwrap().to_string();
        auth.rsplit_once("Signature=").unwrap().1.to_string()
    }

    #[test]
    fn aws_published_get_object() {
        assert_eq!(
            signature(
                "GET",
                "https://examplebucket.s3.amazonaws.com/test.txt",
                &[("range", "bytes=0-9")],
                b"",
            ),
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn aws_published_put_object() {
        let url = format!(
            "https://examplebucket.s3.amazonaws.com{}",
            percent_encode("/test$file.text", true)
        );
        assert_eq!(
            signature(
                "PUT",
                &url,
                &[
                    ("date", "Fri, 24 May 2013 00:00:00 GMT"),
                    ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
                ],
                b"Welcome to Amazon S3.",
            ),
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
    }

    #[test]
    fn aws_published_get_bucket_lifecycle() {
        assert_eq!(
            signature(
                "GET",
                "https://examplebucket.s3.amazonaws.com/?lifecycle=",
                &[],
                b"",
            ),
            "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"
        );
    }

    #[test]
    fn aws_published_list_objects() {
        let query = canonical_query(&[("prefix", "J"), ("max-keys", "2")]);
        assert_eq!(
            signature(
                "GET",
                &format!("https://examplebucket.s3.amazonaws.com/?{query}"),
                &[],
                b"",
            ),
            "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
        );
    }

    /// Not an AWS vector: a non-default port and an encoded key, computed
    /// independently for the design.
    #[test]
    fn encoded_key_and_port_vector() {
        let url = format!(
            "http://127.0.0.1:9000{}",
            percent_encode("/data/a b/é.txt", true)
        );
        assert_eq!(
            signature("GET", &url, &[], b""),
            "9d005a1dbd56b1e4febb175863fbeef8e41ba1faa0f9baa351959682ebe62c39"
        );
    }

    #[test]
    fn signing_key_matches_aws_reference_vector() {
        // The documented AWS SigV4 signing-key derivation example
        // (secret/date/region/service → signing key). Locks the HMAC chain.
        let key = signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20120215",
            "us-east-1",
            "iam",
        );
        assert_eq!(
            hex_lower(&key),
            "f4780e2d9f65fa895f9c67b32ce1baf0b0d8a43505a000a1a9e090d414db404d"
        );
    }

    #[test]
    fn host_drops_default_port_and_path_and_keeps_ipv6_brackets() {
        for (url, want) in [
            ("https://h:443/s3/b", "h"),
            ("http://h:80", "h"),
            ("http://minio:9000/base", "minio:9000"),
            ("https://h:80/", "h:80"),
            ("http://[::1]:9000/", "[::1]:9000"),
        ] {
            assert_eq!(host_header(&reqwest::Url::parse(url).unwrap()), want);
        }
    }

    #[test]
    fn session_token_is_signed_and_sensitive() {
        let out = sign(
            &SigningRequest {
                method: "GET",
                url: &reqwest::Url::parse("http://h/b").unwrap(),
                headers: &[("x-amz-meta-a".into(), " x  y ".into())],
                payload_sha256: EMPTY_SHA256,
            },
            &Credentials {
                session_token: Some("tok"),
                ..AWS
            },
            "eu-west-1",
            Utc::now(),
        )
        .unwrap();
        assert!(out["x-amz-security-token"].is_sensitive());
        let auth = out[AUTHORIZATION].to_str().unwrap();
        assert!(auth.contains(
            "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-meta-a;x-amz-security-token,"
        ));
        assert_eq!(canonical_value(" x  y "), "x y");
        assert_eq!(sha256_hex(b""), EMPTY_SHA256);
    }
}
