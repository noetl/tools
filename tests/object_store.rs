//! Wire-level tests of `kind: object_store` against local mock servers: no
//! network, no credentials.  Validation, auth and endpoint rules are unit
//! tested in `src/tools/object_store/tests.rs`.
//!
//! GCS requests here are anonymous, because the tool refuses to send a token
//! over plaintext HTTP.  S3 requests are signed, and the mock recomputes the
//! signature from what it received.
//!
//! A GCS token goes only to a loopback TLS server, see [`tls_server`].
//!
//! Tests of one provider are gated by its feature; the others loop over
//! [`PROVIDERS`] and run in every build.

// A build without one provider leaves some helpers unused.
#![cfg_attr(
    not(all(feature = "gcs", feature = "s3")),
    allow(dead_code, unused_imports)
)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(feature = "s3")]
use hmac::{Hmac, Mac};
use noetl_tools::registry::RetryConfig;
use noetl_tools::tools::object_store::{plan, ObjectStoreClient, ObjectStoreTool};
use noetl_tools::tools::TaskSequenceTool;
use noetl_tools::{ExecutionContext, Tool, ToolConfig, ToolError, ToolRegistry, ToolResult};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use wiremock::matchers::{any, method, path, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const ACCESS_KEY: &str = "AKTESTACCESSKEYID";
const SECRET_KEY: &str = "SKtestSecretAccessKey";
const SESSION: &str = "STtestSessionToken";
/// What the retry engine logs before another attempt.
const RETRY_EVENT: &str = "tool retry: attempt failed, retrying";

/// The providers in this build.
const PROVIDERS: &[&str] = &[
    #[cfg(feature = "gcs")]
    "gcs",
    #[cfg(feature = "s3")]
    "s3",
];

// ---- helpers ----

fn tool() -> ObjectStoreTool {
    ObjectStoreTool::new().with_env(|_| None)
}

fn config(config: Value) -> ToolConfig {
    ToolConfig {
        kind: "object_store".into(),
        config,
        timeout: None,
        retry: None,
        auth: None,
    }
}

async fn run(value: Value) -> Result<ToolResult, ToolError> {
    tool()
        .execute(&config(value), &ExecutionContext::default())
        .await
}

/// Data of a successful run.
async fn ok(value: Value) -> Value {
    let result = run(value).await.unwrap();
    assert!(result.is_success(), "{result:?}");
    result.data.unwrap()
}

/// `(message, data)` of an error result.
async fn failed(value: Value) -> (String, Value) {
    let result = run(value).await.unwrap();
    assert!(result.status.is_error(), "{result:?}");
    (result.error.unwrap(), result.data.unwrap())
}

fn gcs(server: &MockServer, operation: &str, extra: Value) -> Value {
    merge(
        json!({"provider": "gcs", "operation": operation, "endpoint": server.uri()}),
        extra,
    )
}

fn s3(endpoint: &str, operation: &str, extra: Value) -> Value {
    merge(
        json!({"provider": "s3", "operation": operation, "endpoint": endpoint,
               "auth": {"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY}}),
        extra,
    )
}

/// `operation` for either provider: anonymous on GCS, signed on S3.
fn on(provider: &str, endpoint: &str, operation: &str, extra: Value) -> Value {
    match provider {
        "s3" => s3(endpoint, operation, extra),
        _ => merge(
            json!({"provider": "gcs", "operation": operation, "endpoint": endpoint}),
            extra,
        ),
    }
}

fn merge(mut base: Value, extra: Value) -> Value {
    for (k, v) in extra.as_object().unwrap() {
        base[k] = v.clone();
    }
    base
}

/// A server that gives every request the same answer.
async fn always(response: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(response)
        .mount(&server)
        .await;
    server
}

async fn requests(server: &MockServer) -> Vec<Request> {
    server.received_requests().await.unwrap()
}

/// `METHOD path?query` as received.
fn line(r: &Request) -> String {
    match r.url.query() {
        Some(q) => format!("{} {}?{q}", r.method, r.url.path()),
        None => format!("{} {}", r.method, r.url.path()),
    }
}

fn header<'a>(r: &'a Request, name: &str) -> Option<&'a str> {
    r.headers.get(name).map(|v| v.to_str().unwrap())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(feature = "s3")]
fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

#[cfg(not(feature = "s3"))]
fn signature_is_valid(_: &Request) -> bool {
    unreachable!("nothing is signed without the s3 feature")
}

/// Recompute the SigV4 signature from the request as received, and check
/// that everything that must be signed is.
#[cfg(feature = "s3")]
fn signature_is_valid(r: &Request) -> bool {
    let auth = header(r, "authorization").unwrap();
    let field = |name: &str| {
        let rest = auth.split(&format!("{name}=")).nth(1).unwrap();
        rest.split(',').next().unwrap().trim()
    };
    let signed = field("SignedHeaders");
    for name in r.headers.keys().map(|n| n.as_str()) {
        if name == "host" || name.starts_with("x-amz-") {
            assert!(signed.split(';').any(|s| s == name), "{name} is not signed");
        }
    }
    let payload = hex(&Sha256::digest(&r.body));
    assert_eq!(header(r, "x-amz-content-sha256"), Some(payload.as_str()));
    let headers: String = signed
        .split(';')
        .map(|n| format!("{n}:{}\n", header(r, n).unwrap()))
        .collect();
    let canonical = format!(
        "{}\n{}\n{}\n{headers}\n{signed}\n{payload}",
        r.method,
        r.url.path(),
        r.url.query().unwrap_or_default()
    );
    let (key_id, scope) = field("Credential").split_once('/').unwrap();
    assert_eq!(key_id, ACCESS_KEY);
    let mut key = format!("AWS4{SECRET_KEY}").into_bytes();
    for part in scope.split('/') {
        key = hmac(&key, part);
    }
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{scope}\n{}",
        header(r, "x-amz-date").unwrap(),
        hex(&Sha256::digest(canonical.as_bytes()))
    );
    hex(&hmac(&key, &to_sign)) == field("Signature")
}

/// What a raw connection does with the request it receives.
#[derive(Clone, Copy)]
enum Raw {
    /// Close after this many bytes, leaving the rest unread (a reset).
    CloseAfter(usize),
    /// Read the whole request, then close without answering.
    NoAnswer,
    /// Read, then stay silent.
    Hang,
    /// Read, then send these bytes and close.
    Answer(&'static str),
}

/// A TCP server; returns its URL and the number of connections so far.
async fn raw_server(behaviour: Raw) -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut got = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    got.extend_from_slice(&buf[..n]);
                    if n == 0 || matches!(behaviour, Raw::CloseAfter(max) if got.len() >= max) {
                        return;
                    }
                    let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&got[..end]).to_ascii_lowercase();
                    let length = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "))
                        .map_or(0, |v| v.parse().unwrap());
                    if got.len() >= end + 4 + length {
                        break;
                    }
                }
                match behaviour {
                    Raw::Answer(text) => socket.write_all(text.as_bytes()).await.unwrap(),
                    Raw::Hang => std::future::pending::<()>().await,
                    Raw::NoAnswer | Raw::CloseAfter(_) => {}
                }
            });
        }
    });
    (url, count)
}

/// Signs nothing: [`tls_server`]'s client does not check the certificate, so
/// no private key is needed.
#[derive(Debug)]
struct NoKey;

impl rustls::sign::SigningKey for NoKey {
    fn choose_scheme(
        &self,
        _: &[rustls::SignatureScheme],
    ) -> Option<Box<dyn rustls::sign::Signer>> {
        Some(Box::new(NoKey))
    }
    fn algorithm(&self) -> rustls::SignatureAlgorithm {
        rustls::SignatureAlgorithm::ECDSA
    }
}

impl rustls::sign::Signer for NoKey {
    fn sign(&self, _: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        Ok(vec![0; 64])
    }
    fn scheme(&self) -> rustls::SignatureScheme {
        rustls::SignatureScheme::ECDSA_NISTP256_SHA256
    }
}

/// An HTTPS server on 127.0.0.1 that gives every request the same answer;
/// returns its URL and the request heads so far.  The tool sends a GCS token
/// only over TLS, so nothing else can test that path end to end.
fn tls_server(answer: String) -> (String, Arc<Mutex<Vec<String>>>) {
    use rustls::pki_types::{pem::PemObject, CertificateDer};
    use std::io::{Read, Write};
    let pem = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/pg-tls/server-ip.pem"
    );
    let certificate = CertificateDer::from_pem_file(pem).unwrap();
    let key = rustls::sign::CertifiedKey::new(vec![certificate], Arc::new(NoKey));
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(rustls::sign::SingleCertAndKey::from(key)));
    let tls = Arc::new(tls);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let heads = Arc::new(Mutex::new(Vec::new()));
    let seen = heads.clone();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let connection = rustls::ServerConnection::new(tls.clone()).unwrap();
            let mut stream = rustls::StreamOwned::new(connection, socket.unwrap());
            // The requests used here have no body.
            let mut got = Vec::new();
            let mut buf = [0u8; 4096];
            while !got.ends_with(b"\r\n\r\n") {
                match stream.read(&mut buf) {
                    Ok(n) if n > 0 => got.extend_from_slice(&buf[..n]),
                    _ => break,
                }
            }
            seen.lock().unwrap().push(String::from_utf8(got).unwrap());
            stream.write_all(answer.as_bytes()).unwrap();
            stream.conn.send_close_notify();
            let _ = stream.flush();
        }
    });
    (url, heads)
}

/// Run through the registry with a fast `retry:` of three attempts.
async fn run_with_retry(value: Value) -> Result<ToolResult, ToolError> {
    run_tool_with_retry(tool(), value).await
}

async fn run_tool_with_retry(tool: ObjectStoreTool, value: Value) -> Result<ToolResult, ToolError> {
    let mut registry = ToolRegistry::new();
    registry.register(tool);
    let mut config = config(value);
    config.retry = Some(
        RetryConfig::from_value(&json!({
            "max_attempts": 3, "initial_delay_ms": 1, "retry_on_status": [429, 500, 502, 503, 504]
        }))
        .unwrap(),
    );
    registry
        .execute_from_config(&config, &ExecutionContext::default())
        .await
}

// ---- GCS operations ----

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_bucket_operations() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"name": "bkt", "location": "EU"})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "items": [{"name": "bkt", "location": "EU", "timeCreated": "2026-12-27T10:00:00.5+01:00"}],
            "nextPageToken": "a+/="
        })))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(200).set_body_string("null"))
        .mount(&server)
        .await;

    let created = ok(gcs(
        &server,
        "bucket_create",
        json!({"bucket": "bkt", "project": "p 1", "location": "EU"}),
    ))
    .await;
    assert_eq!(
        created,
        json!({"provider": "gcs", "operation": "bucket_create", "status_code": 200,
               "bucket": "bkt", "uri": "gs://bkt", "auth_mode": "anonymous",
               "endpoint_source": "step", "created": true, "location": "EU", "project": "p 1"})
    );
    let listed = ok(gcs(
        &server,
        "bucket_list",
        json!({"prefix": "b", "max_results": 5, "page_token": "a+/="}),
    ))
    .await;
    assert_eq!(
        listed,
        json!({"provider": "gcs", "operation": "bucket_list", "status_code": 200,
               "auth_mode": "anonymous", "endpoint_source": "step", "project": "test-project",
               "buckets": [{"name": "bkt", "location": "EU",
                            "created_at": "2026-12-27T09:00:00.500Z"}],
               "count": 1, "truncated": true, "next_page_token": "a+/="})
    );
    let deleted = ok(gcs(&server, "bucket_delete", json!({"bucket": "bkt"}))).await;
    assert_eq!(deleted["deleted"], true);
    assert!(deleted.get("existed").is_none());

    let got = requests(&server).await;
    let lines: Vec<String> = got.iter().map(line).collect();
    assert_eq!(
        lines,
        [
            "POST /storage/v1/b?project=p%201",
            "GET /storage/v1/b?maxResults=5&pageToken=a%2B%2F%3D&prefix=b&project=test-project",
            "DELETE /storage/v1/b/bkt",
        ]
    );
    assert_eq!(
        got[0].body_json::<Value>().unwrap(),
        json!({"name": "bkt", "location": "EU"})
    );
    assert!(got.iter().all(|r| header(r, "authorization").is_none()));
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_object_put_inline_is_one_multipart_request() {
    let server = always(ResponseTemplate::new(200).set_body_json(
        json!({"name": "a/b c.json", "etag": "CJ=", "generation": "1735293600000000"}),
    ))
    .await;
    let put = ok(gcs(
        &server,
        "object_put",
        json!({"bucket": "bkt", "key": "a/b c.json", "content": {"rows": 42},
               "metadata": {"Source": "noetl"}}),
    ))
    .await;
    assert_eq!(
        put,
        json!({"provider": "gcs", "operation": "object_put", "status_code": 200,
               "bucket": "bkt", "key": "a/b c.json", "uri": "gs://bkt/a/b c.json",
               "auth_mode": "anonymous", "endpoint_source": "step", "size": 11, "etag": "CJ=",
               "content_type": "application/json", "generation": "1735293600000000",
               "version_id": null, "file_path": null})
    );
    let got = &requests(&server).await[0];
    assert_eq!(
        line(got),
        "POST /upload/storage/v1/b/bkt/o?name=a%2Fb%20c.json&uploadType=multipart"
    );
    let boundary = header(got, "content-type")
        .unwrap()
        .strip_prefix("multipart/related; boundary=")
        .unwrap();
    let body = String::from_utf8(got.body.clone()).unwrap();
    let parts: Vec<&str> = body.split(&format!("--{boundary}")).collect();
    assert_eq!(parts.len(), 4, "{body}");
    assert_eq!((parts[0], parts[3]), ("", "--\r\n"));
    let (head, resource) = parts[1].split_once("\r\n\r\n").unwrap();
    assert_eq!(head, "\r\nContent-Type: application/json; charset=UTF-8");
    assert_eq!(
        serde_json::from_str::<Value>(resource).unwrap(),
        json!({"name": "a/b c.json", "contentType": "application/json",
               "metadata": {"source": "noetl"}})
    );
    assert_eq!(
        parts[2],
        "\r\nContent-Type: application/json\r\n\r\n{\"rows\":42}\r\n"
    );
    assert_eq!(
        header(got, "content-length"),
        Some(body.len().to_string().as_str())
    );
    assert!(header(got, "transfer-encoding").is_none());
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_object_get_head_list_delete() {
    let server = MockServer::start().await;
    let resource = json!({
        "name": "a/b", "size": "11", "etag": "CJ=", "generation": "17", "contentType": "text/plain",
        "contentEncoding": "", "updated": "2026-12-27T10:00:00.000Z", "metadata": {"source": "noetl"}
    });
    Mock::given(query_param("alt", "media"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(r#"{"rows":42}"#, "application/json")
                .insert_header("etag", "\"CJ=\"")
                .insert_header("x-goog-generation", "17")
                .insert_header("last-modified", "Sun, 27 Dec 2026 10:00:00 GMT"),
        )
        .mount(&server)
        .await;
    Mock::given(path("/storage/v1/b/bkt/o"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"items": [resource.clone()], "prefixes": ["a/c/"]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(resource))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    let object = json!({"bucket": "bkt", "key": "a/b"});

    let got = ok(gcs(&server, "object_get", object.clone())).await;
    assert_eq!(
        got,
        json!({"provider": "gcs", "operation": "object_get", "status_code": 200,
               "bucket": "bkt", "key": "a/b", "uri": "gs://bkt/a/b", "auth_mode": "anonymous",
               "endpoint_source": "step", "exists": true, "size": 11, "etag": "CJ=",
               "content_type": "application/json", "content_encoding": null,
               "last_modified": "2026-12-27T10:00:00Z", "metadata": null, "generation": "17",
               "version_id": null, "content_format": "json", "content": {"rows": 42}})
    );
    let described = ok(gcs(
        &server,
        "object_get",
        merge(object.clone(), json!({"include_metadata": true})),
    ))
    .await;
    assert_eq!(described["metadata"], json!({"source": "noetl"}));

    let head = ok(gcs(&server, "object_head", object.clone())).await;
    assert_eq!(head["exists"], true);
    assert_eq!(head["size"], 11);
    assert_eq!(head["metadata"], json!({"source": "noetl"}));
    assert_eq!(head["content_encoding"], Value::Null);
    assert_eq!(head["last_modified"], "2026-12-27T10:00:00Z");

    let list = ok(gcs(
        &server,
        "object_list",
        json!({"bucket": "bkt", "prefix": "a/", "delimiter": "/"}),
    ))
    .await;
    assert_eq!(list["prefix"], "a/");
    assert_eq!(list["delimiter"], "/");
    assert_eq!(list["prefixes"], json!(["a/c/"]));
    assert_eq!(list["truncated"], false);
    assert_eq!(list["next_page_token"], Value::Null);
    assert_eq!(
        list["objects"],
        json!([{"key": "a/b", "size": 11, "etag": "CJ=", "content_type": "text/plain",
                "last_modified": "2026-12-27T10:00:00Z"}])
    );
    let deleted = ok(gcs(&server, "object_delete", object)).await;
    assert_eq!(
        (&deleted["deleted"], &deleted["existed"]),
        (&json!(true), &json!(true))
    );

    let got = requests(&server).await;
    assert_eq!(header(&got[0], "accept-encoding"), Some("gzip"));
    let lines: Vec<String> = got.iter().map(line).collect();
    assert_eq!(
        lines,
        [
            "GET /storage/v1/b/bkt/o/a%2Fb?alt=media",
            "GET /storage/v1/b/bkt/o/a%2Fb",
            // Pinned to the generation whose metadata was read.
            "GET /storage/v1/b/bkt/o/a%2Fb?alt=media&generation=17",
            "GET /storage/v1/b/bkt/o/a%2Fb",
            "GET /storage/v1/b/bkt/o?delimiter=%2F&maxResults=1000&prefix=a%2F",
            "DELETE /storage/v1/b/bkt/o/a%2Fb",
        ]
    );
}

/// Metadata without a usable generation cannot be tied to the bytes, so the
/// bytes are not requested.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_metadata_without_a_generation_stops_the_download() {
    let get = json!({"bucket": "bkt", "key": "k", "include_metadata": true, "missing_ok": true});
    let mut documents: Vec<Value> = [
        json!(""),
        json!(null),
        json!(true),
        json!(1.5),
        json!(-1),
        json!(0),
        json!("0"),
        json!("x7"),
        json!(" 7"),
        json!("+7"),
        json!({"v": "7"}),
        json!(["7"]),
    ]
    .into_iter()
    .map(|generation| json!({"name": "k", "size": "1", "generation": generation}))
    .collect();
    documents.push(json!({"name": "k", "size": "1"}));
    for document in documents {
        let server = always(ResponseTemplate::new(200).set_body_json(&document)).await;
        let e = run(gcs(&server, "object_get", get.clone()))
            .await
            .unwrap_err();
        assert!(
            matches!(e, ToolError::ExecutionFailed(_)),
            "{document}: {e:?}"
        );
        let got = requests(&server).await;
        let lines: Vec<String> = got.iter().map(line).collect();
        assert_eq!(lines, ["GET /storage/v1/b/bkt/o/k"], "{document}");
    }

    // A server that ignores the pin and serves another generation.
    for (served, usable) in [("7", true), ("8", false)] {
        let server = MockServer::start().await;
        Mock::given(query_param("alt", "media"))
            .and(query_param("generation", "7"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string("x")
                    .insert_header("x-goog-generation", served),
            )
            .mount(&server)
            .await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"generation": "7"})))
            .mount(&server)
            .await;
        let outcome = run(gcs(&server, "object_get", get.clone())).await;
        assert_eq!(outcome.is_ok(), usable, "{outcome:?}");
    }
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_gzip_is_returned_as_stored_or_fetched_again() {
    let object = json!({"bucket": "bkt", "key": "k"});
    let gzip = |stored: &str| {
        ResponseTemplate::new(200)
            .set_body_raw(vec![0x1f, 0x8b, 0x08], "application/json")
            .insert_header("content-encoding", "gzip")
            .insert_header("x-goog-stored-content-encoding", stored)
            .insert_header("x-goog-generation", "9")
    };
    // Stored as gzip: the bytes are the object.
    let server = always(gzip("gzip")).await;
    let got = ok(gcs(&server, "object_get", object.clone())).await;
    assert_eq!(got["content_encoding"], "gzip");
    assert_eq!(got["content_format"], "base64");
    assert_eq!(got["content"], "H4sI");
    assert_eq!(requests(&server).await.len(), 1);

    // Compressed in transit: discarded, and fetched as identity.
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::header("accept-encoding", "gzip"))
        .respond_with(gzip("identity"))
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_raw("{\"a\":1}", "application/json"))
        .mount(&server)
        .await;
    let got = ok(gcs(&server, "object_get", object)).await;
    assert_eq!(got["content"], json!({"a": 1}));
    assert_eq!(got["content_encoding"], Value::Null);
    let got = requests(&server).await;
    assert_eq!(got.len(), 2);
    assert_eq!(header(&got[1], "accept-encoding"), Some("identity"));
    assert!(line(&got[1]).ends_with("?alt=media&generation=9"));
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_missing_and_existing() {
    let object = json!({"bucket": "bkt", "key": "k"});
    let with = |extra: Value| merge(json!({"bucket": "bkt", "key": "k"}), extra);
    let not_found = always(ResponseTemplate::new(404).set_body_string("Not Found")).await;

    let head = ok(gcs(&not_found, "object_head", object.clone())).await;
    assert_eq!(head["exists"], false);
    assert_eq!(head["status_code"], 404);
    assert_eq!(head["metadata"], json!({}));
    assert_eq!(head["size"], Value::Null);

    let (message, data) = failed(gcs(&not_found, "object_get", object.clone())).await;
    assert_eq!(
        message,
        "object_store[gcs] object_get failed: HTTP 404 (not_found)"
    );
    assert_eq!(
        data["error"],
        json!({"code": null, "category": "not_found"})
    );
    assert_eq!(data["status_code"], 404);
    for extra in [json!({}), json!({"include_metadata": true})] {
        let extra = merge(extra, json!({"missing_ok": true}));
        let got = ok(gcs(&not_found, "object_get", with(extra))).await;
        assert_eq!(got["exists"], false);
        assert!(got.get("content").is_none());
    }

    let deleted = ok(gcs(&not_found, "object_delete", object.clone())).await;
    assert_eq!(
        (&deleted["deleted"], &deleted["existed"]),
        (&json!(false), &json!(false))
    );
    failed(gcs(
        &not_found,
        "object_delete",
        with(json!({"missing_ok": false})),
    ))
    .await;

    let bucket = json!({"bucket": "bkt"});
    failed(gcs(&not_found, "bucket_delete", bucket.clone())).await;
    let missing_ok = merge(bucket.clone(), json!({"missing_ok": true}));
    let deleted = ok(gcs(&not_found, "bucket_delete", missing_ok)).await;
    assert_eq!(deleted["deleted"], false);

    // exist_ok holds only for a bucket this caller can read.
    let exist_ok = merge(bucket.clone(), json!({"exist_ok": true}));
    for (get_status, accepted) in [(200, true), (403, false)] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(409).set_body_json(
                json!({"error": {"errors": [{"reason": "conflict", "message": "prose"}]}}),
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(get_status).set_body_json(json!({"location": "US"})),
            )
            .mount(&server)
            .await;
        let (message, _) = failed(gcs(&server, "bucket_create", bucket.clone())).await;
        assert!(
            message.ends_with("HTTP 409 conflict (conflict)"),
            "{message}"
        );
        if accepted {
            let got = ok(gcs(&server, "bucket_create", exist_ok.clone())).await;
            assert_eq!(
                (&got["created"], &got["location"]),
                (&json!(false), &json!("US"))
            );
        } else {
            failed(gcs(&server, "bucket_create", exist_ok.clone())).await;
        }
    }
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_emulator_quirks() {
    // No `items`, sizes as numbers, delete bodies, refusals of a non-empty
    // bucket with different statuses.
    let empty = always(ResponseTemplate::new(200).set_body_json(json!({"kind": "x"}))).await;
    let list = ok(gcs(&empty, "object_list", json!({"bucket": "bkt"}))).await;
    assert_eq!((&list["count"], &list["objects"]), (&json!(0), &json!([])));

    let many: Vec<Value> = (0..5)
        .map(|i| json!({"name": format!("k{i}"), "size": 3}))
        .collect();
    let oversized = always(ResponseTemplate::new(200).set_body_json(json!({"items": many}))).await;
    let page = json!({"bucket": "bkt", "max_results": 2});
    let list = ok(gcs(&oversized, "object_list", page)).await;
    assert_eq!(
        (&list["count"], &list["objects"][4]["size"]),
        (&json!(5), &json!(3))
    );

    for status in [200, 204] {
        let server = always(ResponseTemplate::new(status)).await;
        let deleted = ok(gcs(&server, "bucket_delete", json!({"bucket": "bkt"}))).await;
        assert_eq!(deleted["deleted"], true);
    }
    for status in [400, 409, 412] {
        let server = always(ResponseTemplate::new(status)).await;
        let (_, data) = failed(gcs(&server, "bucket_delete", json!({"bucket": "bkt"}))).await;
        assert_eq!(data["status_code"], status);
    }
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn emulator_variable_needs_no_credentials() {
    let server = always(ResponseTemplate::new(200).set_body_json(json!({}))).await;
    let host = server.uri().trim_start_matches("http://").to_string();
    for auth in [
        json!({}),
        json!({"auth": "no_such_alias"}),
        json!({"auth": {"token": "tok"}}),
    ] {
        let host = host.clone();
        let result = ObjectStoreTool::new()
            .with_env(move |name| (name == "STORAGE_EMULATOR_HOST").then(|| host.clone()))
            .execute(
                &config(merge(
                    json!({"provider": "gcs", "operation": "bucket_list"}),
                    auth,
                )),
                &ExecutionContext::default(),
            )
            .await
            .unwrap();
        let data = result.data.unwrap();
        assert_eq!(data["auth_mode"], "anonymous");
        assert_eq!(data["endpoint_source"], "emulator_env");
        assert_eq!(data["project"], "test-project");
    }
    let got = requests(&server).await;
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|r| header(r, "authorization").is_none()));
}

/// Explicit credentials with an explicit plaintext endpoint fail closed.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_credentials_are_never_sent_over_plaintext() {
    let server = always(ResponseTemplate::new(200)).await;
    let mut ctx = ExecutionContext::default();
    ctx.set_secret("tenant_a", "TOKEN-A");
    for auth in [
        json!({"token": "tok"}),
        json!("tenant_a"),
        json!({"mode": "gcp_adc"}),
    ] {
        let value = gcs(
            &server,
            "object_head",
            json!({"bucket": "bkt", "key": "k", "auth": auth}),
        );
        let e = tool().execute(&config(value), &ctx).await.unwrap_err();
        assert!(matches!(e, ToolError::Configuration(_)), "{e}");
    }
    assert!(requests(&server).await.is_empty());
}

// ---- S3 operations ----

fn xml(status: u16, body: &str) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_raw(body.as_bytes().to_vec(), "application/xml")
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_bucket_operations() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(xml(
            200,
            r#"<?xml version="1.0"?><ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <Owner><ID>o</ID></Owner><Buckets>
            <Bucket><Name>bkt</Name><CreationDate>2026-12-27T10:00:00.000Z</CreationDate><BucketRegion>eu-west-1</BucketRegion></Bucket>
            <Bucket><Name>other</Name><CreationDate>x</CreationDate></Bucket>
            </Buckets><ContinuationToken>a+b%2B</ContinuationToken></ListAllMyBucketsResult>"#,
        ))
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let uri = server.uri();

    let created = ok(s3(
        &uri,
        "bucket_create",
        json!({"bucket": "bkt", "region": "eu-west-1"}),
    ))
    .await;
    assert_eq!(
        created,
        json!({"provider": "s3", "operation": "bucket_create", "status_code": 200,
               "bucket": "bkt", "uri": "s3://bkt", "auth_mode": "static",
               "endpoint_source": "step", "created": true, "location": null})
    );
    let created = ok(s3(
        &uri,
        "bucket_create",
        json!({"bucket": "bkt", "location": "eu-west-1"}),
    ))
    .await;
    assert_eq!(created["location"], "eu-west-1");
    let listed = ok(s3(
        &uri,
        "bucket_list",
        json!({"prefix": "b", "max_results": 7}),
    ))
    .await;
    assert_eq!(
        listed["buckets"],
        json!([{"name": "bkt", "location": "eu-west-1", "created_at": "2026-12-27T10:00:00Z"}])
    );
    assert_eq!(listed["count"], 1);
    // The token is opaque and is not decoded.
    assert_eq!(listed["next_page_token"], "a+b%2B");
    assert_eq!(listed["truncated"], true);
    assert_eq!(
        ok(s3(&uri, "bucket_delete", json!({"bucket": "bkt"}))).await["deleted"],
        true
    );

    let got = requests(&server).await;
    let lines: Vec<String> = got.iter().map(line).collect();
    assert_eq!(
        lines,
        [
            "PUT /bkt",
            "PUT /bkt",
            "GET /?max-buckets=7&prefix=b",
            "DELETE /bkt"
        ]
    );
    assert!(got[0].body.is_empty());
    assert_eq!(header(&got[0], "content-length"), Some("0"));
    assert!(header(&got[0], "authorization")
        .unwrap()
        .contains("/eu-west-1/s3/aws4_request"));
    let body = String::from_utf8(got[1].body.clone()).unwrap();
    assert!(body.contains("<LocationConstraint>eu-west-1</LocationConstraint>"));
    assert!(got.iter().all(signature_is_valid));
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_object_operations_are_signed() {
    let server = MockServer::start().await;
    let object = |body: &[u8]| {
        ResponseTemplate::new(200)
            .set_body_raw(body.to_vec(), "text/plain")
            .insert_header("etag", "W/\"abc\"")
            .insert_header("x-amz-version-id", "v1")
            .insert_header("x-amz-meta-source", "noetl")
            .insert_header("last-modified", "Sun, 27 Dec 2026 10:00:00 GMT")
    };
    Mock::given(method("PUT"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("etag", "\"abc\"")
                .insert_header("x-amz-version-id", "v1"),
        )
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(object(b"hello"))
        .mount(&server)
        .await;
    let endpoint = format!("{}/gw", server.uri());
    let at = |extra: Value| merge(json!({"bucket": "bkt", "key": "a b/é+%.txt"}), extra);

    let put = ok(s3(
        &endpoint,
        "object_put",
        at(json!({
            "content": "hello", "metadata": {"source": "a b"},
            "auth": {"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY,
                     "session_token": SESSION}
        })),
    ))
    .await;
    assert_eq!(
        put,
        json!({"provider": "s3", "operation": "object_put", "status_code": 200, "bucket": "bkt",
               "key": "a b/é+%.txt", "uri": "s3://bkt/a b/é+%.txt", "auth_mode": "static",
               "endpoint_source": "step", "size": 5, "etag": "abc",
               "content_type": "text/plain; charset=utf-8", "generation": null,
               "version_id": "v1", "file_path": null})
    );
    let get = ok(s3(
        &endpoint,
        "object_get",
        at(json!({"include_metadata": true})),
    ))
    .await;
    assert_eq!(
        get,
        json!({"provider": "s3", "operation": "object_get", "status_code": 200, "bucket": "bkt",
               "key": "a b/é+%.txt", "uri": "s3://bkt/a b/é+%.txt", "auth_mode": "static",
               "endpoint_source": "step", "exists": true, "size": 5, "etag": "W/\"abc\"",
               "content_type": "text/plain", "content_encoding": null,
               "last_modified": "2026-12-27T10:00:00Z", "metadata": {"source": "noetl"},
               "generation": null, "version_id": "v1", "content_format": "text",
               "content": "hello"})
    );
    let head = ok(s3(&endpoint, "object_head", at(json!({})))).await;
    assert_eq!((&head["exists"], &head["size"]), (&json!(true), &json!(5)));
    let deleted = ok(s3(&endpoint, "object_delete", at(json!({})))).await;
    assert_eq!(
        (&deleted["deleted"], &deleted["existed"]),
        (&json!(true), &Value::Null)
    );

    let mut got = requests(&server).await;
    for r in &got {
        assert_eq!(r.url.path(), "/gw/bkt/a%20b/%C3%A9%2B%25.txt");
        assert!(signature_is_valid(r));
        assert_eq!(header(r, "accept-encoding"), Some("identity"));
    }
    assert_eq!(header(&got[0], "x-amz-security-token"), Some(SESSION));
    assert_eq!(header(&got[0], "x-amz-meta-source"), Some("a b"));
    assert_eq!(got[0].body, b"hello");
    // The check itself notices a changed request.
    let changed = "bkt2".parse().unwrap();
    got[1].headers.insert("host", changed);
    assert!(!signature_is_valid(&got[1]));
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_anonymous_sends_no_signing_headers() {
    let server = always(ResponseTemplate::new(200)).await;
    let value = json!({"provider": "s3", "operation": "object_put", "endpoint": server.uri(),
                       "bucket": "bkt", "key": "k", "content": "x", "metadata": {"a": "b"},
                       "anonymous": true});
    assert_eq!(ok(value).await["auth_mode"], "anonymous");
    let got = &requests(&server).await[0];
    let amz: Vec<&str> = got
        .headers
        .keys()
        .map(|k| k.as_str())
        .filter(|k| k.starts_with("x-amz-") || *k == "authorization")
        .collect();
    assert_eq!(amz, ["x-amz-meta-a"]);
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_missing_and_existing() {
    let error = |code: &str| format!("<Error><Code>{code}</Code><Message>m</Message></Error>");
    let object = json!({"bucket": "bkt", "key": "k"});
    let missing_ok = merge(object.clone(), json!({"missing_ok": true}));

    let no_key = always(xml(404, &error("NoSuchKey"))).await.uri_kept();
    let (message, _) = failed(s3(&no_key.1, "object_get", object.clone())).await;
    assert_eq!(
        message,
        "object_store[s3] object_get failed: HTTP 404 NoSuchKey (not_found)"
    );
    assert_eq!(
        ok(s3(&no_key.1, "object_get", missing_ok.clone())).await["exists"],
        false
    );
    let deleted = ok(s3(&no_key.1, "object_delete", object.clone())).await;
    assert_eq!(
        (&deleted["deleted"], &deleted["existed"]),
        (&json!(false), &json!(false))
    );

    // A missing bucket is never "the object is missing".
    let no_bucket = always(xml(404, &error("NoSuchBucket"))).await.uri_kept();
    failed(s3(&no_bucket.1, "object_get", missing_ok.clone())).await;
    failed(s3(&no_bucket.1, "object_delete", missing_ok)).await;
    failed(s3(&no_bucket.1, "bucket_delete", json!({"bucket": "bkt"}))).await;
    let gone = json!({"bucket": "bkt", "missing_ok": true});
    assert_eq!(
        ok(s3(&no_bucket.1, "bucket_delete", gone)).await["deleted"],
        false
    );

    let head = always(ResponseTemplate::new(404)).await.uri_kept();
    assert_eq!(
        ok(s3(&head.1, "object_head", object)).await["exists"],
        false
    );

    let create = json!({"bucket": "bkt", "exist_ok": true});
    let owned = always(xml(409, &error("BucketAlreadyOwnedByYou")))
        .await
        .uri_kept();
    assert_eq!(
        ok(s3(&owned.1, "bucket_create", create.clone())).await["created"],
        false
    );
    let foreign = always(xml(409, &error("BucketAlreadyExists")))
        .await
        .uri_kept();
    failed(s3(&foreign.1, "bucket_create", create)).await;
}

trait UriKept: Sized {
    fn uri_kept(self) -> (Self, String);
}

impl UriKept for MockServer {
    /// The server, kept alive, with its URL.
    fn uri_kept(self) -> (Self, String) {
        let uri = self.uri();
        (self, uri)
    }
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_wrong_region_is_a_hint_and_error_root_is_a_failure() {
    let server = always(
        xml(
            400,
            "<Error><Code>AuthorizationHeaderMalformed</Code></Error>",
        )
        .insert_header("x-amz-bucket-region", "eu-west-1"),
    )
    .await;
    let list = json!({"bucket": "bkt"});
    let (message, _) = failed(s3(&server.uri(), "object_list", list.clone())).await;
    assert!(
        message.ends_with("; the bucket is in region 'eu-west-1'"),
        "{message}"
    );

    let server = always(xml(200, "<Error><Code>InternalError</Code></Error>")).await;
    let (message, data) = failed(s3(&server.uri(), "object_list", list.clone())).await;
    assert!(message.contains("InternalError"));
    assert_eq!(data["status_code"], 200);

    for unusable in [
        "not xml",
        "",
        "<html/>",
        "<ListAllMyBucketsResult/>",
        "<ListBucketResult/>junk",
        "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
    ] {
        let server = always(xml(200, unusable)).await;
        let e = run(s3(&server.uri(), "object_list", list.clone()))
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::ExecutionFailed(_)), "{e}");
    }
    for unusable in [
        "<html/>",
        "<ListBucketResult/>",
        "<x:Buckets xmlns:x=\"u\"/>",
    ] {
        let server = always(xml(200, unusable)).await;
        let e = run(s3(&server.uri(), "bucket_list", json!({})))
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::ExecutionFailed(_)), "{e}");
    }
    // The namespace and its prefix do not matter.
    for (operation, root) in [
        ("object_list", "ListBucketResult"),
        ("bucket_list", "ListAllMyBucketsResult"),
    ] {
        let extra = match operation {
            "object_list" => list.clone(),
            _ => json!({}),
        };
        for body in [
            format!("<{root}/>"),
            format!("<s:{root} xmlns:s=\"urn:other\"></s:{root}>"),
        ] {
            let server = always(xml(200, &body)).await;
            assert_eq!(
                ok(s3(&server.uri(), operation, extra.clone())).await["count"],
                0
            );
        }
    }
}

/// Only an explicit code says that a key, or bucket, is missing.
#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_an_unclear_404_is_not_a_missing_object() {
    let no_key = "<Error><Code>NoSuchKey</Code></Error>";
    let oversized = format!("{no_key}{}", " ".repeat(70_000));
    let get = json!({"bucket": "bkt", "key": "k", "missing_ok": true});
    let drop_bucket = json!({"bucket": "bkt", "missing_ok": true});
    for body in [
        "",
        "404 page not found",
        "<html><body>Not Found</body></html>",
        "<Error><Code>NoSuchKey</Code>",
        "<Error><Message>m</Message></Error>",
        "<Error><Code></Code></Error>",
        "<Error><Code>NoSuchUpload</Code></Error>",
        "<Result><Code>NoSuchKey</Code></Result>",
        "junk<Error><Code>NoSuchKey</Code></Error>",
        &oversized,
    ] {
        let server = always(xml(404, body)).await;
        let what = &body[..body.len().min(60)];
        let (_, data) = failed(s3(&server.uri(), "object_get", get.clone())).await;
        assert_eq!(data["status_code"], 404, "{what}");
        assert!(data.get("exists").is_none(), "{what}");
        failed(s3(&server.uri(), "bucket_delete", drop_bucket.clone())).await;
    }
    // The document is whole, but the response is not.
    let (cut, _) = raw_server(Raw::Answer(
        "HTTP/1.1 404 Not Found\r\nContent-Length: 500\r\n\r\n\
         <Error><Code>NoSuchKey</Code></Error>",
    ))
    .await;
    failed(s3(&cut, "object_get", get.clone())).await;

    let whole = always(xml(404, no_key)).await;
    assert_eq!(
        ok(s3(&whole.uri(), "object_get", get)).await["exists"],
        false
    );
}

/// HEAD answers have no body; what their headers say decides.
#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_head_404_rule() {
    for (headers, want) in [
        // AWS and RustFS, MinIO, and a server that sends nothing at all.
        ("Content-Type: application/xml\r\n", None),
        (
            "Content-Type: application/xml\r\nContent-Length: 236\r\n",
            None,
        ),
        (
            "Content-Length: 0\r\nX-Minio-Error-Code: NoSuchKey\r\n",
            None,
        ),
        ("", None),
        ("Content-Type: text/plain\r\nContent-Length: 0\r\n", None),
        // The bucket is missing, or the reason is another one.
        (
            "Content-Length: 0\r\nX-Minio-Error-Code: NoSuchBucket\r\n",
            Some("HTTP 404 NoSuchBucket (not_found)"),
        ),
        ("X-Minio-Error-Code: \r\n", Some("HTTP 404 (not_found)")),
        ("X-Minio-Error-Code: a b\r\n", Some("HTTP 404 (not_found)")),
        // A page of a web server or gateway.
        (
            "Content-Type: text/html; charset=utf-8\r\nContent-Length: 146\r\n",
            Some("HTTP 404 (not_found)"),
        ),
        (
            "Content-Type: application/json\r\n",
            Some("HTTP 404 (not_found)"),
        ),
        ("Content-Length: 19\r\n", Some("HTTP 404 (not_found)")),
    ] {
        let answer = format!("HTTP/1.1 404 Not Found\r\n{headers}Connection: close\r\n\r\n");
        let (url, _) = raw_server(Raw::Answer(answer.leak())).await;
        let head = s3(&url, "object_head", json!({"bucket": "bkt", "key": "k"}));
        match want {
            None => assert_eq!(ok(head).await["exists"], false, "{headers}"),
            Some(want) => {
                let (message, data) = failed(head).await;
                assert!(message.ends_with(want), "{headers}: {message}");
                assert_eq!(data["status_code"], 404);
            }
        }
    }
}

/// Everything a caller can see of an outcome.
fn visible(outcome: &Result<ToolResult, ToolError>) -> String {
    match outcome {
        Ok(r) => format!("{r:?} {}", serde_json::to_string(r).unwrap()),
        Err(e) => format!("{e} {e:?} {e:#}"),
    }
}

const S3_CREDENTIAL_FIELDS: [&str; 3] = ["access_key_id", "secret_access_key", "session_token"];

/// S3 credentials of which one, `field`, is `secret`.
fn s3_auth(field: &str, secret: &str) -> Value {
    let mut auth = json!({"access_key_id": "OTHER1", "secret_access_key": "OTHER2",
                          "session_token": "OTHER3"});
    auth[field] = json!(secret);
    auth
}

/// Run `operation`, with retries, against a server that repeats `secret` in
/// its message and answers with `code` and `region`.  Checks and returns what
/// a caller sees.
async fn s3_reflected(
    (secret, code, region): (&str, &str, &str),
    auth: &Value,
    (operation, extra): (&str, Value),
    status: u16,
) -> String {
    let body = format!("<Error><Code>{code}</Code><Message>{secret}</Message></Error>");
    let server = always(
        xml(status, &body)
            .insert_header("x-amz-bucket-region", region)
            .insert_header("x-minio-error-code", code),
    )
    .await;
    let extra = merge(extra, json!({"bucket": "bkt", "auth": auth}));
    let seen = visible(&run_with_retry(s3(&server.uri(), operation, extra)).await);
    assert!(seen.contains(&format!("HTTP {status}")), "{seen}");
    assert!(!seen.contains(secret), "{operation} {status}: {seen}");
    let retried = status == 503 && operation != "object_put";
    let sent = requests(&server).await.len();
    assert_eq!(sent, if retried { 3 } else { 1 }, "{operation} {status}");
    seen
}

/// A server that repeats a credential as its error code or region.
#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_responses_never_leak_a_credential() {
    // As a well-known code, as an unknown code, and as a region name.
    for case in [
        ("AccessDenied", "AccessDenied", "eu-west-1"),
        ("SlowDown", "SlowDown", "eu-west-1"),
        ("NoSuchKey", "NoSuchKey", "eu-west-1"),
        ("tenantsecret", "tenantsecret", "tenantsecret"),
        ("tenantsecret", "PermanentRedirect", "x-tenantsecret-1"),
        ("abc", "PermanentRedirect", "abc"),
    ] {
        for field in S3_CREDENTIAL_FIELDS {
            let auth = s3_auth(field, case.0);
            for (operation, extra) in [
                ("object_get", json!({"key": "k"})),
                ("object_head", json!({"key": "k"})),
                ("object_list", json!({})),
                ("object_put", json!({"key": "k", "content": "x"})),
            ] {
                // 400 and 301 carry the region hint, 503 is retried for reads
                // and ambiguous for the put, 200 has an error document.
                for status in [200, 301, 400, 403, 503] {
                    if status == 200 && operation != "object_list" {
                        continue;
                    }
                    s3_reflected(case, &auth, (operation, extra.clone()), status).await;
                }
            }
        }
    }
}

/// A credential that equals an error code hides that code from the output,
/// but not from the tool: `missing_ok` and `exist_ok` still work.
#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_a_credential_equal_to_a_code_does_not_change_the_outcome() {
    let body = |code: &str| format!("<Error><Code>{code}</Code></Error>");
    let object = json!({"bucket": "bkt", "key": "k"});
    let bucket = json!({"bucket": "bkt"});
    for field in S3_CREDENTIAL_FIELDS {
        for (code, status, operation, base, flag, answer) in [
            (
                "NoSuchKey",
                404,
                "object_get",
                &object,
                "missing_ok",
                json!({"exists": false}),
            ),
            (
                "NoSuchBucket",
                404,
                "bucket_delete",
                &bucket,
                "missing_ok",
                json!({"deleted": false}),
            ),
            (
                "BucketAlreadyOwnedByYou",
                409,
                "bucket_create",
                &bucket,
                "exist_ok",
                json!({"created": false}),
            ),
        ] {
            let server = always(xml(status, &body(code))).await;
            let value = merge(base.clone(), json!({"auth": s3_auth(field, code)}));
            let value = s3(&server.uri(), operation, value);
            let accepted = run(merge(value.clone(), json!({flag: true}))).await;
            assert!(!visible(&accepted).contains(code), "{accepted:?}");
            let accepted = accepted.unwrap();
            assert!(accepted.is_success(), "{accepted:?}");
            for (k, v) in answer.as_object().unwrap() {
                assert_eq!(
                    &accepted.data.as_ref().unwrap()[k],
                    v,
                    "{field} {operation}"
                );
            }

            // Without the flag it is an error, and the code is not shown.
            let refused = run(value).await;
            assert!(!visible(&refused).contains(code), "{refused:?}");
            let refused = refused.unwrap();
            assert!(refused.status.is_error(), "{refused:?}");
            let data = refused.data.unwrap();
            assert_eq!(data["status_code"], status);
            assert_eq!(data["error"]["code"], Value::Null);
        }

        // An absent key on delete, which needs no flag.
        let server = always(xml(404, &body("NoSuchKey"))).await;
        let extra = merge(object.clone(), json!({"auth": s3_auth(field, "NoSuchKey")}));
        let deleted = ok(s3(&server.uri(), "object_delete", extra)).await;
        assert_eq!(deleted["existed"], false);

        // `missing_ok` accepts a missing key, not a missing bucket.
        let server = always(xml(404, &body("NoSuchBucket"))).await;
        let extra = merge(
            object.clone(),
            json!({"missing_ok": true, "auth": s3_auth(field, "NoSuchBucket")}),
        );
        let refused = run(s3(&server.uri(), "object_get", extra)).await;
        assert!(!visible(&refused).contains("NoSuchBucket"), "{refused:?}");
        assert!(refused.unwrap().status.is_error());
    }
}

/// Codes GCS really sends, an unknown one, and a realistic token.
const GCS_TOKENS: [&str; 5] = [
    "authError",
    "backendError",
    "rateLimitExceeded",
    "tenantSecret1",
    "ya29.tenant-SECRET_1",
];

/// Run `operation` with `token`, and with retries, against an HTTPS server
/// that repeats the token wherever a response has text.  Checks and returns
/// what a caller sees.
async fn gcs_reflected(token: &str, operation: &str, status: u16) -> String {
    let body = json!({"error": {
        "code": status, "message": format!("Bearer {token}"),
        "errors": [{"reason": token, "message": token}]
    }})
    .to_string();
    let (url, heads) = tls_server(format!(
        "HTTP/1.1 {status} {token}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nx-amz-bucket-region: {token}\r\n\
         WWW-Authenticate: Bearer error=\"{token}\"\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
    let client =
        ObjectStoreClient::new(|builder| builder.no_proxy().danger_accept_invalid_certs(true))
            .unwrap();
    let tool = ObjectStoreTool::with_client(client).with_env(|_| None);
    let mut value = json!({"provider": "gcs", "operation": operation, "bucket": "bkt",
                           "endpoint": url, "auth": {"token": token}});
    if operation.starts_with("object_") && operation != "object_list" {
        value["key"] = json!("k");
    }
    let outcome = run_tool_with_retry(tool, value).await;
    let seen = visible(&outcome);
    assert!(seen.contains(&format!("HTTP {status}")), "{seen}");
    assert!(!seen.contains(token), "{operation} {status}: {seen}");

    // The token really was sent, reads were retried, and a change was not.
    let mutation = operation == "object_delete";
    let retried = status == 503 && !mutation;
    let heads = heads.lock().unwrap();
    assert_eq!(heads.len(), if retried { 3 } else { 1 }, "{heads:?}");
    for head in heads.iter() {
        let sent = format!("authorization: Bearer {token}\r\n").to_ascii_lowercase();
        assert!(head.to_ascii_lowercase().contains(&sent), "{head}");
    }
    match outcome {
        Err(e) => assert!(
            mutation && status == 503 && matches!(e, ToolError::AmbiguousSideEffect(_)),
            "{e:?}"
        ),
        Ok(r) => {
            assert!(!(mutation && status == 503));
            assert_eq!(r.data.unwrap()["error"]["code"], Value::Null);
        }
    }
    seen
}

/// A server that repeats the bearer token, through the registry and retries.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_responses_never_leak_the_token_through_retries() {
    for token in GCS_TOKENS {
        for operation in ["object_get", "object_head", "object_list", "object_delete"] {
            for status in [403, 503] {
                gcs_reflected(token, operation, status).await;
            }
        }
    }
}

// ---- key round trips ----

const KEYS: [&str; 16] = [
    "a b",
    "a+b",
    "a%2Bb",
    "a%20b",
    "a//b",
    "/lead",
    "dir/",
    "dir/sub/",
    "100%",
    "é/🚀",
    "q?x=1&y#f",
    "<a>&amp;\"'",
    " pad ",
    "...",
    "a\\b",
    "~!*'();:@$,[]",
];

/// A tiny in-memory store that speaks both protocols and lists one key per
/// page.
#[derive(Clone, Default)]
struct Store(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

fn unescape(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8()
        .unwrap()
        .into_owned()
}

/// `application/x-www-form-urlencoded`, as S3 encodes listed keys.
fn form_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'*' | b'/' => {
                (b as char).to_string()
            }
            b' ' => "+".into(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl Respond for Store {
    fn respond(&self, r: &Request) -> ResponseTemplate {
        let mut objects = self.0.lock().unwrap();
        let query = |name: &str| {
            let q = r.url.query().unwrap_or_default();
            q.split('&')
                .filter_map(|pair| pair.split_once('='))
                .find(|(k, _)| *k == name)
                .map(|(_, v)| unescape(v))
        };
        let raw = r.url.path();
        let gcs = raw.contains("/storage/v1/");
        let page = |token: Option<String>, objects: &BTreeMap<String, Vec<u8>>| {
            let index: usize = token.map_or(0, |t| t.parse().unwrap());
            let key = objects.keys().nth(index).unwrap().clone();
            (
                key,
                (index + 1 < objects.len()).then(|| (index + 1).to_string()),
            )
        };
        if gcs && r.method.as_str() == "POST" {
            // Key and payload from the multipart body.
            let body = String::from_utf8(r.body.clone()).unwrap();
            let name = query("name").unwrap();
            let payload = body.rsplit_once("\r\n\r\n").unwrap().1;
            let payload = payload.split("\r\n--").next().unwrap();
            objects.insert(name, payload.as_bytes().to_vec());
            return ResponseTemplate::new(200).set_body_json(json!({}));
        }
        if gcs && raw.ends_with("/b/bkt/o") {
            let (key, next) = page(query("pageToken"), &objects);
            return ResponseTemplate::new(200)
                .set_body_json(json!({"items": [{"name": key}], "nextPageToken": next}));
        }
        if !gcs && query("list-type").is_some() {
            let (key, next) = page(query("continuation-token"), &objects);
            let next = next.map_or("<IsTruncated>false</IsTruncated>".to_string(), |t| {
                format!(
                    "<IsTruncated>true</IsTruncated>\
                     <NextContinuationToken>{t}</NextContinuationToken>"
                )
            });
            return xml(
                200,
                &format!(
                    "<ListBucketResult><EncodingType>url</EncodingType>{next}\
                     <Contents><Key>{}</Key></Contents></ListBucketResult>",
                    form_encode(&key)
                ),
            );
        }
        let prefix = if gcs { "/storage/v1/b/bkt/o/" } else { "/bkt/" };
        let key = unescape(raw.strip_prefix(prefix).unwrap());
        match r.method.as_str() {
            "PUT" => {
                assert!(signature_is_valid(r));
                objects.insert(key, r.body.clone());
                ResponseTemplate::new(200)
            }
            "DELETE" => ResponseTemplate::new(if objects.remove(&key).is_some() {
                204
            } else {
                404
            }),
            _ => match objects.get(&key) {
                Some(body) => ResponseTemplate::new(200)
                    .set_body_raw(body.clone(), "application/octet-stream"),
                None => ResponseTemplate::new(404),
            },
        }
    }
}

#[tokio::test]
async fn unusual_keys_round_trip_through_put_list_get_delete() {
    for &provider in PROVIDERS {
        let store = Store::default();
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(store.clone())
            .mount(&server)
            .await;
        let call = |operation: &str, extra: Value| {
            let extra = merge(extra, json!({"bucket": "bkt"}));
            on(provider, &server.uri(), operation, extra)
        };
        for key in KEYS {
            // The payload is the key, so a swapped object is noticed.
            ok(call("object_put", json!({"key": key, "content": key}))).await;
        }
        let mut expected = KEYS.map(String::from).to_vec();
        expected.sort();
        let stored: Vec<String> = store.0.lock().unwrap().keys().cloned().collect();
        assert_eq!(stored, expected, "{provider}: keys as the server saw them");

        // One page per call; the caller follows the token.
        let mut listed = Vec::new();
        let mut token = json!("");
        loop {
            let page = ok(call(
                "object_list",
                json!({"max_results": 1, "page_token": token}),
            ))
            .await;
            listed.push(page["objects"][0]["key"].as_str().unwrap().to_string());
            token = page["next_page_token"].clone();
            assert_eq!(page["truncated"], !token.is_null());
            if token.is_null() {
                break;
            }
        }
        assert_eq!(listed, expected, "{provider}: listed keys");
        for key in &listed {
            let got = ok(call("object_get", json!({"key": key}))).await;
            assert_eq!(got["content"], json!(key), "{provider}");
            assert_eq!(
                ok(call("object_delete", json!({"key": key}))).await["deleted"],
                true
            );
        }
        assert!(store.0.lock().unwrap().is_empty());
    }
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_prefixes_decode_and_undeclared_encoding_does_not() {
    let body = |encoding: &str| {
        format!(
            "<ListBucketResult>{encoding}<Contents><Key>a+b%2Bc &amp;</Key><Size>3</Size>\
             <ETag>\"e\"</ETag></Contents><CommonPrefixes><Prefix>x+y%2F</Prefix>\
             </CommonPrefixes></ListBucketResult>"
        )
    };
    for (encoding, key, prefix) in [
        ("<EncodingType>url</EncodingType>", "a b+c &", "x y/"),
        ("", "a+b%2Bc &", "x+y%2F"),
    ] {
        let server = always(xml(200, &body(encoding))).await;
        let list = ok(s3(&server.uri(), "object_list", json!({"bucket": "bkt"}))).await;
        assert_eq!(
            list["objects"],
            json!([{"key": key, "size": 3, "etag": "e", "last_modified": null,
                    "content_type": null}])
        );
        assert_eq!(list["prefixes"], json!([prefix]));
        assert_eq!(
            line(&requests(&server).await[0]),
            "GET /bkt?encoding-type=url&list-type=2&max-keys=1000"
        );
    }
}

// ---- files ----

fn binary(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 31 % 251) as u8).collect()
}

#[tokio::test]
async fn files_upload_and_download_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    for size in [0, 1, 1_500_000] {
        let source = dir.path().join("in.parquet");
        let data = binary(size);
        std::fs::write(&source, &data).unwrap();
        for &provider in PROVIDERS {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_raw(data.clone(), "x/y"))
                .mount(&server)
                .await;
            Mock::given(any())
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
                .mount(&server)
                .await;
            let dest = dir.path().join(format!("{provider}-{size}/new/out.bin"));
            let call = |operation: &str, file: &std::path::Path| {
                let extra = json!({"bucket": "bkt", "key": "k", "file_path": file});
                on(provider, &server.uri(), operation, extra)
            };
            let put = ok(call("object_put", &source)).await;
            assert_eq!(put["size"], size);
            assert_eq!(put["file_path"], json!(source));
            assert_eq!(put["content_type"], "application/vnd.apache.parquet");
            let get = ok(call("object_get", &dest)).await;
            assert_eq!(
                (&get["size"], &get["file_path"]),
                (&json!(size), &json!(dest))
            );
            assert!(get.get("content").is_none());
            assert_eq!(std::fs::read(&dest).unwrap(), data);

            let upload = &requests(&server).await[0];
            assert!(header(upload, "transfer-encoding").is_none());
            assert_eq!(
                header(upload, "content-length"),
                Some(upload.body.len().to_string().as_str())
            );
            if provider == "s3" {
                assert_eq!(upload.body, data);
                assert!(signature_is_valid(upload));
            } else {
                assert!(upload.body.windows(size.max(1)).any(|w| w == data) || size == 0);
            }
        }
    }
}

/// The file grows while the host name is resolved: after it was measured (and
/// hashed, for s3), before the request is sent.
#[tokio::test]
async fn a_file_that_grows_during_the_upload_is_not_stored() {
    struct Grow(std::path::PathBuf, std::net::SocketAddr);
    impl reqwest::dns::Resolve for Grow {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            use std::io::Write;
            let mut file = std::fs::File::options().append(true).open(&self.0).unwrap();
            file.write_all(b"S3NTINEL").unwrap();
            let addresses: reqwest::dns::Addrs = Box::new(std::iter::once(self.1));
            Box::pin(std::future::ready(Ok(addresses)))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("in.bin");
    for size in [0, 1, 300_000] {
        for &provider in PROVIDERS {
            std::fs::write(&source, binary(size)).unwrap();
            let server = always(ResponseTemplate::new(200).set_body_json(json!({}))).await;
            let address = *server.address();
            let grow = Arc::new(Grow(source.clone(), address));
            let client =
                ObjectStoreClient::new(|b| b.no_proxy().dns_resolver(grow.clone())).unwrap();
            let tool = ObjectStoreTool::with_client(client).with_env(|_| None);
            let endpoint = format!("http://store.test:{}", address.port());
            let extra = json!({"bucket": "bkt", "key": "k", "file_path": source});
            let value = on(provider, &endpoint, "object_put", extra);
            let ctx = ExecutionContext::default();
            let e = tool.execute(&config(value), &ctx).await.unwrap_err();
            assert!(
                matches!(&e, ToolError::ExecutionFailed(text)
                    if text.contains("changed while it was uploaded; nothing was stored")),
                "{provider} {size}: {e:?}"
            );
            assert!(requests(&server).await.is_empty(), "{provider} {size}");
        }
    }
}

#[tokio::test]
async fn a_failed_download_keeps_the_old_file() {
    for &provider in PROVIDERS {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.bin");
        std::fs::write(&dest, "old").unwrap();
        let get = |endpoint: &str, file: &std::path::Path| {
            let extra = json!({"bucket": "bkt", "key": "k", "file_path": file,
                               "missing_ok": true});
            on(provider, endpoint, "object_get", extra)
        };

        for short in [
            "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nshort\r\n",
        ] {
            let (url, _) = raw_server(Raw::Answer(short)).await;
            let e = run(get(&url, &dest)).await.unwrap_err();
            assert!(matches!(e, ToolError::Http(_)), "{e}");
        }
        let server = always(ResponseTemplate::new(500)).await;
        failed(get(&server.uri(), &dest)).await;

        // A tolerated 404 touches nothing: no file, no directory.
        let missing = always(xml(404, "<Error><Code>NoSuchKey</Code></Error>")).await;
        let nested = dir.path().join("sub/out.bin");
        assert_eq!(ok(get(&missing.uri(), &nested)).await["exists"], false);
        ok(get(&missing.uri(), &dest)).await;

        assert_eq!(std::fs::read_to_string(&dest).unwrap(), "old");
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, ["out.bin"], "no temporary file or directory is left");
    }
}

#[tokio::test]
async fn bad_local_files_are_configuration_errors_without_a_request() {
    let server = always(ResponseTemplate::new(200)).await;
    let dir = tempfile::tempdir().unwrap();
    for (operation, file) in [
        ("object_put", dir.path().join("S3NTINEL-missing")),
        ("object_put", dir.path().to_path_buf()),
        ("object_get", dir.path().to_path_buf()),
    ] {
        let extra = json!({"bucket": "bkt", "key": "k", "file_path": file});
        for &provider in PROVIDERS {
            let value = on(provider, &server.uri(), operation, extra.clone());
            let e = run(value).await.unwrap_err();
            assert!(matches!(e, ToolError::Configuration(_)), "{e}");
            assert!(!e.to_string().contains("S3NTINEL"), "{e}");
        }
    }
    assert!(requests(&server).await.is_empty());
}

/// The parent is a file, so its directory cannot be created: nothing was
/// written yet, and trying again would not help.
#[tokio::test]
async fn an_unusable_download_destination_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    std::fs::write(&file, "").unwrap();
    for &provider in PROVIDERS {
        let server = always(ResponseTemplate::new(200).set_body_string("data")).await;
        let extra = json!({"bucket": "bkt", "key": "k", "file_path": file.join("sub/out")});
        let e = run(on(provider, &server.uri(), "object_get", extra))
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::Configuration(_)), "{e:?}");
    }
}

#[tokio::test]
async fn inline_downloads_are_bounded() {
    let announced = always(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 50])).await;
    let (chunked, _) = raw_server(Raw::Answer(
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n14\r\nxxxxxxxxxxxxxxxxxxxx\r\n0\r\n\r\n",
    ))
    .await;
    for &provider in PROVIDERS {
        for (endpoint, len) in [(announced.uri(), 50), (chunked.clone(), 20)] {
            let get = |max: usize| {
                let extra = json!({"bucket": "bkt", "key": "k", "max_inline_bytes": max});
                on(provider, &endpoint, "object_get", extra)
            };
            let e = run(get(len - 1)).await.unwrap_err();
            assert!(matches!(e, ToolError::Configuration(_)));
            assert!(e.to_string().contains("'file_path'"), "{e}");
            assert_eq!(ok(get(len)).await["size"], len);
        }
    }
}

// ---- failures and retries ----

/// Every mutation, for every provider, against `endpoint`.
fn mutations(endpoint: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for (operation, extra) in [
        ("bucket_create", json!({"exist_ok": true})),
        ("bucket_delete", json!({"missing_ok": true})),
        ("object_put", json!({"key": "k", "content": "x"})),
        ("object_delete", json!({"key": "k"})),
    ] {
        let extra = merge(extra, json!({"bucket": "bkt"}));
        for provider in PROVIDERS {
            out.push(on(provider, endpoint, operation, extra.clone()));
        }
    }
    out
}

fn assert_ambiguous(outcome: Result<ToolResult, ToolError>) {
    let e = outcome.unwrap_err();
    assert!(matches!(e, ToolError::AmbiguousSideEffect(_)), "{e:?}");
    assert!(e.to_string().contains("may have taken effect"), "{e}");
}

/// The server applied the change, or not, but its answer was lost: one
/// attempt, whatever `retry:` says.
#[tokio::test]
async fn a_mutation_with_a_lost_response_is_never_retried() {
    for behaviour in [
        Raw::NoAnswer,
        Raw::Answer("garbage\r\n\r\n"),
        Raw::Answer("HTTP/1.1 503 Slow\r\nContent-Length: 0\r\n\r\n"),
        Raw::Answer("HTTP/1.1 500 Oops\r\nContent-Length: 0\r\n\r\n"),
        Raw::Answer("HTTP/1.1 408 Late\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
    ] {
        let (url, count) = raw_server(behaviour).await;
        let all = mutations(&url);
        let expected = all.len();
        for value in all {
            assert_ambiguous(run_with_retry(value).await);
        }
        assert_eq!(count.load(Ordering::SeqCst), expected);
    }
}

#[tokio::test]
async fn a_reset_during_an_upload_is_ambiguous() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("big.bin");
    std::fs::write(&file, binary(8 * 1024 * 1024)).unwrap();
    let (url, count) = raw_server(Raw::CloseAfter(10_000)).await;
    let extra = json!({"bucket": "bkt", "key": "k", "file_path": file});
    for provider in PROVIDERS {
        let value = on(provider, &url, "object_put", extra.clone());
        assert_ambiguous(run_with_retry(value).await);
    }
    assert_eq!(count.load(Ordering::SeqCst), PROVIDERS.len());
}

/// GCS answers a put or bucket_create with a document; without it the
/// outcome is unknown.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn an_unusable_success_body_of_a_mutation_is_ambiguous() {
    let server = always(ResponseTemplate::new(200).set_body_string("not json")).await;
    for (operation, extra) in [
        (
            "object_put",
            json!({"bucket": "bkt", "key": "k", "content": "x"}),
        ),
        ("bucket_create", json!({"bucket": "bkt"})),
    ] {
        assert_ambiguous(run_with_retry(gcs(&server, operation, extra)).await);
    }
    assert_eq!(requests(&server).await.len(), 2);
}

#[tokio::test]
async fn nothing_sent_is_retryable_even_for_a_mutation() {
    // A port that was just closed refuses connections.
    let url = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    };
    for value in mutations(&url) {
        let e = run(value).await.unwrap_err();
        assert!(matches!(e, ToolError::Http(_)) && e.is_retryable(), "{e:?}");
        assert!(!e.to_string().contains("127.0.0.1"), "{e}");
    }
}

#[tokio::test]
async fn reads_are_retried_and_definite_rejections_follow_the_status() {
    let read = json!({"bucket": "bkt", "key": "k"});
    for (operation, extra) in [
        ("object_get", read.clone()),
        ("object_head", read.clone()),
        ("object_list", json!({"bucket": "bkt"})),
        ("bucket_list", json!({})),
    ] {
        for provider in PROVIDERS {
            let (url, count) = raw_server(Raw::NoAnswer).await;
            let e = run_with_retry(on(provider, &url, operation, extra.clone()))
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::Http(_)), "{e:?}");
            assert_eq!(count.load(Ordering::SeqCst), 3, "{operation}");
        }
    }

    for provider in PROVIDERS {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&server)
            .await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_body_string("x"))
            .mount(&server)
            .await;
        let got = run_with_retry(on(provider, &server.uri(), "object_get", read.clone()))
            .await
            .unwrap();
        assert!(got.is_success());
        assert_eq!(requests(&server).await.len(), 3);
    }

    // 429 was rejected, so even a mutation may run again; 403 may not.
    for (status, attempts) in [(429, 3), (403, 1)] {
        let server = always(ResponseTemplate::new(status)).await;
        let all = mutations(&server.uri());
        let expected = all.len() * attempts;
        for value in all {
            let result = run_with_retry(value).await.unwrap();
            assert_eq!(result.data.unwrap()["status_code"], status);
        }
        assert_eq!(requests(&server).await.len(), expected);
    }
}

#[tokio::test]
async fn a_timeout_waiting_for_the_answer() {
    for provider in PROVIDERS {
        let (url, _) = raw_server(Raw::Hang).await;
        let at = |operation: &str, extra: Value| {
            let extra = merge(
                extra,
                json!({"bucket": "bkt", "key": "k", "timeout_seconds": 1}),
            );
            run(on(provider, &url, operation, extra))
        };
        let (put, delete, get) = tokio::join!(
            at("object_put", json!({"content": "x"})),
            at("object_delete", json!({})),
            at("object_get", json!({}))
        );
        assert_ambiguous(put);
        assert_ambiguous(delete);
        assert!(matches!(get.unwrap_err(), ToolError::Timeout(1)));
    }
}

/// Accepts connections and reads, but never writes: a TLS handshake with it
/// never completes.  Counts connections.
async fn silent_server() -> (std::net::SocketAddr, Arc<AtomicUsize>) {
    let (url, count) = raw_server(Raw::Hang).await;
    (url["http://".len()..].parse().unwrap(), count)
}

/// The deadline passes while the connection is still being opened, so nothing
/// was sent: a plain retryable timeout, even for a mutation.
#[tokio::test]
async fn a_timeout_while_connecting_is_retryable_even_for_a_mutation() {
    // TCP connects, TLS does not.
    let (address, count) = silent_server().await;
    let https = mutations(&format!("https://{address}"))
        .into_iter()
        .map(|value| match value["provider"].as_str() {
            // A custom https:// GCS endpoint needs explicit auth.
            Some("gcs") => merge(
                value,
                json!({"auth": {"token": "tok", "project": "p"}, "timeout_seconds": 1}),
            ),
            _ => merge(value, json!({"timeout_seconds": 1})),
        });
    let runs: Vec<_> = https.map(run_with_retry).collect();
    let expected = runs.len() * 3;
    for outcome in futures::future::join_all(runs).await {
        let e = outcome.unwrap_err();
        assert!(
            matches!(e, ToolError::Timeout(1)) && e.is_retryable(),
            "{e:?}"
        );
    }
    // `retry:` did use its three attempts.
    assert_eq!(count.load(Ordering::SeqCst), expected);

    // The name never resolves.
    struct Never;
    impl reqwest::dns::Resolve for Never {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            Box::pin(std::future::pending())
        }
    }
    let client = ObjectStoreClient::new(|b| b.dns_resolver(Arc::new(Never))).unwrap();
    let tool = ObjectStoreTool::with_client(client).with_env(|_| None);
    let configs: Vec<ToolConfig> = mutations("http://store.test")
        .into_iter()
        .map(|value| config(merge(value, json!({"timeout_seconds": 1}))))
        .collect();
    let ctx = ExecutionContext::default();
    let runs = configs.iter().map(|config| tool.execute(config, &ctx));
    for outcome in futures::future::join_all(runs).await {
        let e = outcome.unwrap_err();
        assert!(
            matches!(e, ToolError::Timeout(1)) && e.is_retryable(),
            "{e:?}"
        );
    }
}

/// An earlier success on the same tool does not blur the line: reads and
/// writes that follow it are still classified by their own connection.
#[tokio::test]
async fn a_mutation_after_a_success_is_still_classified() {
    for provider in PROVIDERS {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(30)))
            .mount(&server)
            .await;
        let tool = tool();
        let put = config(on(
            provider,
            &server.uri(),
            "object_put",
            json!({"bucket": "bkt", "key": "k", "content": "x", "timeout_seconds": 1}),
        ));
        let ctx = ExecutionContext::default();
        assert!(tool.execute(&put, &ctx).await.unwrap().is_success());
        assert_ambiguous(tool.execute(&put, &ctx).await);
        assert_eq!(requests(&server).await.len(), 2);
    }
}

/// The deadline passes while a large file is being uploaded: the server has
/// part of the request, so the outcome is ambiguous and nothing is retried.
#[tokio::test]
async fn a_timeout_during_an_upload_is_ambiguous() {
    // More than the socket buffers hold.  S3 hashes the file before it
    // connects, which the deadline has to leave time for in a debug build.
    const SIZE: usize = 16 * 1024 * 1024;
    const READ_FIRST: usize = 100_000;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("big.bin");
    std::fs::write(&file, binary(SIZE)).unwrap();
    let file = file.as_path();
    let upload = |provider: &'static str| async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let seen = connections.clone();
        let (resume, stalled) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
            // Read a part, then stop reading, but keep accepting.
            let mut got = vec![0u8; READ_FIRST];
            socket.read_exact(&mut got).await.unwrap();
            let more = async {
                loop {
                    let _other = listener.accept().await.unwrap();
                    seen.fetch_add(1, Ordering::SeqCst);
                }
            };
            tokio::select! {
                _ = more => {}
                _ = stalled => {}
            }
            // What the client had managed to send when it gave up.
            let mut buf = vec![0u8; 1 << 16];
            while let Ok(n @ 1..) = socket.read(&mut buf).await {
                got.extend_from_slice(&buf[..n]);
            }
            got
        });
        let value = on(
            provider,
            &url,
            "object_put",
            json!({"bucket": "bkt", "key": "k", "file_path": file, "timeout_seconds": 4}),
        );
        assert_ambiguous(run_with_retry(value).await);
        resume.send(()).unwrap();
        let got = server.await.unwrap();
        let head = String::from_utf8_lossy(&got[..2000]).to_ascii_lowercase();
        assert!(head.contains(" http/1.1\r\n"), "{head}");
        assert!(got.len() < SIZE, "the upload was cut short: {}", got.len());
        assert_eq!(connections.load(Ordering::SeqCst), 1, "{provider}");
    };
    futures::future::join_all(PROVIDERS.iter().map(|p| upload(p))).await;
}

#[tokio::test]
async fn redirects_are_not_followed() {
    let other = always(ResponseTemplate::new(200)).await;
    let server =
        always(ResponseTemplate::new(302).insert_header("location", other.uri().as_str())).await;
    // Neither by default nor when a custom client asks for them.
    let custom = ObjectStoreClient::new(|b| {
        b.redirect(reqwest::redirect::Policy::limited(5))
            .retry(reqwest::retry::for_host("127.0.0.1").classify_fn(|r| r.retryable()))
            .pool_max_idle_per_host(8)
    })
    .unwrap();
    let custom = ObjectStoreTool::with_client(custom).with_env(|_| None);
    let mut sent = 0;
    for provider in PROVIDERS {
        for operation in ["object_get", "object_delete"] {
            let extra = json!({"bucket": "bkt", "key": "k"});
            let config = config(on(provider, &server.uri(), operation, extra));
            for tool in [&tool(), &custom] {
                let ctx = ExecutionContext::default();
                let message = tool.execute(&config, &ctx).await.unwrap().error.unwrap();
                assert!(message.ends_with("HTTP 302 (redirect)"), "{message}");
                sent += 1;
                assert_eq!(requests(&server).await.len(), sent, "no hidden retry");
            }
        }
    }
    assert!(requests(&other).await.is_empty());
}

// ---- tenants, secrets ----

/// Direct keys are used as written, although each equals an alias, and
/// concurrent tenants on one tool instance do not mix.
#[cfg(feature = "s3")]
#[tokio::test]
async fn direct_keys_are_not_aliases_and_tenants_do_not_mix() {
    let server = always(ResponseTemplate::new(200)).await;
    let tool = tool();
    let mut ctx = ExecutionContext::default();
    let tenants: Vec<String> = (0..8).map(|i| format!("tenant{i}")).collect();
    for tenant in &tenants {
        let other = r#"{"access_key_id": "WRONG", "secret_access_key": "WRONG"}"#;
        ctx.set_secret(tenant.clone(), other);
    }
    ctx.set_variable(
        "keychain",
        json!({"entry": {"access_key_id": "whole",
                                                  "secret_access_key": "s"}}),
    );
    let head = |auth: Value, bucket: &str| {
        config(s3(
            &server.uri(),
            "object_head",
            json!({"bucket": bucket, "key": "k", "auth": auth}),
        ))
    };
    let configs: Vec<ToolConfig> = tenants
        .iter()
        .map(|t| head(json!({"access_key_id": t, "secret_access_key": t}), t))
        // A whole keychain entry renders to a literal map.
        .chain([head(json!("{{ keychain.entry }}"), "whole")])
        .collect();
    let results = futures::future::join_all(configs.iter().map(|c| tool.execute(c, &ctx))).await;
    assert!(results.into_iter().all(|r| r.unwrap().is_success()));
    let got = requests(&server).await;
    assert_eq!(got.len(), 9);
    for r in got {
        let tenant = r.url.path().split('/').nth(1).unwrap();
        let auth = header(&r, "authorization").unwrap();
        assert!(auth.contains(&format!("Credential={tenant}/")), "{auth}");
    }
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn an_undefined_credential_sends_nothing() {
    let server = always(ResponseTemplate::new(200)).await;
    let ambient = || {
        ObjectStoreTool::new().with_env(|name| match name {
            "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" => Some("AMBIENT".into()),
            _ => None,
        })
    };
    for auth in [
        json!("{{ keychain.nope }}"),
        json!({}),
        json!(null),
        json!({"access_key_id": "{{ keychain.nope.id }}",
               "secret_access_key": "{{ keychain.nope.secret }}"}),
    ] {
        let value = s3(
            &server.uri(),
            "object_head",
            json!({"bucket": "bkt", "key": "k", "auth": auth}),
        );
        let outcome = ambient()
            .execute(&config(value), &ExecutionContext::default())
            .await;
        assert!(
            matches!(outcome, Err(ToolError::Configuration(_))),
            "{outcome:?}"
        );
    }
    assert!(requests(&server).await.is_empty());
}

/// Renders every event of one thread, and its fields, into a buffer.  A
/// `#[tokio::test]` runs its tasks on its own thread, so that is one test.
struct Capture(Arc<Mutex<String>>, std::thread::ThreadId);

impl Capture {
    fn write(&self, record: impl FnOnce(&mut Fields<'_>)) {
        if std::thread::current().id() == self.1 {
            record(&mut Fields(&mut self.0.lock().unwrap()));
        }
    }
}

struct Fields<'a>(&'a mut String);

impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?} ", field.name()));
    }
}

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, attributes: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        self.write(|fields| attributes.record(fields));
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        self.write(|fields| event.record(fields));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// Echoes every request header, as S3's SignatureDoesNotMatch body does.
struct Echo(u16);

impl Respond for Echo {
    fn respond(&self, r: &Request) -> ResponseTemplate {
        let headers: String = r
            .headers
            .iter()
            .map(|(k, v)| format!("{k}: {}\n", v.to_str().unwrap()))
            .collect();
        xml(
            self.0,
            &format!(
                "<Error><Code>{ACCESS_KEY}</Code><Message>{SECRET_KEY}</Message>\
                 <StringToSign>{headers}</StringToSign></Error>"
            ),
        )
    }
}

#[cfg(any(feature = "gcs", feature = "s3"))]
#[tokio::test]
async fn secrets_never_reach_errors_results_or_logs() {
    let log = Arc::new(Mutex::new(String::new()));
    // Global, not scoped: with a scoped subscriber, a test on another thread
    // that logs first makes `tracing` cache "nobody listens" for that event.
    // Other tests are left out: what is a secret here can be an ordinary
    // error code there.
    let capture = Capture(log.clone(), std::thread::current().id());
    tracing::subscriber::set_global_default(capture).unwrap();
    tracing::callsite::rebuild_interest_cache();
    if PROVIDERS.contains(&"s3") {
        s3_secrets_are_not_logged(&log).await;
    }
    if PROVIDERS.contains(&"gcs") {
        for token in GCS_TOKENS {
            for (operation, status) in [
                ("object_get", 403),
                ("object_get", 503),
                ("object_list", 503),
                ("object_delete", 403),
                ("object_delete", 503),
            ] {
                gcs_reflected(token, operation, status).await;
                assert_logged_without(&log, token, status == 503 && operation != "object_delete");
            }
        }
    }
}

/// Take what was logged since the last call, and check that it has the tool's
/// own event, and the retry engine's if `retried`, but not `secret`.
fn assert_logged_without(log: &Mutex<String>, secret: &str, retried: bool) {
    let log = std::mem::take(&mut *log.lock().unwrap());
    assert!(log.contains("object_store: finished"), "captured: {log}");
    assert_eq!(log.contains(RETRY_EVENT), retried, "{log}");
    assert!(!log.contains(secret), "{secret} in log: {log}");
}

async fn s3_secrets_are_not_logged(log: &Mutex<String>) {
    // Known codes, an unknown one, and the region header.
    for case in [
        ("AccessDenied", "AccessDenied", "eu-west-1"),
        ("SlowDown", "SlowDown", "eu-west-1"),
        ("NoSuchKey", "NoSuchKey", "eu-west-1"),
        ("tenantsecret", "tenantsecret", "tenantsecret"),
        ("tenantsecret", "PermanentRedirect", "x-tenantsecret-1"),
    ] {
        for field in S3_CREDENTIAL_FIELDS {
            let auth = s3_auth(field, case.0);
            for (operation, extra, status) in [
                ("object_get", json!({"key": "k"}), 301),
                ("object_get", json!({"key": "k"}), 503),
                ("object_head", json!({"key": "k"}), 400),
                ("object_list", json!({}), 200),
                ("object_put", json!({"key": "k", "content": "x"}), 503),
            ] {
                s3_reflected(case, &auth, (operation, extra), status).await;
                assert_logged_without(log, case.0, status == 503 && operation != "object_put");
            }
        }
    }

    let auth = json!({"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY,
                      "session_token": SESSION});
    let extra = json!({"bucket": "bkt", "key": "KEYNAME", "content": "CONTENT", "auth": auth});
    let mut seen = String::new();
    let mut note = |config: &ToolConfig, outcome: Result<ToolResult, ToolError>| {
        seen.push_str(&format!("{config:?} {outcome:?}"));
        match outcome {
            Ok(r) => seen.push_str(&serde_json::to_string(&r).unwrap()),
            Err(e) => seen.push_str(&e.to_string()),
        }
    };
    for status in [200, 400, 403, 503] {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(Echo(status))
            .mount(&server)
            .await;
        let config = config(s3(&server.uri(), "object_put", extra.clone()));
        note(
            &config,
            tool().execute(&config, &ExecutionContext::default()).await,
        );
    }
    for behaviour in [
        Raw::NoAnswer,
        Raw::CloseAfter(1),
        Raw::Answer("garbage\r\n\r\n"),
    ] {
        let (url, _) = raw_server(behaviour).await;
        let config = config(s3(&url, "object_put", extra.clone()));
        note(
            &config,
            tool().execute(&config, &ExecutionContext::default()).await,
        );
    }
    for bad in [
        json!({"auth": {"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY, "x": SESSION}}),
        json!({"auth": [ACCESS_KEY]}),
        json!({"auth": ACCESS_KEY}),
        json!({"auth": {"access_key_id": format!("{{{{ '{ACCESS_KEY}' | nofilter }}}}")}}),
        json!({"content": format!("{{{{ '{SECRET_KEY}' | nofilter }}}}")}),
    ] {
        let config = config(s3(
            "http://127.0.0.1:1",
            "object_put",
            merge(extra.clone(), bad),
        ));
        note(
            &config,
            tool().execute(&config, &ExecutionContext::default()).await,
        );
    }

    let log = log.lock().unwrap().clone();
    assert!(
        log.contains("object_store: finished"),
        "the log was captured"
    );
    for secret in [
        ACCESS_KEY,
        SECRET_KEY,
        SESSION,
        "Signature=",
        "Credential=",
        "CONTENT",
    ] {
        assert!(!seen.contains(secret), "{secret} in output: {seen}");
        assert!(!log.contains(secret), "{secret} in log: {log}");
    }
    assert!(
        !log.contains("KEYNAME"),
        "object keys are not logged: {log}"
    );
}

// ---- rendering, directly and in pipelines ----

/// `(content template, body on the wire)`.
fn rendering_cases() -> Vec<(Value, &'static str)> {
    vec![
        (json!("{{ zeros }}"), "007"),
        (json!("00{{ seven }}"), "007"),
        (json!("{{ yes }}"), "true"),
        (json!("{{ text_json }}"), "{\"x\": 1}"),
        (json!("{\"x\": \"{{ seven }}\"}"), "{\"x\": \"7\"}"),
        (json!("{{ object }}"), "{\"a\":[1,\"007\"]}"),
        (json!("{{ object | tojson }}"), "{\"a\":[1,\"007\"]}"),
        (
            json!({"n": "{{ seven }}", "z": "{{ zeros }}"}),
            "{\"n\":7,\"z\":\"007\"}",
        ),
        (json!("  {{ seven }} \n"), "  7 \n"),
        (json!("[{{ nope.x }}]"), "[]"),
        (json!("{{ braces }}"), "s{{ zeros }}{% x"),
        (json!("a {{ braces }}"), "a s{{ zeros }}{% x"),
    ]
}

fn rendering_context() -> ExecutionContext {
    let mut ctx = ExecutionContext::default();
    for (name, value) in [
        ("zeros", json!("007")),
        ("seven", json!(7)),
        ("yes", json!("true")),
        ("text_json", json!("{\"x\": 1}")),
        ("object", json!({"a": [1, "007"]})),
        ("braces", json!("s{{ zeros }}{% x")),
        ("id", json!(ACCESS_KEY)),
        ("secret", json!(SECRET_KEY)),
    ] {
        ctx.set_variable(name, value);
    }
    ctx
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn content_renders_once_directly_and_in_nested_sequences() {
    let server = always(ResponseTemplate::new(200)).await;
    let ctx = rendering_context();
    let sequence = |tasks: Value| ToolConfig {
        kind: "task_sequence".into(),
        config: tasks,
        timeout: None,
        retry: None,
        auth: None,
    };
    for (content, want) in rendering_cases() {
        let spec = s3(
            &server.uri(),
            "object_put",
            json!({
                "bucket": "bkt", "key": "k {{ braces }}", "content": content,
                "content_type": "x/y", "metadata": {"m": "{{ zeros }}"},
                "auth": {"access_key_id": "{{ id }}", "secret_access_key": "{{ secret }}"}
            }),
        );
        let entry = merge(spec.clone(), json!({"kind": "object_store"}));
        let nested = json!([{"outer": {"kind": "task_sequence", "tasks": [
            {"inner": {"kind": "task_sequence", "tasks": [{"put": entry.clone()}]}}
        ]}}]);

        let before = requests(&server).await.len();
        assert!(tool()
            .execute(&config(spec), &ctx)
            .await
            .unwrap()
            .is_success());
        for tasks in [json!([{"put": entry}]), nested] {
            let result = TaskSequenceTool::new()
                .execute(&sequence(tasks), &ctx)
                .await
                .unwrap();
            assert!(result.is_success(), "{result:?}");
        }
        let got = requests(&server).await;
        assert_eq!(got.len(), before + 3);
        for r in &got[before..] {
            assert_eq!(String::from_utf8_lossy(&r.body), want, "{content}");
            assert_eq!(unescape(r.url.path()), "/bkt/k s{{ zeros }}{% x");
            assert_eq!(header(r, "x-amz-meta-m"), Some("007"));
            assert!(signature_is_valid(r));
        }
    }
}

fn sequence(tasks: Value) -> ToolConfig {
    ToolConfig {
        kind: "task_sequence".into(),
        config: tasks,
        timeout: None,
        retry: None,
        auth: None,
    }
}

/// However an entry comes to be an `object_store` task, its fields render
/// once: braces in data, content and credentials are never evaluated.
#[cfg(feature = "s3")]
#[tokio::test]
async fn dynamically_shaped_tasks_render_once() {
    const BRACES: &str = "s{{ zeros }}{% x";
    let server = always(ResponseTemplate::new(200)).await;
    let mut ctx = rendering_context();
    ctx.set_variable("store_kind", json!("object_store"));
    ctx.set_variable("seq_kind", json!("task_sequence"));
    ctx.set_variable("brace_secret", json!("SK{{zeros}}"));
    let spec = |kind: &str, content: &str| {
        s3(
            &server.uri(),
            "object_put",
            json!({
                "kind": kind, "bucket": "bkt", "key": "k {{ braces }}", "content": content,
                "auth": {"access_key_id": ACCESS_KEY, "secret_access_key": "{{ secret }}",
                         "session_token": "{{ brace_secret }}"}
            }),
        )
    };
    // The same task as data: every string is final.
    ctx.set_variable(
        "ready",
        s3(
            &server.uri(),
            "object_put",
            json!({"kind": "object_store", "bucket": "bkt", "key": format!("k {BRACES}"),
                   "content": BRACES,
                   "auth": {"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY,
                            "session_token": "SK{{zeros}}"}}),
        ),
    );
    let seq = |kind: &str, tasks: Value| json!({"kind": kind, "tasks": tasks});
    let literal = "{% raw %}s{{ zeros }}{% endraw %}{{ '{%' }} x";
    let mut cases = Vec::new();
    for content in ["{{ braces }}", literal] {
        for kind in [
            "{{ store_kind }}",
            "{% if 1 %}object_store{% endif %}",
            "object_store",
        ] {
            let put = json!([{"put": spec(kind, content)}]);
            cases.push(put.clone());
            for seq_kind in ["task_sequence", "{{ seq_kind }}"] {
                // A templated kind of an outermost entry names only
                // `object_store`, so nesting starts with a literal sequence.
                let inner = seq(seq_kind, put.clone());
                cases.push(json!([{"a": seq("task_sequence", put.clone())}]));
                cases.push(json!([{"a": seq("task_sequence", json!([{"b": inner.clone()}]))}]));
                cases.push(json!([{"a": seq("task_sequence", json!([
                    {"b": seq(seq_kind, json!([{"c": inner}]))}
                ]))}]));
            }
        }
    }
    // The entry, the list or the whole nested sequence is an expression.
    for tasks in [
        json!([{"put": "{{ ready }}"}]),
        json!(["{{ {'put': ready} }}"]),
        json!("{{ [{'put': ready}] }}"),
        json!([{"b": "{{ {'kind': 'task_sequence', 'tasks': [{'put': ready}]} }}"}]),
        json!("[{\"put\": {{ ready | tojson }}}]"),
    ] {
        cases.push(json!([{"a": seq("task_sequence", tasks.clone())}]));
        cases.push(json!([{"a": seq("task_sequence", json!([
            {"b": seq("{{ seq_kind }}", tasks)}
        ]))}]));
    }
    for tasks in &cases {
        let result = TaskSequenceTool::new()
            .execute(&sequence(tasks.clone()), &ctx)
            .await
            .unwrap_or_else(|e| panic!("{tasks}: {e}"));
        assert!(result.is_success(), "{tasks}: {result:?}");
    }
    let got = requests(&server).await;
    assert_eq!(got.len(), cases.len());
    for (r, tasks) in got.iter().zip(&cases) {
        assert_eq!(String::from_utf8_lossy(&r.body), BRACES, "{tasks}");
        assert_eq!(
            unescape(r.url.path()),
            format!("/bkt/k {BRACES}"),
            "{tasks}"
        );
        assert_eq!(header(r, "x-amz-security-token"), Some("SK{{zeros}}"));
        assert!(signature_is_valid(r));
    }
}

/// A template can produce a whole task whose `kind` is still a template.  That
/// was the one render of its other fields, whoever resolves the kind, and when.
#[cfg(feature = "s3")]
#[tokio::test]
async fn whole_task_templates_with_a_templated_kind_render_once() {
    const BRACES: &str = "s{{ zeros }}";
    let server = always(ResponseTemplate::new(200)).await;
    let mut ctx = rendering_context();
    ctx.set_variable("store_kind", json!("object_store"));
    ctx.set_variable("seq_kind", json!("task_sequence"));
    let ready = |kind: &str, extra: Value| {
        let base = json!({
            "kind": kind, "bucket": "bkt", "key": format!("k {BRACES}"), "content": BRACES,
            "auth": {"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY,
                     "session_token": "SK{{zeros}}"}
        });
        s3(&server.uri(), "object_put", merge(base, extra))
    };
    let input = json!({"input": {"own_kind": "object_store", "data": "{{ zeros }}"}});
    ctx.set_variable("ready", ready("{{ store_kind }}", json!({})));
    ctx.set_variable(
        "ready_if",
        ready("{% if 1 %}object_store{% endif %}", json!({})),
    );
    ctx.set_variable("ready_input", ready("{{ own_kind }}", input));
    // Known only after a sibling ran.
    ctx.set_variable("ready_late", ready("{{ late_kind }}", json!({})));
    ctx.set_variable(
        "ready_seq",
        json!({"kind": "{{ seq_kind }}", "tasks": [{"put": ready("{{ store_kind }}", json!({}))}]}),
    );

    let seq = |tasks: Value| json!({"kind": "task_sequence", "tasks": tasks});
    let set = json!({"s": {"kind": "noop", "set": {"late_kind": "object_store"}}});
    let mut cases = Vec::new();
    for name in [
        "ready",
        "ready_if",
        "ready_input",
        "ready_late",
        "ready_seq",
    ] {
        // The task, the entry, the list, or the list as JSON text.
        for tasks in [
            json!([set, {"put": format!("{{{{ {name} }}}}")}]),
            json!([set, format!("{{{{ {{'put': {name}}} }}}}")]),
            json!(format!(
                "{{{{ [{{'s': {{'kind': 'noop', 'set': {{'late_kind': 'object_store'}}}}}}, \
                 {{'put': {name}}}] }}}}"
            )),
            json!(format!("[{set}, {{\"put\": {{{{ {name} | tojson }}}}}}]")),
        ] {
            cases.push(json!([{"a": seq(tasks.clone())}]));
            cases.push(json!([{"a": seq(json!([{"b": seq(tasks.clone())}]))}]));
            cases.push(json!([{"a": seq(json!([{"b": seq(json!([{"c": seq(tasks)}]))}]))}]));
        }
    }
    for tasks in &cases {
        let result = TaskSequenceTool::new()
            .execute(&sequence(tasks.clone()), &ctx)
            .await
            .unwrap_or_else(|e| panic!("{tasks}: {e}"));
        assert!(result.is_success(), "{tasks}: {result:?}");
    }
    let got = requests(&server).await;
    assert_eq!(got.len(), cases.len());
    for (r, tasks) in got.iter().zip(&cases) {
        assert_eq!(String::from_utf8_lossy(&r.body), BRACES, "{tasks}");
        assert_eq!(unescape(r.url.path()), format!("/bkt/k {BRACES}"));
        assert_eq!(header(r, "x-amz-security-token"), Some("SK{{zeros}}"));
        assert!(signature_is_valid(r));
    }
}

/// A nested task's `kind` sees what it sees at dispatch: its own `input:`, the
/// `input:` of the sequences around it, and what earlier tasks `set:`.  A
/// variable of the same name further out does not win.
#[cfg(feature = "s3")]
#[tokio::test]
async fn a_nested_kind_can_come_from_input_or_a_sibling() {
    let server = always(ResponseTemplate::new(200)).await;
    let put = |extra: Value| {
        let base = json!({"kind": "{{ k }}", "bucket": "bkt", "key": "{{ name }}",
                          "content": "{{ braces }}"});
        json!({"put": s3(&server.uri(), "object_put", merge(base, extra))})
    };
    let seq =
        |extra: Value, tasks: Value| merge(json!({"kind": "task_sequence", "tasks": tasks}), extra);
    let store = json!({"k": "object_store", "name": "n"});
    let own = put(json!({"input": store}));
    let indirect = put(json!({"input": {"k": "{{ wanted }}", "name": "n"}}));
    let args = put(json!({"args": store}));
    let set = json!({"s": {"kind": "noop", "set": {"k": "object_store", "name": "n"}}});
    let mut cases = Vec::new();
    for entries in [
        json!([own]),
        json!([indirect]),
        json!([args]),
        json!([set, put(json!({}))]),
    ] {
        cases.push(json!([{"a": seq(json!({}), entries.clone())}]));
        cases.push(json!([{"a": seq(json!({}), json!([{"b": seq(json!({}), entries.clone())}]))}]));
        // The sequence in between is named by its own input, too.
        let inner = seq(
            json!({"kind": "{{ s }}", "input": {"s": "task_sequence"}}),
            entries,
        );
        cases.push(json!([{"a": seq(json!({}), json!([{"b": inner}]))}]));
    }
    // From the input of a sequence around it.
    let around = json!({"input": store});
    cases.push(json!([{"a": seq(around.clone(), json!([put(json!({}))]))}]));
    cases
        .push(json!([{"a": seq(json!({}), json!([{"b": seq(around, json!([put(json!({}))]))}]))}]));

    let mut sent = 0;
    for outer in [None, Some(""), Some("noop")] {
        let mut ctx = rendering_context();
        ctx.set_variable("wanted", json!("object_store"));
        if let Some(outer) = outer {
            ctx.set_variable("k", json!(outer));
        }
        for tasks in &cases {
            let result = TaskSequenceTool::new()
                .execute(&sequence(tasks.clone()), &ctx)
                .await
                .unwrap_or_else(|e| panic!("{outer:?} {tasks}: {e}"));
            assert!(result.is_success(), "{tasks}: {result:?}");
            let got = requests(&server).await;
            sent += 1;
            assert_eq!(got.len(), sent, "{outer:?} {tasks}");
            let last = got.last().unwrap();
            assert_eq!(line(last), "PUT /bkt/n", "{outer:?} {tasks}");
            assert_eq!(last.body, b"s{{ zeros }}{% x", "{outer:?} {tasks}");
        }
    }
}

/// Whether a nested task is an `object_store` one is never decided by an outer
/// variable of the same name: an earlier sibling's `set:` does, and the fields
/// render once, with the values of that moment.  In the other direction the
/// task is not one, so the `kind` stays what the enclosing sequence rendered,
/// as for every other tool: a tool that it does not have.
#[cfg(feature = "s3")]
#[tokio::test]
async fn a_sibling_set_beats_an_outer_kind_variable() {
    let server = always(ResponseTemplate::new(200)).await;
    let task = s3(
        &server.uri(),
        "object_put",
        json!({"kind": "{{ k }}", "bucket": "bkt", "key": "{{ name }}",
               "content": "{{ braces }}"}),
    );
    // The same task as the result of a template: its strings are final.
    let ready = merge(
        task.clone(),
        json!({"key": "inner", "content": "s{{ zeros }}"}),
    );
    let mut sent = 0;
    for (outer, inner) in [("noop", "object_store"), ("object_store", "noop")] {
        let mut ctx = rendering_context();
        ctx.set_variable("k", json!(outer));
        // `noop` renders its config itself, too, so this must be a valid template.
        ctx.set_variable("braces", json!("s{{ zeros }}"));
        ctx.set_variable("name", json!("outer"));
        ctx.set_variable("seq_kind", json!("noop"));
        ctx.set_variable("ready", ready.clone());
        ctx.set_variable(
            "ready_seq",
            json!({"kind": "{{ s }}", "tasks": [{"put": ready}]}),
        );
        let set = json!({"set": {"kind": "noop", "set": {
            "k": inner, "name": "inner", "s": "task_sequence", "seq_kind": "task_sequence"}}});
        let seq = |kind: &str, tasks: Value| json!({"kind": kind, "tasks": tasks});
        for (put, path) in [
            // Where the `put` result is, below the nested sequence `a`.
            (task.clone(), "put"),
            (json!("{{ ready }}"), "put"),
            (seq("task_sequence", json!([{"put": task}])), "put/put"),
            (seq("{{ seq_kind }}", json!([{"put": task}])), "put/put"),
            (
                seq("{{ seq_kind }}", json!("{{ [{'put': ready}] }}")),
                "put/put",
            ),
            (json!("{{ ready_seq }}"), "put/put"),
        ] {
            let tasks = json!([{"a": seq("task_sequence", json!([set, {"put": put}]))}]);
            let result = TaskSequenceTool::new()
                .execute(&sequence(tasks.clone()), &ctx)
                .await;
            if inner == "noop" {
                match result {
                    Err(e) => assert!(matches!(e, ToolError::NotFound(_)), "{tasks}: {e}"),
                    // The pipeline around it is itself a `noop`.
                    Ok(r) => assert_eq!(r.data.unwrap()["a"]["put"]["status"], "ok", "{tasks}"),
                }
                assert_eq!(requests(&server).await.len(), sent, "{tasks}");
                continue;
            }
            let result = result.unwrap_or_else(|e| panic!("{outer} {tasks}: {e}"));
            assert!(result.is_success(), "{outer} {tasks}: {result:?}");
            // The task ran, as whichever tool.
            let mut data = &result.data.unwrap()["a"];
            for label in path.split('/') {
                data = data.get(label).unwrap_or_else(|| panic!("{outer} {tasks}"));
            }
            let got = requests(&server).await;
            sent += 1;
            let last = got.last().unwrap();
            assert_eq!(line(last), "PUT /bkt/inner", "{tasks}");
            assert_eq!(last.body, b"s{{ zeros }}", "{tasks}");
            assert_eq!(got.len(), sent, "{outer} {tasks}");
        }
    }
    assert_eq!(sent, 6);
}

/// Only `object_store` is resolved late.  Any other tool is what the enclosing
/// sequence, which does not see the task's own input, makes of the `kind`.
#[tokio::test]
async fn a_nested_kind_from_input_names_only_object_store() {
    let entry = json!({"t": {"kind": "{{ k }}", "input": {"k": "noop"}}});
    let nested = json!([{"o": {"kind": "task_sequence", "tasks": [entry]}}]);
    for (outer, unknown_tool) in [
        (None, Some("")),
        (Some("object_store"), Some("object_store")),
        (Some("noop"), None),
    ] {
        let mut ctx = ExecutionContext::default();
        if let Some(outer) = outer {
            ctx.set_variable("k", json!(outer));
        }
        let result = TaskSequenceTool::new()
            .execute(&sequence(nested.clone()), &ctx)
            .await;
        match (result, unknown_tool) {
            (Ok(result), None) => assert!(result.is_success()),
            (Err(ToolError::NotFound(name)), Some(want)) => assert_eq!(name, want),
            (other, _) => panic!("{outer:?}: {other:?}"),
        }
    }
}

/// An enclosing sequence cannot render `{{ size + 1 }}` before `size` is set.
/// An `object_store` task never needs that render, whether it runs or is
/// skipped; the same task as another tool fails, and no policy rule on the way
/// can turn that into success.
#[cfg(feature = "s3")]
#[tokio::test]
async fn only_other_tools_need_the_renders_of_the_enclosing_sequences() {
    let server = always(ResponseTemplate::new(200)).await;
    let put = s3(
        &server.uri(),
        "object_put",
        json!({"kind": "{{ k }}", "bucket": "bkt", "key": "n", "content": "{{ size + 1 }}"}),
    );
    let rule = |action: &str| {
        json!({"spec": {"policy": {"rules": [
            {"else": {"then": {"do": action}}}]}}})
    };
    let mut sent = 0;
    for (kind, action) in [
        ("object_store", "continue"),
        ("object_store", "break"),
        ("noop", "continue"),
        ("noop", "break"),
    ] {
        let set = merge(
            json!({"kind": "noop", "set": {"k": kind, "size": 6}}),
            rule(action),
        );
        let list = json!([{"s": set}, {"put": put}]);
        let seq = |tasks: Value| {
            merge(
                json!({"kind": "task_sequence", "tasks": tasks}),
                rule("continue"),
            )
        };
        for tasks in [
            json!([{"a": seq(list.clone())}]),
            json!([{"a": seq(json!([{"b": seq(list)}]))}]),
        ] {
            for handshake in [false, true] {
                let ctx = ExecutionContext::default();
                let config = sequence(tasks.clone());
                let result = match handshake {
                    true => {
                        let p = noetl_tools::provenance::ConfigProvenance::v1();
                        TaskSequenceTool::new()
                            .execute_with_provenance(&config, &ctx, &p)
                            .await
                    }
                    false => TaskSequenceTool::new().execute(&config, &ctx).await,
                };
                let got = requests(&server).await;
                if kind == "object_store" {
                    assert!(result.unwrap().is_success(), "{tasks}");
                    if action == "continue" {
                        sent += 1;
                        assert_eq!(got.last().unwrap().body, b"7", "{tasks}");
                    }
                } else {
                    let e = result.unwrap_err();
                    assert!(matches!(e, ToolError::Template(_)), "{tasks}: {e:?}");
                }
                assert_eq!(got.len(), sent, "{tasks}");
            }
        }
    }
    assert_eq!(sent, 4);
}

/// The same with the `kind` from earlier siblings in every way that is certain
/// without running them.  The siblings run, and the task renders once.
#[cfg(feature = "s3")]
#[tokio::test]
async fn a_failed_outer_render_is_no_failure_if_a_sibling_names_object_store() {
    let server = always(ResponseTemplate::new(200)).await;
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ran");
    // `size + 1` fails until `size` is set; `braces` shows a second render.
    let put = |kind: &str| {
        s3(
            &server.uri(),
            "object_put",
            json!({"kind": kind, "bucket": "bkt", "key": "n",
                   "content": "{{ size + 1 }}{{ braces }}"}),
        )
    };
    let touch = |extra: Value| {
        let command = format!("echo x >> '{}'", marker.display());
        merge(json!({"kind": "shell", "command": command}), extra)
    };
    let set = |set: Value| touch(json!({"set": merge(json!({"size": 6}), set)}));
    let seq = |kind: &str, tasks: Value| json!({"kind": kind, "tasks": tasks});
    let retry = json!({"policy": {"rules": [
        {"when": "{{ output.status == 'error' }}", "then": {"do": "retry", "attempts": 2}}]}});
    let mut through_input = put("{{ mine }}");
    through_input["input"] = json!({"mine": "{{ late }}"});
    let lists = [
        json!([{"s": set(json!({"late": "object_store"}))}, {"put": put("{{ late }}")}]),
        json!([{"s": set(json!({"late": "{{ store_kind }}"}))}, {"put": put("{{ late }}")}]),
        json!([{"s": set(json!({"c.late": "object_store"}))}, {"put": put("{{ c.late }}")}]),
        json!([{"s": set(json!({"late": "object_store"}))}, {"put": through_input}]),
        json!([{"s": set(json!({"late": "object"}))},
               {"u": {"kind": "noop", "set": {"rest": "store"}}},
               {"put": put("{{ late }}_{{ rest }}")}]),
        json!([{"s": merge(set(json!({"late": "object_store"})), json!({"spec": retry}))},
               {"put": put("{{ late }}")}]),
        // In a pipeline that a literal or a sibling's `kind` makes one.
        json!([{"s": set(json!({"late": "object_store"}))},
               {"p": seq("task_sequence", json!([{"put": put("{{ late }}")}]))}]),
        json!([{"s": set(json!({"late": "object_store", "seq": "task_sequence"}))},
               {"p": seq("{{ seq }}", json!([{"put": put("{{ late }}")}]))}]),
    ];
    let mut sent = 0;
    for list in lists {
        let one = json!([{"a": seq("task_sequence", list)}]);
        let two = json!([{"a": seq("task_sequence", one.clone())}]);
        let three = json!([{"a": seq("task_sequence", two.clone())}]);
        for tasks in [one, two, three] {
            for handshake in [false, true] {
                let mut ctx = rendering_context();
                ctx.set_variable("store_kind", json!("object_store"));
                let config = sequence(tasks.clone());
                let result = match handshake {
                    true => {
                        let p = noetl_tools::provenance::ConfigProvenance::v1();
                        TaskSequenceTool::new()
                            .execute_with_provenance(&config, &ctx, &p)
                            .await
                    }
                    false => TaskSequenceTool::new().execute(&config, &ctx).await,
                };
                let result = result.unwrap_or_else(|e| panic!("{tasks}: {e}"));
                assert!(result.is_success(), "{tasks}: {result:?}");
                sent += 1;
                let got = requests(&server).await;
                assert_eq!(got.len(), sent, "{tasks}");
                let body = String::from_utf8_lossy(&got.last().unwrap().body).to_string();
                assert_eq!(body, "7s{{ zeros }}{% x", "{tasks}");
                let ran = std::fs::read_to_string(&marker).unwrap();
                assert_eq!(ran.lines().count(), sent, "{tasks}");
            }
        }
    }
}

/// A templated kind that names another tool behaves as it always did.
#[tokio::test]
async fn a_templated_kind_of_another_tool_is_unchanged() {
    let mut ctx = ExecutionContext::default();
    ctx.set_variable("other", json!("noop"));
    let entry = json!({"t": {"kind": "{{ other }}", "message": "{{ other }}"}});
    let nested = json!([{"o": {"kind": "task_sequence", "tasks": [entry.clone()]}}]);
    let result = TaskSequenceTool::new()
        .execute(&sequence(nested), &ctx)
        .await;
    assert!(result.unwrap().is_success());
    // Outermost, only `object_store` is resolved.
    let direct = TaskSequenceTool::new()
        .execute(&sequence(json!([entry])), &ctx)
        .await;
    assert!(!direct.is_ok_and(|r| r.is_success()));
}

/// `input:`, `set:`, sibling results, `retry:` and `timeout:` keep working
/// for raw entries, and `auth: <map>` is not lifted out as a typed auth.
#[cfg(feature = "s3")]
#[tokio::test]
async fn a_pipeline_passes_data_between_object_store_tasks() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("007"))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let task = |operation: &str, extra: Value| {
        merge(
            s3(&server.uri(), operation, json!({"bucket": "bkt"})),
            merge(json!({"kind": "object_store"}), extra),
        )
    };
    let get = task(
        "object_get",
        json!({
            "key": "{{ source }}", "input": {"source": "in/{{ day }}"}, "timeout": 20,
            "retry": {"max_attempts": "{{ attempts }}", "initial_delay_ms": 1},
            "set": {"ctx.copied": "{{ output.content }}"}
        }),
    );
    let put = task(
        "object_put",
        json!({"key": "out/{{ ctx.copied }}", "content": "{{ get.content }}"}),
    );
    let mut ctx = ExecutionContext::default();
    ctx.set_variable("day", json!("01"));
    ctx.set_variable("attempts", json!(2));
    for tasks in [
        json!([{"get": get.clone()}, {"put": put.clone()}]),
        json!([{"outer": {"kind": "task_sequence", "tasks": [{"get": get}, {"put": put}]}}]),
    ] {
        let config = ToolConfig {
            kind: "task_sequence".into(),
            config: json!({"tasks": tasks}),
            timeout: None,
            retry: None,
            auth: None,
        };
        let result = TaskSequenceTool::new()
            .execute(&config, &ctx)
            .await
            .unwrap();
        assert!(result.is_success(), "{result:?}");
    }
    let got = requests(&server).await;
    let lines: Vec<String> = got.iter().map(line).collect();
    assert_eq!(
        lines,
        [
            "GET /bkt/in/01",
            "GET /bkt/in/01",
            "PUT /bkt/out/007",
            "GET /bkt/in/01",
            "PUT /bkt/out/007",
        ]
    );
    assert_eq!(got[2].body, b"007");
    assert!(got.iter().all(signature_is_valid));
}

#[tokio::test]
async fn pipeline_template_errors_do_not_echo_the_template() {
    let base = json!({"kind": "object_store", "provider": "s3", "operation": "object_head",
                      "bucket": "bkt", "key": "k", "endpoint": "http://127.0.0.1:1"});
    for bad in [
        json!({"auth": "{{ 'S3NTINEL' | nofilter }}"}),
        json!({"input": {"a": "{{ 'S3NTINEL' | nofilter }}"}}),
        json!({"retry": {"max_attempts": "{{ 'S3NTINEL' | nofilter }}"}}),
        json!({"kind": "{{ 'S3NTINEL' | nofilter }}"}),
        json!({"kind": "{{ store_kind }}", "auth": "{{ 'S3NTINEL' | nofilter }}"}),
        json!({"kind": "{{ store_kind }}", "content": "{{ 'S3NTINEL' | nofilter }}"}),
        json!({"kind": "{{ store_kind }}", "input": {"a": "{{ 'S3NTINEL' | nofilter }}"}}),
    ] {
        let entry = merge(base.clone(), bad);
        for tasks in [
            json!([{"t": entry.clone()}]),
            json!([{"o": {"kind": "task_sequence", "tasks": [{"t": entry.clone()}]}}]),
            json!([{"o": {"kind": "task_sequence", "tasks": [
                {"p": {"kind": "{{ seq_kind }}", "tasks": [{"t": entry}]}}
            ]}}]),
        ] {
            let mut ctx = ExecutionContext::default();
            ctx.set_variable("store_kind", json!("object_store"));
            ctx.set_variable("seq_kind", json!("task_sequence"));
            let config = sequence(tasks);
            let outcome = TaskSequenceTool::new().execute(&config, &ctx).await;
            let e = outcome.unwrap_err();
            assert!(matches!(e, ToolError::Template(_)), "{e:?}");
            assert!(!e.to_string().contains("S3NTINEL"), "{e}");
        }
    }
}

// ---- integration ----

#[tokio::test]
async fn registered_and_planned_host_is_the_contacted_host() {
    let registry = noetl_tools::tools::create_default_registry();
    assert!(registry.has("object_store"));
    assert_eq!(registry.is_side_effecting("object_store"), Some(true));

    let server = always(ResponseTemplate::new(200).set_body_json(json!({}))).await;
    // The names are pinned to the mock server, so no DNS is involved.
    let address = *server.address();
    let client = ObjectStoreClient::new(|builder| {
        builder
            .resolve("bkt.store.test", address)
            .resolve("store.test", address)
    })
    .unwrap();
    let tool = ObjectStoreTool::with_client(client).with_env(|_| None);
    let endpoint = format!("http://store.test:{}", address.port());
    let object = json!({"bucket": "bkt", "key": "a/b"});
    for (value, host) in [
        (
            s3(
                &endpoint,
                "object_head",
                merge(object.clone(), json!({"addressing": "virtual"})),
            ),
            "bkt.store.test",
        ),
        (s3(&endpoint, "object_head", object.clone()), "store.test"),
        (
            merge(
                json!({"provider": "gcs", "operation": "object_head", "endpoint": endpoint}),
                object,
            ),
            "store.test",
        ),
    ] {
        if !PROVIDERS.contains(&value["provider"].as_str().unwrap()) {
            continue;
        }
        let config = config(value);
        let ctx = ExecutionContext::default();
        let planned = plan(&config, &ctx, &|_| None).unwrap();
        assert_eq!(planned.host, host);
        assert!(tool.execute(&config, &ctx).await.unwrap().is_success());
        let got = requests(&server).await;
        let sent = header(got.last().unwrap(), "host").unwrap();
        assert_eq!(sent, format!("{host}:{}", address.port()));
    }
    if cfg!(feature = "s3") {
        let got = requests(&server).await;
        assert_eq!(got[0].url.path(), "/a/b");
        assert!(signature_is_valid(&got[0]) && signature_is_valid(&got[1]));
    }
}
