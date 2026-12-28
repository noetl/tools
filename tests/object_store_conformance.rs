//! Opt-in conformance runs of `kind: object_store` against local emulators.
//!
//! Every conformance test is `#[ignore]`d and needs a server given by environment
//! variables; `docs/object-store.md` ("Conformance runs") has the commands.
//! Only loopback endpoints are accepted, and no client here uses a proxy or
//! follows a redirect, so a run can never touch a real cloud.  A pass says that the tool works with that emulator, not that real
//! GCS or S3 is supported.
//!
//! | Variable | |
//! |---|---|
//! | `NOETL_CONFORMANCE_GCS_ENDPOINT` | fake-gcs-server or storage-testbench |
//! | `NOETL_CONFORMANCE_S3_ENDPOINT` | MinIO or RustFS |
//! | `NOETL_CONFORMANCE_S3_ACCESS_KEY`, `NOETL_CONFORMANCE_S3_SECRET_KEY` | its credentials |

#![cfg(any(feature = "gcs", feature = "s3"))]

use noetl_tools::tools::object_store::{ObjectStoreClient, ObjectStoreTool};
use noetl_tools::{ExecutionContext, Tool, ToolConfig, ToolError, ToolResult};
use serde_json::{json, Value};

/// Keys that a wrong encoding would change or merge.
const KEYS: [&str; 10] = [
    "a b",
    "a+b",
    "a%2Bb",
    "a%20b",
    "100%",
    "dir/sub/x",
    "é/🚀",
    "q?x=1&y#f",
    "<a>&amp;\"'",
    "~!*'();:@$,[]",
];

fn variable(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| panic!("set {name}; see docs/object-store.md, \"Conformance runs\""))
}

fn endpoint(name: &str) -> String {
    let endpoint = variable(name);
    let url = reqwest::Url::parse(&endpoint).expect("the endpoint is a URL");
    let host = url.host_str().unwrap_or_default();
    assert!(
        matches!(host, "127.0.0.1" | "localhost" | "[::1]"),
        "{name} must be a loopback endpoint: this suite is only for local emulators"
    );
    endpoint.trim_end_matches('/').to_string()
}

/// Nothing may leave this machine: no proxy, whatever the environment says,
/// and no redirect.
fn local_only(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    builder
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
}

fn local_tool() -> ObjectStoreTool {
    ObjectStoreTool::with_client(ObjectStoreClient::new(local_only).unwrap()).with_env(|_| None)
}

/// For requests the tool cannot make.
fn raw_client() -> reqwest::Client {
    local_only(reqwest::Client::builder()).build().unwrap()
}

/// One server and a bucket name of its own.
struct Server {
    /// The fields every step has.
    base: Value,
    bucket: String,
}

impl Server {
    fn new(base: Value) -> Self {
        let bucket = format!("noetl-conf-{}", uuid::Uuid::new_v4().simple());
        Self { base, bucket }
    }

    #[cfg(feature = "gcs")]
    fn gcs() -> Self {
        let endpoint = endpoint("NOETL_CONFORMANCE_GCS_ENDPOINT");
        Self::new(json!({"provider": "gcs", "endpoint": endpoint}))
    }

    #[cfg(feature = "s3")]
    fn s3() -> Self {
        let endpoint = endpoint("NOETL_CONFORMANCE_S3_ENDPOINT");
        Self::new(json!({"provider": "s3", "endpoint": endpoint, "auth": {
            "access_key_id": variable("NOETL_CONFORMANCE_S3_ACCESS_KEY"),
            "secret_access_key": variable("NOETL_CONFORMANCE_S3_SECRET_KEY"),
        }}))
    }

    async fn run(&self, operation: &str, extra: Value) -> Result<ToolResult, ToolError> {
        let mut config = self.base.clone();
        config["operation"] = json!(operation);
        if operation != "bucket_list" {
            config["bucket"] = json!(self.bucket);
        }
        for (k, v) in extra.as_object().unwrap() {
            config[k] = v.clone();
        }
        let config = ToolConfig {
            kind: "object_store".into(),
            config,
            timeout: Some(30),
            retry: None,
            auth: None,
        };
        local_tool()
            .execute(&config, &ExecutionContext::default())
            .await
    }

    async fn ok(&self, operation: &str, extra: Value) -> Value {
        let result = self.run(operation, extra.clone()).await;
        let result = result.unwrap_or_else(|e| panic!("{operation} {extra}: {e}"));
        assert!(result.is_success(), "{operation} {extra}: {result:?}");
        result.data.unwrap()
    }

    /// Data of an error result.
    async fn failed(&self, operation: &str, extra: Value) -> Value {
        let result = self.run(operation, extra.clone()).await;
        let result = result.unwrap_or_else(|e| panic!("{operation} {extra}: {e}"));
        assert!(result.status.is_error(), "{operation} {extra}: {result:?}");
        result.data.unwrap()
    }

    /// Every key of the bucket, two per page.
    async fn list_all(&self) -> Vec<String> {
        let mut keys = Vec::new();
        let mut token = Value::Null;
        for _ in 0..50 {
            let page = json!({"max_results": 2, "page_token": token});
            let page = self.ok("object_list", page).await;
            let objects = page["objects"].as_array().unwrap();
            keys.extend(objects.iter().map(|o| o["key"].as_str().unwrap().into()));
            token = page["next_page_token"].clone();
            assert_eq!(page["truncated"], !token.is_null());
            if token.is_null() {
                return keys;
            }
        }
        panic!("the listing does not end: {keys:?}");
    }
}

/// All eight operations, in an order that leaves the server as it was.
async fn eight_operations(server: &Server) {
    // bucket_create, bucket_list
    let created = server.ok("bucket_create", json!({})).await;
    assert_eq!(created["created"], true);
    let prefix = json!({"prefix": server.bucket});
    let buckets = server.ok("bucket_list", prefix).await;
    let names: Vec<&str> = buckets["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&server.bucket.as_str()), "{names:?}");

    // object_put, object_get, object_head
    let content = json!({"rows": [1, "007", null]});
    let put = json!({"key": "in/a.json", "content": content, "metadata": {"source": "noetl"}});
    let put = server.ok("object_put", put).await;
    assert_eq!(put["size"], 23);
    let get = json!({"key": "in/a.json", "include_metadata": true});
    let got = server.ok("object_get", get).await;
    assert_eq!(got["content"], content);
    assert_eq!(got["content_type"], "application/json");
    assert_eq!(got["metadata"]["source"], "noetl");
    let head = server.ok("object_head", json!({"key": "in/a.json"})).await;
    assert_eq!((&head["exists"], &head["size"]), (&json!(true), &json!(23)));
    assert_eq!(head["metadata"]["source"], "noetl");

    // Files, larger than any one buffer.
    let dir = tempfile::tempdir().unwrap();
    let (source, copy) = (dir.path().join("in.bin"), dir.path().join("out.bin"));
    let bytes: Vec<u8> = (0..3_000_000u32).map(|i| (i * 31 % 251) as u8).collect();
    std::fs::write(&source, &bytes).unwrap();
    let file = json!({"key": "in/big.bin", "file_path": source});
    assert_eq!(server.ok("object_put", file).await["size"], bytes.len());
    let file = json!({"key": "in/big.bin", "file_path": copy});
    server.ok("object_get", file).await;
    assert!(std::fs::read(&copy).unwrap() == bytes, "same bytes");
    let empty = json!({"key": "empty", "content": ""});
    server.ok("object_put", empty).await;
    let empty = server.ok("object_get", json!({"key": "empty"})).await;
    assert_eq!((&empty["size"], &empty["content"]), (&json!(0), &json!("")));

    // object_list with a prefix and a delimiter
    let list = server.ok("object_list", json!({"delimiter": "/"})).await;
    assert_eq!(list["prefixes"], json!(["in/"]));
    assert_eq!(list["objects"][0]["key"], "empty");
    let list = server.ok("object_list", json!({"prefix": "in/"})).await;
    assert_eq!(list["count"], 2);
    assert_eq!(
        server.list_all().await,
        ["empty", "in/a.json", "in/big.bin"]
    );

    // Missing objects
    let missing = json!({"key": "nope"});
    assert_eq!(
        server.ok("object_head", missing.clone()).await["exists"],
        false
    );
    assert_eq!(
        server.failed("object_get", missing).await["status_code"],
        404
    );
    let missing = json!({"key": "nope", "missing_ok": true});
    assert_eq!(server.ok("object_get", missing).await["exists"], false);

    // object_delete, bucket_delete
    for key in ["empty", "in/a.json", "in/big.bin"] {
        let deleted = server.ok("object_delete", json!({"key": key})).await;
        assert_eq!(deleted["deleted"], true);
    }
    assert_eq!(server.ok("object_list", json!({})).await["count"], 0);
    assert_eq!(server.ok("bucket_delete", json!({})).await["deleted"], true);
    let gone = json!({"missing_ok": true});
    assert_eq!(server.ok("bucket_delete", gone).await["deleted"], false);
}

/// Put, list, get and delete keys that need encoding.
async fn unusual_keys(server: &Server) {
    server.ok("bucket_create", json!({})).await;
    for key in KEYS {
        // The payload is the key, so a swapped object is noticed.
        server
            .ok("object_put", json!({"key": key, "content": key}))
            .await;
    }
    let mut want = KEYS.map(String::from).to_vec();
    want.sort();
    let mut listed = server.list_all().await;
    listed.sort();
    assert_eq!(listed, want);
    for key in &listed {
        let got = server.ok("object_get", json!({"key": key})).await;
        assert_eq!(got["content"], json!(key));
        server.ok("object_delete", json!({"key": key})).await;
    }
    server.ok("bucket_delete", json!({})).await;
}

/// Needs no emulator: with a proxy configured, and a server that redirects,
/// the clients of this suite talk to that server only.
#[tokio::test]
async fn clients_use_no_proxy_and_follow_no_redirect() {
    use wiremock::{matchers::any, Mock, MockServer, ResponseTemplate};
    let elsewhere = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&elsewhere)
        .await;
    let emulator = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/moved", elsewhere.uri())),
        )
        .mount(&emulator)
        .await;
    // Requests so far at the emulator and elsewhere.
    let hits = || async {
        let at = |server| async move { MockServer::received_requests(server).await.unwrap().len() };
        (at(&emulator).await, at(&elsewhere).await)
    };

    // The proxy the environment names from here on, for every scheme, is the
    // local one.  Nothing sends before that, so not even a client that wrongly
    // uses a proxy can reach one that this process inherited.
    for name in ["NO_PROXY", "no_proxy"] {
        std::env::remove_var(name);
    }
    for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"] {
        std::env::set_var(name, elsewhere.uri());
        std::env::set_var(name.to_lowercase(), elsewhere.uri());
    }

    // Negative controls, independent of the environment: a client without a
    // proxy that follows the redirect ...
    let direct = reqwest::Client::builder().no_proxy().build().unwrap();
    direct.get(emulator.uri()).send().await.unwrap();
    assert_eq!(hits().await, (1, 1));
    // ... and one with an explicit loopback proxy.
    let proxied = reqwest::Client::builder()
        .no_proxy()
        .proxy(reqwest::Proxy::all(elsewhere.uri()).unwrap())
        .build()
        .unwrap();
    proxied.get(emulator.uri()).send().await.unwrap();
    assert_eq!(hits().await, (1, 2));

    // The clients of this suite do neither.
    let sent = raw_client()
        .post(emulator.uri())
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(sent.status(), 307);
    let mut want = 2;
    for (provider, enabled, auth) in [
        ("gcs", cfg!(feature = "gcs"), json!({"mode": "none"})),
        (
            "s3",
            cfg!(feature = "s3"),
            json!({"access_key_id": "a", "secret_access_key": "b"}),
        ),
    ] {
        if !enabled {
            continue;
        }
        let server =
            Server::new(json!({"provider": provider, "endpoint": emulator.uri(), "auth": auth}));
        for (operation, extra) in [
            ("object_get", json!({"key": "k"})),
            ("object_put", json!({"key": "k", "content": "x"})),
        ] {
            let data = server.failed(operation, extra).await;
            assert_eq!(data["status_code"], 307, "{provider} {operation}");
            want += 1;
        }
    }
    assert_eq!(hits().await, (want, 2));
}

#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "needs a local GCS emulator; see docs/object-store.md"]
async fn gcs_eight_operations() {
    eight_operations(&Server::gcs()).await;
}

#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "needs a local GCS emulator; see docs/object-store.md"]
async fn gcs_unusual_keys() {
    unusual_keys(&Server::gcs()).await;
}

/// What the tool reads from GCS download headers: the generation that pins a
/// download to its metadata, and the encoding of an object stored as gzip.
#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "needs a local GCS emulator; see docs/object-store.md"]
async fn gcs_metadata_and_gzip_headers() {
    use base64::Engine;
    /// `gzip -n` of `hello`.
    const GZIP: &[u8] = &[
        0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0x03, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0, 0x86,
        0xa6, 0x10, 0x36, 0x05, 0, 0, 0,
    ];
    let server = Server::gcs();
    server.ok("bucket_create", json!({})).await;

    // Each version comes with its own metadata and generation.
    let mut generations = Vec::new();
    for version in ["v1", "v2"] {
        let put = json!({"key": "k", "content": version, "metadata": {"version": version}});
        server.ok("object_put", put).await;
        let get = json!({"key": "k", "include_metadata": true});
        let got = server.ok("object_get", get).await;
        assert_eq!(got["content"], version);
        assert_eq!(got["metadata"]["version"], version);
        let generation = got["generation"].as_str().expect("a generation");
        generations.push(generation.to_string());
    }
    assert_ne!(generations[0], generations[1]);

    // The tool cannot store with an encoding, so this upload is raw.
    let mut body = b"--x\r\nContent-Type: application/json\r\n\r\n\
        {\"name\":\"z\",\"contentType\":\"text/plain\",\"contentEncoding\":\"gzip\"}\r\n\
        --x\r\nContent-Type: text/plain\r\n\r\n"
        .to_vec();
    body.extend_from_slice(GZIP);
    body.extend_from_slice(b"\r\n--x--\r\n");
    let endpoint = server.base["endpoint"].as_str().unwrap();
    let bucket = &server.bucket;
    let url = format!("{endpoint}/upload/storage/v1/b/{bucket}/o?uploadType=multipart&name=z");
    let stored = raw_client()
        .post(url)
        .header("content-type", "multipart/related; boundary=x")
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(stored.status().is_success(), "{stored:?}");
    for include_metadata in [false, true] {
        let get = json!({"key": "z", "include_metadata": include_metadata});
        let got = server.ok("object_get", get).await;
        assert_eq!(got["content_encoding"], "gzip");
        assert_eq!(got["content_format"], "base64");
        let content = base64::engine::general_purpose::STANDARD
            .decode(got["content"].as_str().unwrap())
            .unwrap();
        assert_eq!(content, GZIP, "the stored bytes");
    }

    for key in ["k", "z"] {
        server.ok("object_delete", json!({"key": key})).await;
    }
    server.ok("bucket_delete", json!({})).await;
}

#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "needs a local S3 server; see docs/object-store.md"]
async fn s3_eight_operations() {
    eight_operations(&Server::s3()).await;
}

/// Includes the `+` question: whether a space is listed as `+` or `%20`, a
/// real plus must come back as a plus.
#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "needs a local S3 server; see docs/object-store.md"]
async fn s3_unusual_keys() {
    unusual_keys(&Server::s3()).await;
}

/// A missing bucket is not a missing object, and bad keys are refused.
#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "needs a local S3 server; see docs/object-store.md"]
async fn s3_errors() {
    let mut server = Server::s3();
    let get = json!({"key": "k", "missing_ok": true});
    for (operation, extra) in [("object_get", get), ("object_list", json!({}))] {
        let data = server.failed(operation, extra).await;
        assert_eq!(data["status_code"], 404);
        assert_eq!(data["error"]["code"], "NoSuchBucket");
    }
    server.base["auth"]["secret_access_key"] = json!("wrong-secret-key");
    let data = server.failed("object_list", json!({})).await;
    assert_eq!(data["status_code"], 403);
    assert_eq!(data["error"]["code"], "SignatureDoesNotMatch");
}
