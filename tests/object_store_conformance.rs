//! Opt-in conformance runs of `kind: object_store`, against local emulators or,
//! with a second opt-in, against real GCS and S3.
//!
//! Every conformance test is `#[ignore]`d and needs a server given by environment
//! variables; `docs/object-store.md` ("Conformance runs") has the commands.
//! No client here uses a proxy or follows a redirect.
//!
//! **Emulators** (the default).  Only loopback endpoints are accepted, so a run
//! can never touch a real cloud.  A pass says that the tool works with that
//! emulator, not that real GCS or S3 is supported.
//!
//! | Variable | |
//! |---|---|
//! | `NOETL_CONFORMANCE_GCS_ENDPOINT` | fake-gcs-server or storage-testbench |
//! | `NOETL_CONFORMANCE_S3_ENDPOINT` | MinIO or RustFS |
//! | `NOETL_CONFORMANCE_S3_ACCESS_KEY`, `NOETL_CONFORMANCE_S3_SECRET_KEY` | its credentials |
//!
//! **Real cloud.**  Needs the owner's approval for each run, and is refused in
//! CI.  Nothing ambient is used: no ADC, profile, `AWS_*` or `GOOGLE_*` variable.
//!
//! | Variable | |
//! |---|---|
//! | `NOETL_CONFORMANCE_REAL_CLOUD` | the opt-in: `gcs`, `s3` or `gcs,s3` |
//! | `NOETL_CONFORMANCE_CLOUD_GCS_PROJECT`, `_LOCATION`, `_TOKEN` | all required for gcs |
//! | `NOETL_CONFORMANCE_CLOUD_S3_REGION`, `_ACCESS_KEY`, `_SECRET_KEY` | all required for s3 |
//! | `NOETL_CONFORMANCE_CLOUD_S3_SESSION_TOKEN` | for temporary S3 keys |
//!
//! `target` decides where a run goes, `server` runs operations and cleans up,
//! and `offline` tests both without any server but in-process mocks.

#![cfg(any(feature = "gcs", feature = "s3"))]

#[path = "object_store_conformance/offline.rs"]
mod offline;
#[path = "object_store_conformance/server.rs"]
mod server;
#[path = "object_store_conformance/target.rs"]
mod target;

use serde_json::json;
use server::{conform, raw_client, Server, MARKER};
use target::{S3Keys, Secret, Target};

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

/// All eight operations, in an order that leaves the server as it was.
async fn eight_operations(server: &Server) {
    // bucket_create, bucket_list
    server.create_bucket().await;
    server.put_marker().await;
    server
        .eventually("the new bucket is not listed", async || {
            let prefix = json!({"prefix": server.bucket});
            let names = server.pages("bucket_list", "buckets", "name", prefix).await;
            names.contains(&server.bucket)
        })
        .await;

    // object_put, object_get, object_head
    let content = json!({"rows": [1, "007", null]});
    let put = json!({"key": "in/a.json", "content": content, "metadata": {"source": "noetl"}});
    server.ok("object_put", put).await.is("/size", 23);
    let get = json!({"key": "in/a.json", "include_metadata": true});
    let got = server.ok("object_get", get).await;
    got.is("/content", content)
        .is("/content_type", "application/json")
        .is("/metadata/source", "noetl");
    let head = server.ok("object_head", json!({"key": "in/a.json"})).await;
    head.is("/exists", true)
        .is("/size", 23)
        .is("/metadata/source", "noetl");

    // Files, larger than any one buffer.
    let dir = tempfile::tempdir().unwrap();
    let (source, copy) = (dir.path().join("in.bin"), dir.path().join("out.bin"));
    let bytes: Vec<u8> = (0..3_000_000u32).map(|i| (i * 31 % 251) as u8).collect();
    std::fs::write(&source, &bytes).unwrap();
    let file = json!({"key": "in/big.bin", "file_path": source});
    let put = server.ok("object_put", file).await;
    put.is("/size", bytes.len());
    let file = json!({"key": "in/big.bin", "file_path": copy});
    server.ok("object_get", file).await;
    assert!(std::fs::read(&copy).unwrap() == bytes, "same bytes");
    let empty = json!({"key": "empty", "content": ""});
    server.ok("object_put", empty).await;
    let empty = server.ok("object_get", json!({"key": "empty"})).await;
    empty.is("/size", 0).is("/content", "");

    // object_list with a prefix and a delimiter
    let list = server.ok("object_list", json!({"delimiter": "/"})).await;
    list.is("/prefixes", json!(["in/"]))
        .is("/objects/0/key", "empty");
    let list = server.ok("object_list", json!({"prefix": "in/"})).await;
    list.is("/count", 2);
    let keys = ["empty", "in/a.json", "in/big.bin", MARKER];
    let listed = json!(server.list_all().await);
    server.same("the list of all keys", &listed, &json!(keys));

    // Missing objects.  Each 404 could also mean that the bucket is gone, so
    // the marker is checked before anything else is changed.
    let missing = json!({"key": "nope"});
    let head = server.ok("object_head", missing.clone());
    let head = server.missing(head).await;
    head.is("/exists", false);
    let get = server.missing(server.failed("object_get", missing)).await;
    get.is("/status_code", 404);
    let missing = json!({"key": "nope", "missing_ok": true});
    let get = server.missing(server.ok("object_get", missing)).await;
    get.is("/exists", false);

    // object_delete, bucket_delete
    for key in keys {
        let deleted = server.ok("object_delete", json!({"key": key})).await;
        deleted.is("/deleted", true);
    }
    let list = server.ok("object_list", json!({})).await;
    list.is("/count", 0);
    server.delete_bucket().await;
}

/// Put, list, get and delete keys that need encoding.
async fn unusual_keys(server: &Server) {
    server.create_bucket().await;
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
    server.same("the list of all keys", &json!(listed), &json!(want));
    for key in KEYS {
        let got = server.ok("object_get", json!({"key": key})).await;
        got.is("/content", key);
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
    let sent = raw_client(false)
        .post(emulator.uri())
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(sent.status(), 307);
    let mut want = 2;
    let endpoint = emulator.uri();
    let keys = S3Keys {
        access_key: Secret::new("a"),
        secret_key: Secret::new("b"),
        session_token: None,
    };
    for (enabled, target) in [
        (
            cfg!(feature = "gcs"),
            Target::GcsEmulator {
                endpoint: endpoint.clone(),
            },
        ),
        (cfg!(feature = "s3"), Target::S3Emulator { endpoint, keys }),
    ] {
        if !enabled {
            continue;
        }
        let server = Server::new(target);
        server.assume_ours();
        for (operation, extra) in [
            ("object_get", json!({"key": "k"})),
            ("object_put", json!({"key": "k", "content": "x"})),
        ] {
            let data = server.failed(operation, extra).await;
            data.is("/status_code", 307);
            want += 1;
        }
    }
    assert_eq!(hits().await, (want, 2));
}

#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "needs a local GCS emulator or the real-cloud opt-in; see docs/object-store.md"]
async fn gcs_eight_operations() {
    conform(Server::gcs(), eight_operations).await;
}

#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "needs a local GCS emulator or the real-cloud opt-in; see docs/object-store.md"]
async fn gcs_unusual_keys() {
    conform(Server::gcs(), unusual_keys).await;
}

/// What the tool reads from GCS download headers: the generation that pins a
/// download to its metadata, and the encoding of an object stored as gzip.
#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "needs a local GCS emulator or the real-cloud opt-in; see docs/object-store.md"]
async fn gcs_metadata_and_gzip_headers() {
    conform(Server::gcs(), metadata_and_gzip_headers).await;
}

#[cfg(feature = "gcs")]
async fn metadata_and_gzip_headers(server: &Server) {
    use base64::Engine;
    /// `gzip -n` of `hello`.
    const GZIP: &[u8] = &[
        0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0x03, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0, 0x86,
        0xa6, 0x10, 0x36, 0x05, 0, 0, 0,
    ];
    server.create_bucket().await;

    // Each version comes with its own metadata and generation.
    let mut generations = Vec::new();
    for version in ["v1", "v2"] {
        let put = json!({"key": "k", "content": version, "metadata": {"version": version}});
        server.ok("object_put", put).await;
        let get = json!({"key": "k", "include_metadata": true});
        let got = server.ok("object_get", get).await;
        got.is("/content", version).is("/metadata/version", version);
        let generation = got.at("/generation").as_str().expect("a generation");
        generations.push(generation.to_string());
    }
    assert!(generations[0] != generations[1], "one generation for two");

    // The tool cannot store with an encoding, so this upload is raw.
    let mut body = b"--x\r\nContent-Type: application/json\r\n\r\n\
        {\"name\":\"z\",\"contentType\":\"text/plain\",\"contentEncoding\":\"gzip\"}\r\n\
        --x\r\nContent-Type: text/plain\r\n\r\n"
        .to_vec();
    body.extend_from_slice(GZIP);
    body.extend_from_slice(b"\r\n--x--\r\n");
    let stored = server.raw_upload("z", "x", &body).await;
    assert_eq!(stored, Some(200), "the raw upload");
    for include_metadata in [false, true] {
        let get = json!({"key": "z", "include_metadata": include_metadata});
        let got = server.ok("object_get", get).await;
        got.is("/content_encoding", "gzip")
            .is("/content_format", "base64")
            .is(
                "/content",
                base64::engine::general_purpose::STANDARD.encode(GZIP),
            );
    }

    for key in ["k", "z"] {
        server.ok("object_delete", json!({"key": key})).await;
    }
    server.ok("bucket_delete", json!({})).await;
}

#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "needs a local S3 server or the real-cloud opt-in; see docs/object-store.md"]
async fn s3_eight_operations() {
    conform(Server::s3(), eight_operations).await;
}

/// Includes the `+` question: whether a space is listed as `+` or `%20`, a
/// real plus must come back as a plus.
#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "needs a local S3 server or the real-cloud opt-in; see docs/object-store.md"]
async fn s3_unusual_keys() {
    conform(Server::s3(), unusual_keys).await;
}

/// A missing bucket is not a missing object, and bad keys are refused.
#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "needs a local S3 server or the real-cloud opt-in; see docs/object-store.md"]
async fn s3_errors() {
    conform(Server::s3(), errors).await;
}

#[cfg(feature = "s3")]
async fn errors(server: &Server) {
    let get = json!({"key": "k", "missing_ok": true});
    for (operation, extra) in [("object_get", get), ("object_list", json!({}))] {
        let data = server.failed(operation, extra).await;
        data.is("/status_code", 404)
            .is("/error/code", "NoSuchBucket");
    }
    // On a bucket that exists and that the right key can list, so only the
    // key can be the reason: for a missing one a server may say either.
    server.create_bucket().await;
    let wrong = server.with_secret_key("wrong-secret-key");
    let data = wrong.failed("object_list", json!({})).await;
    data.is("/status_code", 403)
        .is("/error/code", "SignatureDoesNotMatch");
    server.ok("bucket_delete", json!({})).await;
}
