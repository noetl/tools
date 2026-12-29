//! Tests of the gating and the cleanup.  They need no server and cannot reach
//! a cloud: the environment is a map, cloud targets are only planned or built
//! and never sent, and everything that is sent goes to an in-process mock.

// A build with one provider leaves the helpers of the other unused.
#![cfg_attr(not(all(feature = "gcs", feature = "s3")), allow(dead_code))]

use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use noetl_tools::ToolError;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wiremock::{matchers::any, Mock, MockServer, Request, ResponseTemplate};

use super::server::{conform_ref, Bucket, Server, MARKER};
use super::target::*;

const GCS: [(&str, &str); 4] = [
    (REAL_CLOUD, "gcs"),
    (CLOUD_GCS_PROJECT, "my-project"),
    (CLOUD_GCS_LOCATION, "us-central1"),
    (CLOUD_GCS_TOKEN, "ya29.gcs-token-value"),
];
const S3: [(&str, &str); 5] = [
    (REAL_CLOUD, "s3"),
    (CLOUD_S3_REGION, "eu-west-1"),
    (CLOUD_S3_ACCESS_KEY, "ASIAEXAMPLEKEYID"),
    (CLOUD_S3_SECRET_KEY, "s3/secret+value"),
    (CLOUD_S3_SESSION_TOKEN, "s3-session-value"),
];
const SECRETS: [&str; 4] = [
    "ya29.gcs-token-value",
    "ASIAEXAMPLEKEYID",
    "s3/secret+value",
    "s3-session-value",
];

/// The later value of a name wins.
fn lookup(vars: &[(&str, &str)], name: &str) -> Option<String> {
    let found = vars.iter().rev().find(|(n, _)| *n == name);
    found.map(|(_, v)| v.to_string())
}

fn gcs(vars: &[(&str, &str)]) -> Result<Target, String> {
    Target::gcs(&|name| lookup(vars, name))
}

fn s3(vars: &[(&str, &str)]) -> Result<Target, String> {
    Target::s3(&|name| lookup(vars, name))
}

fn with<'a>(vars: &[(&'a str, &'a str)], more: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    [vars, more].concat()
}

fn assert_no_secret(text: &str) {
    for secret in SECRETS {
        assert!(!text.contains(secret), "a credential is shown");
    }
}

#[test]
fn without_the_opt_in_only_a_loopback_emulator_is_possible() {
    // Everything but the opt-in, and everything ambient.
    let ambient = [
        ("GOOGLE_CLOUD_PROJECT", "p"),
        ("GOOGLE_APPLICATION_CREDENTIALS", "/key.json"),
        ("STORAGE_EMULATOR_HOST", "127.0.0.1:1"),
        ("AWS_ACCESS_KEY_ID", "a"),
        ("AWS_SECRET_ACCESS_KEY", "b"),
        ("AWS_REGION", "eu-west-1"),
        ("AWS_PROFILE", "default"),
    ];
    for opt_in in ["", " "] {
        let off = [(REAL_CLOUD, opt_in)];
        let vars = [&GCS[1..], &ambient, &off].concat();
        assert!(gcs(&vars).unwrap_err().contains(GCS_ENDPOINT));
        let vars = [&S3[1..], &ambient, &off].concat();
        assert!(s3(&vars).unwrap_err().contains(S3_ENDPOINT));
    }

    let keys = [(S3_ACCESS_KEY, "id"), (S3_SECRET_KEY, "secret")];
    for good in [
        "http://127.0.0.1:4443/",
        "http://localhost:1",
        "http://[::1]:1",
    ] {
        let target = gcs(&[(GCS_ENDPOINT, good)]).unwrap();
        let endpoint = good.trim_end_matches('/');
        let want = json!({"provider": "gcs", "endpoint": endpoint});
        assert_eq!(target.fields("bucket_create"), want, "anonymous");
        let target = s3(&with(&keys, &[(S3_ENDPOINT, good)])).unwrap();
        assert!(!target.is_cloud());
        assert_eq!(target.fields("object_get")["auth"]["access_key_id"], "id");
    }
    for bad in [
        "https://storage.googleapis.com",
        "https://s3.eu-west-1.amazonaws.com",
        "http://127.0.0.1.example.com",
        "http://127.0.0.1@example.com",
        "http://10.0.0.1:9000",
        "not a url",
    ] {
        gcs(&[(GCS_ENDPOINT, bad)]).unwrap_err();
        s3(&with(&keys, &[(S3_ENDPOINT, bad)])).unwrap_err();
    }
    let e = s3(&[(S3_ENDPOINT, "http://localhost:1")]).unwrap_err();
    assert!(e.contains(S3_ACCESS_KEY), "{e}");
}

#[test]
fn the_opt_in_names_the_provider_and_is_never_guessed() {
    assert!(gcs(&GCS).unwrap().is_cloud());
    assert!(s3(&S3).unwrap().is_cloud());
    let both = with(&with(&GCS, &S3), &[(REAL_CLOUD, "gcs,s3")]);
    assert!(gcs(&both).unwrap().is_cloud() && s3(&both).unwrap().is_cloud());

    // One provider opted in leaves the other with its emulator.
    let one = with(&both, &[(REAL_CLOUD, "gcs")]);
    assert!(s3(&one).unwrap_err().contains(S3_ENDPOINT));
    let one = with(&both, &[(REAL_CLOUD, "s3")]);
    assert!(gcs(&one).unwrap_err().contains(GCS_ENDPOINT));

    // Only the three documented forms: no duplicate, other order or space.
    for typo in [
        "1",
        "true",
        "GCS",
        "aws",
        "gcs,",
        ",s3",
        "gcs;s3",
        "gcs,gcs",
        "s3,s3",
        "s3,gcs",
        "gcs,s3,gcs",
        "gcs, s3",
        " gcs",
        "s3\n",
    ] {
        let vars = with(&both, &[(REAL_CLOUD, typo)]);
        assert!(gcs(&vars).unwrap_err().contains(REAL_CLOUD), "{typo}");
        assert!(s3(&vars).unwrap_err().contains(REAL_CLOUD), "{typo}");
    }
    // A cloud and an emulator at once is a mistake.
    gcs(&with(&GCS, &[(GCS_ENDPOINT, "http://127.0.0.1:1")])).unwrap_err();
    s3(&with(&S3, &[(S3_ENDPOINT, "http://127.0.0.1:1")])).unwrap_err();
}

#[test]
fn cloud_mode_is_refused_in_ci() {
    for marker in CI_MARKERS {
        // Presence counts, not the value.
        for value in ["true", "1", "https://ci.example", "", " \t"] {
            let e = gcs(&with(&GCS, &[(marker, value)])).unwrap_err();
            assert!(e.contains(marker), "{e}");
            let e = s3(&with(&S3, &[(marker, value)])).unwrap_err();
            assert!(e.contains(marker), "{e}");
        }
        // Emulators may still be used there.
        gcs(&[(GCS_ENDPOINT, "http://127.0.0.1:1"), (marker, "true")]).unwrap();
    }
}

#[test]
fn cloud_mode_needs_every_value_and_shows_none() {
    let required = GCS[1..].iter().chain(&S3[1..4]);
    for (name, _) in required {
        for (value, is_blank) in [("", true), ("  ", true), ("Bearer x/\u{e9}", false)] {
            let vars = with(&with(&GCS, &S3), &[(REAL_CLOUD, "gcs,s3"), (name, value)]);
            let (of_gcs, of_s3) = (gcs(&vars), s3(&vars));
            let failed = if name.contains("GCS") { of_gcs } else { of_s3 };
            let e = failed.unwrap_err();
            assert!(e.contains(name), "{e}");
            assert!(is_blank || !e.contains(value), "{e}");
            assert_no_secret(&e);
        }
    }
    let bad = [(CLOUD_S3_SESSION_TOKEN, "two words")];
    let e = s3(&with(&S3, &bad)).unwrap_err();
    assert!(!e.contains("two words"), "{e}");
    s3(&with(&S3, &[(CLOUD_S3_SESSION_TOKEN, "")])).unwrap();

    for region in [
        "auto",
        "aws-global",
        "us-east",
        "EU-WEST-1",
        "eu--1",
        "evil.example/x-1-1",
        "a-b-1.evil.example",
    ] {
        let e = s3(&with(&S3, &[(CLOUD_S3_REGION, region)])).unwrap_err();
        assert!(e.contains(CLOUD_S3_REGION), "{e}");
    }
}

/// In us-east-1 a success does not prove that this run created the bucket.
#[test]
fn a_region_that_recreates_buckets_is_refused() {
    let e = s3(&with(&S3, &[(CLOUD_S3_REGION, "us-east-1")])).unwrap_err();
    assert!(
        e.contains(CLOUD_S3_REGION) && e.contains("us-east-2"),
        "{e}"
    );
    assert_no_secret(&e);
    for region in ["us-east-2", "eu-west-1", "us-gov-east-1", "cn-north-1"] {
        s3(&with(&S3, &[(CLOUD_S3_REGION, region)])).unwrap();
    }
    // Were the target made in another way, its server would create nothing.
    let Target::S3Cloud { keys, .. } = s3(&S3).unwrap() else {
        panic!("an S3 cloud target")
    };
    let region = "us-east-1".to_string();
    assert!(!Server::new(Target::S3Cloud { region, keys }).exclusive_create);
    assert!(Server::new(s3(&S3).unwrap()).exclusive_create);
    assert!(Server::new(gcs(&GCS).unwrap()).exclusive_create);
}

/// `plan` runs the tool's own endpoint and credential code without any I/O.
#[cfg(all(feature = "gcs", feature = "s3"))]
#[test]
fn cloud_requests_go_to_the_provider_only() {
    use noetl_tools::tools::object_store::{plan, Operation};
    use noetl_tools::ExecutionContext;
    let aws = |region| s3(&with(&S3, &[(CLOUD_S3_REGION, region)])).unwrap();
    for (target, service) in [
        (gcs(&GCS).unwrap(), "storage.googleapis.com"),
        (aws("eu-west-1"), "s3.eu-west-1.amazonaws.com"),
        (aws("us-east-2"), "s3.us-east-2.amazonaws.com"),
        (aws("cn-north-1"), "s3.cn-north-1.amazonaws.com.cn"),
    ] {
        let server = Server::new(target);
        for operation in Operation::ALL.map(Operation::as_str) {
            let extra = match operation {
                "object_put" => json!({"key": "k", "content": "x"}),
                "object_get" | "object_head" | "object_delete" => json!({"key": "k"}),
                _ => json!({}),
            };
            let config = server.config(operation, &extra);
            server.check_destination(&config).unwrap();
            let host = plan(&config, &ExecutionContext::default(), &|_| None)
                .unwrap()
                .host;
            if server.target.is_gcs() || operation == "bucket_list" {
                assert_eq!(host, service);
            } else {
                assert_eq!(host, format!("{}.{service}", server.bucket));
            }
        }
        // Any other place or identity is refused before a request is made.
        for wrong in [
            json!({"endpoint": "https://storage.example.com"}),
            json!({"endpoint": "http://127.0.0.1:1", "auth": {"mode": "none"}}),
            json!({"auth": {"mode": "none"}}),
        ] {
            let config = server.config("object_list", &wrong);
            let e = server.check_destination(&config).unwrap_err().to_string();
            assert_no_secret(&e);
        }
    }
    // The project and location are the given ones, where they are used.
    let gcs = gcs(&GCS).unwrap();
    let create = gcs.fields("bucket_create");
    assert_eq!(create["project"], "my-project");
    assert_eq!(create["location"], "us-central1");
    assert_eq!(gcs.fields("bucket_list")["project"], "my-project");
}

#[test]
fn the_raw_upload_sends_a_token_to_gcs_only() {
    let cloud = Server::new(gcs(&GCS).unwrap());
    let request = cloud.raw_request("z", "x", Vec::new()).build().unwrap();
    assert_eq!(request.url().origin().ascii_serialization(), GCS_ORIGIN);
    let sent = &request.headers()["authorization"];
    assert_eq!(sent, "Bearer ya29.gcs-token-value");
    assert!(sent.is_sensitive());
    assert_no_secret(&format!("{request:?}"));

    let emulator = gcs(&[(GCS_ENDPOINT, "http://127.0.0.1:1")]).unwrap();
    let emulator = Server::new(emulator).raw_request("z", "x", Vec::new());
    let request = emulator.build().unwrap();
    assert_eq!(request.url().host_str(), Some("127.0.0.1"));
    assert!(!request.headers().contains_key("authorization"));
}

#[test]
fn credentials_are_not_shown() {
    for target in [gcs(&GCS).unwrap(), s3(&S3).unwrap()] {
        let shown = format!("{target:?}");
        assert!(shown.contains("***"), "{shown}");
        assert_no_secret(&shown);
        let server = Server::new(target);
        let secrets = server.target.secrets().join(" ");
        let shown = server.scrub(format!("before {secrets} after"));
        assert_no_secret(&shown);
        assert!(shown.starts_with("before ***") && shown.ends_with("*** after"));
    }
    // One credential inside another.
    let keys = [(S3_ACCESS_KEY, "conf"), (S3_SECRET_KEY, "conf-secret")];
    let target = s3(&with(&keys, &[(S3_ENDPOINT, "http://127.0.0.1:1")])).unwrap();
    assert_eq!(Server::new(target).scrub("conf-secret conf"), "*** ***");
    // One that is escaped where it is shown.
    let keys = [(S3_ACCESS_KEY, "id"), (S3_SECRET_KEY, "a\"b\\c")];
    let target = s3(&with(&keys, &[(S3_ENDPOINT, "http://127.0.0.1:1")])).unwrap();
    let shown = Server::new(target).scrub(format!("{:?} {}", keys[1].1, json!(keys[1].1)));
    assert_eq!(shown, "\"***\" \"***\"");
}

/// What the mock store holds, and how it misbehaves.
#[derive(Default)]
struct Store {
    /// Buckets that existed before the run.
    existing: BTreeSet<String>,
    /// The bucket of the run, once created.
    created: Option<String>,
    /// Keys and contents.
    objects: BTreeMap<String, String>,
    /// Objects per page of a listing, whatever was asked for; 0 means 1.
    page_size: usize,
    /// How many listings have everything on one page first.
    unlimited: usize,
    /// Methods and paths of all changes.
    changes: Vec<String>,
    /// Status of the next `bucket_create`, if not a success.
    create_status: Option<u16>,
    /// The next failing create is applied anyway.
    create_applied: bool,
    /// How many bucket deletes fail with 403.
    delete_refusals: usize,
    /// A create of an existing bucket answers 200, as in us-east-1.
    recreates: bool,
    /// Existing buckets are missing from the first look, as after a race.
    hidden: bool,
    /// How many requests are throttled first.
    throttled: usize,
    /// A bucket delete is applied, or not, and then answers 500.
    delete_lost: Option<bool>,
    /// Once the bucket is deleted, somebody else takes its name.
    replaced: bool,
    /// Somebody else takes the name right after the next "missing" answer.
    replaced_when_missed: bool,
}

impl Store {
    /// Somebody else creates a bucket of that name and uses it, even for a
    /// run of this suite.
    fn replace(&mut self, bucket: String) {
        self.existing.insert(bucket);
        self.objects = ["theirs", MARKER]
            .map(|key| (key.into(), "run-of-somebody-else".into()))
            .into();
    }
}

type Shared = Arc<Mutex<Store>>;

/// A GCS JSON API of just enough parts.
fn respond(store: &Shared, request: &Request) -> ResponseTemplate {
    let mut store = store.lock().unwrap();
    let status = ResponseTemplate::new;
    let error = |code: u16| {
        status(code).set_body_json(json!({"error": {"errors": [{"reason": "conflict"}]}}))
    };
    if store.throttled > 0 {
        store.throttled -= 1;
        return error(429);
    }
    let method = request.method.as_str();
    let path = request.url.path().to_string();
    if method != "GET" {
        store.changes.push(format!("{method} {path}"));
    }
    if (method, path.as_str()) == ("POST", "/storage/v1/b") {
        let body: serde_json::Value = request.body_json().unwrap();
        let name = body["name"].as_str().unwrap().to_string();
        let exists = store.existing.contains(&name);
        if exists && !store.recreates {
            return error(409);
        }
        let failure = store.create_status.take();
        if failure.is_none() || store.create_applied {
            store.created = Some(name);
        }
        return match failure {
            Some(code) => error(code),
            None => status(200).set_body_json(json!({"location": "US"})),
        };
    }
    let mut parts = path
        .trim_start_matches("/upload")
        .trim_start_matches("/storage/v1/b/")
        .splitn(3, '/');
    let bucket = parts.next().unwrap().to_string();
    let visible = store.existing.contains(&bucket) && !store.hidden;
    if store.created.as_ref() != Some(&bucket) && !visible {
        if store.replaced_when_missed {
            store.replace(bucket);
        }
        return error(404);
    }
    let key = parts.nth(1);
    match (method, path.contains("/o"), key) {
        ("GET", true, None) => {
            let mut page_size = store.page_size.max(1);
            if store.unlimited > 0 {
                store.unlimited -= 1;
                page_size = usize::MAX;
            }
            let from = request.url.query_pairs().find(|(k, _)| k == "pageToken");
            let from = from.map(|(_, v)| v.into_owned()).unwrap_or_default();
            let mut keys = store.objects.keys().filter(|k| **k >= from);
            let items: Vec<_> = keys
                .by_ref()
                .take(page_size)
                .map(|k| json!({"name": k}))
                .collect();
            let next = keys.next();
            status(200).set_body_json(json!({"items": items, "nextPageToken": next}))
        }
        ("POST", true, None) => {
            let name = request.url.query_pairs().find(|(k, _)| k == "name");
            // The last part of the multipart body.
            let body = String::from_utf8_lossy(&request.body);
            let part = body.rsplit("\r\n\r\n").next().unwrap();
            let content = part.split("\r\n--").next().unwrap();
            store.objects.insert(name.unwrap().1.into(), content.into());
            status(200).set_body_json(json!({}))
        }
        ("GET", true, Some(key)) => match store.objects.get(key) {
            Some(content) => status(200).set_body_string(content),
            None => error(404),
        },
        ("DELETE", true, Some(key)) => match store.objects.remove(key) {
            Some(_) => status(204),
            None => error(404),
        },
        ("DELETE", false, None) if store.delete_refusals > 0 => {
            store.delete_refusals -= 1;
            error(403)
        }
        ("DELETE", false, None) if !store.objects.is_empty() => error(409),
        ("DELETE", false, None) => {
            if store.delete_lost != Some(false) {
                store.created = None;
                store.existing.remove(&bucket);
                if store.replaced {
                    store.replace(bucket);
                }
            }
            status(if store.delete_lost.is_some() {
                500
            } else {
                204
            })
        }
        _ => error(400),
    }
}

async fn mock(store: Store) -> (MockServer, Shared, Server) {
    let store = Arc::new(Mutex::new(store));
    let mock = MockServer::start().await;
    let shared = store.clone();
    Mock::given(any())
        .respond_with(move |request: &Request| respond(&shared, request))
        .mount(&mock)
        .await;
    let uri = mock.uri();
    let mut server = Server::new(gcs(&[(GCS_ENDPOINT, uri.as_str())]).unwrap());
    server.patience.pause = Duration::from_millis(1);
    (mock, store, server)
}

/// The message of a panic in `conform`.
async fn failure(server: &Server, body: impl AsyncFnOnce(&Server)) -> String {
    let run = AssertUnwindSafe(conform_ref(server, body));
    let panic = run.catch_unwind().await.expect_err("the run fails");
    match panic.downcast::<String>() {
        Ok(text) => *text,
        Err(panic) => panic.downcast_ref::<&str>().unwrap().to_string(),
    }
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_panic_still_removes_the_bucket_and_all_its_objects() {
    let (_mock, store, server) = mock(Store::default()).await;
    let shared = store.clone();
    let text = failure(&server, async |server| {
        server.create_bucket().await;
        let objects = ["a", "b", "c"].map(|key| (key.into(), String::new()));
        shared.lock().unwrap().objects = objects.into();
        panic!("the original failure");
    })
    .await;
    assert_eq!(text, "the original failure");
    assert_eq!(server.state(), Bucket::Deleted);
    let store = store.lock().unwrap();
    assert!(store.created.is_none() && store.objects.is_empty());
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn cleanup_leaves_a_bucket_the_body_deleted_alone() {
    let (_mock, store, server) = mock(Store::default()).await;
    conform_ref(&server, async |server| {
        server.create_bucket().await;
        server.ok("bucket_delete", json!({})).await;
    })
    .await;
    // The create and one delete.
    assert_eq!(store.lock().unwrap().changes.len(), 2);
}

/// An existing bucket is never deleted, whatever the server says about it.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn an_existing_bucket_is_never_deleted() {
    for (hidden, recreates, exclusive, extra, creates) in [
        // Seen before the create, which is then not sent, even if the server
        // would answer 200 or the step accepts an existing bucket.
        (false, false, true, json!({}), 0),
        (false, true, true, json!({}), 0),
        (false, false, true, json!({"exist_ok": true}), 0),
        // It appears only after the look: the create says that it exists.
        (true, false, true, json!({}), 1),
        // The same race where the create would answer 200, as in us-east-1.
        // No answer can tell, so the create is not sent.
        (true, true, false, json!({}), 0),
    ] {
        let (_mock, store, mut server) = mock(Store {
            hidden,
            recreates,
            ..Store::default()
        })
        .await;
        server.exclusive_create = exclusive;
        store.lock().unwrap().existing = [server.bucket.clone()].into();
        let text = failure(&server, async |server| {
            server.ok("bucket_create", extra).await;
        })
        .await;
        assert!(text.starts_with("bucket_create"), "{text}");
        assert_eq!(server.state(), Bucket::NotOurs);
        let store = store.lock().unwrap();
        assert!(store.existing.contains(&server.bucket));
        assert_eq!(store.changes, vec!["POST /storage/v1/b"; creates]);
    }
}

/// `exist_ok` turns the conflict into a success, but `created` is false.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn exist_ok_does_not_make_a_bucket_ours() {
    let elsewhere = MockServer::start().await;
    let looks = Mutex::new(0);
    Mock::given(any())
        .respond_with(move |request: &Request| {
            if request.method.as_str() == "POST" {
                return ResponseTemplate::new(409).set_body_json(json!({}));
            }
            let mut looks = looks.lock().unwrap();
            *looks += 1;
            // Missing at the first look, there afterwards.
            ResponseTemplate::new(if *looks == 1 { 404 } else { 200 }).set_body_json(json!({}))
        })
        .mount(&elsewhere)
        .await;
    let uri = elsewhere.uri();
    let server = Server::new(gcs(&[(GCS_ENDPOINT, uri.as_str())]).unwrap());
    conform_ref(&server, async |server| {
        let extra = json!({"exist_ok": true});
        let created = server.ok("bucket_create", extra).await;
        created.is("/created", false);
    })
    .await;
    assert_eq!(server.state(), Bucket::NotOurs);
    let requests = elsewhere.received_requests().await.unwrap();
    assert!(requests.iter().all(|r| r.method.as_str() != "DELETE"));
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn an_unclear_creation_is_reported_and_not_deleted() {
    for applied in [false, true] {
        let (_mock, store, server) = mock(Store {
            create_status: Some(500),
            create_applied: applied,
            ..Store::default()
        })
        .await;
        failure(&server, async |server| server.create_bucket().await).await;
        assert_eq!(server.state(), Bucket::CreateUnclear);
        let left = server.cleanup().await.unwrap_err();
        assert!(left.starts_with("LEFTOVER? ") && left.contains(&server.uri()));
        assert_eq!(store.lock().unwrap().changes, ["POST /storage/v1/b"]);
    }
    // A clear refusal leaves nothing to report.
    let (_mock, _store, server) = mock(Store {
        create_status: Some(403),
        ..Store::default()
    })
    .await;
    failure(&server, async |server| server.create_bucket().await).await;
    server.cleanup().await.unwrap();
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn cleanup_tries_again_and_then_reports_what_is_left() {
    let (_mock, store, server) = mock(Store {
        delete_refusals: 2,
        ..Store::default()
    })
    .await;
    conform_ref(&server, async |server| server.create_bucket().await).await;
    assert!(store.lock().unwrap().created.is_none());

    // A run that passes otherwise fails because of the bucket it leaves.
    let (_mock, _store, server) = mock(Store {
        delete_refusals: usize::MAX,
        ..Store::default()
    })
    .await;
    let text = failure(&server, async |server| server.create_bucket().await).await;
    assert!(text.starts_with("LEFTOVER: "), "{text}");
    assert!(
        text.contains(&server.uri()) && text.contains("403"),
        "{text}"
    );
}

/// A page may have fewer objects than asked for, but not more, even if the
/// list is complete.  Only an emulator that never limits a page is excused.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_page_with_more_objects_than_asked_for_fails() {
    // One oversized page is what a tool that drops the limit would get: the
    // suite's own request shows that the server knows it.
    for (page_size, unlimited, passes) in [
        (1, 0, true),
        (2, 0, true),
        (2, 1, false),
        (2, usize::MAX, true),
    ] {
        let store = Store {
            page_size,
            ..Store::default()
        };
        let (_mock, store, server) = mock(store).await;
        server.create_bucket().await;
        let keys = ["a", "b", "c", "d"];
        {
            let mut store = store.lock().unwrap();
            store.objects = keys.map(|key| (key.into(), String::new())).into();
            store.unlimited = unlimited;
        }
        let list = async |server: &Server| assert_eq!(server.list_all().await, keys);
        if passes {
            conform_ref(&server, list).await;
        } else {
            let text = failure(&server, list).await;
            assert_eq!(text, "object_list: 4 objects on a page of at most 2");
        }
        assert_eq!(server.state(), Bucket::Deleted);
    }
}

/// "Missing" is no proof of a delete that this run never saw succeed.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_bucket_that_vanishes_is_reported() {
    let (_mock, store, server) = mock(Store::default()).await;
    let shared = store.clone();
    let text = failure(&server, async |server| {
        server.create_bucket().await;
        shared.lock().unwrap().created = None;
    })
    .await;
    assert!(text.starts_with("LEFTOVER? "), "{text}");
    assert_eq!(server.state(), Bucket::Vanished);
    // Not even a delete was tried.
    assert_eq!(store.lock().unwrap().changes, ["POST /storage/v1/b"]);
}

/// The body is told once that the bucket is missing, and fails.  What has the
/// name when the cleanup starts is somebody else's.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_bucket_that_replaces_a_vanished_one_is_not_touched() {
    // The request that is told, and the changes sent, the create included.
    for (told, changes) in [
        ("object_list", 1),
        ("object_put", 2),
        ("bucket_delete", 2),
        ("raw_upload", 2),
    ] {
        let (_mock, store, server) = mock(Store::default()).await;
        let shared = store.clone();
        failure(&server, async |server| {
            server.create_bucket().await;
            {
                let mut store = shared.lock().unwrap();
                store.created = None;
                store.replaced_when_missed = true;
            }
            match told {
                "raw_upload" => {
                    let stored = server.raw_upload("z", "x", b"body").await;
                    assert_eq!(stored, Some(200));
                }
                "object_put" => {
                    let put = json!({"key": "k", "content": "x"});
                    server.ok(told, put).await;
                }
                _ => drop(server.ok(told, json!({})).await),
            }
        })
        .await;
        assert_eq!(server.state(), Bucket::Vanished, "{told}");
        assert_no_change_is_sent(&server).await;
        let left = server.cleanup().await.unwrap_err();
        assert!(left.starts_with("LEFTOVER? "), "{left}");
        assert!(left.contains(&server.uri()), "{left}");
        assert_theirs_is_untouched(&store, &server, changes);
    }
}

/// GCS answers 404 for a missing object too.  Unless that was expected, nothing
/// is changed afterwards, whether the bucket is still ours or replaced.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn an_unexpected_404_stops_all_changes() {
    let key = json!({"key": "nope"});
    let missing_ok = json!({"key": "nope", "missing_ok": true});
    let described = json!({"key": "nope", "missing_ok": true, "include_metadata": true});
    // The request, whether it succeeds, and the changes sent, two puts and the
    // create included.
    for (told, extra, success, changes) in [
        ("object_get", key.clone(), false, 3),
        ("object_get", missing_ok, true, 3),
        ("object_get", described, true, 3),
        ("object_head", key.clone(), true, 3),
        ("object_delete", key, true, 4),
    ] {
        for replaced in [true, false] {
            let (mock, store, server) = mock(Store::default()).await;
            let shared = store.clone();
            let mut before = 0;
            let text = failure(&server, async |server| {
                server.create_bucket().await;
                // A marker alone changes nothing: only `missing` looks at it.
                server.put_marker().await;
                let put = json!({"key": "ours", "content": "x"});
                server.ok("object_put", put).await;
                if replaced {
                    let mut store = shared.lock().unwrap();
                    store.created = None;
                    store.replaced_when_missed = true;
                }
                let reply = match success {
                    true => server.ok(told, extra.clone()).await,
                    false => server.failed(told, extra.clone()).await,
                };
                reply.is("/status_code", 404);
                before = mock.received_requests().await.unwrap().len();
            })
            .await;
            assert!(text.starts_with("LEFTOVER? "), "{told}: {text}");
            assert!(text.contains(&server.uri()), "{text}");
            assert_eq!(server.state(), Bucket::Doubtful, "{told}");
            assert_no_change_is_sent(&server).await;
            // The cleanup did not even look.
            let requests = mock.received_requests().await.unwrap().len();
            assert_eq!(requests, before, "{told}");
            if replaced {
                assert_theirs_is_untouched(&store, &server, changes);
            } else {
                assert_eq!(store.lock().unwrap().changes.len(), changes, "{told}");
            }
        }
    }
}

/// After a 404 that was expected, only the marker of this run lets changes go
/// on: neither a listing nor somebody else's marker does.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn an_expected_404_needs_the_marker() {
    let head = json!({"key": "nope"});
    let (_mock, store, server) = mock(Store::default()).await;
    conform_ref(&server, async |server| {
        server.create_bucket().await;
        server.put_marker().await;
        for _ in 0..2 {
            let gone = server.missing(server.ok("object_head", head.clone())).await;
            gone.is("/exists", false);
            assert_eq!(server.state(), Bucket::Ours);
        }
    })
    .await;
    assert_eq!(server.state(), Bucket::Deleted);
    assert!(store.lock().unwrap().created.is_none());

    // The bucket is gone, and then replaced or not; or it is still there, but
    // never got a marker.
    for (marked, gone, replaced) in [
        (true, true, true),
        (true, true, false),
        (false, false, false),
    ] {
        let (_mock, store, server) = mock(Store::default()).await;
        let shared = store.clone();
        let text = failure(&server, async |server| {
            server.create_bucket().await;
            if marked {
                server.put_marker().await;
            }
            if gone {
                let mut store = shared.lock().unwrap();
                store.created = None;
                store.replaced_when_missed = replaced;
            }
            server.missing(server.ok("object_head", head.clone())).await;
        })
        .await;
        assert!(text.ends_with("the marker of this run is not there"));
        assert_eq!(server.state(), Bucket::Doubtful);
        // Listing it does not help.
        let listed = server.run("object_list", json!({})).await.unwrap();
        assert_eq!(listed.is_success(), !gone || replaced);
        assert_no_change_is_sent(&server).await;
        let left = server.cleanup().await.unwrap_err();
        assert!(left.starts_with("LEFTOVER? "), "{left}");
        let changes = 1 + usize::from(marked);
        if replaced {
            assert_theirs_is_untouched(&store, &server, changes);
        }
        assert_eq!(store.lock().unwrap().changes.len(), changes);
    }
}

/// Waiting for a new bucket ends when it is reported missing.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_new_bucket_that_is_missing_is_not_waited_for() {
    let mock = MockServer::start().await;
    Mock::given(any())
        .respond_with(|request: &Request| {
            let created = request.method.as_str() == "POST";
            ResponseTemplate::new(if created { 200 } else { 404 }).set_body_json(json!({}))
        })
        .mount(&mock)
        .await;
    let uri = mock.uri();
    let mut server = Server::new(gcs(&[(GCS_ENDPOINT, uri.as_str())]).unwrap());
    server.patience.attempts = 5;
    server.patience.pause = Duration::from_millis(1);
    let text = failure(&server, async |server| server.create_bucket().await).await;
    assert!(
        text.ends_with("the new bucket is or may be missing"),
        "{text}"
    );
    assert_eq!(server.state(), Bucket::Vanished);
    // The look before, the create and one look after.
    assert_eq!(mock.received_requests().await.unwrap().len(), 3);
}

/// S3 names the missing bucket in the answer to an object operation too, and
/// also to a client with another key.  A 404 that names nothing, or the key,
/// leaves it open, and nothing is changed after that either.
#[cfg(feature = "s3")]
#[tokio::test]
async fn an_s3_bucket_that_replaces_a_vanished_one_is_not_touched() {
    /// What has the name of the bucket.
    #[derive(Clone, Copy, PartialEq)]
    enum Held {
        Nobody,
        Us,
        /// Ours is gone.  The next request is told, and then it is replaced.
        Gone,
        Them,
    }
    const NO_BUCKET: &str = "<Error><Code>NoSuchBucket</Code></Error>";
    const NO_KEY: &str = "<Error><Code>NoSuchKey</Code></Error>";
    const CUT_SHORT: &str = "<Error><Code>NoSuchBucket</Co";
    let object = json!({"key": "k"});
    let missing_ok = json!({"key": "k", "missing_ok": true});
    let put = json!({"key": "k", "content": "x"});
    let none = json!({});
    let mut cases = vec![
        ("object_get", &missing_ok, false, NO_KEY),
        ("object_delete", &object, false, NO_KEY),
    ];
    for body in [NO_BUCKET, CUT_SHORT, ""] {
        cases.extend([
            ("object_get", &object, false, body),
            ("object_get", &missing_ok, false, body),
            // The body of an answer to HEAD is never sent.
            ("object_head", &object, false, ""),
            ("object_put", &put, false, body),
            ("object_delete", &object, false, body),
            ("object_list", &none, false, body),
            ("object_list", &none, true, body),
            ("bucket_delete", &none, false, body),
        ]);
    }
    for (told, extra, other_key, body) in cases {
        let held = Arc::new(Mutex::new(Held::Nobody));
        let shared = held.clone();
        let mock = MockServer::start().await;
        Mock::given(any())
            .respond_with(move |request: &Request| {
                let mut held = shared.lock().unwrap();
                let creates = request.method.as_str() == "PUT"
                    && request.url.path().trim_matches('/').split('/').count() == 1;
                match *held {
                    Held::Nobody if creates => {
                        *held = Held::Us;
                        ResponseTemplate::new(200)
                    }
                    Held::Nobody => ResponseTemplate::new(404).set_body_string(NO_BUCKET),
                    Held::Gone => {
                        *held = Held::Them;
                        // As XML, or the tool takes a HEAD answer for a gateway's.
                        ResponseTemplate::new(404).set_body_raw(body, "application/xml")
                    }
                    Held::Us | Held::Them => ResponseTemplate::new(200).set_body_string(
                        "<ListBucketResult><IsTruncated>false</IsTruncated><Contents>\
                         <Key>theirs</Key><Size>1</Size></Contents></ListBucketResult>",
                    ),
                }
            })
            .mount(&mock)
            .await;
        let uri = mock.uri();
        let vars = [
            (S3_ENDPOINT, uri.as_str()),
            (S3_ACCESS_KEY, "id"),
            (S3_SECRET_KEY, "secret"),
        ];
        let server = Server::new(s3(&vars).unwrap());
        let mut before = 0;
        let text = failure(&server, async |server| {
            server.create_bucket().await;
            before = mock.received_requests().await.unwrap().len();
            *held.lock().unwrap() = Held::Gone;
            let other = server.with_secret_key("wrong");
            let client = if other_key { &other } else { server };
            client.ok(told, extra.clone()).await;
        })
        .await;
        if told == "object_head" || body == NO_KEY {
            // A missing key is a success, and then only the cleanup fails.
            assert!(text.starts_with("LEFTOVER? "), "{told}: {text}");
        } else {
            assert_eq!(text, format!("{told}: expected a success, got HTTP 404"));
        }
        let state = match body {
            NO_BUCKET => Bucket::Vanished,
            _ => Bucket::Doubtful,
        };
        assert_eq!(server.state(), state, "{told} {body}");
        let left = server.cleanup().await.unwrap_err();
        assert!(left.starts_with("LEFTOVER? "), "{told}: {left}");
        assert!(left.contains(&server.uri()), "{told}: {left}");
        assert_no_change_is_sent(&server).await;
        assert!(*held.lock().unwrap() == Held::Them, "{told}");
        // The cleanup sent nothing at all.
        let requests = mock.received_requests().await.unwrap().len();
        assert_eq!(requests, before + 1, "{told}");
    }
}

/// How a request is left without a usable answer.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    /// The headers of a 404 arrive, and its body does not before the deadline.
    /// The tool then returns a timeout, which does not say that it was a 404.
    Stalled404,
    /// The connection is closed without an answer.
    Closed,
}

/// Who has the name of the bucket, for [`faulty`].
#[derive(Debug, Clone, Copy, PartialEq)]
enum Holder {
    Nobody,
    Us,
    Them,
}

struct Faulty {
    holder: Holder,
    /// The next request for this operation meets the fault, and from then on
    /// the bucket is somebody else's.
    fails: Option<&'static str>,
    /// The operations asked for since then.
    after: Vec<&'static str>,
}

/// A server that can hold back a body, which `wiremock` cannot.
async fn faulty(fault: Fault) -> (String, Arc<Mutex<Faulty>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(Mutex::new(Faulty {
        holder: Holder::Nobody,
        fails: None,
        after: Vec::new(),
    }));
    let shared = state.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(answer(stream, shared.clone(), fault));
        }
    });
    (uri, state)
}

/// Answer the one request of a connection.
async fn answer(mut stream: TcpStream, state: Arc<Mutex<Faulty>>, fault: Fault) {
    let mut request = Vec::new();
    let head = loop {
        if stream.read_buf(&mut request).await.unwrap() == 0 {
            return;
        }
        if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            break String::from_utf8(request[..end].to_vec()).unwrap();
        }
    };
    let length = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        let found = name.eq_ignore_ascii_case("content-length");
        found.then(|| value.trim().parse::<usize>().unwrap())
    });
    while request.len() < head.len() + 4 + length.unwrap_or(0) {
        if stream.read_buf(&mut request).await.unwrap() == 0 {
            return;
        }
    }

    let mut words = head.split(' ');
    let (method, target) = (words.next().unwrap(), words.next().unwrap());
    let path = target.split('?').next().unwrap();
    let is_gcs = path.contains("/storage/v1/b");
    let is_object = if is_gcs {
        path.starts_with("/upload/") || path.contains("/o/")
    } else {
        path.trim_matches('/').contains('/')
    };
    let operation = match (method, is_object) {
        ("GET", false) => "object_list",
        ("GET", true) => "object_get",
        ("DELETE", false) => "bucket_delete",
        ("DELETE", true) => "object_delete",
        (_, false) => "bucket_create",
        (_, true) => "object_put",
    };
    let (failed, holder) = {
        let mut state = state.lock().unwrap();
        let failed = state.fails == Some(operation);
        if failed {
            state.fails = None;
            state.holder = Holder::Them;
        } else if state.holder == Holder::Them {
            state.after.push(operation);
        } else if operation == "bucket_create" {
            state.holder = Holder::Us;
        }
        (failed, state.holder)
    };
    if failed {
        if fault == Fault::Stalled404 {
            let head = "HTTP/1.1 404 Not Found\r\ncontent-type: application/xml\r\n\
                        content-length: 100\r\n\r\n<Error>";
            stream.write_all(head.as_bytes()).await.unwrap();
            // Longer than any deadline here; ends with the test.
            tokio::time::sleep(Duration::from_secs(600)).await;
        }
        return;
    }
    let (status, body) = match (holder, is_gcs) {
        (Holder::Nobody, _) => (404, "<Error><Code>NoSuchBucket</Code></Error>"),
        (_, true) => (200, r#"{"items": [{"name": "some-key"}]}"#),
        (_, false) => (
            200,
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents>\
             <Key>some-key</Key><Size>1</Size></Contents></ListBucketResult>",
        ),
    };
    let length = body.len();
    let text = format!(
        "HTTP/1.1 {status} X\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
    );
    stream.write_all(text.as_bytes()).await.unwrap();
}

/// A failure without a status could hide a 404, and then the name may be
/// somebody else's: nothing is changed after it, by the body or the cleanup.
#[tokio::test]
async fn a_failure_that_could_hide_a_404_stops_all_changes() {
    let key = json!({"key": "k"});
    let put = json!({"key": "k", "content": "x"});
    let none = json!({});
    let mut cases = Vec::new();
    for (is_gcs, enabled) in [(true, cfg!(feature = "gcs")), (false, cfg!(feature = "s3"))] {
        if !enabled {
            continue;
        }
        for fault in [Fault::Stalled404, Fault::Closed] {
            // The request that fails, and what the body sends; without that,
            // it is a request of the cleanup.
            cases.extend([
                (is_gcs, fault, "bucket_delete", Some(&none)),
                (is_gcs, fault, "object_list", Some(&none)),
                (is_gcs, fault, "object_get", Some(&key)),
                (is_gcs, fault, "object_put", Some(&put)),
                (is_gcs, fault, "object_delete", Some(&key)),
                (is_gcs, fault, "object_list", None),
                (is_gcs, fault, "object_delete", None),
                (is_gcs, fault, "bucket_delete", None),
            ]);
        }
    }
    // At the same time, since most of them wait for a deadline.
    let runs = cases.into_iter().map(async |(is_gcs, fault, told, extra)| {
        let case = format!(
            "gcs {is_gcs}, {fault:?}, {told}, in the body {}",
            extra.is_some()
        );
        let (uri, state) = faulty(fault).await;
        let target = if is_gcs {
            gcs(&[(GCS_ENDPOINT, uri.as_str())])
        } else {
            s3(&[
                (S3_ENDPOINT, uri.as_str()),
                (S3_ACCESS_KEY, "id"),
                (S3_SECRET_KEY, "secret"),
            ])
        };
        let mut server = Server::new(target.unwrap());
        server.patience.timeout = 2;
        server.patience.pause = Duration::from_millis(1);
        let text = failure(&server, async |server| {
            server.create_bucket().await;
            state.lock().unwrap().fails = Some(told);
            if let Some(extra) = extra {
                let result = server.run(told, extra.clone()).await;
                let as_expected = match (&result, fault) {
                    // The tool does not wait for the body of this 404.
                    (Ok(_), Fault::Stalled404) => is_gcs && told == "object_delete",
                    (Err(e), Fault::Stalled404) => matches!(e, ToolError::Timeout(2)),
                    (result, Fault::Closed) => result.is_err(),
                };
                assert!(as_expected, "{case}: {result:?}");
            }
        })
        .await;
        assert!(text.starts_with("LEFTOVER? "), "{case}: {text}");
        assert!(text.contains(&server.uri()), "{case}: {text}");
        let unclear = match told {
            "bucket_delete" => Bucket::DeleteUnclear,
            _ => Bucket::Doubtful,
        };
        assert_eq!(server.state(), unclear, "{case}");
        assert_no_change_is_sent(&server).await;
        let left = server.cleanup().await.unwrap_err();
        assert!(left.starts_with("LEFTOVER? "), "{case}: {left}");
        let state = state.lock().unwrap();
        assert_eq!((state.fails, state.holder), (None, Holder::Them), "{case}");
        // Only a delete without a clear answer is looked after.
        let looks = state.after.iter().all(|o| *o == "object_list");
        assert!(looks, "{case}: {:?}", state.after);
        assert_eq!(state.after.is_empty(), told != "bucket_delete", "{case}");
    });
    futures::future::join_all(runs).await;
}

/// The raw upload has no status either if the connection breaks.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_raw_upload_without_an_answer_stops_all_changes() {
    let (uri, state) = faulty(Fault::Closed).await;
    let server = Server::new(gcs(&[(GCS_ENDPOINT, uri.as_str())]).unwrap());
    let text = failure(&server, async |server| {
        server.create_bucket().await;
        state.lock().unwrap().fails = Some("object_put");
        assert_eq!(server.raw_upload("z", "x", b"body").await, None);
    })
    .await;
    assert!(text.starts_with("LEFTOVER? "), "{text}");
    assert_eq!(server.state(), Bucket::Doubtful);
    assert_no_change_is_sent(&server).await;
    assert!(state.lock().unwrap().after.is_empty());
}

/// Every way to change something through `server` is refused.
async fn assert_no_change_is_sent(server: &Server) {
    for (operation, extra) in [
        ("bucket_create", json!({})),
        ("bucket_delete", json!({})),
        ("bucket_delete", json!({"missing_ok": true})),
        ("object_delete", json!({"key": "theirs"})),
        ("object_put", json!({"key": "theirs", "content": "x"})),
    ] {
        let e = server.run(operation, extra).await.unwrap_err().to_string();
        assert!(e.contains("not sent"), "{operation}: {e}");
    }
    if server.target.is_gcs() {
        let upload = AssertUnwindSafe(server.raw_upload("theirs", "x", b""));
        assert!(upload.catch_unwind().await.is_err());
    }
}

/// Somebody else's bucket has the name, and only `changes` requests were made
/// that could change anything.
#[cfg(feature = "gcs")]
fn assert_theirs_is_untouched(store: &Shared, server: &Server, changes: usize) {
    let store = store.lock().unwrap();
    assert!(store.existing.contains(&server.bucket));
    assert!(store.objects.contains_key("theirs") && store.objects.contains_key(MARKER));
    assert_eq!(store.changes.len(), changes, "{:?}", store.changes);
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_bucket_that_replaces_a_deleted_one_is_not_touched() {
    let replaced = || Store {
        replaced: true,
        ..Store::default()
    };
    // Waiting for the deleted bucket to be gone only looks.
    let (_mock, store, mut server) = mock(replaced()).await;
    server.patience.attempts = 5;
    let text = failure(&server, async |server| {
        server.create_bucket().await;
        server.delete_bucket().await;
    })
    .await;
    assert!(text.contains("not reported as missing"), "{text}");
    assert_eq!(server.state(), Bucket::Deleted);
    assert_no_change_is_sent(&server).await;
    server.cleanup().await.unwrap();
    assert_theirs_is_untouched(&store, &server, 2);

    // The delete of the cleanup is the last one too.
    let (_mock, store, server) = mock(replaced()).await;
    conform_ref(&server, async |server| server.create_bucket().await).await;
    assert_theirs_is_untouched(&store, &server, 2);
}

/// A delete without a clear answer is never repeated.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn an_unclear_deletion_only_looks_afterwards() {
    for in_body in [true, false] {
        for (applied, replaced) in [(true, true), (true, false), (false, false)] {
            let (_mock, store, server) = mock(Store {
                delete_lost: Some(applied),
                replaced,
                ..Store::default()
            })
            .await;
            let run = AssertUnwindSafe(conform_ref(&server, async |server| {
                server.create_bucket().await;
                if in_body {
                    server.ok("bucket_delete", json!({})).await;
                }
            }));
            let passed = run.catch_unwind().await.is_ok();
            let gone = applied && !replaced;
            // An unclear answer fails the body, but not a cleanup that then
            // sees the bucket gone.
            assert_eq!(passed, gone && !in_body);
            if gone {
                assert_eq!(server.state(), Bucket::Deleted);
                server.cleanup().await.unwrap();
            } else {
                assert_eq!(server.state(), Bucket::DeleteUnclear);
                let left = server.cleanup().await.unwrap_err();
                assert!(left.starts_with("LEFTOVER? "), "{left}");
                assert!(left.contains(&server.uri()), "{left}");
            }
            assert_no_change_is_sent(&server).await;
            if replaced {
                assert_theirs_is_untouched(&store, &server, 2);
            }
            // The create and one delete.
            assert_eq!(store.lock().unwrap().changes.len(), 2);
        }
    }
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn only_throttled_requests_are_repeated() {
    let (_mock, store, mut server) = mock(Store::default()).await;
    server.patience.throttled = 3;
    conform_ref(&server, async |server| {
        store.lock().unwrap().throttled = 3;
        server.create_bucket().await;
        store.lock().unwrap().delete_refusals = 1;
        let refused = server.failed("bucket_delete", json!({})).await;
        refused.is("/status_code", 403);
        assert_eq!(store.lock().unwrap().delete_refusals, 0);
    })
    .await;
    // With an emulator throttling is a failure like any other.
    let (_mock, _store, server) = mock(Store {
        throttled: 1,
        ..Store::default()
    })
    .await;
    let data = server.failed("object_list", json!({})).await;
    data.is("/status_code", 429);
}

/// The raw upload is as patient as the operations of the tool.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn a_throttled_raw_upload_is_repeated_in_cloud_mode() {
    // Repeats allowed, throttled answers, the status, requests made.
    for (repeats, throttled, status, requests) in [
        (3, 0, 200, 1),
        (3, 3, 200, 4),
        (3, 9, 429, 4),
        // An emulator gets one chance.
        (0, 1, 429, 1),
    ] {
        let (mock, store, mut server) = mock(Store::default()).await;
        assert_eq!(server.patience.throttled, 0, "of an emulator");
        server.patience.throttled = repeats;
        server.create_bucket().await;
        let before = mock.received_requests().await.unwrap().len();
        store.lock().unwrap().throttled = throttled;
        assert_eq!(server.raw_upload("z", "x", b"body").await, Some(status));
        let after = mock.received_requests().await.unwrap();
        assert_eq!(after.len() - before, requests);
        assert!(after[before..].iter().all(|r| r.body == b"body"));
    }
    assert!(Server::new(gcs(&GCS).unwrap()).patience.throttled > 0);
}

/// A server that repeats the credentials wherever it can.
#[cfg(feature = "s3")]
#[tokio::test]
async fn failures_do_not_show_credentials() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let (id, secret) = ("AKIAEXAMPLEKEYID", "secretAccessKeyValue");
    let mock = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-amz-meta-a", id)
                .set_body_string(secret),
        )
        .mount(&mock)
        .await;
    let uri = mock.uri();
    let vars = [
        (S3_ENDPOINT, uri.as_str()),
        (S3_ACCESS_KEY, id),
        (S3_SECRET_KEY, secret),
    ];
    let server = Server::new(s3(&vars).unwrap());
    let text = failure(&server, async |server| {
        server.failed("object_get", json!({"key": "k"})).await;
    })
    .await;
    assert_eq!(text, "object_get: expected an error, got HTTP 200");

    // A success with other values than expected: the message describes them,
    // so that no form of a credential is shown.
    let get = json!({"key": "k", "include_metadata": true});
    for (pointer, want) in [
        ("/content", json!("x")),
        ("/metadata/a", json!("x")),
        ("/metadata", json!({})),
        ("/size", json!(1)),
        ("", json!([])),
    ] {
        let get = get.clone();
        let text = failure(&server, async |server| {
            server.ok("object_get", get).await.is(pointer, want);
        })
        .await;
        assert!(text.starts_with("object_get "), "{pointer}");
        assert!(text.contains(", not "), "{pointer}");
        assert!(!text.contains(id) && !text.contains(secret), "{pointer}");
    }
    let text = failure(&server, async |server| {
        server.same("the list", &json!([id, secret]), &json!([id]));
    })
    .await;
    assert_eq!(text, "the list is a list of 2, not [\"***\"]");

    // A body that is not UTF-8 comes back as base64, which no search for the
    // credential itself finds.
    let body = [b"\xff\xfe", id.as_bytes(), secret.as_bytes()].concat();
    let encoded = STANDARD.encode(&body);
    let binary = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_bytes(body))
        .mount(&binary)
        .await;
    let uri = binary.uri();
    let vars = with(&vars, &[(S3_ENDPOINT, uri.as_str())]);
    let echo = Server::new(s3(&vars).unwrap());
    let get = json!({"key": "k"});
    let got = echo.ok("object_get", get.clone()).await;
    assert!(got.at("/content") == &json!(encoded), "the tool encodes it");
    assert!(echo.scrub(&encoded) == encoded, "and `scrub` cannot tell");
    let unexpected = failure(&echo, async |server| {
        server.failed("object_get", get.clone()).await;
    })
    .await;
    assert_eq!(unexpected, "object_get: expected an error, got HTTP 200");
    let other = failure(&echo, async |server| {
        server
            .ok("object_get", get.clone())
            .await
            .is("/content", "x");
    })
    .await;
    for text in [unexpected, other] {
        // Nor any part of it.
        let mut parts = encoded.as_bytes().windows(8);
        let shown = parts.any(|part| text.contains(std::str::from_utf8(part).unwrap()));
        assert!(!shown && !text.contains(id) && !text.contains(secret));
    }

    // An error code can hold a credential too, for example as hex.  Only the
    // operation and status of a failure are shown, by the cleanup and before.
    let code: String = id.bytes().map(|b| format!("{b:02x}")).collect();
    for (failing, status, told, shown, state) in [
        ("GET", 403, "object_list", "HTTP 403", Bucket::Ours),
        ("DELETE", 403, "bucket_delete", "HTTP 403", Bucket::Ours),
        // The library puts the code of an unclear answer in an error's text.
        (
            "DELETE",
            500,
            "bucket_delete",
            "HTTP 500",
            Bucket::DeleteUnclear,
        ),
    ] {
        let coded = MockServer::start().await;
        let body = format!("<Error><Code>{code}</Code></Error>");
        Mock::given(any())
            .respond_with(move |request: &Request| {
                if request.method.as_str() == failing {
                    return ResponseTemplate::new(status).set_body_string(body.clone());
                }
                ResponseTemplate::new(200).set_body_string(
                    "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                )
            })
            .mount(&coded)
            .await;
        let uri = coded.uri();
        let vars = with(&vars, &[(S3_ENDPOINT, uri.as_str())]);
        let echo = || {
            let mut server = Server::new(s3(&vars).unwrap());
            server.patience.pause = Duration::from_millis(1);
            server.assume_ours();
            server
        };
        let raw = match echo().run(told, json!({})).await {
            Ok(result) => result.data.unwrap()["error"]["code"].to_string(),
            Err(e) => e.to_string(),
        };
        assert!(raw.contains(&code), "the library passes the code on");
        assert!(
            echo().scrub(&raw).contains(&code),
            "and `scrub` cannot tell"
        );

        let server = echo();
        let left = server.cleanup().await.unwrap_err();
        assert_eq!(server.state(), state);
        assert!(left.ends_with(&format!(": {told}: {shown}")), "{told}");
        let text = failure(&echo(), async |server| {
            server.ok(told, json!({})).await;
        })
        .await;
        assert!(text.contains(shown), "{told}");
        for text in [left, text] {
            assert!(!text.contains(&code) && !text.contains(id), "{told}");
        }
    }

    // Nor does another secret key show the right one, or own the bucket.
    let wrong = server.with_secret_key("wrong");
    assert_eq!(wrong.target.secrets(), [id, "wrong"]);
    assert_eq!(wrong.scrub(format!("{id} {secret} wrong")), "*** *** ***");
    assert_eq!(
        (wrong.state(), &wrong.bucket),
        (Bucket::NotOurs, &server.bucket)
    );
}
