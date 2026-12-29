//! One server and one bucket of its own, removed again whatever happens.

// A build with one provider leaves the helpers of the other unused.
#![cfg_attr(not(all(feature = "gcs", feature = "s3")), allow(dead_code))]

use std::cell::Cell;
use std::future::Future;
use std::panic::{resume_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::time::Duration;

use futures::FutureExt;
use noetl_tools::tools::object_store::{plan, EndpointSource, ObjectStoreClient, ObjectStoreTool};
use noetl_tools::{ExecutionContext, Tool, ToolConfig, ToolError, ToolResult};
use serde_json::{json, Value};

use super::target::{process_env, Secret, Target, GCS_ORIGIN};

/// Key of the object that proves that a bucket is this run's.
pub const MARKER: &str = "noetl-conf-marker";

/// Whether the bucket is this run's to delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bucket {
    /// Not created by this run, as far as it knows.
    NotOurs,
    /// `bucket_create` was sent and got no clear answer.
    CreateUnclear,
    /// It did not exist, and then this run created it.
    Ours,
    /// It was ours, and a `bucket_delete` got no clear answer.  If it was
    /// applied, the name may be somebody else's by now.
    DeleteUnclear,
    /// It was ours, and was once reported missing without a delete of this
    /// run.  If the name is seen again, it may be somebody else's bucket.
    Vanished,
    /// It was ours, and then a 404 came that does not say whether the object
    /// or the bucket is missing, or a request failed in a way that could hide
    /// such a 404.  Only the marker can make it ours again, see
    /// [`Server::missing`].
    Doubtful,
    Deleted,
}

/// How patient to be.  An emulator gets one chance; a cloud may throttle, and
/// may take a while to show a new bucket everywhere.
#[derive(Debug, Clone, Copy)]
pub struct Patience {
    /// Step timeout in seconds.
    pub timeout: u64,
    /// Repeats of a request that was throttled (429), so not applied.
    pub throttled: u32,
    /// Attempts at seeing a change to a bucket.
    pub attempts: u32,
    pub cleanup_attempts: u32,
    pub pause: Duration,
}

const EMULATOR: Patience = Patience {
    timeout: 30,
    throttled: 0,
    attempts: 1,
    cleanup_attempts: 3,
    pause: Duration::from_millis(100),
};
const CLOUD: Patience = Patience {
    timeout: 120,
    throttled: 5,
    attempts: 30,
    cleanup_attempts: 10,
    pause: Duration::from_secs(2),
};

pub struct Server {
    pub target: Target,
    pub bucket: String,
    pub patience: Patience,
    /// [`Target::create_is_exclusive`]; without it nothing is ever created.
    pub exclusive_create: bool,
    /// Content of [`MARKER`].  Random and never shown, so nobody who only
    /// knows the bucket's name can repeat it.
    marker: String,
    /// Credentials to hide besides those of `target`.
    hidden: Vec<Secret>,
    state: Rc<Cell<Bucket>>,
    /// The state of the server that this one was made from, if any: both look
    /// at the same bucket.
    owner: Option<Rc<Cell<Bucket>>>,
}

/// Data of a result.  It may repeat anything, credentials included, so it has
/// no `Debug` and `assert_eq!` cannot take it: use [`Reply::is`].
pub struct Reply<'a> {
    server: &'a Server,
    operation: String,
    data: Value,
}

impl Reply<'_> {
    /// The value at a JSON pointer, null if there is none.  Do not print it.
    pub fn at(&self, pointer: &str) -> &Value {
        self.data.pointer(pointer).unwrap_or(&Value::Null)
    }

    /// Assert the value at a JSON pointer.
    #[track_caller]
    pub fn is(&self, pointer: &str, want: impl Into<Value>) -> &Self {
        let what = format!("{} {pointer}", self.operation);
        self.server.same(&what, self.at(pointer), &want.into());
        self
    }
}

/// No proxy, whatever the environment says, and no redirect.  In cloud mode
/// also no plaintext.
fn confined(builder: reqwest::ClientBuilder, cloud: bool) -> reqwest::ClientBuilder {
    builder
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .https_only(cloud)
}

impl Server {
    pub fn new(target: Target) -> Self {
        let patience = if target.is_cloud() { CLOUD } else { EMULATOR };
        Self {
            exclusive_create: target.create_is_exclusive(),
            target,
            bucket: format!("noetl-conf-{}", uuid::Uuid::new_v4().simple()),
            patience,
            marker: format!("run-{}", uuid::Uuid::new_v4().simple()),
            hidden: Vec::new(),
            state: Rc::new(Cell::new(Bucket::NotOurs)),
            owner: None,
        }
    }

    #[cfg(feature = "gcs")]
    pub fn gcs() -> Self {
        Self::new(Target::gcs(&process_env).unwrap_or_else(|e| panic!("{e}")))
    }

    #[cfg(feature = "s3")]
    pub fn s3() -> Self {
        Self::new(Target::s3(&process_env).unwrap_or_else(|e| panic!("{e}")))
    }

    pub fn state(&self) -> Bucket {
        self.state.get()
    }

    /// The same server and bucket with another S3 secret key.  It does not
    /// own the bucket, so it never cleans up, but `self` learns from it when
    /// the bucket is missing.
    pub fn with_secret_key(&self, secret: &str) -> Self {
        let mut target = self.target.clone();
        if let Target::S3Emulator { keys, .. } | Target::S3Cloud { keys, .. } = &mut target {
            keys.secret_key = Secret::new(secret);
        }
        Self {
            target,
            bucket: self.bucket.clone(),
            patience: self.patience,
            exclusive_create: self.exclusive_create,
            marker: self.marker.clone(),
            // The server knows the right key, and could still repeat it.
            hidden: self.target.secrets().into_iter().map(Secret::new).collect(),
            state: Rc::new(Cell::new(Bucket::NotOurs)),
            owner: Some(self.state.clone()),
        }
    }

    /// For a mock without buckets: act as if this run had created one.
    pub fn assume_ours(&self) {
        assert!(!self.target.is_cloud(), "only for a mock");
        self.state.set(Bucket::Ours);
    }

    pub fn uri(&self) -> String {
        let scheme = if self.target.is_gcs() { "gs" } else { "s3" };
        format!("{scheme}://{}", self.bucket)
    }

    /// `text` without any credential.
    pub fn scrub(&self, text: impl std::fmt::Display) -> String {
        let mut secrets = self.target.secrets();
        secrets.extend(self.hidden.iter().map(Secret::expose));
        // Also as JSON and `Debug` write them.
        let mut forms: Vec<String> = Vec::new();
        for secret in secrets {
            let quoted = [json!(secret).to_string(), format!("{secret:?}")];
            forms.push(secret.into());
            forms.extend(quoted.map(|q| q[1..q.len() - 1].to_string()));
        }
        // Longest first, so that no rest of a longer one is left.
        forms.sort_by_key(|s| std::cmp::Reverse(s.len()));
        let text = text.to_string();
        forms.iter().fold(text, |text, s| text.replace(s, "***"))
    }

    /// Assert that a value the server sent is `want`.  The message describes
    /// the value and does not repeat it: it could hold a credential in a form
    /// that `scrub` does not know.
    #[track_caller]
    pub fn same(&self, what: &str, got: &Value, want: &Value) {
        if got != want {
            let text = format!("{what} is {}, not {want}", describe(got));
            panic!("{}", self.scrub(text));
        }
    }

    pub fn config(&self, operation: &str, extra: &Value) -> ToolConfig {
        let mut config = self.target.fields(operation);
        config["operation"] = json!(operation);
        if operation != "bucket_list" {
            config["bucket"] = json!(self.bucket);
        }
        for (k, v) in extra.as_object().unwrap() {
            config[k] = v.clone();
        }
        ToolConfig {
            kind: "object_store".into(),
            config,
            timeout: Some(self.patience.timeout),
            retry: None,
            auth: None,
        }
    }

    /// In cloud mode, ask the tool where it would send this and as whom, and
    /// refuse anything but the provider's own endpoint.
    pub fn check_destination(&self, config: &ToolConfig) -> Result<(), ToolError> {
        let bucket = config.config.get("bucket").and_then(Value::as_str);
        let Some(host) = self.target.cloud_host(bucket) else {
            return Ok(());
        };
        let auth_mode = if self.target.is_gcs() {
            "bearer"
        } else {
            "static"
        };
        let plan = plan(config, &ExecutionContext::default(), &|_| None)?;
        let expected = plan.host == host
            && plan.endpoint_source == EndpointSource::Default
            && plan.auth_mode == auth_mode;
        expected.then_some(()).ok_or_else(|| {
            ToolError::Configuration(format!(
                "not sent: this must go to {host} with the given credentials"
            ))
        })
    }

    /// Send one operation.  Every answer passes here, so none that says that
    /// our bucket is missing, or could be, is overlooked.  An error counts as
    /// one that could be: if the headers of a 404 came and its body did not
    /// before the deadline, all the tool returns is a timeout.
    async fn send(&self, operation: &str, extra: &Value) -> Result<ToolResult, ToolError> {
        let config = self.config(operation, extra);
        self.check_destination(&config)?;
        let cloud = self.target.is_cloud();
        // Nothing ambient: the tool sees no environment at all.
        let tool = ObjectStoreTool::with_client(ObjectStoreClient::new(|b| confined(b, cloud))?)
            .with_env(|_| None);
        let context = ExecutionContext::default();
        let result = self
            .unless_throttled(
                async || tool.execute(&config, &context).await,
                |result| matches!(result, Ok(r) if status_code(r) == Some(429)),
            )
            .await;
        let lost = match &result {
            Ok(r) => self.lost(operation, r),
            Err(_) => Some(Bucket::Doubtful),
        };
        if let Some(lost) = lost {
            self.note(lost);
        }
        result
    }

    /// What an answer says against a bucket that was ours: `Vanished` if the
    /// bucket is missing, `Doubtful` for every other 404, whatever it says to
    /// be missing.  A key that is missing without a delete of ours is just what
    /// a bucket that replaced ours looks like.
    fn lost(&self, operation: &str, result: &ToolResult) -> Option<Bucket> {
        if self.is_missing_bucket(operation, result) {
            return Some(Bucket::Vanished);
        }
        (status_code(result) == Some(404)).then_some(Bucket::Doubtful)
    }

    /// The bucket is `lost`.  If it was ours, no change is sent from now on:
    /// whatever has the name later may be somebody else's.
    fn note(&self, lost: Bucket) {
        for state in [Some(&self.state), self.owner.as_ref()]
            .into_iter()
            .flatten()
        {
            if matches!(state.get(), Bucket::Ours | Bucket::Doubtful) {
                state.set(lost);
            }
        }
    }

    /// Store the marker that [`Self::missing`] needs.  Do so right after the
    /// create: it proves nothing about the time before.
    pub async fn put_marker(&self) {
        let put = json!({"key": MARKER, "content": self.marker});
        self.ok("object_put", put).await;
    }

    /// Run `check`, which asks for a key that is missing on purpose.  That 404
    /// stops all changes; they may go on only if the bucket then still has the
    /// marker of this run.  That it can be listed would prove only that some
    /// bucket has the name.
    pub async fn missing<'a>(&self, check: impl Future<Output = Reply<'a>>) -> Reply<'a> {
        self.must_be_ours().unwrap_or_else(|e| panic!("{e}"));
        let reply = check.await;
        if self.state() == Bucket::Doubtful {
            let got = self.run("object_get", json!({"key": MARKER})).await;
            let ours =
                got.is_ok_and(|r| r.is_success() && field(&r, "content") == json!(self.marker));
            // Not if that answer said that the bucket is missing.
            if ours && self.state() == Bucket::Doubtful {
                self.state.set(Bucket::Ours);
            }
        }
        let ours = self.state() == Bucket::Ours;
        assert!(ours, "{}: the marker of this run is not there", self.uri());
        reply
    }

    /// Repeat `request` while it is throttled, as often as `patience` says.
    async fn unless_throttled<T>(
        &self,
        mut request: impl AsyncFnMut() -> T,
        throttled: impl Fn(&T) -> bool,
    ) -> T {
        let mut repeats = 0;
        loop {
            let result = request().await;
            if !throttled(&result) || repeats == self.patience.throttled {
                return result;
            }
            tokio::time::sleep(self.patience.pause / 2 * 2u32.pow(repeats)).await;
            repeats += 1;
        }
    }

    /// Run one operation, and keep track of whose bucket it is.  A change to
    /// a bucket that is not certainly ours is refused, not sent.
    pub async fn run(&self, operation: &str, extra: Value) -> Result<ToolResult, ToolError> {
        match operation {
            "bucket_create" => self.create(&extra).await,
            "bucket_delete" => self.delete(&extra).await,
            "object_put" | "object_delete" => {
                self.must_be_ours()?;
                self.send(operation, &extra).await
            }
            _ => self.send(operation, &extra).await,
        }
    }

    fn must_be_ours(&self) -> Result<(), ToolError> {
        match self.state() {
            Bucket::Ours => Ok(()),
            state => Err(self.not_sent(&format!("the bucket is not ours to change ({state:?})"))),
        }
    }

    fn not_sent(&self, why: &str) -> ToolError {
        ToolError::Configuration(format!("not sent for {}: {why}", self.uri()))
    }

    /// The bucket becomes ours only if it was missing just before and the
    /// server says that this request created it.  Neither is enough alone, and
    /// both are not where a second create succeeds too (`exclusive_create`):
    /// somebody else's create may fall between the look and ours.
    async fn create(&self, extra: &Value) -> Result<ToolResult, ToolError> {
        if !self.exclusive_create {
            return Err(self.not_sent("a success would not prove that the bucket is new"));
        }
        if self.state() != Bucket::NotOurs {
            return Err(self.not_sent("a run creates its bucket only once"));
        }
        let before = self.send("object_list", &json!({"max_results": 1})).await?;
        if !self.is_missing_bucket("object_list", &before) {
            return Err(self.not_sent("cannot tell that it does not exist yet"));
        }
        if self.target.is_cloud() {
            // Should the process be killed, this line says what is left.
            eprintln!("creating {}", self.uri());
        }
        // Holds if this future is dropped while the request is under way.
        self.state.set(Bucket::CreateUnclear);
        let result = self.send("bucket_create", extra).await;
        self.state.set(match &result {
            Ok(r) if r.is_success() && field(r, "created") == json!(true) => Bucket::Ours,
            Err(ToolError::AmbiguousSideEffect(_)) => Bucket::CreateUnclear,
            _ => Bucket::NotOurs,
        });
        result
    }

    /// Only a clear refusal, with its HTTP status, leaves the bucket ours.
    /// After anything else no change is sent any more: the name may already be
    /// somebody else's.  That includes errors of which the tool knows that the
    /// delete was not applied, since the reason could be a 404.
    async fn delete(&self, extra: &Value) -> Result<ToolResult, ToolError> {
        self.must_be_ours()?;
        // Holds if this future is dropped while the request is under way.
        self.state.set(Bucket::DeleteUnclear);
        let result = self.send("bucket_delete", extra).await;
        self.state.set(match &result {
            Ok(r) if r.is_success() && field(r, "deleted") == json!(true) => Bucket::Deleted,
            // With `missing_ok`.
            Ok(r) if r.is_success() => Bucket::Vanished,
            Ok(r) => self.lost("bucket_delete", r).unwrap_or(Bucket::Ours),
            Err(_) => Bucket::DeleteUnclear,
        });
        result
    }

    /// Whether the server says that the bucket does not exist.  Only reads.
    pub async fn is_missing(&self) -> bool {
        let look = self.run("object_list", json!({"max_results": 1})).await;
        look.is_ok_and(|r| self.is_missing_bucket("object_list", &r))
    }

    /// Delete the bucket, once, and wait until it is seen to be missing.
    pub async fn delete_bucket(&self) {
        let deleted = self.ok("bucket_delete", json!({})).await;
        deleted.is("/deleted", true);
        self.eventually(
            "the deleted bucket is not reported as missing",
            async || self.is_missing().await,
        )
        .await;
    }

    /// Whether an answer certainly says that the bucket does not exist.  S3 has
    /// a code for that.  GCS answers 404 (and 403 for a stranger's bucket), which
    /// says so only where no object is asked for that could be missing instead.
    fn is_missing_bucket(&self, operation: &str, result: &ToolResult) -> bool {
        let certain = if self.target.is_gcs() {
            matches!(operation, "object_list" | "object_put" | "bucket_delete")
        } else {
            field(result, "error")["code"] == "NoSuchBucket"
        };
        certain && status_code(result) == Some(404)
    }

    pub async fn ok(&self, operation: &str, extra: Value) -> Reply<'_> {
        self.reply(operation, extra, true).await
    }

    /// Data of an error result.
    pub async fn failed(&self, operation: &str, extra: Value) -> Reply<'_> {
        self.reply(operation, extra, false).await
    }

    async fn reply(&self, operation: &str, extra: Value, success: bool) -> Reply<'_> {
        let result = self.run(operation, extra).await;
        let result = self.answered(operation, result);
        let (expected, wanted) = if success {
            (result.is_success(), "a success")
        } else {
            (result.status.is_error(), "an error")
        };
        if !expected {
            // Nothing else of the result: it can hold a credential in a form
            // that `scrub` does not know, such as base64.
            let status = field(&result, "status_code");
            panic!("{operation}: expected {wanted}, got HTTP {status}");
        }
        Reply {
            server: self,
            operation: operation.into(),
            data: result.data.unwrap_or_default(),
        }
    }

    fn answered(&self, operation: &str, result: Result<ToolResult, ToolError>) -> ToolResult {
        result.unwrap_or_else(|e| match http_status(&e) {
            // The rest could be an error code that the server made up.
            Some(status) => panic!("{operation}: HTTP {status}, no clear answer"),
            None => panic!("{}", self.scrub(format!("{operation}: {e}"))),
        })
    }

    /// Wait until `check` holds.  With an emulator it must hold at once.
    pub async fn eventually(&self, what: &str, mut check: impl AsyncFnMut() -> bool) {
        for attempt in 0..self.patience.attempts {
            if attempt > 0 {
                tokio::time::sleep(self.patience.pause).await;
            }
            if check().await {
                return;
            }
        }
        panic!("{}: {what}", self.uri());
    }

    /// Create the bucket and wait until it can be used.  Any 404, or error
    /// that could hide one, ends the wait: it could mean that the bucket is
    /// gone, and then a bucket that is seen later need not be ours.
    pub async fn create_bucket(&self) {
        let created = self.ok("bucket_create", json!({})).await;
        created.is("/created", true);
        if let Target::GcsCloud { location, .. } = &self.target {
            // GCS answers in upper case.
            let actual = created.at("/location").as_str().unwrap_or_default();
            let same = actual.eq_ignore_ascii_case(location);
            assert!(same, "the bucket is not in {location}");
        }
        self.eventually("the new bucket cannot be listed", async || {
            let listed = self.run("object_list", json!({})).await;
            let ours = self.state() == Bucket::Ours;
            assert!(ours, "{}: the new bucket is or may be missing", self.uri());
            listed.is_ok_and(|r| r.is_success())
        })
        .await;
    }

    /// Every element of a listing, following its pages.  None may have more
    /// than the `max_results` asked for, if any; fewer, even none, are fine.
    /// The only exception is [`Self::has_no_pages`].
    pub async fn pages(
        &self,
        operation: &str,
        items: &str,
        name: &str,
        page: Value,
    ) -> Vec<String> {
        let mut found = Vec::new();
        let mut page = page;
        for _ in 0..50 {
            let listed = self.ok(operation, page.clone()).await;
            let elements = listed.at(&format!("/{items}")).as_array();
            let elements = elements.expect("a list");
            if let Some(max) = page["max_results"].as_u64() {
                let count = elements.len();
                assert!(
                    count as u64 <= max || self.has_no_pages(max).await,
                    "{operation}: {count} {items} on a page of at most {max}"
                );
            }
            for element in elements {
                found.push(element[name].as_str().expect("a name").into());
            }
            let token = listed.at("/next_page_token");
            listed.is("/truncated", !token.is_null());
            if token.is_null() {
                return found;
            }
            page["page_token"] = token.clone();
        }
        panic!("{operation}: the listing does not end");
    }

    /// Whether this is a GCS emulator that ignores `maxResults`, as
    /// storage-testbench does.  The request is not the tool's, so a tool that
    /// drops the limit is still noticed wherever the server knows it.  Never
    /// true for a real cloud or S3.
    async fn has_no_pages(&self, max: u64) -> bool {
        let Target::GcsEmulator { endpoint } = &self.target else {
            return false;
        };
        let bucket = &self.bucket;
        let request = raw_client(false)
            .get(format!(
                "{endpoint}/storage/v1/b/{bucket}/o?maxResults={max}"
            ))
            .timeout(Duration::from_secs(self.patience.timeout));
        let Ok(response) = request.send().await else {
            return false;
        };
        if response.status() != 200 {
            return false;
        }
        let body: Value = response.json().await.unwrap_or_default();
        let count = body["items"].as_array().map_or(0, Vec::len);
        let ignored = count as u64 > max && body["nextPageToken"].is_null();
        if ignored {
            eprintln!("this emulator ignores maxResults: page sizes are not checked");
        }
        ignored
    }

    /// Every key of the bucket, at most two per page.  So a complete list of
    /// more than two keys takes several pages, if the server has pages.
    pub async fn list_all(&self) -> Vec<String> {
        self.pages("object_list", "objects", "key", json!({"max_results": 2}))
            .await
    }

    /// A GCS upload the tool cannot make, with its HTTP status, or `None`
    /// without an answer.  An error or response would show the URL.
    pub async fn raw_upload(&self, name: &str, boundary: &str, body: &[u8]) -> Option<u16> {
        self.must_be_ours().unwrap_or_else(|e| panic!("{e}"));
        let status = self
            .unless_throttled(
                async || {
                    let request = self.raw_request(name, boundary, body.to_vec());
                    request.send().await.ok().map(|r| r.status().as_u16())
                },
                |status| *status == Some(429),
            )
            .await;
        match status {
            Some(404) => self.note(Bucket::Vanished),
            None => self.note(Bucket::Doubtful),
            _ => {}
        }
        status
    }

    /// The request of [`Self::raw_upload`].  A token goes to GCS only.
    pub fn raw_request(
        &self,
        name: &str,
        boundary: &str,
        body: Vec<u8>,
    ) -> reqwest::RequestBuilder {
        let (origin, token) = match &self.target {
            Target::GcsEmulator { endpoint } => (endpoint.as_str(), None),
            Target::GcsCloud { token, .. } => (GCS_ORIGIN, Some(token)),
            _ => panic!("a GCS upload to an S3 server"),
        };
        let bucket = &self.bucket;
        let url =
            format!("{origin}/upload/storage/v1/b/{bucket}/o?uploadType=multipart&name={name}");
        let request = raw_client(self.target.is_cloud())
            .post(url)
            .timeout(Duration::from_secs(self.patience.timeout))
            .header(
                "content-type",
                format!("multipart/related; boundary={boundary}"),
            )
            .body(body);
        match token {
            // Marks the header as sensitive.
            Some(token) => request.bearer_auth(token.expose()),
            None => request,
        }
    }

    /// Remove the bucket if this run created it, with everything in it.  The
    /// error says what is left.  Once a request was, or could have been,
    /// answered with an unexpected 404, nothing is deleted.  A bucket that was
    /// replaced without any request noticing is not told from ours; see
    /// "Cleanup" in `docs/object-store.md`.
    pub async fn cleanup(&self) -> Result<(), String> {
        let mut last = String::new();
        for attempt in 0..self.patience.cleanup_attempts {
            if self.state() != Bucket::Ours {
                break;
            }
            if attempt > 0 {
                tokio::time::sleep(self.patience.pause).await;
            }
            if let Err(e) = self.sweep().await {
                last = e;
            }
        }
        // Whether an unclear delete was applied: only look, never repeat it.
        for attempt in 0..self.patience.cleanup_attempts {
            if self.state() != Bucket::DeleteUnclear {
                break;
            }
            if attempt > 0 {
                tokio::time::sleep(self.patience.pause).await;
            }
            if self.is_missing().await {
                self.state.set(Bucket::Deleted);
            }
        }
        let uri = self.uri();
        let left = match self.state() {
            Bucket::NotOurs | Bucket::Deleted => return Ok(()),
            Bucket::CreateUnclear => format!(
                "LEFTOVER? {uri} may exist: its creation got no clear answer, so it was not deleted"
            ),
            Bucket::DeleteUnclear => format!(
                "LEFTOVER? {uri} may exist: its deletion got no clear answer, and a bucket of \
                 that name could now be somebody else's, so nothing more was deleted: {last}"
            ),
            Bucket::Vanished => format!(
                "LEFTOVER? {uri} was created by this run and then reported missing, but no delete \
                 was confirmed, and a bucket of that name could now be somebody else's, so \
                 nothing more was deleted"
            ),
            Bucket::Doubtful => format!(
                "LEFTOVER? {uri} was created by this run and then a request got an unexpected \
                 404, or failed in a way that could hide one, so a bucket of that name could now be somebody else's, and nothing more \
                 was deleted"
            ),
            Bucket::Ours => {
                format!("LEFTOVER: {uri} was created by this run and could not be removed: {last}")
            }
        };
        Err(self.scrub(left))
    }

    /// Delete the objects, then the bucket.
    async fn sweep(&self) -> Result<(), String> {
        let mut page = json!({});
        for _ in 0..1000 {
            let listed = self.run("object_list", page.clone()).await;
            let listed = succeeded("object_list", listed)?;
            for object in listed["objects"].as_array().into_iter().flatten() {
                let key = json!({"key": object["key"]});
                succeeded("object_delete", self.run("object_delete", key).await)?;
            }
            if listed["next_page_token"].is_null() {
                break;
            }
            page["page_token"] = listed["next_page_token"].clone();
        }
        let gone = self.run("bucket_delete", json!({})).await;
        succeeded("bucket_delete", gone).map(drop)
    }
}

/// The kind and size of a value; only what cannot hold a secret is repeated.
fn describe(value: &Value) -> String {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => value.to_string(),
        Value::String(s) => format!("a string of {} bytes", s.len()),
        Value::Array(a) => format!("a list of {}", a.len()),
        Value::Object(o) => format!("an object of {}", o.len()),
    }
}

fn status_code(result: &ToolResult) -> Option<u64> {
    field(result, "status_code").as_u64()
}

fn field(result: &ToolResult, name: &str) -> Value {
    let data = result.data.as_ref();
    data.and_then(|d| d.get(name)).cloned().unwrap_or_default()
}

/// Data of a success, or else the operation and HTTP status.  Nothing else of
/// a failure: an error code comes from the server, which could put a
/// credential there in a form that `scrub` does not know, such as hex.
fn succeeded(operation: &str, result: Result<ToolResult, ToolError>) -> Result<Value, String> {
    let status = match result {
        Ok(r) if r.is_success() => return Ok(r.data.unwrap_or_default()),
        Ok(r) => status_code(&r),
        Err(e) => http_status(&e),
    };
    Err(match status {
        Some(status) => format!("{operation}: HTTP {status}"),
        None => format!("{operation}: no HTTP status"),
    })
}

/// The status in the message of an unclear answer, which has no other place
/// for it.
fn http_status(e: &ToolError) -> Option<u64> {
    let ToolError::AmbiguousSideEffect(text) = e else {
        return None;
    };
    let (_, status) = text.split_once("failed: HTTP ")?;
    status.get(..3)?.parse().ok()
}

/// For requests the tool cannot make.
pub fn raw_client(cloud: bool) -> reqwest::Client {
    confined(reqwest::Client::builder(), cloud).build().unwrap()
}

/// Run `body`, then clean up, also when it panics.  A bucket that is left is
/// reported and fails the test.
pub async fn conform(server: Server, body: impl AsyncFnOnce(&Server)) {
    conform_ref(&server, body).await
}

pub async fn conform_ref(server: &Server, body: impl AsyncFnOnce(&Server)) {
    let outcome = AssertUnwindSafe(body(server)).catch_unwind().await;
    let cleaned = server.cleanup().await;
    match (outcome, cleaned) {
        (Ok(()), Ok(())) => {}
        (Ok(()), Err(left)) => panic!("{left}"),
        (Err(panic), cleaned) => {
            if let Err(left) = cleaned {
                eprintln!("{left}");
            }
            resume_unwind(panic)
        }
    }
}
