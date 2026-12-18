//! Live checks against **real** Google Pub/Sub (noetl/tools#143).  Two tests:
//!
//! - `real_pubsub_publish_poll_extend_ack` — the bounded `subscription` tool:
//!   a floor probe (`timeout_ms: 1000` must still wait for a message published
//!   2 s into the poll, noetl/tools#57) → `publish` → `poll` (`ack: defer`) →
//!   `extend` (`modifyAckDeadline`) and a hold past the subscription's ack
//!   deadline → `ack` → watch for redelivery.
//! - `real_pubsub_persistent_receive_ack_shutdown` — the persistent source
//!   (`build_persistent_source`, REST long-pull): receive latency with 1 s
//!   polls → automatic lease extension held past the ack deadline with no
//!   manual `extend` → ack without redelivery → shutdown releases buffered
//!   messages (`modifyAckDeadline 0`), which a bounded tool poll then sees
//!   long before their extended lease would have lapsed.
//!
//! Both share the subscription, so each takes a process-wide lock first
//! (`SERIAL`); `--test-threads=1` is still recommended so their output does
//! not interleave.
//!
//! Ignored by default.  With `--ignored`, each test prints a note and passes
//! when **none** of the three required variables is set (the optional
//! variables are then not read at all).  When all three are set it panics if
//! `PUBSUB_EMULATOR_HOST` is set too, or if an optional timing variable is not
//! a whole number or is outside its range; it also panics when only some of
//! the three are set:
//!
//! ```text
//! NOETL_TOOLS_REAL_PUBSUB_PROJECT       GCP project id
//! NOETL_TOOLS_REAL_PUBSUB_TOPIC         topic (short name or projects/<p>/topics/<t>)
//! NOETL_TOOLS_REAL_PUBSUB_SUBSCRIPTION  subscription attached to that topic,
//!                                       dedicated to this test, ack deadline
//!                                       10 s, exactly-once delivery off (short
//!                                       name or projects/<p>/subscriptions/<s>)
//! ```
//!
//! Optional:
//!
//! ```text
//! NOETL_TOOLS_REAL_PUBSUB_TOKEN                  bearer token used instead of ADC
//!                                                (never printed)
//! NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS       slack on top of the 6 s whole-poll
//!                                                bound per poll (default 4000,
//!                                                500..=600000)
//! NOETL_TOOLS_REAL_PUBSUB_DEADLINE_MS            per-message delivery deadline,
//!                                                from its publish (default
//!                                                60000, 15000..=600000)
//! NOETL_TOOLS_REAL_PUBSUB_REDELIVERY_WINDOW_MS   how long to watch for a
//!                                                redelivery after the ack
//!                                                (default 40000, 40000..=600000)
//! ```
//!
//! Auth is Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`
//! or `gcloud auth application-default login`) unless the token is set.  The
//! test never sets an `endpoint` and refuses to run when
//! `PUBSUB_EMULATOR_HOST` is set, so it can only talk to
//! `pubsub.googleapis.com`.
//!
//! Every message carries a per-run marker attribute; only messages with this
//! run's marker are acked or extended.  Other messages on the subscription are
//! left alone (their lease simply expires), and the subscription is never
//! purged.  A drop guard acks this run's outstanding handles, and on failure
//! it also runs a bounded (up to ~30 s) cleanup drain that acks only messages with
//! this run's marker.  Runs that share a subscription must be serialized.
//! See `docs/subscription-pubsub.md` ("Tests") for setup and IAM.
//!
//! ```text
//! cargo test --locked --test pubsub_real -- --ignored --nocapture --test-threads=1
//! ```

#![cfg(feature = "pubsub")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use noetl_tools::tools::source::{
    AckDisposition, AckMode, PersistentConfig, PersistentSource, PollOptions, ShutdownMode,
    SourceHealth,
};
use noetl_tools::tools::{build_persistent_source, SubscriptionConfig, SubscriptionTool};
use noetl_tools::{ExecutionContext, Tool, ToolConfig};
use serde_json::{json, Value};

/// Both tests use the same subscription and libtest runs tests in parallel:
/// each one holds this lock for its whole run.
fn serial() -> &'static tokio::sync::Mutex<()> {
    static SERIAL: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    SERIAL.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Attribute carrying the per-run marker.
const MARKER_ATTR: &str = "noetl_test_run";
/// Attribute carrying the message's sequence number within the run.
const SEQ_ATTR: &str = "noetl_test_seq";
/// Credential alias the optional bearer token is stored under.
const TOKEN_ALIAS: &str = "noetl_tools_real_pubsub";
/// Main messages published per run (seq `0..N`).
const N: u64 = 3;
/// Sequence number of the first floor-probe message (attempt `k` uses
/// `PROBE_SEQ_BASE + k`), well clear of the main `0..N`.
const PROBE_SEQ_BASE: u64 = 100;
/// Floor-probe attempts before failing.
const PROBE_ATTEMPTS: u64 = 3;
/// The probe message is published this long after its poll starts: past the
/// ~1.5 s a `timeout_ms: 1000` poll would last without the 5 s floor.
const PROBE_PUBLISH_DELAY_MS: u64 = 2000;
/// `batch` for every poll.
const BATCH: u64 = 10;
/// Real Pub/Sub poll floor (noetl/tools#57): any `timeout_ms` is raised to it.
const POLL_FLOOR_MS: u64 = 5000;
/// The short `timeout_ms` that the floor must raise.
const SHORT_TIMEOUT_MS: u64 = 1000;
/// Whole-poll bound on real Pub/Sub: floor + 500 ms pull buffer + 500 ms ack
/// reserve (`docs/subscription-pubsub.md`, `poll`).
const POLL_MAX_MS: u64 = POLL_FLOOR_MS + 1000;
/// The subscription's ack deadline, as created in the docs.
const SUB_ACK_DEADLINE_SECS: u64 = 10;
/// Lease set by every `extend`.
const EXTEND_SECS: u64 = 20;
/// Keep polling this long, counted from when the final `extend` call
/// returned: past the 10 s subscription ack deadline, short of the 20 s
/// extended lease.  The lease was set while that call was in flight, so it
/// runs until at least 20 s after the call was sent; the last hold poll
/// starts before 13 s and ends within the ~6 s whole-poll bound, i.e. before
/// ~19 s, inside the lease unless the extend round trip itself took over 1 s.
const HOLD_MS: u64 = 13_000;
/// An empty `timeout_ms: 1000` poll that lasted at least this long shows the
/// floor is in effect (without it the client gives up near 1500 ms).
const FLOOR_EVIDENCE_MS: u64 = 2000;
/// Smallest allowed redelivery window: the extended lease, then two
/// subscription deadlines (a failed ack, then a failed re-ack).  The ack comes
/// at least `HOLD_MS` into the extended lease, which leaves ~13 s of margin.
const MIN_REDELIVERY_WINDOW_MS: u64 = EXTEND_SECS * 1000 + 2 * SUB_ACK_DEADLINE_SECS * 1000;
/// Smallest allowed latency slack and delivery deadline.
const MIN_LATENCY_SLACK_MS: u64 = 500;
const MIN_DEADLINE_MS: u64 = 15_000;
/// Largest allowed value of every timing variable (10 minutes).
const MAX_TIMING_MS: u64 = 600_000;
/// Pause after a poll that returned none of this run's messages (cleanup
/// drain and redelivery watch), so a busy subscription is not hammered.
const IDLE_PAUSE_MS: u64 = 500;
/// Time budget of the cleanup drain run on failure.
const CLEANUP_DRAIN_MS: u64 = 20_000;

const REQUIRED: [&str; 3] = [
    "NOETL_TOOLS_REAL_PUBSUB_PROJECT",
    "NOETL_TOOLS_REAL_PUBSUB_TOPIC",
    "NOETL_TOOLS_REAL_PUBSUB_SUBSCRIPTION",
];

struct Env {
    project: String,
    topic: String,
    subscription: String,
    /// Never printed or logged.
    token: Option<String>,
    latency_slack_ms: u64,
    deadline_ms: u64,
    redelivery_window_ms: u64,
}

fn var(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.trim().is_empty())
}

/// Optional millisecond variable: `default` when unset, a panic when it is
/// not a whole number or outside `min..=MAX_TIMING_MS`.
fn ms_var(k: &str, default: u64, min: u64) -> u64 {
    let v = match var(k) {
        None => default,
        Some(v) => v.trim().parse().unwrap_or_else(|_| {
            panic!(
                "invalid configuration: {k} must be a whole number of milliseconds \
                 ({min}..={MAX_TIMING_MS})"
            )
        }),
    };
    assert!(
        (min..=MAX_TIMING_MS).contains(&v),
        "invalid configuration: {k} is {v} ms; it must be between {min} and \
         {MAX_TIMING_MS} ms"
    );
    v
}

/// `t + d`, or a clear panic if that overflows `Instant` (`what` names the
/// variable behind `d`).
fn after(t: Instant, d: Duration, what: &str) -> Instant {
    t.checked_add(d)
        .unwrap_or_else(|| panic!("invalid configuration: {what} ({d:?}) overflows the clock"))
}

/// Sleep [`IDLE_PAUSE_MS`], but never past `until`.
async fn idle_pause(until: Instant) {
    let pause =
        Duration::from_millis(IDLE_PAUSE_MS).min(until.saturating_duration_since(Instant::now()));
    tokio::time::sleep(pause).await;
}

/// The test environment, `Err(reason)` to skip (none of the required
/// variables set), or a panic on a half-configured environment.
fn env() -> Result<Env, String> {
    let set: Vec<&str> = REQUIRED.into_iter().filter(|k| var(k).is_some()).collect();
    if set.is_empty() {
        return Err(format!("none of {} is set", REQUIRED.join(", ")));
    }
    if set.len() < REQUIRED.len() {
        let missing: Vec<&str> = REQUIRED.into_iter().filter(|k| !set.contains(k)).collect();
        panic!(
            "real Pub/Sub test is partially configured: {} set but {} not; \
             set all three or none (see docs/subscription-pubsub.md, \"Tests\")",
            set.join(", "),
            missing.join(", ")
        );
    }
    assert!(
        var("PUBSUB_EMULATOR_HOST").is_none(),
        "refusing to run: PUBSUB_EMULATOR_HOST is set together with \
         NOETL_TOOLS_REAL_PUBSUB_*, and this test must hit the real Pub/Sub API; \
         unset PUBSUB_EMULATOR_HOST"
    );
    let need = |k: &str| var(k).expect("checked above");
    Ok(Env {
        project: need(REQUIRED[0]),
        topic: need(REQUIRED[1]),
        subscription: need(REQUIRED[2]),
        token: var("NOETL_TOOLS_REAL_PUBSUB_TOKEN"),
        latency_slack_ms: ms_var(
            "NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS",
            4000,
            MIN_LATENCY_SLACK_MS,
        ),
        deadline_ms: ms_var(
            "NOETL_TOOLS_REAL_PUBSUB_DEADLINE_MS",
            60_000,
            MIN_DEADLINE_MS,
        ),
        redelivery_window_ms: ms_var(
            "NOETL_TOOLS_REAL_PUBSUB_REDELIVERY_WINDOW_MS",
            MIN_REDELIVERY_WINDOW_MS,
            MIN_REDELIVERY_WINDOW_MS,
        ),
    })
}

macro_rules! env_or_skip {
    () => {
        match env() {
            Ok(e) => e,
            Err(why) => {
                eprintln!(
                    "skipping real Pub/Sub test: {why} \
                     (see docs/subscription-pubsub.md, \"Tests\")"
                );
                return;
            }
        }
    };
}

/// Sequence number of a polled message if it belongs to run `run_id`
/// (marker attribute matches), else `None`.  Pure.
fn own_seq(msg: &Value, run_id: &str) -> Option<u64> {
    let attrs = msg.get("attributes")?;
    if attrs.get(MARKER_ATTR)?.as_str()? != run_id {
        return None;
    }
    attrs.get(SEQ_ATTR)?.as_str()?.parse().ok()
}

/// The `messages` entry for sequence `seq` of run `run_id`.
fn message(run_id: &str, seq: u64) -> Value {
    json!({
        "data": { "run": run_id, "seq": seq },
        "attributes": { MARKER_ATTR: run_id, SEQ_ATTR: seq.to_string() },
    })
}

/// Everything a call needs, cloneable into the drop guard's thread.
#[derive(Clone)]
struct Conn {
    project: String,
    subscription: String,
    topic: String,
    use_token: bool,
    ctx: ExecutionContext,
}

impl Conn {
    fn new(e: &Env) -> Self {
        let mut ctx = ExecutionContext::default();
        if let Some(t) = &e.token {
            ctx.set_secret(TOKEN_ALIAS, json!({ "token": t }).to_string());
        }
        Self {
            project: e.project.clone(),
            subscription: e.subscription.clone(),
            topic: e.topic.clone(),
            use_token: e.token.is_some(),
            ctx,
        }
    }

    /// Base config for `operation`: real API (no `endpoint`), ADC unless a
    /// token alias is configured.
    fn base(&self, operation: &str) -> Value {
        let mut v = json!({
            "source": "pubsub",
            "operation": operation,
            "project": self.project,
            "subscription": self.subscription,
        });
        if self.use_token {
            v["auth"] = json!(TOKEN_ALIAS);
        }
        v
    }

    async fn exec(&self, operation: &str, extra: Value) -> Result<Value, String> {
        let mut config = self.base(operation);
        for (k, val) in extra.as_object().expect("extra is an object") {
            config[k] = val.clone();
        }
        assert!(config.get("endpoint").is_none(), "no endpoint");
        let tc = ToolConfig {
            kind: "subscription".into(),
            config,
            timeout: None,
            retry: None,
            auth: None,
        };
        // Tool errors are redacted (no token, no URL), so they are safe to show.
        let r = SubscriptionTool::new()
            .execute(&tc, &self.ctx)
            .await
            .map_err(|e| e.to_string())?;
        r.data.ok_or_else(|| format!("{operation}: no data"))
    }

    /// One `ack: defer` poll with `timeout_ms`, no assertions.
    async fn poll_raw(&self, timeout_ms: u64) -> Result<Value, String> {
        self.exec(
            "poll",
            json!({ "batch": BATCH, "timeout_ms": timeout_ms, "ack": "defer" }),
        )
        .await
    }

    async fn ack(&self, ack_ids: &[String]) -> Result<Value, String> {
        self.exec("ack", json!({ "ack_ids": ack_ids })).await
    }

    /// Publish this run's messages `seqs` in one batch.
    async fn publish(&self, run_id: &str, seqs: &[u64]) -> Result<Value, String> {
        let messages: Vec<Value> = seqs.iter().map(|&s| message(run_id, s)).collect();
        self.exec(
            "publish",
            json!({ "topic": self.topic, "messages": messages }),
        )
        .await
    }
}

/// Failure-path cleanup: for up to [`CLEANUP_DRAIN_MS`], poll (`timeout_ms:
/// 1000`, `ack: defer`) and ack only messages carrying `run_id`'s marker.
/// Never panics; foreign messages are left to their lease.
async fn cleanup_drain(conn: &Conn, run_id: &str) {
    let budget = Duration::from_millis(CLEANUP_DRAIN_MS);
    let start = Instant::now();
    let mut acked = 0usize;
    // Start a poll only while it can finish (6 s whole-poll bound) in budget.
    while start.elapsed() + Duration::from_millis(POLL_MAX_MS) <= budget {
        let data = match conn.poll_raw(SHORT_TIMEOUT_MS).await {
            Ok(d) => d,
            Err(e) => {
                eprintln!("cleanup drain: poll failed: {e}");
                tokio::time::sleep(Duration::from_millis(1000)).await;
                continue;
            }
        };
        let ids: Vec<String> = data["messages"]
            .as_array()
            .map(|ms| {
                ms.iter()
                    .filter(|m| own_seq(m, run_id).is_some())
                    .filter_map(|m| m["ack_id"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        if ids.is_empty() {
            idle_pause(start + budget).await;
            continue;
        }
        match conn.ack(&ids).await {
            Ok(_) => acked += ids.len(),
            Err(e) => eprintln!("cleanup drain: ack failed: {e}"),
        }
    }
    eprintln!(
        "cleanup drain: acked {acked} own message(s) in {:?}",
        start.elapsed()
    );
}

/// Holds this run's outstanding ack ids.  On drop it acks them (on success
/// the set is empty by then), and when the test is panicking it also runs
/// [`cleanup_drain`] for this run's marker, so messages that were leased
/// but not yet seen (or whose handle went stale) are acked too.  `Drop`
/// cannot await: the work runs on a fresh runtime in a separate thread.
struct AckGuard {
    conn: Conn,
    run_id: String,
    pending: Arc<Mutex<BTreeSet<String>>>,
}

impl AckGuard {
    fn add(&self, id: &str) {
        self.pending.lock().unwrap().insert(id.to_string());
    }

    fn remove(&self, ids: &[String]) {
        let mut p = self.pending.lock().unwrap();
        for id in ids {
            p.remove(id);
        }
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.pending.lock().unwrap())
            .into_iter()
            .collect()
    }
}

/// Body of the drop guard's cleanup thread: ack `ids`, then, when `failing`,
/// run [`cleanup_drain`].  Reports problems on stderr; never panics.
fn run_cleanup(conn: Conn, run_id: String, ids: BTreeSet<String>, failing: bool) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("cleanup: could not build a runtime ({e}); own messages may remain");
            return;
        }
    };
    rt.block_on(async move {
        if !ids.is_empty() {
            let ids: Vec<String> = ids.into_iter().collect();
            match conn.ack(&ids).await {
                Ok(_) => eprintln!("cleanup: acked {} own handle(s)", ids.len()),
                Err(e) => eprintln!("cleanup: ack of own handles failed: {e}"),
            }
        }
        if failing {
            cleanup_drain(&conn, &run_id).await;
        }
    });
}

impl Drop for AckGuard {
    fn drop(&mut self) {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        let ids = std::mem::take(&mut *pending);
        drop(pending);
        let failing = std::thread::panicking();
        if ids.is_empty() && !failing {
            return;
        }
        let conn = self.conn.clone();
        let run_id = self.run_id.clone();
        let spawned = std::thread::Builder::new()
            .name("pubsub-real-cleanup".into())
            .spawn(move || run_cleanup(conn, run_id, ids, failing));
        // Never panic here: this may run while the test is already panicking.
        match spawned {
            Ok(handle) => {
                if handle.join().is_err() {
                    eprintln!("cleanup: the cleanup thread panicked; own messages may remain");
                }
            }
            Err(e) => eprintln!(
                "cleanup: could not start the cleanup thread ({e}); own messages may remain"
            ),
        }
    }
}

/// What one checked poll saw.
struct Polled {
    /// `(seq, ack_id)` of this run's messages, in delivery order.
    own: Vec<(u64, String)>,
    /// Messages of any kind (own + foreign).
    total: usize,
    elapsed: Duration,
}

/// One `ack: defer` poll.  Own ack ids go straight into the guard; foreign
/// messages are counted and otherwise untouched.  Asserts the defer result
/// shape and the per-poll latency bound.
async fn poll(guard: &AckGuard, timeout_ms: u64, slack_ms: u64) -> Polled {
    let conn = &guard.conn;
    let start = Instant::now();
    let data = conn
        .poll_raw(timeout_ms)
        .await
        .unwrap_or_else(|e| panic!("poll (timeout_ms {timeout_ms}) failed: {e}"));
    let elapsed = start.elapsed();
    let msgs = data["messages"].as_array().cloned().unwrap_or_default();
    // Record own handles before any assertion, so the guard can ack them.
    let mut own = Vec::new();
    for m in &msgs {
        if let (Some(seq), Some(id)) = (own_seq(m, &guard.run_id), m["ack_id"].as_str()) {
            guard.add(id);
            own.push((seq, id.to_string()));
        }
    }
    assert_eq!(data["acked"], json!(false), "defer poll must not ack");
    assert_eq!(data["ack_mode"], json!("defer"), "poll ack_mode");
    let top: BTreeSet<&str> = data["ack_ids"]
        .as_array()
        .expect("defer poll has top-level ack_ids")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for m in &msgs {
        if own_seq(m, &guard.run_id).is_some() {
            let id = m["ack_id"]
                .as_str()
                .expect("deferred own message has an ack_id");
            assert!(
                top.contains(id),
                "own message's ack_id is missing from the top-level ack_ids"
            );
        }
    }
    let bound_ms = POLL_MAX_MS.checked_add(slack_ms).unwrap_or_else(|| {
        panic!("invalid configuration: NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS overflows")
    });
    let bound = Duration::from_millis(bound_ms);
    assert!(
        elapsed <= bound,
        "poll (timeout_ms {timeout_ms}) took {elapsed:?}, over the {bound:?} bound \
         (6 s whole-poll max + NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS)"
    );
    eprintln!(
        "poll timeout_ms={timeout_ms}: {} own, {} foreign, {elapsed:?}",
        own.len(),
        msgs.len() - own.len()
    );
    Polled {
        own,
        total: msgs.len(),
        elapsed,
    }
}

/// `extend` every handle in `live` to [`EXTEND_SECS`].
async fn extend(conn: &Conn, live: &BTreeMap<u64, String>) {
    if live.is_empty() {
        return;
    }
    let ids: Vec<&String> = live.values().collect();
    let x = conn
        .exec(
            "extend",
            json!({ "ack_ids": ids, "ack_deadline_seconds": EXTEND_SECS }),
        )
        .await
        .unwrap_or_else(|err| panic!("extend failed: {err}"));
    assert_eq!(x["operation"], json!("extend"));
    assert_eq!(x["extended"], json!(ids.len()), "extend result: {x}");
    assert_eq!(x["ack_deadline_seconds"], json!(EXTEND_SECS));
}

/// Record a delivery: newest handle per seq (a redelivery replaces a stale
/// one) and the first delivery time per seq.
fn record(
    own: &[(u64, String)],
    latest: &mut BTreeMap<u64, String>,
    delivered: &mut BTreeMap<u64, Instant>,
) {
    let now = Instant::now();
    for (seq, id) in own {
        latest.insert(*seq, id.clone());
        delivered.entry(*seq).or_insert(now);
    }
}

/// Delivery state of this run's messages.
#[derive(Default)]
struct Tracker {
    /// Publish time of every own seq; all of them must be delivered.
    published: BTreeMap<u64, Instant>,
    /// Newest live handle per seq.
    latest: BTreeMap<u64, String>,
    /// First delivery time per seq.
    delivered: BTreeMap<u64, Instant>,
}

impl Tracker {
    /// Seqs in `wanted` not delivered yet.
    fn missing(&self, wanted: &[u64]) -> Vec<u64> {
        wanted
            .iter()
            .copied()
            .filter(|s| !self.delivered.contains_key(s))
            .collect()
    }

    /// Record a poll's own messages, then `extend` every live handle.
    async fn absorb(&mut self, conn: &Conn, own: &[(u64, String)]) {
        record(own, &mut self.latest, &mut self.delivered);
        extend(conn, &self.latest).await;
    }
}

/// Poll (`timeout_ms: 5000`) until every seq in `wanted` (all published) has
/// been delivered, recording and extending after each poll.  Each poll is cut
/// off at the time left before the earliest missing seq's delivery deadline,
/// and no poll starts past it.  Returns the number of polls and the seqs
/// still missing (empty on success).
async fn await_delivery(
    guard: &AckGuard,
    t: &mut Tracker,
    wanted: &[u64],
    deadline: Duration,
    slack_ms: u64,
) -> (u32, Vec<u64>) {
    let mut polls = 0u32;
    loop {
        let missing = t.missing(wanted);
        if missing.is_empty() {
            return (polls, missing);
        }
        let due = missing
            .iter()
            .map(|s| {
                after(
                    t.published[s],
                    deadline,
                    "NOETL_TOOLS_REAL_PUBSUB_DEADLINE_MS",
                )
            })
            .min()
            .expect("missing is non-empty");
        let Some(remaining) = due.checked_duration_since(Instant::now()) else {
            return (polls, missing);
        };
        let next = poll(guard, POLL_FLOOR_MS, slack_ms);
        let Ok(p) = tokio::time::timeout(remaining, next).await else {
            return (polls, missing);
        };
        polls += 1;
        t.absorb(&guard.conn, &p.own).await;
    }
}

#[tokio::test]
#[ignore = "needs real Google Pub/Sub (NOETL_TOOLS_REAL_PUBSUB_*, see docs)"]
async fn real_pubsub_publish_poll_extend_ack() {
    let _serial = serial().lock().await;
    let e = env_or_skip!();
    let conn = Conn::new(&e);
    let run_id = format!("noetl-tools-143-{}", uuid::Uuid::new_v4().simple());
    let auth = if e.token.is_some() { "token" } else { "ADC" };
    eprintln!("real Pub/Sub run {run_id} (auth: {auth})");
    let guard = AckGuard {
        conn: conn.clone(),
        run_id: run_id.clone(),
        pending: Arc::new(Mutex::new(BTreeSet::new())),
    };
    let slack = e.latency_slack_ms;
    let deadline = Duration::from_millis(e.deadline_ms);

    let mut t = Tracker::default();

    // (1) Floor probe (noetl/tools#57): a `timeout_ms: 1000` poll must still
    // be waiting when a message is published 2 s in, and return it.  Without
    // the 5 s floor the poll would give up near 1.5 s.
    let mut probe_ok = false;
    // Attempts whose poll returned before the probe publish (which was then
    // skipped), split by whether that poll had any messages.
    let mut ended_early_with_msgs = 0u32;
    let mut ended_early_empty = 0u32;
    for attempt in 0..PROBE_ATTEMPTS {
        // A missed probe marker would still be on the subscription and be
        // returned at once by the next probe poll, so first wait for every
        // earlier published probe to be delivered (and extended).
        let earlier: Vec<u64> = t.published.keys().copied().collect();
        if !t.missing(&earlier).is_empty() {
            let (polls, missing) = await_delivery(&guard, &mut t, &earlier, deadline, slack).await;
            assert!(
                missing.is_empty(),
                "floor probe: probe message(s) {missing:?} published by earlier attempts \
                 were not delivered within {} ms of their publish ({polls} drain polls), \
                 so the probe cannot be retried cleanly; this is a delivery problem, not \
                 evidence about the poll floor",
                e.deadline_ms
            );
            eprintln!("floor probe: drained earlier probe message(s) in {polls} poll(s)");
        }

        let seq = PROBE_SEQ_BASE + attempt;
        let mut probe_poll = std::pin::pin!(poll(&guard, SHORT_TIMEOUT_MS, slack));
        // Publish the probe 2 s into the poll, but only if the poll is still
        // running then: a poll that already returned can no longer show it.
        let (p, pub_at) = tokio::select! {
            biased;
            p = &mut probe_poll => (p, None),
            () = tokio::time::sleep(Duration::from_millis(PROBE_PUBLISH_DELAY_MS)) => {
                let publish = async { (conn.publish(&run_id, &[seq]).await, Instant::now()) };
                let (p, (pub_result, at)) = tokio::join!(&mut probe_poll, publish);
                let pr = pub_result.unwrap_or_else(|err| panic!("probe publish failed: {err}"));
                assert_eq!(pr["published_count"], json!(1), "probe publish result: {pr}");
                (p, Some(at))
            }
        };
        if let Some(at) = pub_at {
            t.published.insert(seq, at);
        }
        t.absorb(&conn, &p.own).await;
        if p.own.iter().any(|(s, _)| *s == seq) {
            eprintln!(
                "floor probe: attempt {} returned the marker published \
                 {PROBE_PUBLISH_DELAY_MS} ms into a timeout_ms={SHORT_TIMEOUT_MS} poll ({:?})",
                attempt + 1,
                p.elapsed
            );
            probe_ok = true;
            break;
        }
        if pub_at.is_none() {
            if p.total == 0 {
                ended_early_empty += 1;
            } else {
                ended_early_with_msgs += 1;
            }
            eprintln!(
                "floor probe: attempt {} poll returned before the probe publish \
                 ({} message(s), {:?}); probe not published, retrying",
                attempt + 1,
                p.total,
                p.elapsed
            );
        } else {
            eprintln!(
                "floor probe: attempt {} did not return its marker \
                 ({} message(s), {:?}); retrying",
                attempt + 1,
                p.total,
                p.elapsed
            );
        }
    }
    assert!(
        probe_ok,
        "a timeout_ms={SHORT_TIMEOUT_MS} poll never returned a message published \
         {PROBE_PUBLISH_DELAY_MS} ms after it started ({PROBE_ATTEMPTS} attempts; \
         {ended_early_empty} poll(s) ended empty and {ended_early_with_msgs} poll(s) ended \
         with other messages before the probe could be published).  If polls ended empty \
         early, the 5 s real Pub/Sub poll floor (noetl/tools#57) does not seem to be in \
         effect; if they all ended with other messages, the subscription is not dedicated \
         to this test"
    );

    // (2) publish N marked messages in one batch.
    let main: Vec<u64> = (0..N).collect();
    let p = conn
        .publish(&run_id, &main)
        .await
        .unwrap_or_else(|err| panic!("publish failed: {err}"));
    let published_at = Instant::now();
    assert_eq!(p["published_count"], json!(N), "publish result: {p}");
    let ids = p["message_ids"].as_array().map_or(0, Vec::len);
    assert_eq!(ids as u64, N, "message_ids per published message");
    for &s in &main {
        t.published.insert(s, published_at);
    }

    // (3) poll until every own message (main + any undelivered probe) has
    // arrived, each poll bounded by the time left before the earliest
    // missing message's deadline.  Every poll refreshes all live leases, so
    // no handle can expire between its delivery and the final extend.
    let all: Vec<u64> = t.published.keys().copied().collect();
    let (polls, missing) = await_delivery(&guard, &mut t, &all, deadline, slack).await;
    assert!(
        missing.is_empty(),
        "own messages {missing:?} were not delivered within {} ms of their publish \
         ({polls} polls)",
        e.deadline_ms
    );
    for (s, at) in &t.delivered {
        let Some(pub_at) = t.published.get(s) else {
            continue;
        };
        let took = at.saturating_duration_since(*pub_at);
        assert!(
            took <= deadline,
            "own message seq {s} took {took:?} to deliver, over the {} ms deadline",
            e.deadline_ms
        );
    }
    eprintln!(
        "delivery: all {} own message(s) after {:?}, {polls} polls",
        t.published.len(),
        published_at.elapsed()
    );

    // (4) final extend, then hold: poll (timeout_ms 1000, defer) for
    // `HOLD_MS` (13 s) after the extend returned, past the 10 s subscription
    // deadline but inside the 20 s extended lease (see `HOLD_MS`); no own
    // message may come back.  Empty polls in the hold also show the 5 s
    // floor: without it they would end near 1.5 s.
    extend(&conn, &t.latest).await;
    let extended_at = Instant::now();
    let mut empty_polls: Vec<Duration> = Vec::new();
    while extended_at.elapsed() < Duration::from_millis(HOLD_MS) {
        let p = poll(&guard, SHORT_TIMEOUT_MS, slack).await;
        assert!(
            p.own.is_empty(),
            "own messages {:?} came back {:?} after their lease was extended to \
             {EXTEND_SECS} s: extend (modifyAckDeadline) did not take effect, or a rare \
             at-least-once early duplicate; rerun once",
            p.own.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
            extended_at.elapsed()
        );
        if p.total == 0 {
            empty_polls.push(p.elapsed);
        }
    }
    if empty_polls.is_empty() {
        eprintln!(
            "note: every hold poll returned foreign messages, so the 5 s floor was not \
             re-checked on an empty poll (the floor probe covers it)"
        );
    } else {
        let longest = empty_polls.iter().max().copied().unwrap_or_default();
        assert!(
            longest >= Duration::from_millis(FLOOR_EVIDENCE_MS),
            "every empty timeout_ms={SHORT_TIMEOUT_MS} poll ended early (longest {longest:?}); \
             the 5 s real Pub/Sub poll floor (noetl/tools#57) does not seem to be in effect"
        );
    }

    // (5) ack every own handle seen so far (older duplicates included).
    let mine = guard.take();
    let a = match conn.ack(&mine).await {
        Ok(a) => a,
        Err(err) => {
            for id in &mine {
                guard.add(id);
            }
            panic!("ack failed: {err}");
        }
    };
    // Smoke checks only: a failed acknowledge is returned as an error (the
    // panic above), not as these fields.
    assert_eq!(a["status"], json!("success"), "ack result: {a}");
    assert_eq!(a["disposed"], json!(mine.len()));

    // (6) watch for redeliveries.  Pub/Sub is at-least-once (exactly-once
    // delivery stays off on the test subscription), so one redelivery of an
    // acked message is tolerated and re-acked; a second one means the ack is
    // not effective.
    let watch_until = after(
        Instant::now(),
        Duration::from_millis(e.redelivery_window_ms),
        "NOETL_TOOLS_REAL_PUBSUB_REDELIVERY_WINDOW_MS",
    );
    let mut redelivered_once: BTreeSet<u64> = BTreeSet::new();
    while Instant::now() < watch_until {
        let p = poll(&guard, POLL_FLOOR_MS, slack).await;
        if p.own.is_empty() {
            idle_pause(watch_until).await;
            continue;
        }
        let seqs: BTreeSet<u64> = p.own.iter().map(|(s, _)| *s).collect();
        for seq in seqs {
            let first = redelivered_once.insert(seq);
            assert!(
                first,
                "own message seq {seq} was redelivered again after being re-acked: the \
                 ack is not effective (exactly-once delivery must stay off on the test \
                 subscription, see docs/subscription-pubsub.md)"
            );
            eprintln!(
                "note: own message seq {seq} was redelivered after its ack (at-least-once \
                 delivery); re-acking it"
            );
        }
        let ids: Vec<String> = p.own.iter().map(|(_, id)| id.clone()).collect();
        let r = conn
            .ack(&ids)
            .await
            .unwrap_or_else(|err| panic!("re-ack failed: {err}"));
        assert_eq!(r["status"], json!("success"), "re-ack result: {r}");
        guard.remove(&ids);
    }
    if !redelivered_once.is_empty() {
        eprintln!("redelivered once after ack (tolerated): seq {redelivered_once:?}");
    }
}

// ---------------------------------------------------------------------------
// Persistent source (noetl/tools#143)
// ---------------------------------------------------------------------------

/// Lease the persistent handle sets on receipt and on every extension.
const PERSIST_LEASE_SECS: u64 = 20;
/// Total lease per message on the persistent handle.  Foreign messages it
/// hands out are extended until then and then left to expire.
const PERSIST_MAX_LEASE_SECS: u64 = 120;
/// `timeout_ms` of every persistent poll (no 5 s floor: it is a local buffer).
const PERSIST_POLL_TIMEOUT_MS: u64 = 1000;
/// Bound of one persistent `defer` poll: the wait plus 1 s (the slot rule).
const PERSIST_POLL_BOUND_MS: u64 = PERSIST_POLL_TIMEOUT_MS + 1000;
/// Hold the handed-out messages this long without any manual `extend`: past
/// the 10 s subscription ack deadline and past one 20 s lease, so only the
/// handle's automatic extensions can keep them from coming back.
const PERSIST_HOLD_MS: u64 = 25_000;
/// Messages released at shutdown must be redelivered within this long (well
/// before the 20 s extended lease would have lapsed).
const PERSIST_RELEASE_SEEN_MS: u64 = 15_000;
/// Budget of the persistent handle's shutdown.
const PERSIST_SHUTDOWN_SECS: u64 = 10;
/// Sequence numbers published for the shutdown check.
const PERSIST_RELEASE_SEQS: [u64; 2] = [10, 11];

/// Shuts the persistent handle down when the test fails, on a separate
/// thread with its own runtime (`Drop` cannot await).  The test runs on a
/// multi-thread runtime, so the driver task keeps running meanwhile.  On
/// success the test has already shut the handle down.
struct PersistentGuard {
    src: Arc<dyn PersistentSource>,
}

impl Drop for PersistentGuard {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let src = self.src.clone();
        let spawned = std::thread::Builder::new()
            .name("pubsub-real-persistent-cleanup".into())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        eprintln!("cleanup: could not build a runtime ({e})");
                        return;
                    }
                };
                let r =
                    rt.block_on(src.shutdown(ShutdownMode::NackBuffered, Duration::from_secs(5)));
                eprintln!(
                    "cleanup: persistent handle shut down (released {}, timed out: {})",
                    r.nacked_buffered, r.timed_out
                );
            });
        match spawned {
            Ok(h) => {
                if h.join().is_err() {
                    eprintln!("cleanup: the persistent cleanup thread panicked");
                }
            }
            Err(e) => eprintln!("cleanup: could not start the persistent cleanup thread ({e})"),
        }
    }
}

/// One persistent `ack: defer` poll with `timeout_ms: 1000`.  Own ack ids go
/// straight into the guard; foreign messages are counted and never settled.
/// Asserts the defer result shape and the per-poll bound.
async fn persistent_poll(src: &dyn PersistentSource, guard: &AckGuard, slack_ms: u64) -> Polled {
    let opts = PollOptions::new(
        Some(BATCH as u32),
        Some(PERSIST_POLL_TIMEOUT_MS),
        AckMode::Defer,
    );
    let start = Instant::now();
    let out = src
        .poll(&opts)
        .await
        .unwrap_or_else(|e| panic!("persistent poll failed: {e}"));
    let elapsed = start.elapsed();
    let mut own = Vec::new();
    for m in &out.messages {
        let v = serde_json::to_value(m).expect("message serializes");
        if let (Some(seq), Some(id)) = (own_seq(&v, &guard.run_id), m.ack_id.as_deref()) {
            guard.add(id);
            own.push((seq, id.to_string()));
        }
    }
    assert!(!out.acked, "defer poll must not ack");
    assert!(out.ack_error.is_none());
    for (_, id) in &own {
        assert!(
            out.ack_ids.contains(id),
            "own message's ack_id is missing from the outcome's ack_ids"
        );
    }
    let bound = Duration::from_millis(PERSIST_POLL_BOUND_MS + slack_ms);
    assert!(
        elapsed <= bound,
        "persistent poll took {elapsed:?}, over the {bound:?} bound (timeout_ms + 1 s + \
         NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS)"
    );
    Polled {
        own,
        total: out.messages.len(),
        elapsed,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs real Google Pub/Sub (NOETL_TOOLS_REAL_PUBSUB_*, see docs)"]
async fn real_pubsub_persistent_receive_ack_shutdown() {
    let _serial = serial().lock().await;
    let e = env_or_skip!();
    let conn = Conn::new(&e);
    let run_id = format!("noetl-tools-143p-{}", uuid::Uuid::new_v4().simple());
    let auth = if e.token.is_some() { "token" } else { "ADC" };
    eprintln!("real Pub/Sub persistent run {run_id} (auth: {auth})");
    let guard = AckGuard {
        conn: conn.clone(),
        run_id: run_id.clone(),
        pending: Arc::new(Mutex::new(BTreeSet::new())),
    };
    let slack = e.latency_slack_ms;
    let deadline = Duration::from_millis(e.deadline_ms);

    // (1) Build the handle: real endpoint, ADC or the token alias.
    let cfg: SubscriptionConfig =
        serde_json::from_value(conn.base("poll")).expect("subscription config");
    let mut pc = PersistentConfig::default();
    pc.max_outstanding_messages = 20;
    pc.lease_extension = Duration::from_secs(PERSIST_LEASE_SECS);
    pc.max_lease = Duration::from_secs(PERSIST_MAX_LEASE_SECS);
    let src = build_persistent_source(&cfg, &conn.ctx, pc)
        .unwrap_or_else(|err| panic!("build_persistent_source failed: {err}"));
    let pguard = PersistentGuard { src: src.clone() };
    let mut saw_connected = false;

    // (2) Receive latency: publish N messages, drain with 1 s polls.
    let main: Vec<u64> = (0..N).collect();
    let p = conn
        .publish(&run_id, &main)
        .await
        .unwrap_or_else(|err| panic!("publish failed: {err}"));
    let published_at = Instant::now();
    assert_eq!(p["published_count"], json!(N), "publish result: {p}");
    let mut latest: BTreeMap<u64, String> = BTreeMap::new();
    let mut delivered: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut polls = 0u32;
    while main.iter().any(|s| !delivered.contains_key(s)) && published_at.elapsed() < deadline {
        let p = persistent_poll(&*src, &guard, slack).await;
        polls += 1;
        record(&p.own, &mut latest, &mut delivered);
        saw_connected |= src.health() == SourceHealth::Connected;
        if p.total == 0 {
            continue;
        }
        eprintln!(
            "persistent poll: {} own, {} foreign, {:?}",
            p.own.len(),
            p.total - p.own.len(),
            p.elapsed
        );
    }
    let missing: Vec<u64> = main
        .iter()
        .copied()
        .filter(|s| !delivered.contains_key(s))
        .collect();
    assert!(
        missing.is_empty(),
        "own messages {missing:?} were not delivered by the persistent source within {} ms \
         of their publish ({polls} polls; health {:?}, stats {:?})",
        e.deadline_ms,
        src.health(),
        src.stats()
    );
    eprintln!(
        "persistent delivery: all {N} own message(s) after {:?}, {polls} polls",
        published_at.elapsed()
    );

    // (3) Automatic lease extension: hold past the 10 s ack deadline and
    // past one 20 s lease with no manual extend; nothing may come back.
    let ext_before = src.stats().lease_extensions;
    let hold_start = Instant::now();
    while hold_start.elapsed() < Duration::from_millis(PERSIST_HOLD_MS) {
        let p = persistent_poll(&*src, &guard, slack).await;
        saw_connected |= src.health() == SourceHealth::Connected;
        assert!(
            p.own.is_empty(),
            "own messages {:?} came back {:?} into the hold: the persistent source did not \
             keep their leases extended (stats {:?})",
            p.own.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
            hold_start.elapsed(),
            src.stats()
        );
    }
    let st = src.stats();
    assert!(
        st.lease_extensions > ext_before,
        "no automatic lease extension during the {PERSIST_HOLD_MS} ms hold: {st:?}"
    );
    assert_eq!(
        st.lease_extension_errors, 0,
        "lease extensions failed: {st:?}"
    );
    eprintln!(
        "hold: {PERSIST_HOLD_MS} ms without redelivery, {} lease extension(s)",
        st.lease_extensions - ext_before
    );

    // (4) Ack through the handle; watch for redelivery via the same handle.
    // At-least-once delivery (exactly-once off): one redelivery of an acked
    // message is tolerated and re-acked, a second one fails the test.
    let own_ids: Vec<String> = latest.values().cloned().collect();
    let r = src
        .ack(&own_ids, AckDisposition::Ack)
        .await
        .unwrap_or_else(|err| panic!("persistent ack failed: {err}"));
    assert_eq!(r.disposed, own_ids.len(), "ack report: {r:?}");
    assert!(r.errors.is_empty());
    guard.remove(&own_ids);
    let watch_until = after(
        Instant::now(),
        Duration::from_millis(e.redelivery_window_ms),
        "NOETL_TOOLS_REAL_PUBSUB_REDELIVERY_WINDOW_MS",
    );
    let mut redelivered_once: BTreeSet<u64> = BTreeSet::new();
    while Instant::now() < watch_until {
        let p = persistent_poll(&*src, &guard, slack).await;
        if p.own.is_empty() {
            continue;
        }
        for (seq, _) in &p.own {
            assert!(
                redelivered_once.insert(*seq),
                "own message seq {seq} was redelivered again after being re-acked through \
                 the persistent handle: the ack is not effective"
            );
            eprintln!("note: own message seq {seq} redelivered after its ack; re-acking it");
        }
        let ids: Vec<String> = p.own.iter().map(|(_, id)| id.clone()).collect();
        src.ack(&ids, AckDisposition::Ack)
            .await
            .unwrap_or_else(|err| panic!("persistent re-ack failed: {err}"));
        guard.remove(&ids);
    }

    // (5) Shutdown releases buffered messages: publish two more, wait (no
    // polling) until they are buffered, shut down, then a bounded tool poll
    // must see them long before their 20 s extended lease would lapse.
    let p = conn
        .publish(&run_id, &PERSIST_RELEASE_SEQS)
        .await
        .unwrap_or_else(|err| panic!("publish failed: {err}"));
    assert_eq!(p["published_count"], json!(PERSIST_RELEASE_SEQS.len()));
    let published_at = Instant::now();
    while src.stats().buffered_messages < PERSIST_RELEASE_SEQS.len() as u64
        && published_at.elapsed() < deadline
    {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let buffered = src.stats().buffered_messages;
    assert!(
        buffered >= PERSIST_RELEASE_SEQS.len() as u64,
        "only {buffered} message(s) buffered {:?} after publishing {}",
        published_at.elapsed(),
        PERSIST_RELEASE_SEQS.len()
    );
    let report = src
        .shutdown(
            ShutdownMode::NackBuffered,
            Duration::from_secs(PERSIST_SHUTDOWN_SECS),
        )
        .await;
    eprintln!("shutdown report: {report:?}");
    assert!(
        report.nacked_buffered >= PERSIST_RELEASE_SEQS.len() as u64,
        "{report:?}"
    );
    assert_eq!(report.nack_errors, 0, "{report:?}");
    assert!(!report.timed_out, "{report:?}");
    assert!(!report.repeat);
    let again = src
        .shutdown(ShutdownMode::NackBuffered, Duration::from_secs(1))
        .await;
    assert!(again.repeat, "second shutdown must report repeat");
    assert_eq!(src.health(), SourceHealth::ShutDown);
    assert!(saw_connected, "health() was never Connected during the run");

    let released_at = Instant::now();
    let mut seen: BTreeSet<u64> = BTreeSet::new();
    while seen.len() < PERSIST_RELEASE_SEQS.len()
        && released_at.elapsed() < Duration::from_millis(PERSIST_RELEASE_SEEN_MS)
    {
        let p = poll(&guard, POLL_FLOOR_MS, slack).await;
        if p.own.is_empty() {
            continue;
        }
        let ids: Vec<String> = p.own.iter().map(|(_, id)| id.clone()).collect();
        seen.extend(p.own.iter().map(|(s, _)| *s));
        conn.ack(&ids)
            .await
            .unwrap_or_else(|err| panic!("ack of released messages failed: {err}"));
        guard.remove(&ids);
    }
    let want: BTreeSet<u64> = PERSIST_RELEASE_SEQS.into_iter().collect();
    assert!(
        want.is_subset(&seen),
        "released messages {:?} were not redelivered within {PERSIST_RELEASE_SEEN_MS} ms of \
         the shutdown (seen {seen:?}): modifyAckDeadline 0 did not take effect",
        want.difference(&seen).collect::<Vec<_>>()
    );
    eprintln!(
        "shutdown release: both messages redelivered after {:?}",
        released_at.elapsed()
    );
    drop(pguard);
}
