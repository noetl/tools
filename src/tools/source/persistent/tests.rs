//! Driver + handle tests against a scripted [`PullTransport`] with paused
//! Tokio time (no network, deterministic timings).

// Configs are built the way downstream crates must build them
// (`#[non_exhaustive]` forbids struct literals outside this crate).
#![allow(clippy::field_reassign_with_default)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use serde_json::json;
use tokio::time::Instant;

use super::transport::{ErrorClass, PullTransport, Received, TransportError};
use super::*;
use crate::tools::source::{AckDisposition, AckMode, PollOptions, PolledMessage};

// ---------------------------------------------------------------------------
// Fake transport
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Call {
    Pull {
        max: u32,
    },
    Ack(Vec<String>),
    /// A `modifyAckDeadline` request was sent.
    Modack(Vec<String>, u32),
    /// That request completed (after its scripted delay).
    ModackDone(Vec<String>, u32),
}

struct ScriptedPull {
    delay: Duration,
    result: Result<Vec<Received>, TransportError>,
}

struct Fake {
    t0: Instant,
    pulls: Mutex<VecDeque<ScriptedPull>>,
    /// When the script is empty: answer empty after this long.
    idle_pull: Duration,
    calls: Mutex<Vec<(Duration, Call)>>,
    ack_results: Mutex<VecDeque<Result<(), TransportError>>>,
    ack_delay: Mutex<Duration>,
    /// Per-request delays for `acknowledge`, consumed in order (then
    /// `ack_delay`).
    ack_delays: Mutex<VecDeque<Duration>>,
    modack_fail: AtomicBool,
    /// Fail only `modifyAckDeadline` requests with these seconds.
    modack_fail_secs: Mutex<Option<u32>>,
    /// Per-request delays for `modifyAckDeadline`, consumed in order
    /// (then none): delays / reorders lease requests against settles.
    modack_delays: Mutex<VecDeque<Duration>>,
    /// Per-request results for `modifyAckDeadline`, consumed in order
    /// (then the defaults above).
    modack_results: Mutex<VecDeque<Result<(), TransportError>>>,
    /// `free_bytes` of every pull, in order.
    pull_free: Mutex<Vec<u64>>,
    chunk: AtomicUsize,
}

impl Fake {
    fn new() -> Arc<Self> {
        Self::with_idle(Duration::from_secs(30))
    }

    fn with_idle(idle_pull: Duration) -> Arc<Self> {
        Arc::new(Self {
            t0: Instant::now(),
            pulls: Mutex::new(VecDeque::new()),
            idle_pull,
            calls: Mutex::new(Vec::new()),
            ack_results: Mutex::new(VecDeque::new()),
            ack_delay: Mutex::new(Duration::ZERO),
            ack_delays: Mutex::new(VecDeque::new()),
            modack_fail: AtomicBool::new(false),
            modack_fail_secs: Mutex::new(None),
            modack_delays: Mutex::new(VecDeque::new()),
            modack_results: Mutex::new(VecDeque::new()),
            pull_free: Mutex::new(Vec::new()),
            chunk: AtomicUsize::new(1000),
        })
    }

    fn script(&self, delay_ms: u64, result: Result<Vec<Received>, TransportError>) {
        self.pulls.lock().unwrap().push_back(ScriptedPull {
            delay: Duration::from_millis(delay_ms),
            result,
        });
    }

    fn record(&self, c: Call) {
        let at = Instant::now() - self.t0;
        self.calls.lock().unwrap().push((at, c));
    }

    fn calls(&self) -> Vec<(Duration, Call)> {
        self.calls.lock().unwrap().clone()
    }

    fn pulls_at(&self) -> Vec<Duration> {
        self.calls()
            .into_iter()
            .filter(|(_, c)| matches!(c, Call::Pull { .. }))
            .map(|(t, _)| t)
            .collect()
    }

    fn acks(&self) -> Vec<Vec<String>> {
        self.calls()
            .into_iter()
            .filter_map(|(_, c)| match c {
                Call::Ack(ids) => Some(ids),
                _ => None,
            })
            .collect()
    }

    fn delay_modacks(&self, delays_ms: &[u64]) {
        self.modack_delays
            .lock()
            .unwrap()
            .extend(delays_ms.iter().map(|d| Duration::from_millis(*d)));
    }

    /// `modifyAckDeadline` events touching `id`, in the order they happened:
    /// `(at, done, secs)`.
    fn modack_events(&self, id: &str) -> Vec<(Duration, bool, u32)> {
        self.calls()
            .into_iter()
            .filter_map(|(t, c)| match c {
                Call::Modack(i, s) if i.iter().any(|x| x == id) => Some((t, false, s)),
                Call::ModackDone(i, s) if i.iter().any(|x| x == id) => Some((t, true, s)),
                _ => None,
            })
            .collect()
    }

    fn modacks(&self) -> Vec<(Duration, Vec<String>, u32)> {
        self.calls()
            .into_iter()
            .filter_map(|(t, c)| match c {
                Call::Modack(ids, s) => Some((t, ids, s)),
                _ => None,
            })
            .collect()
    }
}

/// Like a real transport, the fake enforces the `timeout` it is given: a
/// scripted delay longer than it ends, at the deadline, in an `ambiguous`
/// timeout (the request was "sent"), without completing the request.
async fn honour_deadline(
    delay: Duration,
    timeout: Duration,
    verb: &str,
) -> Result<(), TransportError> {
    if delay > timeout {
        tokio::time::sleep(timeout).await;
        return Err(TransportError::timeout(format!(
            "subscription[fake] {verb} timed out after {} ms",
            timeout.as_millis()
        )));
    }
    tokio::time::sleep(delay).await;
    Ok(())
}

/// `PullTransport` wrapper so the test keeps an `Arc<Fake>`.
struct FakeT(Arc<Fake>);

#[async_trait]
impl PullTransport for FakeT {
    fn source_name(&self) -> &'static str {
        "fake"
    }

    async fn pull(
        &self,
        max: u32,
        free_bytes: u64,
        _timeout: Duration,
    ) -> Result<Vec<Received>, TransportError> {
        self.0.record(Call::Pull { max });
        self.0.pull_free.lock().unwrap().push(free_bytes);
        let next = self.0.pulls.lock().unwrap().pop_front();
        match next {
            Some(s) => {
                if !s.delay.is_zero() {
                    tokio::time::sleep(s.delay).await;
                }
                s.result
            }
            None => {
                tokio::time::sleep(self.0.idle_pull).await;
                Ok(Vec::new())
            }
        }
    }

    async fn acknowledge(&self, ids: &[String], t: Duration) -> Result<(), TransportError> {
        self.0.record(Call::Ack(ids.to_vec()));
        let scripted = self.0.ack_delays.lock().unwrap().pop_front();
        let delay = scripted.unwrap_or_else(|| *self.0.ack_delay.lock().unwrap());
        if !delay.is_zero() {
            honour_deadline(delay, t, "acknowledge").await?;
        }
        self.0
            .ack_results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(()))
    }

    async fn modify_ack_deadline(
        &self,
        ids: &[String],
        secs: u32,
        t: Duration,
    ) -> Result<(), TransportError> {
        self.0.record(Call::Modack(ids.to_vec(), secs));
        let delay = self.0.modack_delays.lock().unwrap().pop_front();
        if let Some(d) = delay {
            honour_deadline(d, t, "modifyAckDeadline").await?;
        }
        self.0.record(Call::ModackDone(ids.to_vec(), secs));
        let scripted = self.0.modack_results.lock().unwrap().pop_front();
        if let Some(r) = scripted {
            return r;
        }
        let fail_secs = *self.0.modack_fail_secs.lock().unwrap();
        if self.0.modack_fail.load(Ordering::SeqCst) || fail_secs == Some(secs) {
            return Err(TransportError::transient(
                "subscription[fake] modifyAckDeadline HTTP 503 Service Unavailable: UNAVAILABLE",
            ));
        }
        Ok(())
    }

    fn chunk_ack_ids(&self, ids: &[String]) -> Vec<Vec<String>> {
        ids.chunks(self.0.chunk.load(Ordering::SeqCst))
            .map(<[String]>::to_vec)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn rx_sized(ack: &str, mid: &str, size: u64) -> Received {
    Received {
        ack_id: ack.into(),
        message_id: mid.into(),
        size_bytes: size,
        message: PolledMessage {
            id: mid.into(),
            data: json!({ "n": mid }),
            headers: serde_json::Map::new(),
            attributes: json!({}),
            metadata: json!({ "messageId": mid, "ackId": ack }),
            ack_id: Some(ack.into()),
        },
    }
}

fn rx(ack: &str, mid: &str) -> Received {
    rx_sized(ack, mid, 100)
}

fn msgs(acks: &[&str]) -> Vec<Received> {
    acks.iter()
        .enumerate()
        .map(|(i, a)| rx(a, &format!("m{i}-{a}")))
        .collect()
}

fn ids(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn opts(batch: u32, timeout_ms: u64, ack: AckMode) -> PollOptions {
    PollOptions {
        batch,
        timeout_ms,
        ack,
    }
}

fn start(fake: &Arc<Fake>, cfg: PersistentConfig) -> Arc<dyn PersistentSource> {
    spawn(FakeT(fake.clone()), cfg).unwrap()
}

/// Let the driver run (paused clock auto-advances when idle).
async fn settle_for(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

fn s(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn permanent(msg: &str) -> TransportError {
    TransportError::permanent(msg)
}

fn adc_401() -> TransportError {
    let mut e =
        permanent("subscription[fake] pull HTTP 401 Unauthorized: UNAUTHENTICATED (code 16)");
    e.auth_rejected = true;
    e
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[test]
fn config_defaults_match_the_design() {
    let c = PersistentConfig::default();
    assert_eq!(c.max_outstanding_messages, 100);
    assert_eq!(c.max_outstanding_bytes, 64 * 1024 * 1024);
    assert_eq!(c.max_messages_per_pull, 100);
    assert_eq!(c.pull_timeout, s(60));
    assert_eq!(c.lease_extension, s(60));
    assert_eq!(c.lease_refresh_ratio, 0.5);
    assert_eq!(c.max_lease, s(600));
    assert!(c.receipt_modack);
    assert_eq!(c.backoff_initial, ms(500));
    assert_eq!(c.backoff_max, s(30));
    assert_eq!(c.settle_timeout, s(10));
    let (v, changed) = c.clone().validated();
    assert_eq!(v, c, "defaults are inside every range");
    assert!(changed.is_empty());
}

#[test]
fn config_validated_clamps_and_names_each_field() {
    let mut c = PersistentConfig::default();
    c.max_outstanding_messages = 0;
    c.max_outstanding_bytes = u64::MAX;
    c.max_messages_per_pull = 5000;
    c.pull_timeout = s(1);
    c.lease_extension = s(10_000);
    c.lease_refresh_ratio = f64::NAN;
    c.max_lease = s(1);
    c.backoff_initial = Duration::ZERO;
    c.backoff_max = Duration::ZERO;
    c.settle_timeout = s(3600);
    let (v, changed) = c.validated();
    assert_eq!(v.max_outstanding_messages, 1);
    assert_eq!(v.max_outstanding_bytes, 1024 * 1024 * 1024);
    assert_eq!(v.max_messages_per_pull, 1000);
    assert_eq!(v.pull_timeout, s(10));
    assert_eq!(v.lease_extension, s(600));
    assert_eq!(v.lease_refresh_ratio, 0.5);
    assert_eq!(v.max_lease, s(10));
    assert_eq!(v.backoff_initial, ms(10));
    assert_eq!(v.backoff_max, ms(10));
    assert_eq!(v.settle_timeout, s(60));
    assert_eq!(
        changed,
        vec![
            "max_outstanding_messages",
            "max_outstanding_bytes",
            "max_messages_per_pull",
            "pull_timeout",
            "lease_extension",
            "lease_refresh_ratio",
            "max_lease",
            "backoff_initial",
            "backoff_max",
            "settle_timeout",
        ]
    );
    let mut c = PersistentConfig::default();
    c.lease_refresh_ratio = 0.1;
    assert_eq!(c.validated().0.lease_refresh_ratio, 0.25);
    let mut c = PersistentConfig::default();
    c.lease_refresh_ratio = 2.0;
    assert_eq!(c.validated().0.lease_refresh_ratio, 0.9);
}

#[test]
fn config_serde_uses_ms_durations_and_defaults() {
    let c: PersistentConfig =
        serde_json::from_value(json!({ "pull_timeout": 30000, "max_outstanding_messages": 7 }))
            .unwrap();
    assert_eq!(c.pull_timeout, s(30));
    assert_eq!(c.max_outstanding_messages, 7);
    assert_eq!(c.lease_extension, s(60), "unset fields keep their default");
    let v = serde_json::to_value(&c).unwrap();
    assert_eq!(v["pull_timeout"], json!(30000));
    assert_eq!(v["backoff_initial"], json!(500));
    let back: PersistentConfig = serde_json::from_value(v).unwrap();
    assert_eq!(back, c);
    let empty: PersistentConfig = serde_json::from_value(json!({})).unwrap();
    assert_eq!(empty, PersistentConfig::default());
    assert_eq!(
        serde_json::to_value(ShutdownMode::Drain).unwrap(),
        json!("drain")
    );
    assert_eq!(ShutdownMode::default(), ShutdownMode::NackBuffered);
}

#[test]
fn recent_ids_window_is_bounded() {
    let mut r = RecentIds::default();
    assert!(!r.seen("a"));
    assert!(r.seen("a"));
    assert!(!r.seen(""), "empty ids are never counted");
    assert!(!r.seen(""));
    for i in 0..RECENT_IDS {
        r.seen(&format!("x{i}"));
    }
    assert!(!r.seen("a"), "evicted after the window");
    assert!(r.order.len() <= RECENT_IDS && r.set.len() <= RECENT_IDS);
}

// ---------------------------------------------------------------------------
// poll
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn poll_returns_buffered_immediately_and_respects_batch() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    assert_eq!(src.stats().buffered_messages, 3);

    let t = Instant::now();
    let out = src.poll(&opts(2, 1000, AckMode::Defer)).await.unwrap();
    assert_eq!(
        t.elapsed(),
        Duration::ZERO,
        "buffered messages return at once"
    );
    assert_eq!(out.count(), 2);
    assert!(!out.acked);
    assert_eq!(out.ack_ids, ids(&["a", "b"]));
    assert_eq!(out.messages[0].ack_id.as_deref(), Some("a"));
    let out = src
        .as_source_client()
        .poll(&opts(10, 1000, AckMode::Defer))
        .await
        .unwrap();
    assert_eq!(out.ack_ids, ids(&["c"]));
    let st = src.stats();
    assert_eq!((st.received, st.delivered), (3, 3));
    assert_eq!(st.buffered_messages, 0);
    assert_eq!(st.outstanding_messages, 3, "handed out, not settled");
    assert_eq!(st.outstanding_bytes, 300);
    assert_eq!(src.health(), SourceHealth::Connected);
    assert_eq!(src.source_name(), "fake");
}

#[tokio::test(start_paused = true)]
async fn poll_waits_up_to_timeout_then_empty() {
    let fake = Fake::new();
    let src = start(&fake, PersistentConfig::default());
    for (timeout_ms, want) in [(1000, ms(1000)), (0, Duration::ZERO), (u64::MAX, ms(5000))] {
        let t = Instant::now();
        let out = src
            .poll(&opts(10, timeout_ms, AckMode::Defer))
            .await
            .unwrap();
        assert_eq!(t.elapsed(), want, "timeout_ms {timeout_ms}");
        assert_eq!(out.count(), 0);
        assert!(out.ack_ids.is_empty() && out.ack_error.is_none() && !out.acked);
    }
}

#[tokio::test(start_paused = true)]
async fn poll_wakes_when_message_arrives_mid_wait() {
    let fake = Fake::new();
    fake.script(300, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    let t = Instant::now();
    let out = src.poll(&opts(10, 5000, AckMode::Defer)).await.unwrap();
    assert_eq!(
        t.elapsed(),
        ms(300),
        "woken by the arrival, not the timeout"
    );
    assert_eq!(out.ack_ids, ids(&["a"]));
}

/// ⭐ noetl/tools#143: the network pull is not bounded by the poll window.
/// A pull answering after 20 s is not cut by 1 s polls; its message is
/// delivered by a later poll and nothing is lost.
#[tokio::test(start_paused = true)]
async fn pull_window_not_bounded_by_poll() {
    let fake = Fake::new();
    fake.script(20_000, Ok(msgs(&["late"])));
    let src = start(&fake, PersistentConfig::default());
    let mut got = Vec::new();
    for _ in 0..25 {
        let out = src.poll(&opts(10, 1000, AckMode::Defer)).await.unwrap();
        got.extend(out.ack_ids);
        if !got.is_empty() {
            break;
        }
    }
    assert_eq!(got, ids(&["late"]));
    let pulls = fake.pulls_at();
    assert_eq!(pulls[0], Duration::ZERO);
    assert!(
        pulls.iter().skip(1).all(|t| *t >= s(20)),
        "the long pull was never cut and re-issued: {pulls:?}"
    );
    assert_eq!(src.stats().pull_timeouts, 0);
}

// ---------------------------------------------------------------------------
// Flow control
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn flow_control_stops_pulling_at_max_outstanding_messages() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.max_outstanding_messages = 3;
    cfg.max_messages_per_pull = 10;
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let src = start(&fake, cfg);
    settle_for(60_000).await;
    assert_eq!(
        fake.calls()
            .iter()
            .filter(|(_, c)| matches!(c, Call::Pull { .. }))
            .map(|(_, c)| c.clone())
            .collect::<Vec<_>>(),
        vec![Call::Pull { max: 3 }],
        "maxMessages = free capacity, then no pull while full"
    );
    // Handed out (defer) still counts as outstanding.
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.count(), 3);
    settle_for(60_000).await;
    assert_eq!(fake.pulls_at().len(), 1);
    // Settling two frees two slots: the next pull asks for exactly 2.
    src.ack(&ids(&["a", "b"]), AckDisposition::Ack)
        .await
        .unwrap();
    settle_for(1).await;
    let pulls: Vec<Call> = fake
        .calls()
        .into_iter()
        .filter(|(_, c)| matches!(c, Call::Pull { .. }))
        .map(|(_, c)| c)
        .collect();
    assert_eq!(pulls, vec![Call::Pull { max: 3 }, Call::Pull { max: 2 }]);
}

#[tokio::test(start_paused = true)]
async fn flow_control_stops_pulling_at_max_outstanding_bytes() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.max_outstanding_bytes = 1024 * 1024;
    fake.script(
        0,
        Ok(vec![
            rx_sized("a", "1", 600_000),
            rx_sized("b", "2", 600_000),
        ]),
    );
    let src = start(&fake, cfg);
    settle_for(60_000).await;
    assert_eq!(fake.pulls_at().len(), 1, "over the byte budget: no pull");
    assert_eq!(
        src.stats().outstanding_bytes,
        1_200_000,
        "one batch may overshoot"
    );
    // Manual releases from lease management, freeing the budget.
    src.poll(&opts(10, 0, AckMode::Manual)).await.unwrap();
    settle_for(1).await;
    assert_eq!(fake.pulls_at().len(), 2);
}

// ---------------------------------------------------------------------------
// Leases
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn receipt_modack_then_periodic_extension() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    settle_for(100_000).await;
    let m: Vec<(Duration, u32)> = fake
        .modacks()
        .into_iter()
        .filter(|(_, i, _)| i == &ids(&["a"]))
        .map(|(t, _, secs)| (t, secs))
        .collect();
    assert_eq!(
        m,
        vec![(s(0), 60), (s(30), 60), (s(60), 60), (s(90), 60)],
        "receipt modAck, then every lease_extension x ratio"
    );
    assert_eq!(src.stats().lease_extensions, 4);
    assert_eq!(src.stats().lease_expirations, 0);
}

#[tokio::test(start_paused = true)]
async fn max_lease_stops_extension_and_counts_expiration() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.lease_extension = s(20);
    cfg.max_lease = s(40);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, cfg);
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    settle_for(120_000).await;
    let m: Vec<(Duration, u32)> = fake
        .modacks()
        .into_iter()
        .map(|(t, _, secs)| (t, secs))
        .collect();
    // 0: receipt 20 s; 10: min(20, 40 - 10 - 10 s client deadline - 1 s
    // backstop grace) reaches max_lease even if its success is accepted as
    // late as possible; nothing after that (never past max_lease).
    assert_eq!(m, vec![(s(0), 20), (s(10), 19)]);
    let st = src.stats();
    assert_eq!(st.lease_expirations, 1);
    assert_eq!(st.outstanding_messages, 0);
    // A late ack is still forwarded (and counted as unknown).
    src.ack(&ids(&["a"]), AckDisposition::Ack).await.unwrap();
    assert_eq!(fake.acks(), vec![ids(&["a"])]);
    assert_eq!(src.stats().unknown_settles, 1);
}

#[tokio::test(start_paused = true)]
async fn buffered_message_past_max_lease_is_nacked_and_evicted() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.lease_extension = s(20);
    // max_lease 10 s leaves no room for a receipt modAck (10 s client
    // deadline): the assumed 10 s lease runs into max_lease.
    cfg.max_lease = s(10);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, cfg);
    settle_for(11_000).await;
    let zero: Vec<(Duration, Vec<String>)> = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, secs)| *secs == 0)
        .map(|(t, i, _)| (t, i))
        .collect();
    assert_eq!(zero, vec![(s(10), ids(&["a"]))]);
    let st = src.stats();
    assert_eq!(st.buffer_evictions, 1);
    assert_eq!(st.buffered_messages, 0);
    assert_eq!(st.delivered, 0);
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.count(), 0, "an evicted message is never delivered");
}

#[tokio::test(start_paused = true)]
async fn failed_extensions_lapse_lease_and_evict_buffered() {
    let fake = Fake::new();
    fake.modack_fail.store(true, Ordering::SeqCst);
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap(); // "a" handed out
    settle_for(15_000).await;
    let st = src.stats();
    assert_eq!(st.buffer_evictions, 1, "buffered b evicted");
    assert_eq!(st.lease_expirations, 1, "handed-out a dropped");
    assert!(st.lease_extension_errors >= 2, "{st:?}");
    assert_eq!(st.outstanding_messages, 0);
    assert!(
        fake.modacks().iter().all(|(_, _, secs)| *secs != 0),
        "a lapsed lease is evicted without a nack"
    );
    // Retries are spaced (1 s), not a hot loop.
    let n = fake.modacks().len();
    assert!(n < 30, "{n} modAck attempts in 15 s");
    assert_eq!(
        src.poll(&opts(10, 0, AckMode::Defer))
            .await
            .unwrap()
            .count(),
        0
    );
}

// ---------------------------------------------------------------------------
// Ack modes
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn auto_ack_on_poll_confirms_within_1s() {
    for mode in [AckMode::OnSuccess, AckMode::Auto] {
        let fake = Fake::new();
        fake.script(0, Ok(msgs(&["a", "b"])));
        let src = start(&fake, PersistentConfig::default());
        settle_for(1).await;
        let out = src.poll(&opts(10, 1000, mode)).await.unwrap();
        assert!(out.acked, "{:?}", out.ack_error);
        assert!(out.ack_ids.is_empty());
        assert_eq!(out.count(), 2);
        assert_eq!(fake.acks(), vec![ids(&["a", "b"])]);
        let st = src.stats();
        assert_eq!(st.acked, 2);
        assert_eq!(st.outstanding_messages, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn ack_failure_surfaces_ack_ids_and_redacted_error() {
    let fake = Fake::new();
    fake.ack_results.lock().unwrap().push_back(Err(permanent(
        "subscription[fake] acknowledge HTTP 403 Forbidden: PERMISSION_DENIED (code 7)",
    )));
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let out = src.poll(&opts(10, 1000, AckMode::OnSuccess)).await.unwrap();
    assert!(!out.acked);
    assert_eq!(
        out.count(),
        2,
        "messages are returned even when the ack fails"
    );
    assert_eq!(out.ack_ids, ids(&["a", "b"]));
    let e = out.ack_error.unwrap();
    assert!(e.starts_with("Execution failed: "), "{e}");
    assert!(e.contains("PERMISSION_DENIED"), "{e}");
    assert_eq!(src.stats().settle_errors, 1);
}

#[tokio::test(start_paused = true)]
async fn ack_timeout_reports_may_still_apply() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(5);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let t = Instant::now();
    let out = src.poll(&opts(10, 1000, AckMode::OnSuccess)).await.unwrap();
    assert_eq!(t.elapsed(), POLL_ACK_WAIT, "whole poll <= timeout_ms + 1 s");
    assert!(!out.acked);
    assert_eq!(out.ack_ids, ids(&["a"]));
    assert!(out.ack_error.unwrap().contains("may still apply"));
}

#[tokio::test(start_paused = true)]
async fn defer_keeps_lease_until_ack() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    settle_for(100_000).await;
    assert_eq!(fake.modacks().len(), 4);
    let r = src.ack(&ids(&["a"]), AckDisposition::Ack).await.unwrap();
    assert_eq!(r.disposed, 1);
    assert!(r.is_clean());
    settle_for(200_000).await;
    assert_eq!(fake.modacks().len(), 4, "no extension after the ack");
    let st = src.stats();
    assert_eq!(
        (st.acked, st.unknown_settles, st.outstanding_messages),
        (1, 0, 0)
    );
}

/// `manual` / `none` (noetl/tools#143 review): a message whose lease the
/// handle set (receipt modAck) is reset to 10 s — the subscription minimum —
/// right after the hand-out, then left alone: no further extension, no nack,
/// no ack.  So it redelivers about 10 s after the reset, not after the
/// 60 s receipt lease.
#[tokio::test(start_paused = true)]
async fn manual_and_none_reset_the_receipt_lease_then_release() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let manual = src.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    assert_eq!(manual.ack_ids, ids(&["a"]), "manual surfaces ids");
    assert!(!manual.acked);
    let none = src.poll(&opts(1, 0, AckMode::None)).await.unwrap();
    assert_eq!(none.count(), 1);
    assert!(none.ack_ids.is_empty(), "none surfaces no ids");
    settle_for(100_000).await;
    // Both hand-outs happened before the driver ran: one batched reset.
    let m: Vec<(Vec<String>, u32)> = fake.modacks().into_iter().map(|(_, i, s)| (i, s)).collect();
    assert_eq!(
        m,
        vec![
            (ids(&["a", "b"]), 60),
            (ids(&["a", "b"]), lease::RELEASE_RESET_SECS),
        ],
        "receipt, then the reset; no extension, no nack"
    );
    assert!(fake.modacks().iter().all(|(t, _, _)| *t < s(1)));
    let st = src.stats();
    assert_eq!((st.outstanding_messages, st.lease_expirations), (0, 0));
    assert!(fake.acks().is_empty());

    // The reset is serialized after an in-flight receipt modAck.
    let fake = Fake::new();
    fake.delay_modacks(&[3_000]);
    fake.script(0, Ok(msgs(&["c"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    assert_eq!(src.stats().outstanding_messages, 1, "reset pending");
    settle_for(10_000).await;
    assert_eq!(
        fake.modack_events("c"),
        vec![
            (s(0), false, 60),
            (s(3), true, 60),
            (s(3), false, lease::RELEASE_RESET_SECS),
            (s(3), true, lease::RELEASE_RESET_SECS),
        ]
    );
    assert_eq!(src.stats().outstanding_messages, 0);

    // Never extended (receipt_modack off, handed out at once): dropped
    // without any request, as with the bounded drain.
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.receipt_modack = false;
    fake.script(0, Ok(msgs(&["d"])));
    let src = start(&fake, cfg);
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    settle_for(100_000).await;
    assert!(fake.modacks().is_empty(), "{:?}", fake.modacks());
    assert_eq!(src.stats().outstanding_messages, 0);
}

// ---------------------------------------------------------------------------
// Settles
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn settles_are_batched_while_one_request_in_flight() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(1);
    let src = start(&fake, PersistentConfig::default());
    let a = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await; // "a" is now in flight
    let b = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    let c = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["c"]), AckDisposition::Term).await })
    };
    for h in [a, b, c] {
        assert_eq!(h.await.unwrap().unwrap().disposed, 1);
    }
    assert_eq!(fake.acks(), vec![ids(&["a"]), ids(&["b", "c"])]);
    assert_eq!(src.stats().acked, 3);
}

#[tokio::test(start_paused = true)]
async fn settles_are_chunked_by_size() {
    let fake = Fake::new();
    fake.chunk.store(2, Ordering::SeqCst);
    let src = start(&fake, PersistentConfig::default());
    let all = ids(&["1", "2", "3", "4", "5"]);
    assert_eq!(
        src.ack(&all, AckDisposition::Ack).await.unwrap().disposed,
        5
    );
    assert_eq!(
        fake.acks(),
        vec![ids(&["1", "2"]), ids(&["3", "4"]), ids(&["5"])]
    );
}

#[tokio::test(start_paused = true)]
async fn duplicate_ack_ids_collapsed_unknown_ids_forwarded() {
    let fake = Fake::new();
    let src = start(&fake, PersistentConfig::default());
    let r = src
        .ack(&ids(&["x", "x", "y"]), AckDisposition::Ack)
        .await
        .unwrap();
    assert_eq!(r.disposed, 2);
    assert_eq!(fake.acks(), vec![ids(&["x", "y"])]);
    assert_eq!(src.stats().unknown_settles, 2);
    // Empty is a no-op.
    assert_eq!(src.ack(&[], AckDisposition::Ack).await.unwrap().disposed, 0);
    assert_eq!(fake.acks().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn nack_delay_validated_before_io() {
    let fake = Fake::new();
    let src = start(&fake, PersistentConfig::default());
    for bad in [600_001, u64::MAX] {
        let e = src
            .ack(
                &ids(&["a"]),
                AckDisposition::Nack {
                    delay_ms: Some(bad),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::Configuration(_)), "{e}");
        assert!(e.to_string().contains("nack_delay_ms"), "{e}");
    }
    assert!(fake.modacks().is_empty() && fake.acks().is_empty());
    for (delay, secs) in [
        (None, 0),
        (Some(999), 0),
        (Some(1999), 1),
        (Some(600_000), 600),
    ] {
        src.ack(&ids(&["a"]), AckDisposition::Nack { delay_ms: delay })
            .await
            .unwrap();
        assert_eq!(fake.modacks().last().unwrap().2, secs, "{delay:?}");
    }
    assert_eq!(src.stats().nacked, 4);
}

// ---------------------------------------------------------------------------
// Errors / backoff
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn transient_error_backs_off_with_jitter_and_recovers() {
    let fake = Fake::new();
    for _ in 0..3 {
        fake.script(
            0,
            Err(TransportError::transient(
                "subscription[fake] pull HTTP 503 Service Unavailable: UNAVAILABLE",
            )),
        );
    }
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    match src.health() {
        SourceHealth::Backoff {
            attempt,
            retry_in_ms,
        } => {
            assert_eq!(attempt, 1);
            assert!((250..=500).contains(&retry_in_ms), "{retry_in_ms}");
        }
        h => panic!("expected Backoff, got {h:?}"),
    }
    let out = src.poll(&opts(10, 5000, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a"]));
    let p = fake.pulls_at();
    let gaps: Vec<Duration> = p.windows(2).map(|w| w[1] - w[0]).collect();
    for (i, (lo, hi)) in [(250, 500), (500, 1000), (1000, 2000)].iter().enumerate() {
        assert!(
            gaps[i] >= ms(*lo) && gaps[i] <= ms(*hi),
            "gap {i} = {:?} not in [{lo}, {hi}] ms ({gaps:?})",
            gaps[i]
        );
    }
    let st = src.stats();
    assert_eq!(st.transient_errors, 3);
    assert_eq!(st.reconnects, 1);
    assert_eq!(src.health(), SourceHealth::Connected);
}

#[tokio::test(start_paused = true)]
async fn invalid_pull_body_is_transient_and_counted() {
    let fake = Fake::new();
    fake.script(
        0,
        Err(TransportError::invalid(
            "subscription[fake] pull response receivedMessages[0] has an implausible ackId",
        )),
    );
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let st = src.stats();
    assert_eq!((st.invalid_responses, st.transient_errors), (1, 1));
    assert!(fake.acks().is_empty() && fake.modacks().is_empty());
    assert!(matches!(src.health(), SourceHealth::Backoff { .. }));
}

#[tokio::test(start_paused = true)]
async fn permanent_error_fails_handle_buffer_first_then_error() {
    for (status, text) in [
        ("400", "INVALID_ARGUMENT (code 3)"),
        ("403", "PERMISSION_DENIED (code 7)"),
        ("404", "NOT_FOUND (code 5)"),
        ("401", "UNAUTHENTICATED (code 16)"), // literal token: no retry
    ] {
        let fake = Fake::new();
        fake.script(0, Ok(msgs(&["a", "b"])));
        fake.script(
            0,
            Err(permanent(&format!(
                "subscription[fake] pull HTTP {status}: {text}"
            ))),
        );
        let src = start(&fake, PersistentConfig::default());
        settle_for(1).await;
        let SourceHealth::Failed { reason } = src.health() else {
            panic!("{status}: expected Failed, got {:?}", src.health());
        };
        assert!(reason.contains(text), "{reason}");
        assert!(reason.contains("build a new source"), "{reason}");
        let out = src.poll(&opts(10, 1000, AckMode::Defer)).await.unwrap();
        assert_eq!(out.ack_ids, ids(&["a", "b"]), "buffered messages first");
        let e = src
            .poll(&opts(10, 1000, AckMode::Defer))
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains(text), "{e}");
        settle_for(60_000).await;
        assert_eq!(fake.pulls_at().len(), 2, "{status}: no pull after failure");
        // Settles keep working.
        src.ack(&ids(&["a", "b"]), AckDisposition::Ack)
            .await
            .unwrap();
        // pause/resume are no-ops once failed.
        src.pause().await;
        assert!(matches!(src.health(), SourceHealth::Failed { .. }));
    }
}

#[tokio::test(start_paused = true)]
async fn adc_401_is_retried_once_then_permanent() {
    // Twice in a row: permanent.
    let fake = Fake::new();
    fake.script(0, Err(adc_401()));
    fake.script(0, Err(adc_401()));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    assert!(matches!(
        src.health(),
        SourceHealth::Backoff { attempt: 1, .. }
    ));
    settle_for(2_000).await;
    assert!(matches!(src.health(), SourceHealth::Failed { .. }));
    assert_eq!(fake.pulls_at().len(), 2);

    // Once, then success: recovered.
    let fake = Fake::new();
    fake.script(0, Err(adc_401()));
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(2_000).await;
    assert_eq!(src.health(), SourceHealth::Connected);
    assert_eq!(src.stats().reconnects, 1);
}

#[tokio::test(start_paused = true)]
async fn pull_timeout_repulls_without_backoff() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.pull_timeout = s(10);
    fake.script(15_000, Ok(msgs(&["never"])));
    let src = start(&fake, cfg);
    settle_for(10_500).await;
    assert_eq!(fake.pulls_at(), vec![s(0), s(10)], "re-pulled at once");
    let st = src.stats();
    assert_eq!((st.pull_timeouts, st.transient_errors), (1, 0));
    assert_eq!(src.health(), SourceHealth::Starting);
}

#[tokio::test(start_paused = true)]
async fn empty_pulls_spaced_at_least_100ms() {
    let fake = Fake::with_idle(Duration::ZERO); // answers instantly
    let src = start(&fake, PersistentConfig::default());
    settle_for(1_000).await;
    let p = fake.pulls_at();
    assert!((9..=11).contains(&p.len()), "{} pulls in 1 s", p.len());
    assert!(p.windows(2).all(|w| w[1] - w[0] >= ms(100)), "{p:?}");
    assert_eq!(src.health(), SourceHealth::Connected);
    assert!(src.stats().empty_pulls >= 9);
}

// ---------------------------------------------------------------------------
// Pause / resume
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn pause_stops_pulls_keeps_leases_resume_restarts() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.pause().await;
    src.pause().await; // idempotent
    assert_eq!(src.health(), SourceHealth::Paused);
    assert!(src.stats().paused);
    settle_for(100_000).await;
    // The pull in flight at pause time (t=0, idle 30 s) completed; no new one.
    assert_eq!(fake.pulls_at(), vec![s(0), s(0)]);
    // Leases were extended while paused.
    assert_eq!(fake.modacks().len(), 4);
    // poll still drains the buffer.
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a"]));
    src.resume().await;
    settle_for(1).await;
    assert_eq!(fake.pulls_at().len(), 3);
    assert_eq!(src.health(), SourceHealth::Connected);
    assert!(!src.stats().paused);
}

// ---------------------------------------------------------------------------
// Shutdown / drop
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn shutdown_nack_buffered_flushes_acks_and_reports() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(1);
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap(); // a handed out
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await; // ack of a in flight
    let t = Instant::now();
    let r = src.shutdown(ShutdownMode::NackBuffered, s(10)).await;
    assert!(t.elapsed() <= s(10), "{:?}", t.elapsed());
    assert_eq!(r.acks_flushed, 1);
    assert_eq!(r.nacked_buffered, 2);
    assert_eq!(
        (r.nack_errors, r.settle_errors, r.unsettled_released),
        (0, 0, 0)
    );
    assert!(!r.timed_out && !r.repeat, "{r:?}");
    assert_eq!(acker.await.unwrap().unwrap().disposed, 1);
    let zero: Vec<Vec<String>> = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, secs)| *secs == 0)
        .map(|(_, i, _)| i)
        .collect();
    assert_eq!(zero, vec![ids(&["b", "c"])]);
    assert_eq!(src.health(), SourceHealth::ShutDown);
    let st = src.stats();
    assert_eq!((st.outstanding_messages, st.buffered_messages), (0, 0));
    // pause / resume after shutdown are no-ops.
    src.resume().await;
    assert_eq!(src.health(), SourceHealth::ShutDown);
}

#[tokio::test(start_paused = true)]
async fn shutdown_releases_handed_out_unsettled() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    let r = src.shutdown(ShutdownMode::NackBuffered, s(4)).await;
    assert_eq!(r.unsettled_released, 2);
    assert_eq!(r.nacked_buffered, 0);
    assert!(!r.timed_out, "{r:?}");
    let n = fake.modacks().len();
    settle_for(100_000).await;
    assert_eq!(fake.modacks().len(), n, "no extension after shutdown");
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_waits_for_settlement() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.lease_extension = s(10);
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, cfg);
    settle_for(1).await;
    src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    let early = {
        let src = src.clone();
        tokio::spawn(async move {
            tokio::time::sleep(s(3)).await;
            src.ack(&ids(&["a"]), AckDisposition::Ack).await
        })
    };
    let t = Instant::now();
    let r = src.shutdown(ShutdownMode::Drain, s(20)).await;
    let took = t.elapsed();
    assert!(took >= s(19) && took <= s(20), "{took:?}");
    assert_eq!(early.await.unwrap().unwrap().disposed, 1);
    assert_eq!(r.acks_flushed, 1);
    assert_eq!(r.unsettled_released, 1, "b was never settled");
    assert!(r.timed_out);
    // b's lease kept being extended while draining (10 s lease, refresh at 5 s).
    let b_ext: Vec<Duration> = fake
        .modacks()
        .into_iter()
        .filter(|(t, i, secs)| i.contains(&"b".to_string()) && *secs > 0 && *t > s(0))
        .map(|(t, _, _)| t)
        .collect();
    assert!(!b_ext.is_empty(), "{:?}", fake.modacks());
    // Settled before the deadline: Drain returns early.  (The in-flight
    // pull is awaited first, up to within/2; it answers empty after 5 s.)
    let fake = Fake::with_idle(s(5));
    fake.script(0, Ok(msgs(&["x"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    let acker = {
        let src = src.clone();
        tokio::spawn(async move {
            tokio::time::sleep(s(12)).await;
            src.ack(&ids(&["x"]), AckDisposition::Ack).await
        })
    };
    let t = Instant::now();
    let r = src.shutdown(ShutdownMode::Drain, s(60)).await;
    assert_eq!(t.elapsed(), s(12));
    assert_eq!((r.acks_flushed, r.unsettled_released), (1, 0));
    assert!(!r.timed_out);
    acker.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_within_zero() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let t = Instant::now();
    let r = src.shutdown(ShutdownMode::Drain, Duration::ZERO).await;
    assert_eq!(t.elapsed(), Duration::ZERO);
    assert_eq!(r.unsettled_released, 2);
    assert_eq!(r.nacked_buffered, 0);
    assert!(r.timed_out);
    assert!(fake.modacks().iter().all(|(_, _, secs)| *secs != 0));
    assert_eq!(src.health(), SourceHealth::ShutDown);
}

#[tokio::test(start_paused = true)]
async fn shutdown_twice_and_concurrent_repeat() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let (r1, r2) = tokio::join!(
        src.shutdown(ShutdownMode::NackBuffered, s(4)),
        src.shutdown(ShutdownMode::NackBuffered, s(4)),
    );
    assert_ne!(r1.repeat, r2.repeat, "exactly one first call");
    let mut a = r1.clone();
    a.repeat = false;
    let mut b = r2.clone();
    b.repeat = false;
    assert_eq!(a, b);
    assert_eq!(a.nacked_buffered, 1);
    let r3 = src.shutdown(ShutdownMode::Drain, s(4)).await;
    assert!(r3.repeat);
    assert_eq!(r3.nacked_buffered, 1);
    let zero = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, s)| *s == 0)
        .count();
    assert_eq!(zero, 1, "no second nack round");
}

#[tokio::test(start_paused = true)]
async fn poll_after_shutdown_empty() {
    let fake = Fake::new();
    let src = start(&fake, PersistentConfig::default());
    src.shutdown(ShutdownMode::NackBuffered, s(1)).await;
    let t = Instant::now();
    let out = src.poll(&opts(10, 5000, AckMode::Defer)).await.unwrap();
    assert_eq!(t.elapsed(), Duration::ZERO);
    assert_eq!(out.count(), 0);
}

#[tokio::test(start_paused = true)]
async fn ack_after_shutdown_uses_fallback() {
    let fake = Fake::new();
    let src = start(&fake, PersistentConfig::default());
    src.shutdown(ShutdownMode::NackBuffered, s(1)).await;
    settle_for(10).await;
    let r = src
        .ack(&ids(&["z", "z"]), AckDisposition::Ack)
        .await
        .unwrap();
    assert_eq!(r.disposed, 1);
    assert_eq!(fake.acks(), vec![ids(&["z"])]);
    src.ack(
        &ids(&["y"]),
        AckDisposition::Nack {
            delay_ms: Some(2000),
        },
    )
    .await
    .unwrap();
    assert_eq!(fake.modacks().last().unwrap().1, ids(&["y"]));
    assert_eq!(fake.modacks().last().unwrap().2, 2);
    // A failing fallback still reports the redacted error.
    fake.ack_results.lock().unwrap().push_back(Err(permanent(
        "subscription[fake] acknowledge HTTP 404: NOT_FOUND (code 5)",
    )));
    let e = src
        .ack(&ids(&["q"]), AckDisposition::Ack)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("NOT_FOUND"), "{e}");
}

#[tokio::test(start_paused = true)]
async fn drop_without_shutdown_nacks_buffer_within_grace() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    drop(src);
    settle_for(5_000).await;
    let zero: Vec<(Duration, Vec<String>)> = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, secs)| *secs == 0)
        .map(|(t, i, _)| (t, i))
        .collect();
    assert_eq!(zero.len(), 1, "{zero:?}");
    assert_eq!(zero[0].1, ids(&["a", "b"]));
    assert!(zero[0].0 <= DROP_GRACE, "{:?}", zero[0].0);
}

// ---------------------------------------------------------------------------
// Metrics / redaction / build
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn redelivery_counted_by_message_id() {
    let fake = Fake::new();
    fake.script(0, Ok(vec![rx("a1", "m1")]));
    fake.script(0, Ok(vec![rx("a2", "m1"), rx("a3", "m2")]));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(
        out.ack_ids,
        ids(&["a1", "a2", "a3"]),
        "both copies delivered"
    );
    let st = src.stats();
    assert_eq!((st.received, st.redeliveries), (3, 1));
}

#[tokio::test(start_paused = true)]
async fn errors_and_health_never_contain_token_or_url() {
    // The transport contract: messages are already redacted.  The driver
    // adds only static text, so nothing else can leak through it.
    let fake = Fake::new();
    let redacted = "subscription[fake] pull HTTP 403 Forbidden: PERMISSION_DENIED (code 7)";
    fake.script(0, Err(permanent(redacted)));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let SourceHealth::Failed { reason } = src.health() else {
        panic!("{:?}", src.health())
    };
    assert_eq!(
        reason,
        format!("{redacted} (persistent source stopped; build a new source to recover)")
    );
    let e = src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap_err();
    assert_eq!(e.to_string(), format!("Execution failed: {reason}"));
    let json = serde_json::to_string(&src.health()).unwrap();
    assert!(!json.contains("://") && !json.contains("Bearer"), "{json}");
}

#[test]
fn build_outside_runtime_is_config_error() {
    let fake = Fake::new();
    let Err(e) = spawn(FakeT(fake), PersistentConfig::default()) else {
        panic!("built outside a runtime");
    };
    assert!(matches!(e, ToolError::Configuration(_)), "{e}");
    assert!(e.to_string().contains("Tokio runtime"), "{e}");
}

#[tokio::test(start_paused = true)]
async fn out_of_range_config_is_clamped_at_build() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.max_outstanding_messages = 0; // clamped to 1
    cfg.max_messages_per_pull = 0; // clamped to 1
    let src = start(&fake, cfg);
    settle_for(1).await;
    assert_eq!(fake.calls()[0].1, Call::Pull { max: 1 });
    drop(src);
}

#[test]
fn error_class_helpers() {
    assert_eq!(TransportError::transient("x").class, ErrorClass::Transient);
    assert_eq!(TransportError::permanent("x").class, ErrorClass::Permanent);
    assert_eq!(TransportError::timeout("x").class, ErrorClass::Timeout);
    let e = TransportError::invalid("x");
    assert!(e.invalid_response && e.class == ErrorClass::Transient && !e.auth_rejected);
}

// ---------------------------------------------------------------------------
// Codex review round 1 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// Index of the first event matching `pred`.
fn pos(ev: &[(Duration, bool, u32)], pred: impl Fn(&(Duration, bool, u32)) -> bool) -> usize {
    ev.iter()
        .position(pred)
        .unwrap_or_else(|| panic!("no such event in {ev:?}"))
}

/// The nack is the last `modifyAckDeadline` the server sees for `id`:
/// every positive request completed before the first nack was sent.
fn assert_nack_last(fake: &Fake, id: &str) {
    let ev = fake.modack_events(id);
    let nack_sent = pos(&ev, |(_, done, secs)| !*done && *secs == 0);
    let last_positive_done = ev
        .iter()
        .rposition(|(_, done, secs)| *done && *secs > 0)
        .expect("a positive extension");
    assert!(
        last_positive_done < nack_sent,
        "a positive extension completed after the nack was sent: {ev:?}"
    );
    assert!(
        ev[nack_sent..].iter().all(|(_, _, secs)| *secs == 0),
        "a positive request after the nack: {ev:?}"
    );
}

/// P1-1: a user nack issued while the receipt modAck is still in flight is
/// held until that request completes, so the positive extension cannot
/// land after (and undo) the nack.
#[tokio::test(start_paused = true)]
async fn user_nack_waits_for_in_flight_extension() {
    let fake = Fake::new();
    fake.delay_modacks(&[3_000]); // the receipt modAck takes 3 s
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let out = src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a"]));
    let t = Instant::now();
    let r = src
        .ack(&ids(&["a"]), AckDisposition::Nack { delay_ms: None })
        .await
        .unwrap();
    assert_eq!(r.disposed, 1);
    assert!(t.elapsed() >= ms(2_999), "{:?}", t.elapsed());
    assert_nack_last(&fake, "a");
    let ev = fake.modack_events("a");
    assert_eq!(
        ev,
        vec![
            (s(0), false, 60),
            (s(3), true, 60),
            (s(3), false, 0),
            (s(3), true, 0)
        ]
    );
    let st = src.stats();
    assert_eq!((st.nacked, st.outstanding_messages), (1, 0));
    settle_for(200_000).await;
    assert_eq!(fake.modack_events("a").len(), 4, "nothing after the nack");
}

/// P1-1 / round 3 P2-4: lease requests sent near `max_lease` that succeed
/// late never let the server hold a message past `max_lease`: each value
/// leaves room for the request's client deadline, so no extension is in
/// flight at `max_lease`, and the buffered message is evicted (never
/// delivered) by then.
#[tokio::test(start_paused = true)]
async fn delayed_extensions_never_hold_a_buffered_message_past_max_lease() {
    let fake = Fake::new();
    let mut cfg = PersistentConfig::default();
    cfg.lease_extension = s(20);
    cfg.max_lease = s(45);
    cfg.settle_timeout = s(10);
    // Every request succeeds 9 s after it was sent (just inside its client
    // deadline), so the server may apply it that late.
    fake.delay_modacks(&[9_000; 8]);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, cfg);
    settle_for(46_000).await;
    let ev = fake.modack_events("a");
    let positive: Vec<(Duration, u32)> = ev
        .iter()
        .filter(|(_, done, secs)| *done && *secs > 0)
        .map(|(t, _, secs)| (*t, *secs))
        .collect();
    assert!(!positive.is_empty(), "{ev:?}");
    for (done, secs) in &positive {
        assert!(
            *done + s(u64::from(*secs)) <= s(45),
            "applied at {done:?} for {secs} s passes max_lease: {ev:?}"
        );
    }
    let st = src.stats();
    assert_eq!((st.buffered_messages, st.buffer_evictions), (0, 1));
    assert_eq!((st.delivered, st.outstanding_messages), (0, 0));
    assert_eq!(
        src.poll(&opts(10, 0, AckMode::Defer))
            .await
            .unwrap()
            .count(),
        0
    );
}

/// P1-1 / round 3 P1-1: a nack of an id that a delayed user nack (a
/// positive `modifyAckDeadline`) is still in flight for waits for it, so
/// the server sees them in submission order.
#[tokio::test(start_paused = true)]
async fn nack_of_untracked_id_waits_for_its_in_flight_delayed_nack() {
    let fake = Fake::new();
    fake.delay_modacks(&[4_000]);
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let first = {
        let src = src.clone();
        tokio::spawn(async move {
            src.ack(
                &ids(&["a"]),
                AckDisposition::Nack {
                    delay_ms: Some(30_000),
                },
            )
            .await
        })
    };
    settle_for(10).await;
    let t = Instant::now();
    src.ack(&ids(&["a"]), AckDisposition::Nack { delay_ms: None })
        .await
        .unwrap();
    assert!(t.elapsed() >= ms(3_900), "{:?}", t.elapsed());
    first.await.unwrap().unwrap();
    assert_nack_last(&fake, "a");
    let st = src.stats();
    assert_eq!((st.unknown_settles, st.nacked), (2, 2));
}

/// P1-2: with no driver running at all, `poll` itself refuses a message
/// whose lease lapsed or reached `max_lease` at that very instant (and
/// leaves the `max_lease` nack to the driver), while a message one tick
/// before its boundary is still handed out.
#[tokio::test(start_paused = true)]
async fn poll_never_hands_out_a_lapsed_or_max_lease_message_at_the_boundary() {
    let mut cfg = PersistentConfig::default();
    cfg.max_lease = s(30);
    let (cfg, _) = cfg.validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let (tx, _cmds) = tokio::sync::mpsc::channel(driver::SETTLE_QUEUE_MAX);
    let transport = Arc::new(FakeT(Fake::new()));
    let release = releaser(
        &shared,
        &transport,
        cfg.settle_timeout,
        tokio::runtime::Handle::current(),
    );
    let h = PersistentHandle {
        transport,
        shared: shared.clone(),
        cmd: tx,
        settle_timeout: cfg.settle_timeout,
        release,
    };
    let t0 = Instant::now();
    {
        let mut core = shared.core();
        for m in msgs(&["x", "y", "z", "w"]) {
            core.leases.insert(&m.ack_id, m.size_bytes, t0);
            core.buffer.push_back(Buffered {
                ack_id: m.ack_id,
                message: m.message,
            });
        }
        // z and w were extended to exactly max_lease.
        core.leases.apply_extension(&ids(&["z", "w"]), t0, t0, 30);
    }
    // One tick before the 10 s assumed lease ends: still deliverable.
    tokio::time::advance(s(10) - ms(1)).await;
    let out = h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["x"]));
    // Exactly at 10 s: y has lapsed and must not be handed out.
    tokio::time::advance(ms(1)).await;
    let out = h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["z"]), "lapsed y skipped and evicted");
    {
        let core = shared.core();
        assert_eq!(core.stats.buffer_evictions, 1);
        assert_eq!(core.stats.lease_expirations, 1, "handed-out x lapsed");
        assert!(core.leases.get("y").is_none());
    }
    assert!(
        shared.wake.notified().now_or_never().is_none(),
        "a lapse needs no driver action"
    );
    // Exactly at max_lease: w is evicted, not delivered, and its nack is
    // handed to the driver.
    tokio::time::advance(s(20)).await;
    let out = h.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.count(), 0);
    {
        let core = shared.core();
        assert!(core.buffer.is_empty());
        assert_eq!(core.stats.buffer_evictions, 2);
        assert_eq!(
            core.leases.get("w").unwrap().state,
            lease::LeaseState::Releasing {
                secs: 0,
                sent: false
            }
        );
        assert_eq!(core.stats.delivered, 2);
    }
    assert!(shared.wake.notified().now_or_never().is_some());
}

/// P1-3: concurrent calls with different modes: the first caller's mode and
/// deadline are used, and every caller gets that one report.
#[tokio::test(start_paused = true)]
async fn concurrent_shutdowns_use_the_first_callers_mode() {
    for first_drains in [true, false] {
        let fake = Fake::with_idle(s(1));
        fake.script(0, Ok(msgs(&["a", "b"])));
        let src = start(&fake, PersistentConfig::default());
        settle_for(1).await;
        src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap(); // a handed out
        let acker = {
            let src = src.clone();
            tokio::spawn(async move {
                tokio::time::sleep(s(3)).await;
                src.ack(&ids(&["a"]), AckDisposition::Ack).await
            })
        };
        let (m1, m2) = if first_drains {
            (ShutdownMode::Drain, ShutdownMode::NackBuffered)
        } else {
            (ShutdownMode::NackBuffered, ShutdownMode::Drain)
        };
        let (r1, r2) = tokio::join!(src.shutdown(m1, s(20)), src.shutdown(m2, s(30)));
        assert!(!r1.repeat && r2.repeat, "{r1:?} {r2:?}");
        let mut same = r2.clone();
        same.repeat = false;
        assert_eq!(r1, same);
        assert_eq!(r1.nacked_buffered, 1);
        assert!(!r1.timed_out, "{r1:?}");
        if first_drains {
            assert_eq!((r1.acks_flushed, r1.unsettled_released), (1, 0));
        } else {
            assert_eq!((r1.acks_flushed, r1.unsettled_released), (0, 1));
        }
        let _ = acker.await;
        let zero = fake
            .modacks()
            .into_iter()
            .filter(|(_, _, s)| *s == 0)
            .count();
        assert_eq!(zero, 1, "one release round");
    }

    // A later caller never waits past its own `within`.
    let fake = Fake::with_idle(s(1));
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let t = Instant::now();
    let (r1, r2) = tokio::join!(src.shutdown(ShutdownMode::Drain, s(10)), async {
        let r = src.shutdown(ShutdownMode::NackBuffered, ms(100)).await;
        (r, t.elapsed())
    });
    let (r2, took) = r2;
    assert!(took <= ms(350), "{took:?}");
    assert!(r2.repeat && r2.timed_out, "{r2:?}");
    assert!(
        !r1.repeat && r1.timed_out && r1.unsettled_released == 1,
        "{r1:?}"
    );
}

/// P1-3: aborting the first caller after it submitted the shutdown does not
/// lose the report: the driver publishes it, and a later call gets it.
#[tokio::test(start_paused = true)]
async fn aborted_first_shutdown_caller_does_not_lose_the_report() {
    let fake = Fake::new(); // the in-flight pull idles for 30 s
    fake.script(0, Ok(msgs(&["a", "b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let t = Instant::now();
    let first = {
        let src = src.clone();
        tokio::spawn(async move { src.shutdown(ShutdownMode::NackBuffered, s(10)).await })
    };
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert_ne!(src.health(), SourceHealth::ShutDown, "still shutting down");
    // A different mode and a longer budget: the first call's parameters win.
    let r = src.shutdown(ShutdownMode::Drain, s(60)).await;
    assert!(r.repeat);
    assert_eq!(r.nacked_buffered, 2, "{r:?}");
    assert_eq!((r.nack_errors, r.unsettled_released), (0, 0));
    assert!(!r.timed_out, "{r:?}");
    assert!(t.elapsed() <= s(10), "{:?}", t.elapsed());
    assert_eq!(src.health(), SourceHealth::ShutDown);
    let again = src
        .shutdown(ShutdownMode::NackBuffered, Duration::ZERO)
        .await;
    assert_eq!(again, r);
}

/// P2-1: an ack in flight still counts as outstanding (no extra pull
/// capacity) until the backend confirms it.
#[tokio::test(start_paused = true)]
async fn settling_ack_stays_outstanding_until_confirmed() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(5);
    let mut cfg = PersistentConfig::default();
    cfg.max_outstanding_messages = 1;
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, cfg);
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(2_000).await;
    let st = src.stats();
    assert_eq!(st.outstanding_messages, 1, "{st:?}");
    assert_eq!(st.outstanding_bytes, 100);
    assert_eq!(
        fake.pulls_at().len(),
        1,
        "no pull while the ack is unconfirmed"
    );
    assert_eq!(acker.await.unwrap().unwrap().disposed, 1);
    settle_for(1).await;
    assert_eq!(src.stats().outstanding_messages, 0);
    assert_eq!(fake.pulls_at().len(), 2);
}

/// P2-1: a failed ack puts the message back under lease management (still
/// outstanding, still extended, can be acked again).
#[tokio::test(start_paused = true)]
async fn failed_ack_restores_lease_management() {
    let fake = Fake::new();
    fake.ack_results
        .lock()
        .unwrap()
        .push_back(Err(TransportError::transient(
            "subscription[fake] acknowledge HTTP 503 Service Unavailable: UNAVAILABLE",
        )));
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let e = src
        .ack(&ids(&["a"]), AckDisposition::Ack)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("UNAVAILABLE"), "{e}");
    let st = src.stats();
    assert_eq!(
        (st.outstanding_messages, st.settle_errors, st.acked),
        (1, 1, 0)
    );
    let before = fake.modack_events("a").len();
    settle_for(60_000).await;
    assert!(
        fake.modack_events("a").len() > before,
        "extensions resumed: {:?}",
        fake.modack_events("a")
    );
    assert_eq!(src.stats().lease_expirations, 0);
    src.ack(&ids(&["a"]), AckDisposition::Ack).await.unwrap();
    let st = src.stats();
    assert_eq!((st.outstanding_messages, st.acked), (0, 1));
}

/// P2-1: a failed nack is counted until the backend answers, then dropped
/// from lease management (never extended again; it redelivers when its
/// current lease ends).
#[tokio::test(start_paused = true)]
async fn failed_nack_drops_the_lease_without_extending_again() {
    let fake = Fake::new();
    *fake.modack_fail_secs.lock().unwrap() = Some(0);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let e = src
        .ack(&ids(&["a"]), AckDisposition::Nack { delay_ms: None })
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("UNAVAILABLE"), "{e}");
    let st = src.stats();
    assert_eq!((st.outstanding_messages, st.settle_errors), (0, 1));
    let n = fake.modack_events("a").len();
    settle_for(200_000).await;
    assert_eq!(fake.modack_events("a").len(), n, "never extended again");
}

/// P2-2: `max_lease` below `lease_extension` caps the receipt modAck, and
/// no extension ever reaches past `max_lease`.
#[tokio::test(start_paused = true)]
async fn receipt_and_extensions_never_pass_max_lease() {
    // The client deadline (settle_timeout, 10 s) and the 1 s backstop grace
    // are reserved (Codex review round 5 P3-2): a request whose success is
    // accepted as late as that still ends by max_lease.  With max_lease
    // 10 s there is no room for any.
    for (ext, max, want) in [
        (600, 10, vec![]),
        (60, 100, vec![(s(0), 60), (s(30), 59)]),
        (60, 120, vec![(s(0), 60), (s(30), 60), (s(60), 49)]),
        // Boundary: 11 s leaves nothing (before round 5: a 1 s receipt
        // modAck), 12 s leaves 1 s.
        (60, 11, vec![]),
        (60, 12, vec![(s(0), 1)]),
    ] {
        let fake = Fake::new();
        let mut cfg = PersistentConfig::default();
        cfg.lease_extension = s(ext);
        cfg.max_lease = s(max);
        fake.script(0, Ok(msgs(&["a"])));
        let src = start(&fake, cfg);
        settle_for(1).await;
        src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
        settle_for(200_000).await;
        let m: Vec<(Duration, u32)> = fake
            .modacks()
            .into_iter()
            .map(|(t, _, secs)| (t, secs))
            .collect();
        assert_eq!(m, want, "lease_extension {ext} s, max_lease {max} s");
        for (t, secs) in &m {
            assert!(
                *t + s(10) + driver::VERB_BACKSTOP_GRACE + s(u64::from(*secs)) <= s(max),
                "{t:?} + 10 s + 1 s + {secs} s"
            );
        }
        assert_eq!(src.stats().lease_expirations, 1);
    }
}

/// P2-5: `Duration::MAX` (and other huge budgets) never panic.
#[tokio::test(start_paused = true)]
async fn shutdown_with_duration_max_does_not_panic() {
    let now = Instant::now();
    assert_eq!(
        deadline_after(now, Duration::MAX),
        now + SHUTDOWN_WITHIN_MAX
    );
    assert_eq!(deadline_after(now, s(5)), now + s(5));
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let r = src
        .shutdown(ShutdownMode::NackBuffered, Duration::MAX)
        .await;
    assert_eq!(r.nacked_buffered, 1, "{r:?}");
    assert!(!r.timed_out && !r.repeat, "{r:?}");
    let again = src.shutdown(ShutdownMode::Drain, Duration::MAX).await;
    assert!(again.repeat);
    assert_eq!(again.nacked_buffered, 1);
    // A Drain with nothing handed out returns as soon as it is done.
    let fake = Fake::with_idle(s(1));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let t = Instant::now();
    let r = src.shutdown(ShutdownMode::Drain, Duration::MAX).await;
    assert!(t.elapsed() <= s(1), "{:?}", t.elapsed());
    assert!(!r.timed_out);
}

// ---------------------------------------------------------------------------
// Codex review round 2 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// A handle plus its shared state (for map-level assertions), driven by a
/// real driver task, as [`spawn`] builds it.
fn start_shared(
    fake: &Arc<Fake>,
    cfg: PersistentConfig,
) -> (Arc<PersistentHandle<FakeT>>, Arc<Shared>) {
    let (cfg, _) = cfg.validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let (tx, rx) = tokio::sync::mpsc::channel(driver::SETTLE_QUEUE_MAX);
    let t = Arc::new(FakeT(fake.clone()));
    let settle_timeout = cfg.settle_timeout;
    let release = releaser(
        &shared,
        &t,
        settle_timeout,
        tokio::runtime::Handle::current(),
    );
    tokio::spawn(Driver::new(t.clone(), shared.clone(), cfg, rx).run());
    let h = Arc::new(PersistentHandle {
        transport: t,
        shared: shared.clone(),
        cmd: tx,
        settle_timeout,
        release,
    });
    (h, shared)
}

/// A client-side timeout: the request may still apply (`ambiguous`).
fn ambiguous_timeout() -> TransportError {
    TransportError::timeout("subscription[fake] modifyAckDeadline timed out after 10000 ms")
}

fn unavailable() -> TransportError {
    TransportError::transient(
        "subscription[fake] modifyAckDeadline HTTP 503 Service Unavailable: UNAVAILABLE",
    )
}

const SECRET_ID: &str = "ack-SECRET-1";

/// P1-1: the receipt modAck times out client-side (it may still be applied
/// server-side, after the nack).  A nack queued behind it is still sent,
/// but never reported as cleanly applied — neither through the driver nor
/// through the direct fallback after shutdown — until the fence (the
/// extension's requested deadline after the client deadline) has elapsed.
/// A definitive failure (HTTP 503) leaves no fence.
#[tokio::test(start_paused = true)]
async fn ambiguous_extension_never_lets_a_nack_claim_clean_success() {
    let fake = Fake::new();
    fake.delay_modacks(&[3_000]);
    fake.modack_results
        .lock()
        .unwrap()
        .push_back(Err(ambiguous_timeout()));
    fake.script(0, Ok(msgs(&[SECRET_ID])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    let out = h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&[SECRET_ID]));
    let nack = AckDisposition::Nack { delay_ms: None };
    let e = h
        .ack(&ids(&[SECRET_ID]), nack)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("may still apply"), "{e}");
    assert!(!e.contains("SECRET"), "id leaked: {e}");
    // The nack was sent (best effort) after the receipt resolved.
    let ev = fake.modack_events(SECRET_ID);
    assert_eq!(
        ev,
        vec![
            (s(0), false, 60),
            (s(3), true, 60),
            (s(3), false, 0),
            (s(3), true, 0)
        ]
    );
    let st = h.stats();
    assert_eq!(
        (st.fenced_nacks, st.nacked, st.outstanding_messages),
        (1, 0, 0)
    );

    // The fence survives shutdown: the direct fallback refuses to claim
    // success too.
    let r = h.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    assert!(!r.timed_out, "{r:?}");
    let e = h
        .ack(&ids(&[SECRET_ID]), nack)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("may still apply"), "{e}");
    assert_eq!(
        fake.modacks().last().unwrap().1,
        ids(&[SECRET_ID]),
        "still sent"
    );
    assert_eq!(h.stats().fenced_nacks, 2);
    // Bounded: once settle_timeout (10 s) + 60 s + margin have passed since
    // the extension was sent, the nack is clean and the fence is gone.
    tokio::time::advance(s(80)).await;
    h.ack(&ids(&[SECRET_ID]), nack).await.unwrap();
    assert_eq!(shared.core().leases.fence_len(), 0);

    // A definitive failure (HTTP status) cannot apply later: no fence.
    let fake = Fake::new();
    fake.delay_modacks(&[3_000]);
    fake.modack_results
        .lock()
        .unwrap()
        .push_back(Err(unavailable()));
    fake.script(0, Ok(msgs(&["b"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    h.ack(&ids(&["b"]), nack).await.unwrap();
    assert_eq!(shared.core().leases.fence_len(), 0);
    assert_eq!((h.stats().fenced_nacks, h.stats().nacked), (0, 1));
}

/// P1-1 + P2-4: a shutdown that times out with a receipt modAck still in
/// flight abandons it: the lease and in-flight maps are emptied, the id is
/// fenced (its outcome is unknown), and a later direct nack is sent but
/// reported as failed until the bounded fence ends.
#[tokio::test(start_paused = true)]
async fn timed_out_shutdown_cleans_maps_and_fences_abandoned_extensions() {
    let fake = Fake::new(); // the pull idles 30 s
    fake.delay_modacks(&[30_000]);
    fake.script(0, Ok(msgs(&["a", "b"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    let out = h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a"]));
    assert_eq!(shared.core().leases.inflight_len(), 2);
    let r = h.shutdown(ShutdownMode::NackBuffered, s(2)).await;
    assert!(r.timed_out, "{r:?}");
    // b was buffered with its extension still in flight: not nacked.
    assert_eq!((r.nacked_buffered, r.nack_errors), (0, 1), "{r:?}");
    {
        let core = shared.core();
        assert!(core.leases.is_empty());
        assert_eq!(core.leases.outstanding(), (0, 0));
        assert_eq!(core.leases.inflight_len(), 0, "in-flight map cleaned up");
        assert_eq!(core.leases.fence_len(), 2, "abandoned extensions fenced");
        assert!(core.finished);
    }
    let nack = AckDisposition::Nack { delay_ms: None };
    let e = h.ack(&ids(&["a"]), nack).await.unwrap_err().to_string();
    assert!(e.contains("may still apply"), "{e}");
    let (_, last_ids, last_secs) = fake.modacks().last().unwrap().clone();
    assert_eq!((last_ids, last_secs), (ids(&["a"]), 0), "still sent");
    tokio::time::advance(s(80)).await;
    h.ack(&ids(&["a", "b"]), nack).await.unwrap();
    assert_eq!(shared.core().leases.fence_len(), 0, "fences are bounded");
}

/// P2-1: two overlapping acks of one id — the first fails, the second
/// succeeds — leave nothing tracked or extended.
#[tokio::test(start_paused = true)]
async fn overlapping_acks_first_fails_second_succeeds() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(2);
    fake.ack_results.lock().unwrap().extend([
        Err(TransportError::transient(
            "subscription[fake] acknowledge HTTP 503 Service Unavailable: UNAVAILABLE",
        )),
        Ok(()),
    ]);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let first = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await; // the first ack is in flight
    let second = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    assert!(first.await.unwrap().is_err());
    assert_eq!(src.stats().outstanding_messages, 1, "second still pending");
    assert_eq!(second.await.unwrap().unwrap().disposed, 1);
    assert_eq!(fake.acks(), vec![ids(&["a"]), ids(&["a"])]);
    let st = src.stats();
    assert_eq!((st.acked, st.outstanding_messages), (1, 0));
    let n = fake.modack_events("a").len();
    settle_for(200_000).await;
    assert_eq!(fake.modack_events("a").len(), n, "never extended again");
    assert_eq!(src.stats().lease_expirations, 0);
}

/// P2-1: an ack and a nack of one id in the same batch — the ack fails,
/// the nack succeeds — remove the lease (the failed ack does not restore
/// it).
#[tokio::test(start_paused = true)]
async fn overlapping_ack_and_nack_mixed_outcomes() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(1);
    fake.ack_results.lock().unwrap().extend([
        Ok(()), // the blocker
        Err(TransportError::transient(
            "subscription[fake] acknowledge HTTP 503 Service Unavailable: UNAVAILABLE",
        )),
    ]);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let blocker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["other"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    let nacker = {
        let src = src.clone();
        tokio::spawn(async move {
            src.ack(&ids(&["a"]), AckDisposition::Nack { delay_ms: None })
                .await
        })
    };
    blocker.await.unwrap().unwrap();
    assert!(acker.await.unwrap().is_err());
    assert_eq!(nacker.await.unwrap().unwrap().disposed, 1);
    let st = src.stats();
    assert_eq!(
        (st.acked, st.nacked, st.outstanding_messages),
        (1, 1, 0),
        "{st:?}"
    );
    let n = fake.modack_events("a").len();
    settle_for(200_000).await;
    assert_eq!(fake.modack_events("a").len(), n, "never extended again");
}

/// P2-2: a failed `manual` reset stays outstanding and is retried with a
/// bounded backoff until it succeeds (conclusively: a success that an
/// earlier ambiguous reset could still overtake is re-sent after its
/// fence).
#[tokio::test(start_paused = true)]
async fn failed_manual_reset_is_retried_until_it_succeeds() {
    let fake = Fake::new();
    fake.modack_results.lock().unwrap().extend([
        Ok(()),                   // receipt
        Err(unavailable()),       // reset #1
        Err(ambiguous_timeout()), // reset #2 (unknown outcome)
        Ok(()),                   // reset #3: inconclusive, #2 may still apply
        Ok(()),                   // reset #4, after #2's fence
    ]);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    settle_for(100).await;
    assert_eq!(
        src.stats().outstanding_messages,
        1,
        "kept while unconfirmed"
    );
    settle_for(10_000).await;
    assert_eq!(
        src.stats().outstanding_messages,
        1,
        "reset #3 is fenced by the ambiguous #2"
    );
    settle_for(20_000).await;
    let resets: Vec<Duration> = fake
        .modack_events("a")
        .into_iter()
        .filter(|(_, done, secs)| !*done && *secs == lease::RELEASE_RESET_SECS)
        .map(|(t, _, _)| t)
        .collect();
    // Handed out at 1 ms; retried after 1 s, then 2 s; then re-sent once
    // #2's fence (sent + settle_timeout 10 s + 1 s backstop grace + 10 s +
    // 5 s margin) ended, before the 60 s receipt lease did.
    assert_eq!(resets, vec![ms(1), ms(1_001), ms(3_001), ms(27_001)]);
    let st = src.stats();
    assert_eq!(
        (
            st.outstanding_messages,
            st.settle_errors,
            st.releases_unconfirmed
        ),
        (0, 2, 0)
    );
}

/// P2-2: a reset that keeps failing is retried (bounded) until the lease
/// the handle set has ended, then given up and counted; a shutdown reports
/// a reset still unconfirmed when it stops.
#[tokio::test(start_paused = true)]
async fn failing_manual_reset_is_given_up_at_lease_end_and_reported() {
    let fake = Fake::new();
    *fake.modack_fail_secs.lock().unwrap() = Some(lease::RELEASE_RESET_SECS);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    settle_for(59_000).await;
    assert_eq!(src.stats().outstanding_messages, 1, "receipt lease: 60 s");
    settle_for(2_000).await;
    let st = src.stats();
    assert_eq!(
        (st.outstanding_messages, st.releases_unconfirmed),
        (0, 1),
        "{st:?}"
    );
    let resets = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, secs)| *secs == lease::RELEASE_RESET_SECS)
        .count();
    // 0, 1, 3, 7, 15, 31 s: the backoff doubles (capped at 30 s).
    assert_eq!(resets, 6);
    settle_for(100_000).await;
    assert_eq!(fake.modacks().len(), 7, "nothing after giving up");

    // Shutdown exposes a reset still unconfirmed at its deadline.
    let fake = Fake::with_idle(s(1));
    *fake.modack_fail_secs.lock().unwrap() = Some(lease::RELEASE_RESET_SECS);
    fake.script(0, Ok(msgs(&["b"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::None)).await.unwrap();
    let r = src.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    assert!(r.timed_out, "{r:?}");
    assert_eq!((r.releases_unconfirmed, r.unsettled_released), (1, 1));
    assert_eq!(src.stats().releases_unconfirmed, 1);
}

/// P2-3: a sustained burst of wake-ups never starves the pull, lease
/// completions or settles.
#[tokio::test(start_paused = true)]
async fn sustained_command_burst_does_not_starve_network_futures() {
    let fake = Fake::new();
    fake.script(0, Ok(msgs(&["a", "b"])));
    fake.script(0, Ok(msgs(&["c"])));
    let src = start(&fake, PersistentConfig::default());
    let stop = Arc::new(AtomicBool::new(false));
    let producer = {
        let (src, stop) = (src.clone(), stop.clone());
        tokio::spawn(async move {
            let mut sent = 0u64;
            while !stop.load(Ordering::SeqCst) {
                // A sustained wake-up storm (coalesced since round 3: it
                // never fills the settle channel, see
                // `settle_path_is_bounded_and_wakes_are_coalesced`).
                for _ in 0..512 {
                    src.resume().await;
                }
                sent += 512;
                tokio::task::yield_now().await;
            }
            sent
        })
    };
    let progressed = async {
        loop {
            let st = src.stats();
            if st.received == 3 && st.lease_extensions == 3 {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    let mut rounds = 0;
    tokio::pin!(progressed);
    let ok = loop {
        tokio::select! {
            biased;
            () = &mut progressed => break true,
            () = tokio::task::yield_now() => {
                rounds += 1;
                if rounds > 20_000 { break false; }
            }
        }
    };
    assert!(ok, "pulls / receipt modAcks starved: {:?}", src.stats());
    // A settle completes during the burst too.
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.count(), 3);
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["a", "b", "c"]), AckDisposition::Ack).await })
    };
    let mut rounds = 0;
    while !acker.is_finished() {
        tokio::task::yield_now().await;
        rounds += 1;
        assert!(rounds < 20_000, "settle starved");
    }
    assert_eq!(acker.await.unwrap().unwrap().disposed, 3);
    stop.store(true, Ordering::SeqCst);
    let sent = producer.await.unwrap();
    assert!(sent >= 1024, "the burst was sustained: {sent}");
    assert_eq!(src.stats().acked, 3);
}

/// P2-6: `poll` is strictly FIFO.  The first message's receipt modAck is
/// delayed past its assumed 10 s lease, so it is temporarily undeliverable;
/// a later message (from a second pull) is not handed out before it.
#[tokio::test(start_paused = true)]
async fn poll_does_not_skip_a_temporarily_undeliverable_front_message() {
    let mut cfg = PersistentConfig::default();
    cfg.settle_timeout = s(30); // the delayed extension is not cut at 10 s
    let fake = Fake::new();
    fake.delay_modacks(&[15_000, 0]);
    fake.script(0, Ok(msgs(&["a"])));
    fake.script(0, Ok(msgs(&["b"])));
    let src = start(&fake, cfg.clone());
    settle_for(11_000).await;
    assert_eq!(fake.pulls_at().len(), 3, "two pulls delivered a, then b");
    assert_eq!(src.stats().buffered_messages, 2);
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.count(), 0, "b must not overtake a: {:?}", out.ack_ids);
    // Once a's extension lands, both come out in order.
    let t = Instant::now();
    let out = src.poll(&opts(10, 5_000, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a", "b"]));
    assert_eq!(t.elapsed(), s(4));

    // If the delayed extension fails instead (cut by a 12 s
    // settle_timeout), a lapses and is evicted, and a poll waiting behind
    // it proceeds with b at once.
    cfg.settle_timeout = s(12);
    let fake = Fake::new();
    fake.delay_modacks(&[15_000, 0]);
    fake.script(0, Ok(msgs(&["a"])));
    fake.script(0, Ok(msgs(&["b"])));
    let src = start(&fake, cfg.clone());
    settle_for(11_000).await;
    let t = Instant::now();
    let out = src.poll(&opts(10, 5_000, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["b"]));
    assert_eq!(t.elapsed(), s(1));
    assert_eq!(src.stats().buffer_evictions, 1);
}

/// P2-5: the driver passes the free flow-control byte allowance to the
/// transport, and after a pull body over its byte limit asks for fewer
/// messages (then doubles back after successful pulls).
#[tokio::test(start_paused = true)]
async fn pull_gets_free_bytes_and_shrinks_after_oversized_body() {
    let fake = Fake::with_idle(s(1));
    let mut cfg = PersistentConfig::default();
    cfg.max_outstanding_bytes = MIB;
    cfg.max_messages_per_pull = 8;
    let mut too_large = TransportError::invalid(
        "subscription[pubsub] pull response body over 1 bytes; nothing was buffered",
    );
    too_large.body_too_large = true;
    fake.script(0, Err(too_large));
    fake.script(0, Ok(vec![rx_sized("a", "m-a", 300_000)]));
    let src = start(&fake, cfg);
    settle_for(5_000).await;
    let maxes: Vec<u32> = fake
        .calls()
        .into_iter()
        .filter_map(|(_, c)| match c {
            Call::Pull { max } => Some(max),
            _ => None,
        })
        .take(4)
        .collect();
    assert_eq!(maxes, vec![8, 4, 8, 8], "halved, then doubled back");
    let free = fake.pull_free.lock().unwrap().clone();
    assert_eq!(&free[..3], &[MIB, MIB, MIB - 300_000]);
    let st = src.stats();
    assert_eq!((st.invalid_responses, st.transient_errors), (1, 1));
}

// ---------------------------------------------------------------------------
// Codex review round 3 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

fn nack_secs(secs: u64) -> AckDisposition {
    AckDisposition::Nack {
        delay_ms: Some(secs * 1000),
    }
}

const NACK_NOW: AckDisposition = AckDisposition::Nack { delay_ms: None };

/// P1-1: a delayed user nack (`modifyAckDeadline(600)`) whose outcome is
/// unknown may be applied late; a nack-zero issued meanwhile waits for it,
/// is still sent, but is reported as failed (never as cleanly applied).
/// The fence is pruned by itself once it ends.
#[tokio::test(start_paused = true)]
async fn late_applied_delayed_nack_never_lets_nack_zero_claim_success() {
    let fake = Fake::new();
    fake.delay_modacks(&[0, 3_000]);
    fake.modack_results
        .lock()
        .unwrap()
        .extend([Ok(()), Err(ambiguous_timeout())]);
    fake.script(0, Ok(msgs(&["a"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    let delayed = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["a"]), nack_secs(600)).await })
    };
    settle_for(10).await;
    let e = h.ack(&ids(&["a"]), NACK_NOW).await.unwrap_err().to_string();
    assert!(e.contains("may still apply"), "{e}");
    assert!(delayed.await.unwrap().is_err());
    let ev = fake.modack_events("a");
    let secs: Vec<(bool, u32)> = ev.iter().map(|(_, d, s)| (*d, *s)).collect();
    assert_eq!(
        secs,
        vec![
            (false, 60),
            (true, 60),
            (false, 600),
            (true, 600),
            (false, 0),
            (true, 0)
        ],
        "the nack-zero is sent only after the delayed nack resolved: {ev:?}"
    );
    let st = h.stats();
    assert_eq!(
        (st.fenced_nacks, st.nacked, st.settle_errors),
        (1, 0, 1),
        "{st:?}"
    );
    assert_eq!(st.outstanding_messages, 0);
    assert_eq!(shared.core().leases.fence_len(), 1);
    // sent + 10 s client deadline + 600 s + margin: pruned without any
    // further call.
    settle_for(620_000).await;
    assert_eq!(shared.core().leases.fence_len(), 0);
}

/// P1-1: after shutdown, conflicting direct nacks of one id are serialized
/// (the nack-zero waits for the in-flight delayed nack) and the ambiguous
/// outcome of the first fences the second; another id is not blocked.  A
/// cancelled direct call neither blocks the id forever nor leaves it
/// unfenced.
#[tokio::test(start_paused = true)]
async fn conflicting_direct_nacks_after_shutdown_are_serialized_and_fenced() {
    let fake = Fake::with_idle(s(1));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    assert!(shared.core().finished);
    fake.delay_modacks(&[3_000]);
    // Results are taken in completion order: y's nack completes first.
    fake.modack_results
        .lock()
        .unwrap()
        .extend([Ok(()), Err(ambiguous_timeout())]);
    let delayed = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["x"]), nack_secs(600)).await })
    };
    settle_for(10).await;
    let other = h.ack(&ids(&["y"]), NACK_NOW).await;
    assert!(other.is_ok(), "another id is not blocked: {other:?}");
    let t = Instant::now();
    let e = h.ack(&ids(&["x"]), NACK_NOW).await.unwrap_err().to_string();
    assert!(t.elapsed() >= ms(2_980), "{:?}", t.elapsed());
    assert!(e.contains("may still apply"), "{e}");
    assert!(delayed.await.unwrap().is_err());
    let ev = fake.modack_events("x");
    assert_eq!(ev.len(), 4, "{ev:?}");
    assert!(
        ev[1].1 && ev[1].2 == 600 && !ev[2].1 && ev[2].2 == 0,
        "{ev:?}"
    );
    let st = h.stats();
    assert_eq!(
        (
            st.fenced_nacks,
            st.nacked,
            st.settle_errors,
            st.unknown_settles
        ),
        (1, 1, 1, 3),
        "{st:?}"
    );

    // A cancelled in-flight direct nack(600): the next nack of the id is
    // not blocked and cannot claim success (its outcome is unknown).
    fake.delay_modacks(&[60_000]);
    let cancelled = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["z"]), nack_secs(600)).await })
    };
    settle_for(10).await;
    assert!(shared.core().leases.op_in_flight("z"));
    cancelled.abort();
    let _ = cancelled.await;
    assert!(!shared.core().leases.op_in_flight("z"), "unblocked");
    let e = h.ack(&ids(&["z"]), NACK_NOW).await.unwrap_err().to_string();
    assert!(e.contains("may still apply"), "{e}");
    // Every fence is pruned on time with the driver gone.
    settle_for(700_000).await;
    assert_eq!(shared.core().leases.fence_len(), 0);
}

/// P2-1: a user ack of a `manual` message whose reset is pending fails,
/// and so does the reset: the pending reset is restored (still outstanding)
/// and retried, in either completion order.
#[tokio::test(start_paused = true)]
async fn failed_ack_during_pending_reset_restores_the_reset() {
    for (ack_ms, reset_ms) in [(1_000, 2_000), (3_000, 2_000)] {
        let fake = Fake::new();
        fake.delay_modacks(&[0, reset_ms]);
        fake.modack_results.lock().unwrap().extend([
            Ok(()),             // receipt
            Err(unavailable()), // reset #1
            Ok(()),             // reset #2
        ]);
        *fake.ack_delay.lock().unwrap() = ms(ack_ms);
        fake.ack_results
            .lock()
            .unwrap()
            .push_back(Err(TransportError::transient(
                "subscription[fake] acknowledge HTTP 503 Service Unavailable: UNAVAILABLE",
            )));
        fake.script(0, Ok(msgs(&["a"])));
        let (h, shared) = start_shared(&fake, PersistentConfig::default());
        settle_for(1).await;
        h.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
        settle_for(10).await;
        let acker = {
            let h = h.clone();
            tokio::spawn(async move { h.ack(&ids(&["a"]), AckDisposition::Ack).await })
        };
        // 2.05 s: the reset failed; the ack failed first (ordering 1, the
        // reset is restored) or is still pending (ordering 2, the paused
        // reset carries the failed attempt).
        settle_for(2_040).await;
        {
            let core = shared.core();
            let l = core.leases.get("a").expect("still tracked");
            assert_eq!(l.release_attempts, 1, "{ack_ms}/{reset_ms}");
            if ack_ms < reset_ms {
                assert!(
                    matches!(l.state, lease::LeaseState::Releasing { .. }),
                    "{:?}",
                    l.state
                );
            } else {
                assert!(
                    matches!(
                        l.state,
                        lease::LeaseState::Settling {
                            prior: lease::Prior::Releasing { .. },
                            ..
                        }
                    ),
                    "{:?}",
                    l.state
                );
            }
        }
        assert!(acker.await.unwrap().is_err());
        settle_for(5_000).await;
        let resets = fake
            .modacks()
            .into_iter()
            .filter(|(_, _, secs)| *secs == lease::RELEASE_RESET_SECS)
            .count();
        assert_eq!(resets, 2, "{ack_ms}/{reset_ms}: the reset was retried");
        let st = h.stats();
        assert_eq!(
            (st.outstanding_messages, st.releases_unconfirmed),
            (0, 0),
            "{st:?}"
        );
    }
}

/// Codex review round 4 P3-3: a pending reset whose id is being settled by
/// the user (`Settling { prior: Releasing }`) is still an unconfirmed
/// release, so a teardown reports it under `releases_unconfirmed` as well as
/// `unsettled_released`.
#[tokio::test(start_paused = true)]
async fn teardown_counts_a_settling_pending_reset_as_unconfirmed() {
    let fake = Fake::new();
    *fake.modack_fail_secs.lock().unwrap() = Some(lease::RELEASE_RESET_SECS);
    *fake.ack_delay.lock().unwrap() = s(5);
    fake.script(0, Ok(msgs(&["a"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    settle_for(10).await;
    let acker = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(100).await;
    {
        let core = shared.core();
        let l = core.leases.get("a").expect("still tracked");
        assert!(
            matches!(
                l.state,
                lease::LeaseState::Settling {
                    prior: lease::Prior::Releasing { .. },
                    ..
                }
            ),
            "{:?}",
            l.state
        );
        assert_eq!(core.leases.releasing_count(), 1);
    }
    let r = h.shutdown(ShutdownMode::NackBuffered, Duration::ZERO).await;
    assert_eq!(
        (r.releases_unconfirmed, r.unsettled_released),
        (1, 1),
        "{r:?}"
    );
    assert_eq!(h.stats().releases_unconfirmed, 1);
    acker.abort();
}

/// P2-1: an ack of a still-buffered message keeps its buffer entry; a failed
/// ack restores it in place, a successful one removes it.  Codex review
/// round 4 P3-2: while that ack is pending, `poll` stops at the entry (strict
/// FIFO) instead of handing out later ones first.
#[tokio::test(start_paused = true)]
async fn failed_ack_of_a_buffered_message_restores_it_in_place() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(1);
    fake.ack_results.lock().unwrap().extend([
        Err(TransportError::transient(
            "subscription[fake] acknowledge HTTP 503 Service Unavailable: UNAVAILABLE",
        )),
        Ok(()),
    ]);
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    assert_eq!(src.stats().outstanding_messages, 3);
    assert!(acker.await.unwrap().is_err());
    let st = src.stats();
    assert_eq!(
        (st.outstanding_messages, st.buffered_messages, st.acked),
        (3, 3, 0)
    );
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a", "b", "c"]), "restored in place");

    // While an ack of a buffered message is pending, `poll` stops in front
    // of it (nothing after it is handed out); once confirmed it is gone and
    // the rest follows.
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(1);
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a"]), "stops at the settling entry");
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert!(out.ack_ids.is_empty(), "{:?}", out.ack_ids);
    // A waiting poll is woken when the ack resolves.
    let out = src.poll(&opts(10, 5_000, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["c"]));
    assert_eq!(acker.await.unwrap().unwrap().disposed, 1);
    let st = src.stats();
    assert_eq!(
        (st.outstanding_messages, st.buffered_messages, st.acked),
        (2, 0, 1)
    );

    // A failed ack: the entry is delivered in its original position, before
    // every later one.
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(1);
    fake.ack_results
        .lock()
        .unwrap()
        .push_back(Err(TransportError::transient(
            "subscription[fake] acknowledge HTTP 503 Service Unavailable: UNAVAILABLE",
        )));
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    let acker = {
        let src = src.clone();
        tokio::spawn(async move { src.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let out = src.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["a"]));
    let out = src.poll(&opts(10, 5_000, AckMode::Defer)).await.unwrap();
    assert_eq!(out.ack_ids, ids(&["b", "c"]), "FIFO kept");
    assert!(acker.await.unwrap().is_err());
}

/// P2-2: settles are bounded: the driver queues at most
/// `SETTLE_QUEUE_MAX` callers, the channel holds at most as many (further
/// callers wait for room), and every caller still completes.  Repeated
/// pause / resume never enqueue anything.
#[tokio::test(start_paused = true)]
async fn settle_path_is_bounded_and_wakes_are_coalesced() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = ms(500);
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    for _ in 0..50_000 {
        h.pause().await;
        h.resume().await;
    }
    assert_eq!(h.cmd.capacity(), driver::SETTLE_QUEUE_MAX, "no Wake queued");
    let n = driver::SETTLE_QUEUE_MAX * 3;
    let tasks: Vec<_> = (0..n)
        .map(|i| {
            let h = h.clone();
            tokio::spawn(async move { h.ack(&[format!("id-{i}")], AckDisposition::Ack).await })
        })
        .collect();
    settle_for(10).await;
    assert_eq!(h.cmd.capacity(), 0, "callers wait for room in the channel");
    for t in tasks {
        assert_eq!(t.await.unwrap().unwrap().disposed, 1);
    }
    let peak = shared.core().settle_backlog_peak;
    assert!(
        (1..=driver::SETTLE_QUEUE_MAX).contains(&peak),
        "queue peak {peak}"
    );
    assert_eq!(h.stats().acked, n as u64);
}

/// P2-2: shutdown is a priority signal: behind a full settle channel and a
/// full queue it still starts at once and the driver publishes its report.
#[tokio::test(start_paused = true)]
async fn shutdown_is_not_stuck_behind_a_settle_backlog() {
    let fake = Fake::new();
    *fake.ack_delay.lock().unwrap() = s(5);
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    let _tasks: Vec<_> = (0..driver::SETTLE_QUEUE_MAX * 3)
        .map(|i| {
            let h = h.clone();
            tokio::spawn(async move { h.ack(&[format!("id-{i}")], AckDisposition::Ack).await })
        })
        .collect();
    settle_for(10).await;
    assert_eq!(h.cmd.capacity(), 0, "backlog in place");
    let shutdown = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(2)).await })
    };
    settle_for(5).await;
    assert!(
        shared.core().shut_down,
        "the driver saw the shutdown at once"
    );
    let r = shutdown.await.unwrap();
    assert!(r.timed_out && !r.repeat, "{r:?}");
    assert!(shared.core().finished, "the driver itself finished");
}

/// P2-3: fences are pruned on time without any further call — while the
/// driver runs and after it exited — and a confirmed ack clears its fence.
#[tokio::test(start_paused = true)]
async fn fences_are_pruned_on_time_without_another_call() {
    // Running driver: an ambiguous receipt modAck fences a and b.
    let fake = Fake::new();
    fake.modack_results
        .lock()
        .unwrap()
        .push_back(Err(ambiguous_timeout()));
    fake.script(0, Ok(msgs(&["a", "b"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    assert_eq!(shared.core().leases.fence_len(), 2);
    let out = h.poll(&opts(10, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(out.count(), 2);
    h.ack(&ids(&["a"]), AckDisposition::Ack).await.unwrap();
    assert_eq!(
        shared.core().leases.fence_len(),
        1,
        "a confirmed ack clears"
    );
    // 10 s client deadline + 60 s + 5 s margin.
    tokio::time::advance(s(76)).await;
    settle_for(1).await;
    assert_eq!(shared.core().leases.fence_len(), 0);

    // Driver gone: abandoned extensions are fenced at shutdown and pruned
    // by the janitor with no further ack.
    let fake = Fake::new();
    fake.delay_modacks(&[30_000]);
    fake.script(0, Ok(msgs(&["c", "d"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    let r = h.shutdown(ShutdownMode::NackBuffered, s(2)).await;
    assert!(r.timed_out, "{r:?}");
    assert_eq!(shared.core().leases.fence_len(), 2);
    assert!(shared.core().finished);
    tokio::time::advance(s(80)).await;
    settle_for(1).await;
    assert_eq!(shared.core().leases.fence_len(), 0, "pruned after exit");
    assert_eq!(shared.core().leases.next_fence_end(), None);
    assert!(
        !shared.janitor.load(std::sync::atomic::Ordering::Acquire),
        "the janitor exited with the last fence"
    );
}

/// P2-3: past the fence cap no fence is dropped: the overflow fence makes
/// every nack unconfirmed until it ends, and the map never exceeds the cap.
#[tokio::test(start_paused = true)]
async fn fence_storage_is_capped_without_dropping_a_fence() {
    let fake = Fake::with_idle(s(1));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    shared.core().leases.set_fence_cap(2);
    h.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    for id in ["p", "q", "r"] {
        fake.modack_results
            .lock()
            .unwrap()
            .push_back(Err(ambiguous_timeout()));
        assert!(h.ack(&ids(&[id]), nack_secs(30)).await.is_err());
    }
    {
        let core = shared.core();
        assert_eq!(core.leases.fence_len(), 2, "capped");
        assert!(core.leases.overflow_until().is_some());
    }
    // r's fence lives in the overflow fence, which covers every id.
    let e = h.ack(&ids(&["r"]), NACK_NOW).await.unwrap_err().to_string();
    assert!(e.contains("may still apply"), "{e}");
    let e = h
        .ack(&ids(&["never-seen"]), NACK_NOW)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("may still apply"), "{e}");
    // 10 s + 30 s + 5 s later everything is gone and nacks are clean.
    tokio::time::advance(s(46)).await;
    settle_for(1).await;
    {
        let core = shared.core();
        assert_eq!(core.leases.fence_len(), 0);
        assert_eq!(core.leases.overflow_until(), None);
    }
    h.ack(&ids(&["r"]), NACK_NOW).await.unwrap();
}

/// P2-4: a receipt modAck that succeeds 9 s after it was sent may hold the
/// message until 69 s: a `manual` reset that keeps failing is given up
/// only then (not at 60 s), the message staying outstanding until.
#[tokio::test(start_paused = true)]
async fn failing_reset_after_a_late_success_is_given_up_from_completion_time() {
    let fake = Fake::new();
    fake.delay_modacks(&[9_000]);
    *fake.modack_fail_secs.lock().unwrap() = Some(lease::RELEASE_RESET_SECS);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.poll(&opts(1, 0, AckMode::Manual)).await.unwrap();
    settle_for(66_000).await;
    assert_eq!(
        src.stats().outstanding_messages,
        1,
        "the server may hold it until 69 s"
    );
    settle_for(4_000).await;
    let st = src.stats();
    assert_eq!(
        (st.outstanding_messages, st.releases_unconfirmed),
        (0, 1),
        "{st:?}"
    );
}

/// P2-5: only consecutive refreshable 401s stop the source; any other
/// outcome in between resets the count.
#[tokio::test(start_paused = true)]
async fn adc_401_count_resets_on_any_other_outcome() {
    let fake = Fake::with_idle(s(1));
    let mut invalid = TransportError::invalid("subscription[fake] pull decode: bad");
    invalid.invalid_response = true;
    for e in [
        adc_401(),
        unavailable(),
        adc_401(),
        TransportError::timeout("subscription[fake] pull timed out after 60000 ms"),
        adc_401(),
        invalid,
        adc_401(),
    ] {
        fake.script(0, Err(e));
    }
    let src = start(&fake, PersistentConfig::default());
    settle_for(60_000).await;
    assert!(
        !matches!(src.health(), SourceHealth::Failed { .. }),
        "{:?}",
        src.health()
    );
    assert!(fake.pulls_at().len() > 7);

    let fake = Fake::with_idle(s(1));
    for e in [adc_401(), unavailable(), adc_401(), adc_401()] {
        fake.script(0, Err(e));
    }
    let src = start(&fake, PersistentConfig::default());
    settle_for(60_000).await;
    assert!(matches!(src.health(), SourceHealth::Failed { .. }));
    assert_eq!(fake.pulls_at().len(), 4);
}

/// P2-7: settles made directly after shutdown update `acked`, `nacked`,
/// `settle_errors` and `unknown_settles` like the driver does, per chunk
/// (partial success included).
#[tokio::test(start_paused = true)]
async fn direct_settles_after_shutdown_update_stats() {
    let fake = Fake::with_idle(s(1));
    let src = start(&fake, PersistentConfig::default());
    settle_for(1).await;
    src.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    let before = src.stats();
    src.ack(&ids(&["a", "b"]), AckDisposition::Ack)
        .await
        .unwrap();
    src.ack(&ids(&["c"]), NACK_NOW).await.unwrap();
    let st = src.stats();
    assert_eq!(st.acked - before.acked, 2);
    assert_eq!(st.nacked - before.nacked, 1);
    assert_eq!(st.unknown_settles - before.unknown_settles, 3);
    assert_eq!(st.settle_errors, before.settle_errors);

    // Partial: chunks of one id; the second chunk fails, the others are
    // still sent.
    fake.chunk.store(1, Ordering::SeqCst);
    fake.ack_results.lock().unwrap().extend([
        Ok(()),
        Err(permanent(
            "subscription[fake] acknowledge HTTP 404: NOT_FOUND (code 5)",
        )),
        Ok(()),
    ]);
    let e = src
        .ack(&ids(&["d", "e", "f"]), AckDisposition::Ack)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("NOT_FOUND"), "{e}");
    let acks = fake.acks();
    assert_eq!(
        acks[acks.len() - 3..],
        [ids(&["d"]), ids(&["e"]), ids(&["f"])],
        "every chunk is sent"
    );
    let st2 = src.stats();
    assert_eq!(st2.acked - st.acked, 2);
    assert_eq!(st2.settle_errors - st.settle_errors, 1);
    assert_eq!(st2.unknown_settles - st.unknown_settles, 3);
    *fake.modack_fail_secs.lock().unwrap() = Some(0);
    assert!(src.ack(&ids(&["g"]), NACK_NOW).await.is_err());
    let st3 = src.stats();
    assert_eq!(
        (
            st3.settle_errors - st2.settle_errors,
            st3.nacked - st2.nacked
        ),
        (1, 0)
    );
}

/// Codex review round 4 P2-1: `run_verb` leaves the deadline to the
/// transport (whose classification of a timeout wins) and only backstops a
/// transport that ignores it, `VERB_BACKSTOP_GRACE` later, conservatively
/// as `ambiguous`.
#[tokio::test(start_paused = true)]
async fn run_verb_backstops_a_transport_ignoring_its_deadline() {
    struct Hanging;
    #[async_trait]
    impl PullTransport for Hanging {
        fn source_name(&self) -> &'static str {
            "fake"
        }
        async fn pull(&self, _: u32, _: u64, _: Duration) -> Result<Vec<Received>, TransportError> {
            std::future::pending().await
        }
        async fn acknowledge(&self, _: &[String], _: Duration) -> Result<(), TransportError> {
            std::future::pending().await
        }
        async fn modify_ack_deadline(
            &self,
            _: &[String],
            _: u32,
            _: Duration,
        ) -> Result<(), TransportError> {
            std::future::pending().await
        }
        fn chunk_ack_ids(&self, ids: &[String]) -> Vec<Vec<String>> {
            vec![ids.to_vec()]
        }
    }
    for verb in [driver::Verb::Ack, driver::Verb::Modack(60)] {
        let t0 = Instant::now();
        let e = driver::run_verb(&Hanging, verb, &ids(&["a"]), s(10))
            .await
            .unwrap_err();
        assert_eq!(t0.elapsed(), s(10) + driver::VERB_BACKSTOP_GRACE);
        assert_eq!(e.class, ErrorClass::Timeout);
        assert!(e.ambiguous, "stage unknown: {e:?}");
    }

    // A transport honouring its deadline decides the classification: a
    // pre-send (non-ambiguous) timeout at the deadline stays non-ambiguous.
    let fake = Fake::new();
    fake.delay_modacks(&[10_000]);
    fake.modack_results
        .lock()
        .unwrap()
        .push_back(Err(TransportError::timeout(
            "subscription[fake] credentials",
        )
        .with_ambiguous(false)));
    let t0 = Instant::now();
    let e = driver::run_verb(&FakeT(fake), driver::Verb::Modack(60), &ids(&["a"]), s(10))
        .await
        .unwrap_err();
    assert_eq!(t0.elapsed(), s(10));
    assert!(!e.ambiguous, "{e:?}");
}

// ---------------------------------------------------------------------------
// Codex review round 5 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// P2-3: a multi-chunk settle has one absolute deadline for the whole batch
/// (not one per chunk).  Chunks still unsent when it passes fail without
/// being sent — definitively, so they leave no fence — while sent chunks
/// that timed out are fenced; the driver is free again right after.
#[tokio::test(start_paused = true)]
async fn multi_chunk_settle_has_one_batch_deadline() {
    let fake = Fake::new();
    fake.chunk.store(1, Ordering::SeqCst);
    let mut cfg = PersistentConfig::default();
    cfg.receipt_modack = false;
    let names: Vec<String> = (0..8).map(|i| format!("m{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    fake.script(0, Ok(msgs(&refs)));
    let (h, shared) = start_shared(&fake, cfg);
    settle_for(1).await;
    assert_eq!(
        h.poll(&opts(10, 0, AckMode::Defer)).await.unwrap().count(),
        8
    );

    // Every request stalls past the 10 s settle deadline.
    fake.delay_modacks(&[60_000; 8]);
    let t0 = Instant::now();
    let r = h.ack(&names, nack_secs(30)).await;
    assert!(r.is_err(), "{r:?}");
    assert_eq!(t0.elapsed(), s(10), "one deadline for the whole batch");
    fake.modack_delays.lock().unwrap().clear();

    let sent: Vec<String> = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, secs)| *secs == 30)
        .flat_map(|(_, ids, _)| ids)
        .collect();
    assert_eq!(sent.len(), driver::SETTLE_CHUNK_CONCURRENCY, "{sent:?}");
    {
        let core = shared.core();
        assert_eq!(
            core.leases.fence_len(),
            sent.len(),
            "only sent chunks fenced"
        );
        for id in &names {
            assert!(!core.leases.op_in_flight(id), "{id} still in flight");
        }
    }
    assert_eq!(h.stats().settle_errors, 8);

    // The driver is not occupied by the unsent chunks.
    let t1 = Instant::now();
    h.ack(&ids(&["other"]), AckDisposition::Ack).await.unwrap();
    assert!(t1.elapsed() < s(1), "{:?}", t1.elapsed());

    // Unsent ids nack cleanly; sent ones are reported unconfirmed.
    let unsent: Vec<String> = names
        .iter()
        .filter(|n| !sent.contains(n))
        .cloned()
        .collect();
    assert_eq!(unsent.len(), 8 - driver::SETTLE_CHUNK_CONCURRENCY);
    h.ack(&unsent, AckDisposition::Nack { delay_ms: None })
        .await
        .unwrap();
    assert!(h
        .ack(&sent[..1], AckDisposition::Nack { delay_ms: None })
        .await
        .is_err());
}

/// P2-3: each chunk is applied as it completes: a caller whose chunk is
/// confirmed is answered at once, not after a stalled chunk of another
/// caller in the same batch.
#[tokio::test(start_paused = true)]
async fn settle_callers_are_answered_as_their_chunks_complete() {
    let fake = Fake::new();
    fake.chunk.store(1, Ordering::SeqCst);
    let (h, _shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    // p is in flight (200 ms) while a and b queue into the next batch, in
    // which a stalls past the deadline and b is answered immediately.
    fake.delay_modacks(&[200, 60_000, 0]);
    let nack = |id: &'static str| {
        let h = h.clone();
        tokio::spawn(async move {
            let r = h
                .ack(&ids(&[id]), AckDisposition::Nack { delay_ms: None })
                .await;
            (r.is_ok(), Instant::now())
        })
    };
    let t0 = Instant::now();
    let p = nack("p");
    settle_for(10).await;
    let a = nack("a");
    let b = nack("b");
    let (p_ok, _) = p.await.unwrap();
    let (b_ok, b_at) = b.await.unwrap();
    let (a_ok, a_at) = a.await.unwrap();
    assert!(p_ok && b_ok && !a_ok);
    assert!(
        b_at - t0 <= ms(250),
        "b answered with its chunk: {:?}",
        b_at - t0
    );
    assert!(a_at - t0 >= s(10), "{:?}", a_at - t0);
}

/// P2-2: under sustained settle traffic on a multi-threaded runtime,
/// shutdown admits a bounded snapshot of already-sent commands (the driver
/// queue never exceeds twice `SETTLE_QUEUE_MAX`) and the driver itself
/// completes within the shutdown deadline, in both modes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_admits_a_bounded_snapshot_under_sustained_settles() {
    for mode in [ShutdownMode::NackBuffered, ShutdownMode::Drain] {
        let fake = Fake::new();
        *fake.ack_delay.lock().unwrap() = ms(50);
        let (h, shared) = start_shared(&fake, PersistentConfig::default());
        let stop = Arc::new(AtomicBool::new(false));
        let producers: Vec<_> = (0..driver::SETTLE_QUEUE_MAX * 3)
            .map(|i| {
                let h = h.clone();
                let stop = stop.clone();
                tokio::spawn(async move {
                    let mut n = 0u64;
                    while !stop.load(Ordering::SeqCst) {
                        let _ = h.ack(&[format!("p{i}-{n}")], AckDisposition::Ack).await;
                        n += 1;
                    }
                })
            })
            .collect();
        tokio::time::sleep(ms(300)).await;
        let within = s(2);
        let t0 = std::time::Instant::now();
        let r = h.shutdown(mode, within).await;
        let took = t0.elapsed();
        assert!(
            shared.core().finished,
            "{mode:?}: the driver completed: {r:?}"
        );
        assert!(took < within + s(1), "{mode:?}: {took:?}");
        stop.store(true, Ordering::SeqCst);
        for p in producers {
            p.await.unwrap();
        }
        let peak = shared.core().settle_backlog_peak;
        assert!(
            peak <= 2 * driver::SETTLE_QUEUE_MAX,
            "{mode:?}: queue peak {peak}"
        );
    }
}

/// P3-1: a janitor sleeping for a long fence re-arms when a fence that
/// ends earlier is added after the driver exited, and prunes it on time.
#[tokio::test(start_paused = true)]
async fn janitor_rearms_for_an_earlier_fence() {
    let fake = Fake::with_idle(s(1));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    assert!(shared.core().finished);
    let now = Instant::now();
    shared
        .core()
        .leases
        .fence_ambiguous(&ids(&["long"]), now, 600);
    ensure_janitor(&shared);
    settle_for(1).await;
    let now = Instant::now();
    shared
        .core()
        .leases
        .fence_ambiguous(&ids(&["short"]), now, 10);
    ensure_janitor(&shared);
    // 10 s + 11 s (settle_timeout + backstop grace) + 5 s margin.
    tokio::time::advance(s(27)).await;
    settle_for(1).await;
    assert_eq!(
        shared.core().leases.fence_len(),
        1,
        "the earlier fence was pruned on time"
    );
    tokio::time::advance(s(700)).await;
    settle_for(1).await;
    assert_eq!(shared.core().leases.fence_len(), 0);
    assert!(!shared.janitor.load(Ordering::Acquire));
}

/// Codex review round 6 P1-1: a delayed nack accepted by the driver (queued
/// behind an in-flight settle) keeps its place against a later nack-zero of
/// the same id across the shutdown transition — whether the driver still
/// sends it (flush in time), or hands it back at teardown and its caller
/// sends it directly, and whether the later nack goes direct (channel
/// closed, `NackBuffered`) or is queued too (`Drain`).  The server sees the
/// `modifyAckDeadline(600)` resolve before the nack-zero is sent, so no
/// positive request can land after a nack-zero reported as clean success.
#[tokio::test(start_paused = true)]
async fn shutdown_keeps_per_id_order_of_a_queued_delayed_nack_and_a_later_nack() {
    for (mode, within) in [
        (ShutdownMode::NackBuffered, s(10)),
        (ShutdownMode::NackBuffered, s(1)),
        (ShutdownMode::Drain, s(1)),
    ] {
        let fake = Fake::with_idle(ms(50));
        fake.script(0, Ok(msgs(&["a", "b"])));
        let (h, shared) = start_shared(&fake, PersistentConfig::default());
        settle_for(1).await;
        assert_eq!(
            h.poll(&opts(2, 0, AckMode::Defer))
                .await
                .unwrap()
                .messages
                .len(),
            2
        );
        // A slow ack keeps a settle batch in flight; the delayed nack is
        // queued behind it.
        *fake.ack_delay.lock().unwrap() = s(2);
        let slow_ack = {
            let h = h.clone();
            tokio::spawn(async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await })
        };
        settle_for(10).await;
        let delayed = {
            let h = h.clone();
            tokio::spawn(async move { h.ack(&ids(&["a"]), nack_secs(600)).await })
        };
        settle_for(10).await;
        let stop = {
            let h = h.clone();
            tokio::spawn(async move { h.shutdown(mode, within).await })
        };
        settle_for(100).await;
        if mode == ShutdownMode::NackBuffered {
            assert!(h.cmd.is_closed(), "{mode:?}: the later nack goes direct");
        }
        let later = h.ack(&ids(&["a"]), NACK_NOW).await;
        let delayed = delayed.await.unwrap();
        let _ = slow_ack.await.unwrap();
        let _ = stop.await.unwrap();
        let ev = fake.modack_events("a");
        let user: Vec<(bool, u32)> = ev
            .iter()
            .filter(|(_, _, secs)| *secs != 60)
            .map(|(_, d, secs)| (*d, *secs))
            .collect();
        assert_eq!(
            user,
            vec![(false, 600), (true, 600), (false, 0), (true, 0)],
            "{mode:?} {within:?}: the delayed nack resolves before the nack-zero is sent: {ev:?}"
        );
        // Both were definitive: each caller's success is truthful.
        assert!(delayed.is_ok(), "{mode:?} {within:?}: {delayed:?}");
        assert!(later.is_ok(), "{mode:?} {within:?}: {later:?}");
        assert_eq!(shared.core().leases.inflight_len(), 0, "{mode:?}");
    }
}

/// Codex review round 6 P1-1: driver teardown leaves direct callers'
/// coordinator entries alone — a direct nack in flight when the driver
/// exits still blocks a later nack of the id until it resolves.
#[tokio::test(start_paused = true)]
async fn teardown_does_not_clear_a_direct_callers_ticket() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    // Keep the driver flushing (a slow ack in flight) while the channel is
    // closed, then let it tear down at the deadline.
    *fake.ack_delay.lock().unwrap() = s(5);
    let slow_ack = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let stop = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(1)).await })
    };
    settle_for(100).await;
    assert!(h.cmd.is_closed());
    fake.delay_modacks(&[3_000]);
    let direct = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["x"]), nack_secs(600)).await })
    };
    settle_for(10).await;
    let r = stop.await.unwrap();
    assert!(r.timed_out);
    assert!(shared.core().finished);
    assert!(
        shared.core().leases.op_in_flight("x"),
        "the direct nack is still in flight after teardown"
    );
    let t = Instant::now();
    h.ack(&ids(&["x"]), NACK_NOW).await.unwrap();
    assert!(t.elapsed() >= ms(1_800), "{:?}", t.elapsed());
    direct.await.unwrap().unwrap();
    let _ = slow_ack.await.unwrap();
    let ev = fake.modack_events("x");
    let order: Vec<(bool, u32)> = ev.iter().map(|(_, d, secs)| (*d, *secs)).collect();
    assert_eq!(
        order,
        vec![(false, 600), (true, 600), (false, 0), (true, 0)],
        "{ev:?}"
    );
}

/// Codex review round 6 P3-1: an extension's seconds are re-capped right
/// before it is sent, so time spent between scheduling and sending never
/// moves its deadline past `max_lease`.
#[test]
fn extension_seconds_are_recapped_at_send_time() {
    use super::lease::LeaseTable;
    let mut cfg = PersistentConfig::default();
    cfg.max_lease = s(20);
    cfg.lease_extension = s(60);
    cfg.settle_timeout = s(1);
    let (cfg, _) = cfg.validated();
    let p = cfg.lease_params();
    let mut t = LeaseTable::new(p);
    let t0 = Instant::now();
    t.insert("a", 1, t0);
    t.insert("b", 1, t0 + s(5));
    // max_lease 20 s - (1 s timeout + 1 s backstop) = 18 s after receipt.
    let limit = t.ext_limit_of(&ids(&["a", "b"])).unwrap();
    assert_eq!(limit, t0 + s(18));
    assert_eq!(driver::send_secs(60, Some(limit), t0), 18);
    // Scheduled at t0 with 18 s, sent 1.5 s later: 16 s, never 18.
    assert_eq!(driver::send_secs(18, Some(limit), t0 + ms(1_500)), 16);
    assert_eq!(driver::send_secs(18, Some(limit), t0 + s(18)), 0);
    assert_eq!(driver::send_secs(18, None, t0 + s(30)), 18);
}

/// Codex review round 6 P3-2: clearing the last fence (a confirmed ack)
/// wakes the janitor, which exits at once instead of sleeping until the
/// former fence end.
#[tokio::test(start_paused = true)]
async fn clearing_the_last_fence_stops_the_janitor() {
    let fake = Fake::with_idle(s(1));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.shutdown(ShutdownMode::NackBuffered, s(5)).await;
    let now = Instant::now();
    shared.core().leases.fence_ambiguous(&ids(&["f"]), now, 600);
    ensure_janitor(&shared);
    settle_for(1).await;
    assert!(shared.janitor.load(Ordering::Acquire));
    assert!(shared.core().leases.next_fence_end().is_some());
    h.ack(&ids(&["f"]), AckDisposition::Ack).await.unwrap();
    assert_eq!(shared.core().leases.fence_len(), 0);
    assert_eq!(shared.core().leases.next_fence_end(), None, "hint follows");
    // Real time does not matter: the janitor is woken, not timed out.
    tokio::task::yield_now().await;
    settle_for(1).await;
    assert!(
        !shared.janitor.load(Ordering::Acquire),
        "the janitor exited with no fence left"
    );
}

/// Codex review round 6 P3-3: direct settles made while a default
/// (`NackBuffered`) shutdown is still flushing count in its report.
#[tokio::test(start_paused = true)]
async fn direct_settles_during_shutdown_count_in_the_report() {
    let fake = Fake::with_idle(ms(50));
    fake.script(0, Ok(msgs(&["a"])));
    let (h, _shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    *fake.ack_delay.lock().unwrap() = s(2);
    let slow_ack = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let stop = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(10)).await })
    };
    settle_for(100).await;
    assert!(h.cmd.is_closed());
    h.ack(&ids(&["c"]), NACK_NOW).await.unwrap();
    *fake.modack_fail_secs.lock().unwrap() = Some(30);
    assert!(h.ack(&ids(&["d"]), nack_secs(30)).await.is_err());
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(
        (r.acks_flushed, r.settle_errors),
        (2, 1),
        "the driver's ack and the direct nacks: {r:?}"
    );
}

// ---------------------------------------------------------------------------
// Codex review round 7 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// Codex review round 7 P2-1: a direct delayed nack (and a direct ack) of a
/// *buffered* message, made while a `NackBuffered` shutdown is still
/// flushing (the settle channel is closed), is registered like a queued
/// settle: once confirmed, the message leaves the buffer, so the
/// shutdown's buffer release never sends a `modifyAckDeadline 0` that
/// would cancel the confirmed 600 s delay (or nack an acked message).
#[tokio::test(start_paused = true)]
async fn direct_settle_of_a_buffered_message_during_shutdown_is_not_released_again() {
    let fake = Fake::with_idle(ms(50));
    fake.script(0, Ok(msgs(&["a", "b", "c", "d"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    // `a` is handed out; `b`, `c` and `d` stay buffered.
    let got = h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(got.messages.len(), 1);
    assert!(shared.core().leases.is_buffered("b"));
    assert!(shared.core().leases.is_buffered("c"));
    // A slow ack keeps the shutdown's flush going after the channel closed.
    *fake.ack_delay.lock().unwrap() = s(2);
    let slow_ack = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let stop = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(10)).await })
    };
    settle_for(100).await;
    assert!(h.cmd.is_closed(), "the settles below go direct");
    assert!(
        !shared.core().finished,
        "the driver still tracks the buffer"
    );
    // A direct delayed nack of a known buffered id completes before the
    // shutdown reaches its buffer release.
    h.ack(&ids(&["b"]), nack_secs(600)).await.unwrap();
    assert!(!shared.core().leases.contains("b"), "settled, not tracked");
    assert!(
        shared.core().buffer.iter().all(|e| e.ack_id != "b"),
        "left the buffer"
    );
    // A direct ack of another buffered id, likewise (its ack is quick:
    // only the in-flight one was slow).
    *fake.ack_delay.lock().unwrap() = Duration::ZERO;
    h.ack(&ids(&["c"]), AckDisposition::Ack).await.unwrap();
    assert!(!shared.core().leases.contains("c"));
    assert!(shared.core().buffer.iter().all(|e| e.ack_id != "c"));
    assert!(!shared.core().finished, "still before the buffer release");
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!r.timed_out, "{r:?}");
    for id in ["b", "c"] {
        let zero: Vec<_> = fake
            .modack_events(id)
            .into_iter()
            .filter(|(_, _, secs)| *secs == 0)
            .collect();
        assert!(
            zero.is_empty(),
            "{id}: no later modifyAckDeadline 0: {zero:?}"
        );
    }
    let b: Vec<u32> = fake
        .modack_events("b")
        .into_iter()
        .filter(|(_, done, secs)| !*done && *secs != 10 && *secs != 60)
        .map(|(_, _, secs)| secs)
        .collect();
    assert_eq!(b, vec![600], "only the user's delayed nack");
    // Only `d` is still buffered and released by the shutdown.
    let d_zero = fake
        .modack_events("d")
        .into_iter()
        .filter(|(_, done, secs)| !*done && *secs == 0)
        .count();
    assert_eq!(d_zero, 1);
    assert_eq!(r.nacked_buffered, 1, "{r:?}");
    assert_eq!(r.nack_errors, 0, "{r:?}");
    assert_eq!(
        (r.acks_flushed, r.settle_errors),
        (3, 0),
        "the driver's ack and both direct settles: {r:?}"
    );
    let st = h.stats();
    assert_eq!(
        (st.acked, st.nacked, st.unknown_settles),
        (2, 1, 0),
        "{st:?}"
    );
    assert_eq!(shared.core().leases.inflight_len(), 0);
}

/// Codex review round 7 P2-1: a direct settle of a buffered message that
/// fails during shutdown resolves its registration as the driver would: a
/// failed ack restores the buffered lease (still released by the
/// shutdown), and a cancelled direct caller never leaves the lease stuck
/// in `Settling`.
#[tokio::test(start_paused = true)]
async fn failed_or_cancelled_direct_settle_during_shutdown_restores_the_buffered_message() {
    let fake = Fake::with_idle(ms(50));
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let (h, shared) = start_shared(&fake, PersistentConfig::default());
    settle_for(1).await;
    h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    *fake.ack_delay.lock().unwrap() = s(2);
    let slow_ack = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let stop = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(10)).await })
    };
    settle_for(100).await;
    assert!(h.cmd.is_closed());
    // A definitive ack failure: `b` is buffered again, in place.
    *fake.ack_delay.lock().unwrap() = Duration::ZERO;
    fake.ack_results
        .lock()
        .unwrap()
        .push_back(Err(unavailable()));
    assert!(h.ack(&ids(&["b"]), AckDisposition::Ack).await.is_err());
    assert!(shared.core().leases.is_buffered("b"));
    assert!(shared.core().buffer.iter().any(|e| e.ack_id == "b"));
    // A direct ack of `c` whose caller is cancelled mid-request.
    *fake.ack_delay.lock().unwrap() = s(1);
    let cancelled = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["c"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    assert!(shared.core().leases.is_settling("c"));
    cancelled.abort();
    let _ = cancelled.await;
    assert!(
        shared.core().leases.is_buffered("c"),
        "a cancelled ack restores the buffered lease"
    );
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    // Both are still buffered: the shutdown releases them.
    for id in ["b", "c"] {
        let zero = fake
            .modack_events(id)
            .into_iter()
            .filter(|(_, done, secs)| !*done && *secs == 0)
            .count();
        assert_eq!(zero, 1, "{id}");
    }
    assert_eq!(r.nacked_buffered, 2, "{r:?}");
    assert!(shared.core().leases.is_empty());
}

/// Codex review round 7 P3-1: the report's settle counts are read under
/// the lock that publishes it, so every direct settle confirmed before the
/// report was published is counted (multi-thread runtime: callers keep
/// settling while the driver shuts down).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn report_counts_every_direct_settle_confirmed_before_publication() {
    for _ in 0..5 {
        let fake = Fake::with_idle(ms(20));
        let (h, shared) = start_shared(&fake, PersistentConfig::default());
        tokio::time::sleep(ms(5)).await;
        let stop = {
            let h = h.clone();
            tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(5)).await })
        };
        while !h.cmd.is_closed() {
            tokio::time::sleep(ms(1)).await;
        }
        let rx = shared.report.subscribe();
        let mut tasks = Vec::new();
        for i in 0..4 {
            let h = h.clone();
            let rx = rx.clone();
            tasks.push(tokio::spawn(async move {
                // (confirmed, confirmed while the report was unpublished)
                let (mut ok, mut before) = (0u64, 0u64);
                for j in 0..400 {
                    let id = format!("u-{i}-{j}");
                    let r = h.ack(&[id], NACK_NOW).await;
                    let published = rx.borrow().is_some();
                    if r.is_ok() {
                        ok += 1;
                        if !published {
                            before += 1;
                        }
                    }
                    if published {
                        break;
                    }
                }
                (ok, before)
            }));
        }
        let r = stop.await.unwrap();
        let (mut ok, mut before) = (0, 0);
        for t in tasks {
            let (o, b) = t.await.unwrap();
            ok += o;
            before += b;
        }
        assert!(
            r.acks_flushed >= before,
            "every settle confirmed before publication is counted: {} < {before}",
            r.acks_flushed
        );
        assert!(r.acks_flushed <= ok, "{} > {ok}", r.acks_flushed);
        assert_eq!(r.settle_errors, 0, "{r:?}");
    }
}

/// Codex review round 7 P3-3: an unexpectedly dropped driver (panic or
/// aborted task) that abandons an in-flight positive lease request fences
/// its id and starts the janitor, even with no orphaned ticket.
#[tokio::test(start_paused = true)]
async fn unexpected_driver_drop_starts_the_janitor_for_abandoned_fences() {
    let fake = Fake::with_idle(ms(50));
    let (cfg, _) = PersistentConfig::default().validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let (_tx, rx) = tokio::sync::mpsc::channel(driver::SETTLE_QUEUE_MAX);
    let driver = Driver::new(Arc::new(FakeT(fake.clone())), shared.clone(), cfg, rx);
    {
        let mut core = shared.core();
        core.leases.insert("x", 1, Instant::now());
        core.leases.begin_extension(&ids(&["x"]), 60);
    }
    assert!(!shared.janitor.load(Ordering::Acquire));
    drop(driver);
    assert!(shared.core().finished);
    assert!(shared
        .core()
        .leases
        .fenced_until("x", Instant::now())
        .is_some());
    assert!(
        shared.janitor.load(Ordering::Acquire),
        "the janitor prunes the abandoned request's fence"
    );
    assert_eq!(shared.core().leases.inflight_len(), 0);
}

// ---------------------------------------------------------------------------
// Codex review round 8 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// A `NackBuffered` shutdown kept flushing by a slow driver-owned ack of
/// `a` (2 s), with `b` and `c` buffered and the settle channel closed.
/// Returns the handle, its shared state and the spawned shutdown.
async fn shutdown_flushing_with_buffered(
    fake: &Arc<Fake>,
    within: Duration,
) -> (
    Arc<PersistentHandle<FakeT>>,
    Arc<Shared>,
    tokio::task::JoinHandle<Result<AckReport, ToolError>>,
    tokio::task::JoinHandle<ShutdownReport>,
) {
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let (h, shared) = start_shared(fake, PersistentConfig::default());
    settle_for(1).await;
    let got = h.poll(&opts(1, 0, AckMode::Defer)).await.unwrap();
    assert_eq!(got.messages.len(), 1);
    *fake.ack_delay.lock().unwrap() = s(2);
    let slow_ack = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["a"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let stop = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, within).await })
    };
    settle_for(100).await;
    assert!(h.cmd.is_closed(), "later settles go direct");
    assert!(!shared.core().finished);
    (h, shared, slow_ack, stop)
}

fn zero_modacks(fake: &Fake, id: &str) -> usize {
    fake.modack_events(id)
        .into_iter()
        .filter(|(_, done, secs)| !*done && *secs == 0)
        .count()
}

/// Codex review round 8 P2-1: a direct ack of a buffered message whose
/// request fails only after the driver-owned flush work finished.  The
/// shutdown waits for the registered direct settle before releasing the
/// buffer, so the failed ack restores the entry in time and the message is
/// released with the rest — not dropped from the buffer while `Settling`
/// and left hidden under its lease.
#[tokio::test(start_paused = true)]
async fn direct_ack_failing_after_the_driver_flush_is_released_by_the_shutdown() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(10)).await;
    // `b`'s direct ack outlasts the driver's ack of `a` (2 s), then fails.
    *fake.ack_delay.lock().unwrap() = s(4);
    {
        let mut res = fake.ack_results.lock().unwrap();
        res.push_back(Ok(())); // the driver's ack of `a`
        res.push_back(Err(unavailable())); // the direct ack of `b`
    }
    let direct = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    assert!(shared.core().leases.is_settling("b"));
    slow_ack.await.unwrap().unwrap();
    // The driver-owned work is done; the shutdown still waits for `b`.
    settle_for(100).await;
    assert!(!stop.is_finished(), "waits for the registered direct ack");
    assert_eq!(zero_modacks(&fake, "c"), 0, "no release before it ends");
    assert!(direct.await.unwrap().is_err());
    let r = stop.await.unwrap();
    assert!(!r.timed_out, "{r:?}");
    for id in ["b", "c"] {
        assert_eq!(zero_modacks(&fake, id), 1, "{id} released once");
    }
    assert_eq!(r.nacked_buffered, 2, "{r:?}");
    assert_eq!(r.left_to_direct_settles, 0, "{r:?}");
    assert_eq!(r.nack_errors, 0, "{r:?}");
    let core = shared.core();
    assert!(core.leases.is_empty());
    assert!(core.handoff.is_empty());
    assert_eq!(core.direct_open, 0);
    assert_eq!(core.leases.inflight_len(), 0);
}

/// Codex review round 8 P2-1: a direct ack of a buffered message still
/// pending when the shutdown deadline is hit.  The release leaves it to
/// that ack and reports it (`left_to_direct_settles`, `timed_out`); its
/// lease outlives the driver, and when the ack later fails the direct path
/// releases the message (`modifyAckDeadline 0`) instead of leaving it
/// hidden under its current lease.
#[tokio::test(start_paused = true)]
async fn direct_ack_pending_past_the_deadline_is_released_when_it_fails() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(3)).await;
    *fake.ack_delay.lock().unwrap() = s(5);
    {
        let mut res = fake.ack_results.lock().unwrap();
        res.push_back(Ok(()));
        res.push_back(Err(unavailable()));
    }
    let direct = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(r.timed_out, "{r:?}");
    assert_eq!(r.left_to_direct_settles, 1, "`b` reported: {r:?}");
    assert_eq!(r.unsettled_released, 0, "{r:?}");
    {
        let core = shared.core();
        assert!(core.finished);
        assert!(core.handoff.contains("b"));
        assert!(core.leases.is_settling("b"), "kept for its pending ack");
    }
    assert_eq!(zero_modacks(&fake, "b"), 0, "not released under the ack");
    // The ack fails after the shutdown: `b` is released from the direct
    // path.
    assert!(direct.await.unwrap().is_err());
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "b"), 1, "released after the failed ack");
    let core = shared.core();
    assert!(core.handoff.is_empty());
    assert!(!core.leases.contains("b"));
    assert_eq!(core.leases.inflight_len(), 0, "its ticket ended");
    assert_eq!(core.stats.releases_unconfirmed, 0, "{:?}", core.stats);
}

/// Codex review round 8 P2-1: the hand-off releases only after a failed
/// ack — a handed-off message whose direct ack succeeds after the
/// deadline is settled, never nacked.
#[tokio::test(start_paused = true)]
async fn handed_off_direct_ack_that_succeeds_is_not_released() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(3)).await;
    *fake.ack_delay.lock().unwrap() = s(5);
    let direct = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(r.timed_out, "{r:?}");
    assert_eq!(r.left_to_direct_settles, 1, "{r:?}");
    direct.await.unwrap().unwrap();
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "b"), 0, "acked, never nacked");
    let core = shared.core();
    assert!(core.handoff.is_empty());
    assert!(core.leases.is_empty());
    assert_eq!(core.leases.inflight_len(), 0);
}

// ---------------------------------------------------------------------------
// Codex review round 9 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// A `NackBuffered` shutdown (3 s) while the driver holds an ack of the
/// buffered `b` (accepted before the channel closed) whose request stalls
/// for 5 s: still pending at the deadline.  `a` and `c` stay buffered.
/// Returns the handle, its shared state, the ack caller and the shutdown.
async fn driver_ack_of_buffered_pending_at_the_deadline(
    fake: &Arc<Fake>,
) -> (
    Arc<PersistentHandle<FakeT>>,
    Arc<Shared>,
    tokio::task::JoinHandle<Result<AckReport, ToolError>>,
    tokio::task::JoinHandle<ShutdownReport>,
) {
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let (h, shared) = start_shared(fake, PersistentConfig::default());
    settle_for(1).await;
    *fake.ack_delay.lock().unwrap() = s(5);
    let ack = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    {
        let core = shared.core();
        assert!(core.leases.is_settling("b"), "accepted by the driver");
        assert!(!core.direct_owner("b"), "owned by the driver, not a guard");
    }
    assert!(!h.cmd.is_closed());
    let stop = {
        let h = h.clone();
        tokio::spawn(async move { h.shutdown(ShutdownMode::NackBuffered, s(3)).await })
    };
    (h, shared, ack, stop)
}

/// After a hand-off resolved: nothing is left in the local maps.
fn assert_handoff_cleaned(shared: &Shared) {
    let core = shared.core();
    assert!(core.handoff.is_empty(), "hand-off ended");
    assert!(core.direct_owned.is_empty(), "no guard left");
    assert!(core.leases.is_empty(), "no lease retained");
    assert_eq!(core.leases.inflight_len(), 0, "every ticket ended");
}

/// The shutdown's report and state for `b` once it was handed off.
fn assert_driver_ack_handed_off(r: &ShutdownReport, fake: &Fake, shared: &Shared) {
    assert!(r.timed_out, "{r:?}");
    assert_eq!(r.left_to_direct_settles, 1, "`b` reported: {r:?}");
    // `a` and `c`: their release is cut by the deadline the ack used up.
    assert_eq!(r.nacked_buffered + r.nack_errors, 2, "{r:?}");
    assert_eq!(zero_modacks(fake, "b"), 0, "not released under its ack");
    let core = shared.core();
    assert!(core.finished);
}

/// Codex review round 9 P2-1: a buffered ack accepted by the driver and
/// still pending at the shutdown deadline is handed back to its caller
/// with its registration (`Reply::Fallback` + `Tracked`): when the direct
/// re-send succeeds, the message is settled — never nacked — and its
/// retained lease and hand-off entry are cleaned up.
#[tokio::test(start_paused = true)]
async fn driver_owned_ack_pending_at_the_deadline_that_succeeds_is_cleaned_up() {
    let fake = Fake::with_idle(ms(50));
    let (_h, shared, ack, stop) = driver_ack_of_buffered_pending_at_the_deadline(&fake).await;
    let r = stop.await.unwrap();
    assert_driver_ack_handed_off(&r, &fake, &shared);
    {
        let core = shared.core();
        assert!(core.handoff.contains("b"));
        assert!(core.direct_owner("b"), "transferred to its caller's guard");
        assert!(core.leases.is_settling("b"));
    }
    ack.await.unwrap().unwrap();
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "b"), 0, "acked, never nacked");
    assert_eq!(fake.acks().len(), 2, "abandoned, then re-sent directly");
    assert_handoff_cleaned(&shared);
    assert_eq!(shared.core().stats.releases_unconfirmed, 0);
}

/// Codex review round 9 P2-1: as above, but the direct re-send fails: the
/// message is released (`modifyAckDeadline 0`) instead of staying hidden
/// under its lease, and the local state is cleaned up.
#[tokio::test(start_paused = true)]
async fn driver_owned_ack_pending_at_the_deadline_that_fails_is_released() {
    let fake = Fake::with_idle(ms(50));
    // The driver's (abandoned) request never reaches its result.
    fake.ack_results
        .lock()
        .unwrap()
        .push_back(Err(unavailable()));
    let (_h, shared, ack, stop) = driver_ack_of_buffered_pending_at_the_deadline(&fake).await;
    let r = stop.await.unwrap();
    assert_driver_ack_handed_off(&r, &fake, &shared);
    assert!(ack.await.unwrap().is_err());
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "b"), 1, "released after the failed ack");
    assert_handoff_cleaned(&shared);
    assert_eq!(shared.core().stats.releases_unconfirmed, 0);
}

/// Codex review round 9 P2-1: the caller of such an ack is cancelled —
/// during its direct re-send (after the report), or before the teardown
/// (its reply can no longer be delivered).  Either way the guard resolves
/// the ack as failed and releases the message; nothing is left behind.
#[tokio::test(start_paused = true)]
async fn driver_owned_ack_pending_at_the_deadline_whose_caller_is_cancelled_is_released() {
    // Cancelled during the direct re-send.
    let fake = Fake::with_idle(ms(50));
    let (_h, shared, ack, stop) = driver_ack_of_buffered_pending_at_the_deadline(&fake).await;
    let r = stop.await.unwrap();
    assert_driver_ack_handed_off(&r, &fake, &shared);
    settle_for(10).await;
    assert_eq!(fake.acks().len(), 2, "the re-send is in flight");
    ack.abort();
    let _ = ack.await;
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "b"), 1, "released after cancellation");
    assert_handoff_cleaned(&shared);
    assert_eq!(shared.core().stats.releases_unconfirmed, 0);

    // Cancelled before the teardown hands it back.
    let fake = Fake::with_idle(ms(50));
    let (_h, shared, ack, stop) = driver_ack_of_buffered_pending_at_the_deadline(&fake).await;
    settle_for(1000).await;
    ack.abort();
    let _ = ack.await;
    let r = stop.await.unwrap();
    assert!(r.timed_out, "{r:?}");
    assert_eq!(r.left_to_direct_settles, 1, "{r:?}");
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "b"), 1, "released by the dropped guard");
    assert_eq!(fake.acks().len(), 1, "never re-sent");
    assert_handoff_cleaned(&shared);
    assert_eq!(shared.core().stats.releases_unconfirmed, 0);
}

/// Codex review round 9 P3-1: a handed-off direct ack whose future is
/// dropped after the release snapshot on a thread outside any runtime
/// (while the source's runtime is still live) still releases the message:
/// the release is spawned on the stored runtime handle, not counted as
/// unconfirmed.
#[tokio::test(start_paused = true)]
async fn handed_off_direct_ack_dropped_outside_the_runtime_is_released() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(3)).await;
    *fake.ack_delay.lock().unwrap() = s(5);
    let mut direct: std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<AckReport, ToolError>> + Send>,
    > = Box::pin({
        let h = h.clone();
        async move { h.ack(&ids(&["b"]), AckDisposition::Ack).await }
    });
    tokio::select! {
        _ = &mut direct => panic!("the direct ack is still pending"),
        () = settle_for(10) => {}
    }
    assert!(shared.core().direct_owner("b"));
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert_eq!(r.left_to_direct_settles, 1, "{r:?}");
    assert!(shared.core().handoff.contains("b"));
    // Post-snapshot cancellation, outside an entered runtime.
    std::thread::spawn(move || drop(direct)).join().unwrap();
    settle_for(100).await;
    assert_eq!(
        zero_modacks(&fake, "b"),
        1,
        "released on the source runtime"
    );
    let core = shared.core();
    assert_eq!(core.stats.releases_unconfirmed, 0, "{:?}", core.stats);
    assert!(core.handoff.is_empty());
    assert!(core.direct_owned.is_empty());
    assert!(!core.leases.contains("b"));
    assert_eq!(core.leases.inflight_len(), 0);
}

// ---------------------------------------------------------------------------
// Codex review round 10 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// Codex review round 10 P2-1: a direct ack of a *foreign* id (not
/// outstanding on this handle) made while a `NackBuffered` shutdown is
/// still flushing driver-owned work is sent and counted, but never
/// registered, owned or waited for: it stalls near `settle_timeout`, yet
/// the shutdown releases the local buffered messages as soon as the
/// driver-owned work is done, well before its deadline.
#[tokio::test(start_paused = true)]
async fn foreign_direct_settle_during_shutdown_is_not_waited_for() {
    let fake = Fake::with_idle(ms(50));
    let t0 = Instant::now();
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(5)).await;
    // The foreign ack stalls for 9 s (within its 10 s settle timeout).
    *fake.ack_delay.lock().unwrap() = s(9);
    let foreign = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["foreign"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    {
        let core = shared.core();
        assert!(core.direct_owned.is_empty(), "a foreign id is never owned");
        assert_eq!(core.direct_open, 0, "nor counted as local work");
        assert!(!core.leases.contains("foreign"));
    }
    assert_eq!(fake.acks().last().unwrap(), &ids(&["foreign"]), "sent");
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!foreign.is_finished(), "the foreign ack is still stalled");
    assert!(t0.elapsed() < s(3), "not held up: {:?}", t0.elapsed());
    assert!(!r.timed_out, "{r:?}");
    for id in ["b", "c"] {
        assert_eq!(zero_modacks(&fake, id), 1, "{id} released in time");
    }
    assert_eq!(r.nacked_buffered, 2, "{r:?}");
    assert_eq!((r.nack_errors, r.left_to_direct_settles), (0, 0), "{r:?}");
    foreign.await.unwrap().unwrap();
    let core = shared.core();
    assert_eq!(core.stats.unknown_settles, 1, "{:?}", core.stats);
    assert!(core.direct_owned.is_empty());
    assert_eq!(core.direct_open, 0);
    assert!(core.leases.is_empty());
}

/// Codex review round 10 P2-1: a direct settle naming both a local and a
/// foreign id registers and owns only the local one.
#[tokio::test(start_paused = true)]
async fn mixed_direct_settle_registers_only_local_ids() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(10)).await;
    *fake.ack_delay.lock().unwrap() = s(1);
    let direct = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b", "foreign"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    {
        let core = shared.core();
        assert!(core.direct_owner("b"));
        assert!(!core.direct_owner("foreign"));
        assert_eq!(core.direct_owned.len(), 1);
        assert_eq!(core.direct_open, 1);
    }
    direct.await.unwrap().unwrap();
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(zero_modacks(&fake, "b"), 0, "acked, not released");
    assert_eq!(zero_modacks(&fake, "c"), 1);
    let core = shared.core();
    assert_eq!(core.stats.unknown_settles, 1, "{:?}", core.stats);
    assert!(core.direct_owned.is_empty());
}

/// Codex review round 10 P3-1: dropping the last reference to the source
/// wakes a janitor sleeping on a far fence, which exits at once.
#[tokio::test(start_paused = true)]
async fn dropping_the_source_stops_a_sleeping_janitor() {
    let (cfg, _) = PersistentConfig::default().validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    shared
        .core()
        .leases
        .fence_ambiguous(&ids(&["f"]), Instant::now(), 600);
    ensure_janitor(&shared);
    settle_for(1).await;
    assert!(shared.janitor.load(Ordering::Acquire), "janitor running");
    let wake = shared.janitor_wake.clone();
    assert_eq!(Arc::strong_count(&wake), 3, "shared, janitor, test");
    drop(shared);
    // Far less than the fence (~616 s): the janitor is woken, not timed out.
    settle_for(1).await;
    assert_eq!(Arc::strong_count(&wake), 1, "the janitor task exited");
}

/// Codex review round 10 P3-2: a driver dropped without reaching its own
/// shutdown (its task cancelled, e.g. by its runtime shutting down) drops
/// its buffered payloads and driver-owned leases; only a hand-off owned by
/// a live direct guard is kept.
#[tokio::test(start_paused = true)]
async fn unexpected_driver_drop_clears_buffer_and_driver_owned_leases() {
    let fake = Fake::with_idle(ms(50));
    let (cfg, _) = PersistentConfig::default().validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let t = Arc::new(FakeT(fake.clone()));
    let (_tx, cmd_rx) = tokio::sync::mpsc::channel(driver::SETTLE_QUEUE_MAX);
    let driver = Driver::new(t.clone(), shared.clone(), cfg.clone(), cmd_rx);
    let rel = releaser(
        &shared,
        &t,
        cfg.settle_timeout,
        tokio::runtime::Handle::current(),
    );
    let now = Instant::now();
    let guard = {
        let mut core = shared.core();
        for (id, b) in [("x", true), ("y", false), ("h", true), ("u", true)] {
            core.leases.insert(id, 100, now);
            if b {
                let r = rx(id, &format!("m-{id}"));
                core.buffer.push_back(Buffered {
                    ack_id: r.ack_id,
                    message: r.message,
                });
            }
        }
        core.leases.mark_handed_out(&ids(&["y"]));
        // `h`: handed off to a live direct ack; `u`: in the hand-off with
        // no owner (never resolved: must not be kept).
        core.leases.begin_settle(&ids(&["h", "u"]));
        core.handoff.extend(ids(&["h", "u"]));
        Tracked::new(shared.clone(), &mut core, ids(&["h"]), true, false, rel)
    };
    assert_eq!(shared.core().leases.outstanding().0, 4);
    drop(driver);
    {
        let core = shared.core();
        assert!(core.finished && core.shut_down);
        assert!(core.buffer.is_empty(), "no buffered payload retained");
        assert_eq!(core.leases.outstanding(), (1, 100), "only `h`");
        assert!(core.leases.contains("h"));
        assert_eq!(core.handoff, HashSet::from(["h".to_string()]));
    }
    // The guard ends (a failed ack): `h` is released and nothing is left.
    drop(guard);
    settle_for(100).await;
    assert_eq!(zero_modacks(&fake, "h"), 1);
    let core = shared.core();
    assert!(core.leases.is_empty());
    assert!(core.handoff.is_empty());
    assert!(core.direct_owned.is_empty());
}

/// Codex review round 10 P3-2: end to end — the driver's runtime is shut
/// down while a handle with buffered messages is retained elsewhere: the
/// buffer and lease gauges return to zero.
#[test]
fn driver_runtime_shutdown_clears_the_retained_handles_buffer() {
    let fake = Fake::with_idle(s(30));
    fake.script(0, Ok(msgs(&["a", "b", "c"])));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let src = rt.block_on(async {
        let src = start(&fake, PersistentConfig::default());
        settle_for(1).await;
        assert_eq!(src.stats().buffered_messages, 3);
        src
    });
    drop(rt);
    let st = src.stats();
    assert_eq!(st.buffered_messages, 0, "{st:?}");
    assert_eq!((st.outstanding_messages, st.outstanding_bytes), (0, 0));
    assert_eq!(src.health(), SourceHealth::ShutDown);
}

/// Codex review round 10 P3-3: a multi-chunk ack whose first chunks
/// completed (one confirmed, one failed) when the shutdown deadline cut
/// the rest is handed back with only its unresolved ids: those are re-sent
/// directly, the completed ones are not sent or counted again, and the
/// failed chunk's error is still reported.
#[tokio::test(start_paused = true)]
async fn partially_completed_multi_chunk_ack_resends_only_unresolved_ids() {
    let fake = Fake::with_idle(s(30));
    fake.chunk.store(1, Ordering::SeqCst);
    let mut cfg = PersistentConfig::default();
    cfg.receipt_modack = false;
    fake.script(0, Ok(msgs(&["a", "b", "c", "d"])));
    let (h, shared) = start_shared(&fake, cfg);
    settle_for(1).await;
    assert_eq!(
        h.poll(&opts(10, 0, AckMode::Defer)).await.unwrap().count(),
        4
    );
    // `a` and `b` complete at once (`b` fails); `c` and `d` stall.
    fake.ack_delays
        .lock()
        .unwrap()
        .extend([ms(0), ms(0), s(5), s(5)]);
    fake.ack_results
        .lock()
        .unwrap()
        .extend([Ok(()), Err(unavailable())]);
    let all = ids(&["a", "b", "c", "d"]);
    let ack = {
        let h = h.clone();
        let all = all.clone();
        tokio::spawn(async move { h.ack(&all, AckDisposition::Ack).await })
    };
    settle_for(10).await;
    let before = h.stats();
    assert_eq!((before.acked, before.settle_errors), (1, 1), "{before:?}");
    assert_eq!(fake.acks().len(), 4);
    let r = h.shutdown(ShutdownMode::NackBuffered, s(3)).await;
    assert!(r.timed_out, "{r:?}");
    let res = ack.await.unwrap();
    assert!(res.is_err(), "the failed chunk is reported: {res:?}");
    settle_for(10).await;

    let mut sent = fake.acks();
    assert_eq!(sent.len(), 6, "{sent:?}");
    let mut resent: Vec<String> = sent.split_off(4).into_iter().flatten().collect();
    resent.sort();
    assert_eq!(resent, ids(&["c", "d"]), "only the unresolved ids");
    let st = h.stats();
    assert_eq!(st.acked, 3, "a, then c and d directly: {st:?}");
    assert_eq!(st.unknown_settles, 2, "c and d only: {st:?}");
    assert_eq!(st.settle_errors, 1, "{st:?}");
    let core = shared.core();
    assert!(core.leases.is_empty());
    assert_eq!(core.leases.inflight_len(), 0);
}

// ---------------------------------------------------------------------------
// Codex review round 11 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// Codex review round 11 P2-1: a multi-chunk direct ack mixing a local
/// buffered id with foreign ids, made while a `NackBuffered` shutdown is
/// still flushing driver-owned work.  The local id is sent first, in its
/// own chunk; once it resolves the settle stops counting as local work, so
/// a later foreign-only chunk that stalls near `settle_timeout` does not
/// hold up the shutdown: the other buffered message is released well
/// before the deadline.  The caller still gets the combined outcome.
#[tokio::test(start_paused = true)]
async fn mixed_multi_chunk_direct_settle_stalled_foreign_chunk_is_not_waited_for() {
    let fake = Fake::with_idle(ms(50));
    let t0 = Instant::now();
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(5)).await;
    fake.chunk.store(1, Ordering::SeqCst);
    // Sent in order `b`, `f1`, `f2`: `f2` stalls for 9 s.
    fake.ack_delays.lock().unwrap().extend([ms(0), ms(0), s(9)]);
    let direct = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["f1", "b", "f2"]), AckDisposition::Ack).await })
    };
    settle_for(10).await;
    {
        let core = shared.core();
        assert!(core.direct_owned.is_empty(), "`b` resolved");
        assert_eq!(core.direct_open, 0, "no local work left");
    }
    let sent = fake.acks();
    assert_eq!(
        sent[sent.len() - 3..].to_vec(),
        vec![ids(&["b"]), ids(&["f1"]), ids(&["f2"])],
        "the local chunk first, foreign ids in their own chunks"
    );
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!direct.is_finished(), "the foreign chunk is still stalled");
    assert!(t0.elapsed() < s(3), "not held up: {:?}", t0.elapsed());
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(zero_modacks(&fake, "b"), 0, "acked, not released");
    assert_eq!(zero_modacks(&fake, "c"), 1, "released in time");
    assert_eq!(r.nacked_buffered, 1, "{r:?}");
    assert_eq!((r.nack_errors, r.left_to_direct_settles), (0, 0), "{r:?}");
    direct.await.unwrap().unwrap();
    let core = shared.core();
    assert_eq!(core.stats.acked, 4, "a, b, f1, f2: {:?}", core.stats);
    assert_eq!(core.stats.unknown_settles, 2, "{:?}", core.stats);
    assert!(core.direct_owned.is_empty());
    assert_eq!(core.direct_open, 0);
    assert!(core.leases.is_empty());
}

/// Codex review round 11 P2-1: the combined outcome is preserved — a
/// failed foreign chunk after a confirmed local one still fails the call.
#[tokio::test(start_paused = true)]
async fn mixed_multi_chunk_direct_settle_reports_a_failed_foreign_chunk() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(5)).await;
    fake.chunk.store(1, Ordering::SeqCst);
    fake.ack_delays.lock().unwrap().extend([ms(0), ms(0)]);
    fake.ack_results
        .lock()
        .unwrap()
        .extend([Ok(()), Err(unavailable())]);
    let res = h.ack(&ids(&["f", "b"]), AckDisposition::Ack).await;
    assert!(res.is_err(), "the foreign chunk failed: {res:?}");
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(zero_modacks(&fake, "b"), 0, "`b` was confirmed");
    assert_eq!(zero_modacks(&fake, "c"), 1);
    let core = shared.core();
    assert_eq!(core.stats.settle_errors, 1, "{:?}", core.stats);
    assert!(core.direct_owned.is_empty());
    assert_eq!(core.direct_open, 0);
}

/// Codex review round 11 P3-1: the driver's runtime is destroyed while a
/// positive `modifyAckDeadline` is in flight and a handle is retained.  The
/// driver's teardown fences the abandoned request and starts a janitor on
/// the runtime being destroyed, which drops it unpolled: the janitor flag
/// is reset anyway, so a later fence starts a new janitor that prunes it.
#[test]
fn janitor_dropped_by_its_runtime_shutting_down_resets_its_flag() {
    let fake = Fake::with_idle(s(30));
    fake.script(0, Ok(msgs(&["a"])));
    // The receipt modAck (positive) stalls: in flight at the shutdown.
    fake.delay_modacks(&[60_000]);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let (h, shared) = rt.block_on(async {
        let (h, shared) = start_shared(&fake, PersistentConfig::default());
        settle_for(10).await;
        assert!(fake
            .modack_events("a")
            .iter()
            .any(|(_, done, secs)| !*done && *secs > 0));
        assert!(!shared.janitor.load(Ordering::Acquire));
        (h, shared)
    });
    drop(rt);
    assert!(
        shared.core().leases.next_fence_end().is_some(),
        "the abandoned modAck is fenced"
    );
    assert!(
        !shared.janitor.load(Ordering::Acquire),
        "the unpolled janitor reset its flag"
    );
    // A later runtime: a new janitor starts and prunes the fence on time.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        ensure_janitor(&shared);
        assert!(shared.janitor.load(Ordering::Acquire), "a new janitor");
        settle_for(3_600_000).await;
        assert!(shared.core().leases.next_fence_end().is_none(), "pruned");
        assert!(!shared.janitor.load(Ordering::Acquire), "and exited");
    });
    drop(h);
}

// ---------------------------------------------------------------------------
// Codex review round 12 regressions (noetl/tools#143)
// ---------------------------------------------------------------------------

/// Codex review round 12 P2-1: a mixed direct nack of a local buffered id
/// and a foreign id, made while a `NackBuffered` shutdown is still flushing
/// and an earlier foreign-only delayed nack of the same foreign id stalls.
/// The local id is split off before the per-id ordering wait, so it is not
/// held behind the foreign id's earlier ticket: it is sent and resolved at
/// once, the shutdown stops waiting for it and releases the other buffered
/// message well before its deadline.  The foreign id keeps its per-id
/// order (sent only after the earlier nack ended) and the caller gets the
/// combined outcome.
#[tokio::test(start_paused = true)]
async fn mixed_direct_nack_behind_a_stalled_foreign_nack_is_not_waited_for() {
    let fake = Fake::with_idle(ms(50));
    let t0 = Instant::now();
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(5)).await;
    // In order: the foreign nack of `f` (stalls 9 s), the nack of `b`, the
    // shutdown's release of `c`.
    fake.delay_modacks(&[9_000, 0, 0]);
    let foreign = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["f"]), nack_secs(30)).await })
    };
    settle_for(10).await;
    assert_eq!(
        fake.modack_events("f"),
        vec![(fake.modack_events("f")[0].0, false, 30)],
        "the foreign nack is in flight"
    );
    let mixed = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["b", "f"]), nack_secs(30)).await })
    };
    settle_for(10).await;
    {
        let core = shared.core();
        assert!(core.direct_owned.is_empty(), "`b` resolved");
        assert_eq!(core.direct_open, 0, "no local work left");
    }
    assert!(
        fake.modack_events("b")
            .iter()
            .any(|(_, done, secs)| *done && *secs == 30),
        "`b` sent without waiting for `f`'s earlier nack"
    );
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(t0.elapsed() < s(3), "not held up: {:?}", t0.elapsed());
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(zero_modacks(&fake, "b"), 0, "nacked by the caller");
    assert_eq!(zero_modacks(&fake, "c"), 1, "released in time");
    assert_eq!(r.nacked_buffered, 1, "{r:?}");
    assert_eq!((r.nack_errors, r.left_to_direct_settles), (0, 0), "{r:?}");
    assert!(!mixed.is_finished(), "`f` still waits for its earlier nack");
    foreign.await.unwrap().unwrap();
    mixed.await.unwrap().unwrap();
    // Per-id order for `f`: the mixed nack started only after the first
    // one ended.
    let f = fake.modack_events("f");
    assert_eq!(
        f.iter().map(|(_, done, _)| *done).collect::<Vec<_>>(),
        vec![false, true, false, true],
        "{f:?}"
    );
    let core = shared.core();
    assert_eq!(core.stats.nacked, 3, "f twice, b: {:?}", core.stats);
    assert_eq!(core.stats.unknown_settles, 2, "{:?}", core.stats);
    assert!(core.direct_owned.is_empty());
    assert_eq!(core.direct_open, 0);
    assert!(core.leases.is_empty());
}

/// Codex review round 12 P2-1: the local ids of a mixed direct nack are
/// confirmed first, but a failed foreign chunk (sent after its earlier
/// ticket ended) still fails the caller's combined outcome.
#[tokio::test(start_paused = true)]
async fn mixed_direct_nack_reports_a_failed_foreign_chunk_after_the_local_one() {
    let fake = Fake::with_idle(ms(50));
    let (h, shared, slow_ack, stop) = shutdown_flushing_with_buffered(&fake, s(5)).await;
    fake.delay_modacks(&[1_000, 0, 0]);
    // By completion: `b` (at once), the first nack of `f` (1 s) succeed;
    // the second nack of `f` fails (`c`'s later release succeeds).
    fake.modack_results
        .lock()
        .unwrap()
        .extend([Ok(()), Ok(()), Err(unavailable())]);
    let foreign = {
        let h = h.clone();
        tokio::spawn(async move { h.ack(&ids(&["f"]), nack_secs(30)).await })
    };
    settle_for(10).await;
    let res = h.ack(&ids(&["f", "b"]), nack_secs(30)).await;
    assert!(res.is_err(), "the foreign chunk failed: {res:?}");
    foreign.await.unwrap().unwrap();
    slow_ack.await.unwrap().unwrap();
    let r = stop.await.unwrap();
    assert!(!r.timed_out, "{r:?}");
    assert_eq!(zero_modacks(&fake, "b"), 0, "`b` was confirmed");
    assert_eq!(zero_modacks(&fake, "c"), 1);
    let core = shared.core();
    assert_eq!(core.stats.settle_errors, 1, "{:?}", core.stats);
    assert!(core.direct_owned.is_empty());
    assert_eq!(core.direct_open, 0);
}

/// Codex review round 12 P3-1: runtime B records a fence while runtime A's
/// janitor is still running (so B relies on it and starts none), then A
/// shuts down, cancelling its janitor.  The cancelled janitor's guard
/// hands over to a new janitor on B, which prunes B's fence on time —
/// rather than clearing the flag and leaving no janitor at all.
#[test]
fn janitor_cancelled_after_another_runtime_relied_on_it_is_restarted_there() {
    let (cfg, _) = PersistentConfig::default().validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let rt_a = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt_a.block_on(async {
        shared
            .core()
            .leases
            .fence_ambiguous(&ids(&["long"]), Instant::now(), 600);
        ensure_janitor(&shared);
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(shared.janitor.load(Ordering::Acquire), "A's janitor runs");
    });
    let rt_b = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    rt_b.block_on(async {
        shared
            .core()
            .leases
            .fence_ambiguous(&ids(&["short"]), Instant::now(), 10);
        // A's janitor is still alive: B relies on it.
        ensure_janitor(&shared);
        assert!(shared.janitor.load(Ordering::Acquire));
    });
    // A shuts down, cancelling its janitor after B relied on it.
    drop(rt_a);
    assert!(
        shared.janitor.load(Ordering::Acquire),
        "a new janitor was started on B"
    );
    rt_b.block_on(async {
        // 10 s + 11 s (settle_timeout + backstop grace) + margin.
        tokio::time::advance(s(30)).await;
        settle_for(1).await;
        assert_eq!(
            shared.core().leases.fence_len(),
            1,
            "B's fence was pruned on time"
        );
        assert!(shared.janitor.load(Ordering::Acquire), "for the long one");
    });
    drop(rt_b);
    assert!(
        !shared.janitor.load(Ordering::Acquire),
        "B's janitor reset the state when B shut down"
    );
}

/// Codex review round 12 P3-1: a janitor whose restart runtime is itself
/// gone does not loop: its replacement is dropped at once and the state is
/// reset, so a later fence starts a new janitor.
#[test]
fn janitor_restart_on_a_runtime_already_gone_resets_the_state() {
    let (cfg, _) = PersistentConfig::default().validated();
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let rt = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
    };
    let rt_a = rt();
    rt_a.block_on(async {
        shared
            .core()
            .leases
            .fence_ambiguous(&ids(&["f"]), Instant::now(), 600);
        ensure_janitor(&shared);
        tokio::task::yield_now().await;
    });
    let rt_b = rt();
    rt_b.block_on(async { ensure_janitor(&shared) });
    drop(rt_b);
    drop(rt_a);
    assert!(!shared.janitor.load(Ordering::Acquire), "no janitor left");
    let rt_c = rt();
    rt_c.block_on(async {
        ensure_janitor(&shared);
        assert!(shared.janitor.load(Ordering::Acquire), "a new janitor");
        tokio::time::advance(s(700)).await;
        settle_for(1).await;
        assert_eq!(shared.core().leases.fence_len(), 0, "pruned");
        assert!(!shared.janitor.load(Ordering::Acquire), "and exited");
    });
}
