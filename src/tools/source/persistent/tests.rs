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
    Pull { max: u32 },
    Ack(Vec<String>),
    Modack(Vec<String>, u32),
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
    modack_fail: AtomicBool,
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
            modack_fail: AtomicBool::new(false),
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

/// `PullTransport` wrapper so the test keeps an `Arc<Fake>`.
struct FakeT(Arc<Fake>);

#[async_trait]
impl PullTransport for FakeT {
    fn source_name(&self) -> &'static str {
        "fake"
    }

    async fn pull(&self, max: u32, _timeout: Duration) -> Result<Vec<Received>, TransportError> {
        self.0.record(Call::Pull { max });
        let next = self.0.pulls.lock().unwrap().pop_front();
        match next {
            Some(s) => {
                tokio::time::sleep(s.delay).await;
                s.result
            }
            None => {
                tokio::time::sleep(self.0.idle_pull).await;
                Ok(Vec::new())
            }
        }
    }

    async fn acknowledge(&self, ids: &[String], _t: Duration) -> Result<(), TransportError> {
        self.0.record(Call::Ack(ids.to_vec()));
        let delay = *self.0.ack_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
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
        _t: Duration,
    ) -> Result<(), TransportError> {
        self.0.record(Call::Modack(ids.to_vec(), secs));
        if self.0.modack_fail.load(Ordering::SeqCst) {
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
    cfg.max_lease = s(30);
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
    // 0: receipt 20 s; 10: min(20, 20); 20: min(20, 10); 25: 5 s left -> 10.
    assert_eq!(m, vec![(s(0), 20), (s(10), 20), (s(20), 10), (s(25), 10)]);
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
    cfg.max_lease = s(30);
    fake.script(0, Ok(msgs(&["a"])));
    let src = start(&fake, cfg);
    settle_for(31_000).await;
    let zero: Vec<(Duration, Vec<String>)> = fake
        .modacks()
        .into_iter()
        .filter(|(_, _, secs)| *secs == 0)
        .map(|(t, i, _)| (t, i))
        .collect();
    assert_eq!(zero, vec![(s(30), ids(&["a"]))]);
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

#[tokio::test(start_paused = true)]
async fn manual_and_none_release_without_nack() {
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
    // Only the receipt modAck at t=0; no extension, no nack.
    let m = fake.modacks();
    assert_eq!(m.len(), 1, "{m:?}");
    assert_eq!(m[0].0, Duration::ZERO);
    assert_eq!(src.stats().outstanding_messages, 0);
    assert!(fake.acks().is_empty());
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
