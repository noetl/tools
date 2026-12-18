//! Persistent (continuously pulling) sources — noetl/tools#143.
//!
//! ### Why
//!
//! The bounded [`SourceClient::poll`] of the Pub/Sub backend issues one
//! synchronous `subscriptions:pull` whose client deadline is the poll window.
//! When real Pub/Sub answers after that deadline, the messages it leased are
//! lost until their ack deadline expires (noetl/tools#57 / #143): the drain is
//! empty while the backlog stays put.  A [`PersistentSource`] decouples the
//! network from the worker slot: one driver task per source keeps a long-pull
//! open (`pull_timeout`, default 60 s), buffers what arrives, extends leases
//! automatically and forwards acks; `poll` only drains the local buffer and
//! waits at most `min(timeout_ms, POLL_TIMEOUT_MAX_MS)`, so the worker-slot
//! rule still holds.
//!
//! ### Shape
//!
//! [`PersistentSource`] extends [`SourceClient`], so a run loop that takes a
//! `&dyn SourceClient` accepts the handle unchanged
//! ([`PersistentSource::as_source_client`]).  Build one with
//! `noetl_tools::tools::build_persistent_source` (feature `pubsub`); this
//! module (trait, config, stats, health, shutdown types) is compiled in every
//! feature set so callers can name the types unconditionally.
//!
//! See `docs/subscription-pubsub.md` ("Persistent source") for semantics,
//! defaults and limits.

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::Instant;

use crate::error::ToolError;

use super::{
    AckDisposition, AckMode, AckReport, PollOptions, PollOutcome, PolledMessage, SourceClient,
    POLL_BATCH_MAX, POLL_TIMEOUT_MAX_MS,
};

pub(crate) mod backoff;
pub(crate) mod driver;
pub(crate) mod lease;
pub(crate) mod transport;

#[cfg(test)]
mod tests;

use driver::{run_verb, Command, Driver, Reply, Verb, SETTLE_QUEUE_MAX};
use lease::{LeaseParams, LeaseTable, MAX_ACK_DEADLINE_SECS};
use transport::PullTransport;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// How long `poll` waits for an in-drain (`on_success` / `auto`) ack to be
/// confirmed.  Keeps the whole poll within `timeout_ms + 1 s`, the same bound
/// as the bounded drain.
pub(crate) const POLL_ACK_WAIT: Duration = Duration::from_secs(1);
/// Grace the driver gets to nack its buffer when the handle is dropped
/// without [`PersistentSource::shutdown`].
pub(crate) const DROP_GRACE: Duration = Duration::from_secs(2);
/// Minimum spacing between two *empty* pulls (guards against an emulator or
/// proxy that answers a long-poll instantly).
pub(crate) const EMPTY_PULL_MIN_SPACING: Duration = Duration::from_millis(100);
/// Size of the recent-messageId window used for the `redeliveries` metric.
pub(crate) const RECENT_IDS: usize = 4096;
/// Retry delay for a failed lease extension.
pub(crate) const LEASE_RETRY: Duration = Duration::from_secs(1);
/// Largest accepted nack delay (Pub/Sub's 600 s ack-deadline ceiling).
const NACK_DELAY_MAX_MS: u64 = MAX_ACK_DEADLINE_SECS as u64 * 1000;
/// Largest `within` honoured by [`PersistentSource::shutdown`]; anything
/// longer (up to `Duration::MAX`) is clamped to it instead of overflowing
/// `Instant` arithmetic.
pub const SHUTDOWN_WITHIN_MAX: Duration = Duration::from_secs(365 * 24 * 3600);
/// Scheduling grace a `shutdown()` caller adds to the driver's deadline.
const SHUTDOWN_GRACE: Duration = Duration::from_millis(250);

/// `now + d` that never panics: `d` is clamped to [`SHUTDOWN_WITHIN_MAX`],
/// and should even that overflow the platform's `Instant`, a shorter bound
/// (then `now`) is used.
fn deadline_after(now: Instant, d: Duration) -> Instant {
    now.checked_add(d.min(SHUTDOWN_WITHIN_MAX))
        .or_else(|| now.checked_add(Duration::from_secs(3600)))
        .unwrap_or(now)
}

// ---------------------------------------------------------------------------
// Public trait
// ---------------------------------------------------------------------------

/// A process-owned, continuously-pulling source.
///
/// `poll` (from [`SourceClient`]) only drains a bounded local buffer and waits
/// at most `min(opts.timeout_ms, POLL_TIMEOUT_MAX_MS)`, so the worker-slot
/// rule holds; the network pull is no longer bounded by that window.  `ack`
/// (from [`SourceClient`]) settles through the handle, and still works after
/// shutdown (it then calls the backend directly).
#[async_trait]
pub trait PersistentSource: SourceClient {
    /// Snapshot of counters and gauges (one short lock, no I/O).
    fn stats(&self) -> PersistentStats;

    /// Current connection state; `Failed` carries a redacted reason.
    fn health(&self) -> SourceHealth;

    /// Stop issuing new pulls.  An in-flight pull completes and is buffered,
    /// leases keep being extended and `poll` keeps draining.  Idempotent.
    async fn pause(&self);

    /// Resume pulling.  Idempotent; a no-op after shutdown or failure.
    async fn resume(&self);

    /// Bounded graceful stop (see [`ShutdownMode`]).  Idempotent and
    /// cancellation-safe: the first call (atomically) chooses `mode` and the
    /// deadline and hands them to the driver, which runs the sequence and
    /// publishes the report itself, so dropping or aborting a caller's
    /// future does not lose it.  Every call returns that report; all but the
    /// first have `repeat = true`.  A call never waits longer than its own
    /// `within` (clamped to [`SHUTDOWN_WITHIN_MAX`], so `Duration::MAX` is
    /// fine) plus scheduling noise; a later call whose `within` ends before
    /// the report is ready returns `timed_out: true`, zero counts and
    /// `repeat: true`.
    async fn shutdown(&self, mode: ShutdownMode, within: Duration) -> ShutdownReport;

    /// `&dyn SourceClient` view for run loops that take one (avoids relying
    /// on trait upcasting at the call site).  Implementations return `self`.
    fn as_source_client(&self) -> &dyn SourceClient;
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// `Duration` as whole milliseconds (u64) in serde.
mod duration_ms {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        u64::deserialize(d).map(Duration::from_millis)
    }
}

/// Flow-control, lease and retry policy for a persistent source.
///
/// `#[non_exhaustive]`: build it with `PersistentConfig::default()` and assign
/// fields.  Deserializes with `#[serde(default)]` and durations as integer
/// milliseconds under the field names below (e.g. `pull_timeout: 60000`), so
/// a worker can embed it in its runtime spec.  Out-of-range values are
/// clamped by [`PersistentConfig::validated`] (which the builder applies).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct PersistentConfig {
    /// Buffered + handed-out-unsettled messages (default 100, `[1, 10000]`).
    /// Keep it at or below the worker's in-flight limit.
    pub max_outstanding_messages: u32,
    /// Buffered + handed-out-unsettled bytes (default 64 MiB, `[1 MiB, 1 GiB]`).
    /// Checked before each pull, so one batch may overshoot it.
    pub max_outstanding_bytes: u64,
    /// `maxMessages` per pull (default 100, `[1, 1000]`); the effective value
    /// is also capped by the free message capacity.
    pub max_messages_per_pull: u32,
    /// Client deadline of one long-pull (default 60 s, `[10 s, 600 s]`).
    #[serde(with = "duration_ms")]
    pub pull_timeout: Duration,
    /// Lease sent to `modifyAckDeadline` on receipt and on every extension
    /// (default 60 s, `[10 s, 600 s]`), always capped by what is left of
    /// `max_lease` minus `settle_timeout` and the 1 s transport backstop
    /// (rounded down): no request sets a deadline past `max_lease`, even if
    /// applied as late as its success is still accepted.
    #[serde(with = "duration_ms")]
    pub lease_extension: Duration,
    /// Extend once this fraction of the current lease has elapsed
    /// (default 0.5, `[0.25, 0.9]`).
    pub lease_refresh_ratio: f64,
    /// Total lease per message from receipt (default 600 s, `[10 s, 3600 s]`);
    /// after it the handle stops extending.
    #[serde(with = "duration_ms")]
    pub max_lease: Duration,
    /// `modifyAckDeadline(min(lease_extension, max_lease - settle_timeout - 1 s))`
    /// right after each pull (default true; none when that is 0).  Until it
    /// succeeds the lease is assumed to be 10 s.  A message the handle extended (receipt or periodic) and then
    /// hands out with `ack: manual` / `none` gets its deadline reset to 10 s
    /// (after any in-flight extension) instead of keeping the longer lease.
    pub receipt_modack: bool,
    /// First reconnect delay (default 500 ms, `[10 ms, 60 s]`).
    #[serde(with = "duration_ms")]
    pub backoff_initial: Duration,
    /// Largest reconnect delay (default 30 s, `[backoff_initial, 600 s]`).
    #[serde(with = "duration_ms")]
    pub backoff_max: Duration,
    /// Client deadline of one `acknowledge` / `modifyAckDeadline` request
    /// (default 10 s, `[1 s, 60 s]`).
    #[serde(with = "duration_ms")]
    pub settle_timeout: Duration,
}

impl Default for PersistentConfig {
    fn default() -> Self {
        Self {
            max_outstanding_messages: 100,
            max_outstanding_bytes: 64 * MIB,
            max_messages_per_pull: 100,
            pull_timeout: Duration::from_secs(60),
            lease_extension: Duration::from_secs(60),
            lease_refresh_ratio: 0.5,
            max_lease: Duration::from_secs(600),
            receipt_modack: true,
            backoff_initial: Duration::from_millis(500),
            backoff_max: Duration::from_secs(30),
            settle_timeout: Duration::from_secs(10),
        }
    }
}

const MIB: u64 = 1024 * 1024;

fn clamp_field<T: PartialOrd + Copy>(
    v: &mut T,
    lo: T,
    hi: T,
    name: &'static str,
    changed: &mut Vec<&'static str>,
) {
    let c = if *v < lo {
        lo
    } else if *v > hi {
        hi
    } else {
        *v
    };
    if c != *v {
        *v = c;
        changed.push(name);
    }
}

impl PersistentConfig {
    /// Clamp every field into its documented range.  Returns the clamped
    /// config and the names of the fields that were changed (static names
    /// only — callers log them; values are not echoed).
    pub fn validated(mut self) -> (Self, Vec<&'static str>) {
        let mut ch = Vec::new();
        let s = Duration::from_secs;
        clamp_field(
            &mut self.max_outstanding_messages,
            1,
            10_000,
            "max_outstanding_messages",
            &mut ch,
        );
        clamp_field(
            &mut self.max_outstanding_bytes,
            MIB,
            1024 * MIB,
            "max_outstanding_bytes",
            &mut ch,
        );
        clamp_field(
            &mut self.max_messages_per_pull,
            1,
            POLL_BATCH_MAX,
            "max_messages_per_pull",
            &mut ch,
        );
        clamp_field(
            &mut self.pull_timeout,
            s(10),
            s(600),
            "pull_timeout",
            &mut ch,
        );
        clamp_field(
            &mut self.lease_extension,
            s(10),
            s(600),
            "lease_extension",
            &mut ch,
        );
        if self.lease_refresh_ratio.is_nan() {
            self.lease_refresh_ratio = 0.5;
            ch.push("lease_refresh_ratio");
        } else {
            clamp_field(
                &mut self.lease_refresh_ratio,
                0.25,
                0.9,
                "lease_refresh_ratio",
                &mut ch,
            );
        }
        clamp_field(&mut self.max_lease, s(10), s(3600), "max_lease", &mut ch);
        clamp_field(
            &mut self.backoff_initial,
            Duration::from_millis(10),
            s(60),
            "backoff_initial",
            &mut ch,
        );
        let lo = self.backoff_initial;
        clamp_field(&mut self.backoff_max, lo, s(600), "backoff_max", &mut ch);
        clamp_field(
            &mut self.settle_timeout,
            s(1),
            s(60),
            "settle_timeout",
            &mut ch,
        );
        (self, ch)
    }

    fn lease_params(&self) -> LeaseParams {
        LeaseParams {
            extension: self.lease_extension,
            refresh_ratio: self.lease_refresh_ratio,
            max_lease: self.max_lease,
            // The latest a lease request's success is still accepted: the
            // transport's own deadline plus `run_verb`'s backstop grace, so
            // even a late success can never set a deadline past `max_lease`.
            request_timeout: self
                .settle_timeout
                .saturating_add(driver::VERB_BACKSTOP_GRACE),
        }
    }
}

// ---------------------------------------------------------------------------
// Stats / health / shutdown
// ---------------------------------------------------------------------------

/// Counters (monotonic since build) and gauges (current values).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[non_exhaustive]
pub struct PersistentStats {
    /// Completed pulls (including empty ones).
    pub pulls: u64,
    /// Pulls that returned no messages.
    pub empty_pulls: u64,
    /// Pulls cut by the client `pull_timeout` (re-pulled without backoff).
    pub pull_timeouts: u64,
    /// Transient pull failures (each followed by a backoff).
    pub transient_errors: u64,
    /// Recoveries: a successful pull after at least one backoff.
    pub reconnects: u64,
    /// Messages received from the backend.
    pub received: u64,
    /// Messages handed out by `poll`.
    pub delivered: u64,
    /// Ids acknowledged successfully (ack / term, including in-drain acks and
    /// acks after shutdown).
    pub acked: u64,
    /// Ids nacked successfully through `ack(.., Nack)` (also after shutdown).
    pub nacked: u64,
    /// Failed `acknowledge` / `modifyAckDeadline` requests for settles (also
    /// after shutdown) and source-initiated releases (`max_lease` nacks,
    /// `manual` / `none` resets).
    pub settle_errors: u64,
    /// Settled ids that were not outstanding on this handle (forwarded
    /// anyway; after shutdown every settled id).
    pub unknown_settles: u64,
    /// A messageId seen again within the recent-id window (approximate).
    pub redeliveries: u64,
    /// Ids whose lease was set by a successful `modifyAckDeadline`
    /// (receipt modAck and periodic extensions).
    pub lease_extensions: u64,
    /// Failed lease-extension requests.
    pub lease_extension_errors: u64,
    /// Handed-out messages dropped from lease management (`max_lease` reached
    /// or lease lapsed after failed extensions).
    pub lease_expirations: u64,
    /// Buffered messages removed before delivery (lapsed lease or `max_lease`).
    pub buffer_evictions: u64,
    /// Pull responses rejected (implausible ids, missing ackId, bad body,
    /// body over its byte limit).
    pub invalid_responses: u64,
    /// Nacks (`ack(.., Nack)`, also after shutdown) sent for an id whose
    /// earlier positive `modifyAckDeadline` (a lease extension or a delayed
    /// nack) had an unknown outcome (client timeout, retryable HTTP status)
    /// and may still apply after the nack: reported to the caller as
    /// failed, never as cleanly applied.
    pub fenced_nacks: u64,
    /// Source releases (`max_lease` nacks, `manual` / `none` resets) given
    /// up without confirmation: they kept failing (or an ambiguous
    /// extension could still overtake them) until the lease the server may
    /// hold ended, or the driver stopped first.
    pub releases_unconfirmed: u64,
    /// Gauge: buffered + handed-out-unsettled messages, including those
    /// whose settle or release is not yet confirmed by the backend.
    pub outstanding_messages: u64,
    /// Gauge: bytes of those messages (approximate).
    pub outstanding_bytes: u64,
    /// Gauge: messages waiting in the local buffer.
    pub buffered_messages: u64,
    /// Gauge: age of the oldest outstanding message.
    pub oldest_unsettled_age_ms: Option<u64>,
    /// Gauge: pulling is paused.
    pub paused: bool,
}

/// Connection state of a persistent source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub enum SourceHealth {
    /// Before the first pull completes.
    Starting,
    /// The last pull succeeded (including an empty one).
    Connected,
    /// Pulling is paused.
    Paused,
    /// Retrying after a transient failure.
    Backoff {
        /// Consecutive failures.
        attempt: u32,
        /// Delay before the next pull.
        retry_in_ms: u64,
    },
    /// A permanent error stopped the source; `reason` is redacted (no token,
    /// URL, resource path or server text).  Build a new source to recover.
    Failed {
        /// Redacted reason.
        reason: String,
    },
    /// Shut down (explicitly, or after the handle was dropped).
    ShutDown,
}

/// What [`PersistentSource::shutdown`] does with outstanding messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ShutdownMode {
    /// Stop pulling, flush queued settles, nack (`modifyAckDeadline 0`) every
    /// *buffered* message, and stop extending handed-out unsettled messages
    /// (they redeliver when their current lease ends).
    #[default]
    NackBuffered,
    /// As `NackBuffered`, then keep extending handed-out messages and wait for
    /// them to be settled via `ack()` until `within` elapses; whatever is
    /// left is released as above.
    Drain,
}

/// Outcome of [`PersistentSource::shutdown`].
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[non_exhaustive]
pub struct ShutdownReport {
    /// Ids settled successfully while shutting down: queued settles
    /// flushed, in `Drain` mode the settles that arrived while draining, and
    /// direct settles (callers once the channel is closed, or handed back by
    /// the driver) confirmed before the report was published (counted
    /// under the same lock that publishes it).  Settles confirmed after
    /// that are only in [`PersistentStats`].
    pub acks_flushed: u64,
    /// Buffered messages released with `modifyAckDeadline 0`.
    pub nacked_buffered: u64,
    /// Buffered messages whose release failed or was cut by the deadline.
    pub nack_errors: u64,
    /// Failed settle requests while shutting down (through the driver or
    /// direct, by the same rule as `acks_flushed`).
    pub settle_errors: u64,
    /// Source releases (`max_lease` nacks, `manual` / `none` resets) given
    /// up while shutting down, or still unconfirmed when the driver stopped
    /// — including one whose message was being settled through `ack()` at
    /// that point (they redeliver when the lease the server holds ends; the
    /// latter are also counted in `unsettled_released`).
    pub releases_unconfirmed: u64,
    /// Outstanding messages left to their current lease (not settled, not
    /// nacked; they redeliver when it ends).
    pub unsettled_released: u64,
    /// Buffered messages not released by the shutdown because an `ack()`
    /// / nack of them was still pending at the buffer release: a direct
    /// one (made once the settle channel was closed) started after the
    /// release phase began or unresolved when `within` ran out, or one the
    /// driver had accepted and was still sending at that point (handed
    /// back to its caller, which re-sends it directly).  Each is left to
    /// that settle; if it ends failed with an ack among the failed settles
    /// (or its caller is cancelled), the message is released
    /// (`modifyAckDeadline 0`) in the background on the source's runtime —
    /// a bounded attempt (`settle_timeout`).  Should that attempt fail or
    /// not run (the runtime is gone), it is counted in
    /// [`PersistentStats::releases_unconfirmed`] and the message
    /// redelivers when its current lease ends.
    pub left_to_direct_settles: u64,
    /// `within` elapsed before every step completed.
    pub timed_out: bool,
    /// This was not the first shutdown call.
    pub repeat: bool,
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

/// One message waiting in the local buffer.
#[derive(Debug, Clone)]
pub(crate) struct Buffered {
    pub ack_id: String,
    pub message: PolledMessage,
}

/// Bounded recent-messageId set for the `redeliveries` metric.
#[derive(Debug, Default)]
pub(crate) struct RecentIds {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl RecentIds {
    /// `true` when `id` was already seen within the window.
    pub fn seen(&mut self, id: &str) -> bool {
        if id.is_empty() {
            return false;
        }
        if self.set.contains(id) {
            return true;
        }
        if self.order.len() >= RECENT_IDS {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        self.order.push_back(id.to_string());
        self.set.insert(id.to_string());
        false
    }
}

/// State shared by the handle and the driver.  The lock is never held
/// across an `.await`.  Lease expiry and buffer hand-out both happen under
/// it ([`Core::expire_due`]), so `poll` never hands out a message whose
/// lease has lapsed or reached `max_lease`.
#[derive(Debug)]
pub(crate) struct Core {
    pub buffer: VecDeque<Buffered>,
    pub leases: LeaseTable,
    /// Counters only; gauges are filled in by `stats()`.
    pub stats: PersistentStats,
    /// `Starting` / `Connected` / `Backoff`.
    pub health: SourceHealth,
    pub paused: bool,
    /// Redacted reason of a permanent failure.
    pub failed: Option<String>,
    /// Shutdown started: no more pulls, `poll` returns empty.
    pub shut_down: bool,
    /// The driver exited.
    pub finished: bool,
    pub recent: RecentIds,
    /// User settles confirmed (ids, driver or direct): the shutdown report
    /// counts the ones confirmed while shutting down.
    pub settled_ok: u64,
    /// Failed user settle requests (driver or direct), likewise.
    pub settle_failures: u64,
    /// Direct settles registered in the lease table ([`Tracked`]) before
    /// the shutdown's buffer release closed registration and not finished
    /// yet: the shutdown waits for them (within its deadline) before it
    /// releases the buffer.  Only settles naming at least one id
    /// outstanding on this handle are registered (and counted), and only
    /// until their local chunks are done; a settle of foreign ids only —
    /// or the foreign chunks of a mixed one — is never waited for.
    pub direct_open: usize,
    /// The shutdown's buffer-release phase started: direct settles
    /// registered from now on are not waited for.
    pub direct_closed: bool,
    /// Buffered ids the shutdown left to a pending settle (see
    /// [`ShutdownReport::left_to_direct_settles`]); their leases outlive
    /// the driver until those settles resolve.  Every one is owned by a
    /// live [`Tracked`] guard (`direct_owned`): a direct settle's, or one
    /// the driver handed to its settle caller with [`Reply::Fallback`]
    /// at teardown; an id no guard owns is never kept.
    pub handoff: HashSet<String>,
    /// Pending settle registrations ([`LeaseTable::begin_settle`]) per id
    /// held by live [`Tracked`] guards: explicit direct-settle ownership.
    /// Each guard counts its ids once, and uncounts each as it resolves.
    pub direct_owned: HashMap<String, u32>,
    /// Largest number of settle callers the driver queued.
    #[cfg(test)]
    pub settle_backlog_peak: usize,
}

impl Core {
    /// Expire leases at `now` and evict expired buffered messages: lapsed
    /// ones are dropped, ones at `max_lease` move to a pending release (the
    /// driver nacks them once no request for the id is in flight).  Called
    /// by the driver's housekeeping **and** by `poll` before it hands
    /// anything out.  Returns `true` when a release became pending.
    pub fn expire_due(&mut self, now: Instant) -> bool {
        let ex = self.leases.expire(now);
        let evicted: HashSet<&String> = ex
            .buffered_lapsed
            .iter()
            .chain(&ex.buffered_max_lease)
            .collect();
        if !evicted.is_empty() {
            self.buffer.retain(|b| !evicted.contains(&b.ack_id));
        }
        self.stats.buffer_evictions += evicted.len() as u64;
        self.stats.lease_expirations += ex.handed_out as u64;
        self.stats.releases_unconfirmed += ex.releases_given_up as u64;
        !ex.buffered_max_lease.is_empty()
    }

    /// A [`Tracked`] guard took one registration of each of `ids`.
    pub fn own(&mut self, ids: &[String]) {
        for id in ids {
            *self.direct_owned.entry(id.clone()).or_insert(0) += 1;
        }
    }

    /// A [`Tracked`] guard resolved its registration of each of `ids`.
    pub fn disown(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(n) = self.direct_owned.get_mut(id) {
                *n -= 1;
                if *n == 0 {
                    self.direct_owned.remove(id);
                }
            }
        }
    }

    /// A live [`Tracked`] guard holds a pending settle of `id`.
    pub fn direct_owner(&self, id: &str) -> bool {
        self.direct_owned.contains_key(id)
    }
}

#[derive(Debug)]
pub(crate) struct Shared {
    core: Mutex<Core>,
    /// Woken when messages arrive, on failure and on shutdown.
    pub arrived: Notify,
    /// Coalesced driver wake-up (pause / resume, capacity freed, release
    /// pending): one stored permit, never a queue.
    pub wake: Notify,
    /// Shutdown signal (priority: the driver checks `shutdown_req` before
    /// every event, independently of the settle channel).
    pub shutdown_signal: Notify,
    /// A `modifyAckDeadline` in flight for some id ended (per-id waiters).
    pub ops_done: Notify,
    /// Mode and deadline of the first `shutdown()` call (`Some` once one
    /// was made).  Electing the first caller and signalling the driver
    /// happen under this lock, with no `.await`.
    shutdown_req: Mutex<Option<(ShutdownMode, Instant)>>,
    /// A janitor task is pruning ambiguity fences (a mirror of
    /// `janitor_state`, written only under its lock).
    janitor: AtomicBool,
    /// Which janitor runs, and where to restart one should it be cancelled
    /// (see [`ensure_janitor`]).
    janitor_state: Mutex<JanitorState>,
    /// Re-arms a sleeping janitor when a fence ending earlier than the one
    /// it sleeps for was added.  Its own `Arc`, so the janitor can wait on
    /// it without keeping [`Shared`] alive.
    janitor_wake: Arc<Notify>,
    /// The final report, published by the driver.
    report: watch::Sender<Option<ShutdownReport>>,
}

impl Drop for Shared {
    /// The last handle (and the driver) is gone: wake a sleeping janitor,
    /// which then finds its `Weak` dead and exits at once instead of
    /// sleeping until its fence ends.
    fn drop(&mut self) {
        self.janitor_wake.notify_one();
    }
}

impl Shared {
    fn new(params: LeaseParams) -> Self {
        Self {
            core: Mutex::new(Core {
                buffer: VecDeque::new(),
                leases: LeaseTable::new(params),
                stats: PersistentStats::default(),
                health: SourceHealth::Starting,
                paused: false,
                failed: None,
                shut_down: false,
                finished: false,
                recent: RecentIds::default(),
                settled_ok: 0,
                settle_failures: 0,
                direct_open: 0,
                direct_closed: false,
                handoff: HashSet::new(),
                direct_owned: HashMap::new(),
                #[cfg(test)]
                settle_backlog_peak: 0,
            }),
            arrived: Notify::new(),
            wake: Notify::new(),
            shutdown_signal: Notify::new(),
            ops_done: Notify::new(),
            shutdown_req: Mutex::new(None),
            janitor: AtomicBool::new(false),
            janitor_state: Mutex::new(JanitorState::default()),
            janitor_wake: Arc::new(Notify::new()),
            report: watch::channel(None).0,
        }
    }

    fn janitor_state(&self) -> MutexGuard<'_, JanitorState> {
        self.janitor_state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn shutdown_req(&self) -> MutexGuard<'_, Option<(ShutdownMode, Instant)>> {
        self.shutdown_req.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The first `shutdown()` call's mode and deadline, once one was made.
    pub fn shutdown_requested(&self) -> Option<(ShutdownMode, Instant)> {
        *self.shutdown_req()
    }

    pub fn core(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Publish the final shutdown report (driver side; first one wins).
    pub fn publish_report(&self, r: ShutdownReport) {
        self.report.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(r);
                true
            } else {
                false
            }
        });
    }
}

/// The janitor's bookkeeping, under `Shared::janitor_state`.
#[derive(Debug, Default)]
pub(crate) struct JanitorState {
    /// The generation of the running janitor (0: none runs).
    running: u64,
    /// The last generation handed out.
    last: u64,
    /// The runtime of the latest caller that found a janitor running and
    /// so did not start one: should that janitor be cancelled (its runtime
    /// shutting down) rather than exit, a new one is started there.
    restart: Option<tokio::runtime::Handle>,
}

/// Make sure a janitor prunes the ambiguity fences on time, even when the
/// driver has exited.  At most one runs; it holds only a `Weak` reference
/// and exits once no fence remains (or the source was dropped), so it never
/// outlives the fences.  A running janitor is woken to re-arm its timer, so
/// a newly added fence that ends earlier than the one it sleeps for is
/// pruned on time too.  Outside a Tokio runtime fences are still pruned
/// lazily by the next `modifyAckDeadline`.
///
/// Finding a janitor running and its termination are serialized by
/// `Shared::janitor_state`: a caller that relies on the running janitor
/// leaves its runtime for a restart, and a janitor that is cancelled
/// (rather than exiting with no fence left) starts a new one there — so a
/// fence recorded while a runtime is cancelling its janitor is never left
/// without one.
pub(crate) fn ensure_janitor(shared: &Arc<Shared>) {
    if shared.core().leases.next_fence_end().is_none() {
        return;
    }
    let rt = tokio::runtime::Handle::try_current().ok();
    {
        let mut st = shared.janitor_state();
        if st.running != 0 {
            if let Some(rt) = &rt {
                st.restart = Some(rt.clone());
            }
            drop(st);
            // Stored as a permit when the janitor is not waiting right
            // now: it then re-reads the earliest fence end before sleeping
            // again.
            shared.janitor_wake.notify_one();
            return;
        }
    }
    if let Some(rt) = rt {
        start_janitor(shared, &rt);
    }
}

/// Start a janitor on `rt` unless one runs already.
fn start_janitor(shared: &Arc<Shared>, rt: &tokio::runtime::Handle) {
    let gen = {
        let mut st = shared.janitor_state();
        if st.running != 0 {
            return;
        }
        st.last += 1;
        st.running = st.last;
        shared.janitor.store(true, Ordering::Release);
        st.last
    };
    // Spawned outside the lock: a runtime shutting down drops the task —
    // and its guard, which takes the lock — at once.  The guard is created
    // here, outside the future: a task the runtime drops without polling
    // it still resets the state.
    let flag = JanitorFlag {
        shared: Some(Arc::downgrade(shared)),
        gen,
    };
    rt.spawn(janitor(flag, shared.janitor_wake.clone()));
}

/// A fence was cleared: a running janitor re-reads the earliest fence end
/// (and exits when none is left) instead of sleeping until the old one.
pub(crate) fn fences_changed(shared: &Shared) {
    if shared.janitor.load(Ordering::Acquire) {
        shared.janitor_wake.notify_one();
    }
}

/// Owned by a janitor task of generation `gen`: when the task ends without
/// exiting itself — cancelled, or dropped unpolled by a runtime shutting
/// down — it resets the janitor state (only its own generation's), so a
/// later fence can start a new janitor instead of the flag staying set
/// (and fences piling up) forever, and starts a new janitor on the runtime
/// of a caller that relied on this one while fences remain.  Disarmed when
/// the janitor exits with no fence left.
struct JanitorFlag {
    shared: Option<Weak<Shared>>,
    gen: u64,
}

impl Drop for JanitorFlag {
    fn drop(&mut self) {
        let Some(shared) = self.shared.take().and_then(|w| w.upgrade()) else {
            return;
        };
        let restart = {
            let mut st = shared.janitor_state();
            if st.running != self.gen {
                return;
            }
            st.running = 0;
            shared.janitor.store(false, Ordering::Release);
            st.restart.take()
        };
        // Taken, so a restart on a runtime that is itself shutting down
        // (its task dropped at once) does not retry it.
        if let Some(rt) = restart {
            if shared.core().leases.next_fence_end().is_some() {
                start_janitor(&shared, &rt);
            }
        }
    }
}

async fn janitor(mut flag: JanitorFlag, wake: Arc<Notify>) {
    loop {
        let next = {
            let Some(shared) = flag.shared.as_ref().and_then(Weak::upgrade) else {
                return;
            };
            let mut core = shared.core();
            core.leases.prune_fences(Instant::now());
            match core.leases.next_fence_end() {
                Some(at) => at,
                None => {
                    // Cleared under the core lock: a fence recorded after
                    // this sees no janitor and starts a new one.
                    let mut st = shared.janitor_state();
                    if st.running == flag.gen {
                        st.running = 0;
                        st.restart = None;
                        shared.janitor.store(false, Ordering::Release);
                    }
                    flag.shared = None;
                    return;
                }
            }
        };
        tokio::select! {
            () = tokio::time::sleep_until(next) => {}
            () = wake.notified() => {}
        }
    }
}

/// A user nack's ticket in the per-id coordinator, reserved at submission
/// (see [`LeaseTable::reserve`]).  Whoever sends a chunk of it ends that
/// chunk's ids when the outcome is known (the driver, or the direct path).
/// Dropping the guard ends whatever is left: while the driver still holds
/// the nack (`handed`, driver running) it is orphaned and the driver ends it
/// (so it keeps its place while still queued there); otherwise it is ended
/// at once, and a chunk already sent directly is fenced as ambiguous — so no
/// id stays blocked or unfenced.
struct Ticket {
    shared: Arc<Shared>,
    seq: u64,
    ids: Vec<String>,
    /// The driver holds the nack (it entered the settle channel and was not
    /// handed back).
    handed: bool,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let fenced = {
            let mut core = self.shared.core();
            if self.handed && !core.finished {
                core.leases.orphan(&self.ids, self.seq);
                false
            } else {
                core.leases.end_ticket(&self.ids, self.seq, true)
            }
        };
        if fenced {
            ensure_janitor(&self.shared);
        }
        self.shared.ops_done.notify_waiters();
    }
}

/// A direct settle registered in the lease table ([`LeaseTable::begin_settle`])
/// because it started while the driver still tracked the ids (the settle
/// channel closed by a `NackBuffered` shutdown that is still flushing), or
/// the registrations of handed-off ids the driver transferred to its settle
/// caller at teardown ([`Reply::Fallback`]).  Its ids are counted in
/// `Core::direct_owned` while it holds them.
/// Each registered id is resolved exactly once, as the driver's
/// `on_chunk` does: per chunk, `settle_ok` on a confirmed result (a nack
/// of a fenced id excepted), `settle_failed` otherwise, and a buffered id
/// no longer tracked leaves the buffer — so the shutdown's buffer release
/// never nacks a message a direct settle already settled.  Dropping the
/// guard (early return, cancelled caller) resolves what is left as failed.
///
/// A guard registered before the release phase (`counted`) is waited for
/// by the shutdown: a failed ack restores the buffered entry in time for
/// the release.  A buffered id the release left to a still-pending settle
/// (`Core::handoff`) is released by the guard itself, through `release`,
/// when its settles end failed with an ack among them: a bounded attempt
/// (`settle_timeout`) on the source's runtime, even when the guard is
/// dropped outside it; should that fail, or the runtime be gone, the
/// message redelivers when its current lease ends.
pub(crate) struct Tracked {
    shared: Arc<Shared>,
    /// Registered ids not resolved yet (one entry per `begin_settle`).
    ids: Vec<String>,
    was_ack: bool,
    /// Counted in `Core::direct_open` (registered before the release
    /// phase closed registration).
    counted: bool,
    /// Releases handed-off ids (`modifyAckDeadline 0`) under the ticket
    /// reserved for them, in the background.
    release: Releaser,
}

/// Sends a release of `(ids, ticket seq)` reserved in the coordinator.
pub(crate) type Releaser = Arc<dyn Fn(Vec<String>, u64) + Send + Sync>;

impl std::fmt::Debug for Tracked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Counts only: never ids.
        f.debug_struct("Tracked")
            .field("ids", &self.ids.len())
            .field("was_ack", &self.was_ack)
            .field("counted", &self.counted)
            .finish_non_exhaustive()
    }
}

impl Tracked {
    /// Take ownership of one registration of each of `ids` (already begun
    /// in the lease table), counting them in `Core::direct_owned`.
    fn new(
        shared: Arc<Shared>,
        core: &mut Core,
        ids: Vec<String>,
        was_ack: bool,
        counted: bool,
        release: Releaser,
    ) -> Self {
        core.own(&ids);
        Self {
            shared,
            ids,
            was_ack,
            counted,
            release,
        }
    }

    /// Resolve one registered settle of each id of `chunk` (`ok(id)`: it
    /// was confirmed).  Returns whether a buffer entry was dropped, and
    /// the handed-off ids to release (with their ticket, reserved here).
    fn resolve(
        &mut self,
        core: &mut Core,
        chunk: &[String],
        ok: impl Fn(&str) -> bool,
    ) -> (bool, Option<(Vec<String>, u64)>) {
        let mut mine: Vec<String> = Vec::new();
        for id in chunk {
            if let Some(pos) = self.ids.iter().position(|x| x == id) {
                mine.push(self.ids.swap_remove(pos));
            }
        }
        core.disown(&mine);
        resolve_settles(core, &mine, self.was_ack, ok)
    }

    /// Start the release of handed-off ids (after the lock is released).
    fn release(&self, rel: Option<(Vec<String>, u64)>) {
        if let Some((ids, seq)) = rel {
            (self.release)(ids, seq);
        }
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let ids = std::mem::take(&mut self.ids);
        let (unbuffered, rel) = {
            let mut core = self.shared.core();
            if self.counted {
                core.direct_open = core.direct_open.saturating_sub(1);
            }
            core.disown(&ids);
            if ids.is_empty() {
                (false, None)
            } else {
                resolve_settles(&mut core, &ids, self.was_ack, |_| false)
            }
        };
        if unbuffered {
            self.shared.arrived.notify_waiters();
        }
        self.release(rel);
        if self.counted {
            // The shutdown's wait for direct settles.
            self.shared.ops_done.notify_waiters();
        }
    }
}

/// Resolve one pending user settle (begun by [`LeaseTable::begin_settle`])
/// of each of `ids`: `settle_ok` when `ok(id)`, else `settle_failed`; the
/// buffer entry of a buffered id no longer tracked is dropped.  A
/// handed-off id (`Core::handoff`) whose settles all ended leaves the
/// hand-off; one restored to buffered (an ack failed) is dropped and
/// returned for release, with a coordinator ticket reserved here (so the
/// release keeps its place among later nacks of the id).  Returns whether
/// a buffer entry was dropped, and the ids to release.
fn resolve_settles(
    core: &mut Core,
    ids: &[String],
    was_ack: bool,
    ok: impl Fn(&str) -> bool,
) -> (bool, Option<(Vec<String>, u64)>) {
    let mut unbuffer: HashSet<&str> = HashSet::new();
    for id in ids {
        let drop_entry = if ok(id) {
            core.leases.settle_ok(id)
        } else {
            core.leases.settle_failed(id, was_ack)
        };
        if drop_entry {
            unbuffer.insert(id.as_str());
        }
    }
    let unbuffered = !unbuffer.is_empty();
    if unbuffered {
        core.buffer
            .retain(|e| !unbuffer.contains(e.ack_id.as_str()));
    }
    (unbuffered, settle_handoff(core, ids))
}

/// After settles of `ids` resolved (direct or through the driver): a
/// handed-off id (`Core::handoff`) whose settles all ended leaves the
/// hand-off; one restored to buffered (an ack failed) is dropped and
/// returned for release, with a coordinator ticket reserved here (so the
/// release keeps its place among later nacks of the id).
pub(crate) fn settle_handoff(core: &mut Core, ids: &[String]) -> Option<(Vec<String>, u64)> {
    let mut release: Vec<String> = Vec::new();
    for id in ids {
        if !core.handoff.contains(id) {
            continue;
        }
        if core.leases.is_buffered(id) {
            core.leases.release(std::slice::from_ref(id));
            core.handoff.remove(id);
            release.push(id.clone());
        } else if !core.leases.contains(id) {
            // Settled, or dropped after failed nacks.
            core.handoff.remove(id);
        }
        // Otherwise other settles of the id are still pending.
    }
    (!release.is_empty()).then(|| {
        let seq = core.leases.reserve(&release, 0);
        (release, seq)
    })
}

/// What [`Tracked`] guards (and the driver) use to release handed-off ids:
/// a background task on the source's runtime `rt` — stored, so a guard
/// dropped outside an entered runtime (another thread, a destructor) still
/// starts it while that runtime lives — bounded by `timeout`.  The ticket
/// is owned before the task is spawned: should the runtime be shutting
/// down and drop the task unpolled, the ticket still ends and the ids are
/// counted in `releases_unconfirmed` (they redeliver when their current
/// lease ends).
pub(crate) fn releaser<T: PullTransport>(
    shared: &Arc<Shared>,
    t: &Arc<T>,
    timeout: Duration,
    rt: tokio::runtime::Handle,
) -> Releaser {
    let shared = shared.clone();
    let t = t.clone();
    Arc::new(move |ids: Vec<String>, seq: u64| {
        let job = ReleaseJob {
            left: ids.len() as u64,
            ticket: Ticket {
                shared: shared.clone(),
                seq,
                ids,
                handed: false,
            },
        };
        rt.spawn(release_handed_off(t.clone(), job, timeout));
    })
}

/// A handed-off release in progress: its ticket, and how many ids are not
/// accounted for yet (counted in `releases_unconfirmed` if the release is
/// dropped before it ends, e.g. by a runtime shutting down).
struct ReleaseJob {
    ticket: Ticket,
    left: u64,
}

impl Drop for ReleaseJob {
    fn drop(&mut self) {
        if self.left > 0 {
            self.ticket.shared.core().stats.releases_unconfirmed += self.left;
        }
    }
}

/// Release (`modifyAckDeadline 0`) buffered ids a shutdown left to a
/// pending ack that then failed (or whose guard was dropped), under the
/// coordinator ticket reserved for them (`job`): sent once it is the
/// oldest left for each id, all within `timeout`.  Failures (or running out of time) are counted in
/// `releases_unconfirmed`; the message then redelivers when its current
/// lease ends.
async fn release_handed_off<T: PullTransport>(t: Arc<T>, mut job: ReleaseJob, timeout: Duration) {
    let shared = job.ticket.shared.clone();
    let seq = job.ticket.seq;
    let ids = job.ticket.ids.clone();
    let deadline = deadline_after(Instant::now(), timeout);
    let ids = loop {
        let notified = shared.ops_done.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let core = shared.core();
            let ids = core.leases.ticket_ids(&ids, seq);
            if ids.is_empty() || core.leases.is_head(&ids, seq) {
                break ids;
            }
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            // `job` counts what is left as unconfirmed.
            return;
        }
    };
    // Ids resolved meanwhile need no release.
    job.left = ids.len() as u64;
    for chunk in t.chunk_ack_ids(&ids) {
        let n = chunk.len() as u64;
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            // `job` counts what is left as unconfirmed.
            break;
        }
        shared
            .core()
            .leases
            .mark_sent(&chunk, seq, Instant::now(), false);
        let r = run_verb(&*t, Verb::Modack(0), &chunk, left).await;
        job.left -= n;
        {
            let mut core = shared.core();
            // A nack: no fence whatever the outcome.
            core.leases.end_ticket(&chunk, seq, false);
            match r {
                Ok(()) => {
                    // A fenced id's release may be overtaken: unconfirmed.
                    let fenced = fenced_wait(&core.leases, &chunk, Instant::now())
                        .map_or(0, |(k, _)| k as u64);
                    core.stats.releases_unconfirmed += fenced;
                }
                Err(_) => {
                    core.stats.settle_errors += 1;
                    core.stats.releases_unconfirmed += n;
                }
            }
        }
        shared.ops_done.notify_waiters();
    }
    drop(job);
}

// ---------------------------------------------------------------------------
// Handle
// ---------------------------------------------------------------------------

/// The public face of a persistent source: forwards to the driver task over
/// a channel and reads shared state directly.
pub(crate) struct PersistentHandle<T: PullTransport> {
    transport: Arc<T>,
    shared: Arc<Shared>,
    /// Bounded ([`SETTLE_QUEUE_MAX`]): settles feel backpressure.
    cmd: mpsc::Sender<Command>,
    settle_timeout: Duration,
    /// Releases handed-off ids on the source's runtime ([`releaser`]).
    release: Releaser,
}

/// Spawn the driver for `transport` and return the handle.  Must be called
/// inside a Tokio runtime; returns a `Configuration` error otherwise.
pub(crate) fn spawn<T: PullTransport>(
    transport: T,
    cfg: PersistentConfig,
) -> Result<Arc<dyn PersistentSource>, ToolError> {
    let rt = tokio::runtime::Handle::try_current().map_err(|_| {
        ToolError::Configuration(format!(
            "subscription[{}] a persistent source must be built inside a Tokio runtime",
            transport.source_name()
        ))
    })?;
    let (cfg, clamped) = cfg.validated();
    if !clamped.is_empty() {
        tracing::warn!(
            source = transport.source_name(),
            fields = ?clamped,
            "persistent source config values outside their documented range were clamped"
        );
    }
    let transport = Arc::new(transport);
    let shared = Arc::new(Shared::new(cfg.lease_params()));
    let (tx, rx) = mpsc::channel(SETTLE_QUEUE_MAX);
    let settle_timeout = cfg.settle_timeout;
    let release = releaser(&shared, &transport, settle_timeout, rt.clone());
    let driver = Driver::new(transport.clone(), shared.clone(), cfg, rx);
    rt.spawn(driver.run());
    Ok(Arc::new(PersistentHandle {
        transport,
        shared,
        cmd: tx,
        settle_timeout,
        release,
    }))
}

/// Map a disposition to the request verb, validating the nack delay before
/// any I/O (same rule and message as the bounded Pub/Sub source).
fn verb_for(disposition: AckDisposition, source: &str) -> Result<Verb, ToolError> {
    match disposition {
        AckDisposition::Ack | AckDisposition::Term => Ok(Verb::Ack),
        AckDisposition::Nack { delay_ms } => {
            let ms = delay_ms.unwrap_or(0);
            if ms > NACK_DELAY_MAX_MS {
                return Err(ToolError::Configuration(format!(
                    "subscription[{}] nack_delay_ms must be within 0..={}",
                    source, NACK_DELAY_MAX_MS
                )));
            }
            Ok(Verb::Modack((ms / 1000) as u32))
        }
    }
}

/// Ids with duplicates removed, first occurrence order kept.
fn dedup(ids: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    ids.iter()
        .filter(|id| seen.insert(id.as_str()))
        .cloned()
        .collect()
}

/// `(count, longest time left)` of the `ids` under an ambiguity fence at
/// `now`, if any.
pub(crate) fn fenced_wait(
    leases: &LeaseTable,
    ids: &[String],
    now: Instant,
) -> Option<(usize, Duration)> {
    let mut n = 0;
    let mut left = Duration::ZERO;
    for id in ids {
        if let Some(until) = leases.fenced_until(id, now) {
            n += 1;
            left = left.max(until.saturating_duration_since(now));
        }
    }
    (n > 0).then_some((n, left))
}

/// The redacted error of a nack whose request the driver abandoned at
/// shutdown (sent, outcome unknown; not re-sent).
pub(crate) fn abandoned_error(source: &str, n: usize) -> String {
    format!(
        "subscription[{}] modifyAckDeadline for {} id(s) was in flight when the source shut \
         down; not confirmed (it may still apply)",
        source, n
    )
}

/// The redacted error of a nack that was sent but cannot be reported as
/// cleanly applied (no ids, counts and seconds only).
pub(crate) fn fenced_error(source: &str, n: usize, left: Duration) -> String {
    format!(
        "subscription[{}] modifyAckDeadline sent for {} id(s), but an earlier positive \
         modifyAckDeadline of them (a lease extension or a delayed nack) had an unknown outcome \
         and may still apply after it; redelivery may be delayed by up to {} s",
        source,
        n,
        left.as_secs().max(1)
    )
}

fn empty_outcome() -> PollOutcome {
    PollOutcome {
        messages: Vec::new(),
        acked: false,
        ack_ids: Vec::new(),
        ack_error: None,
    }
}

impl<T: PullTransport> PersistentHandle<T> {
    fn name(&self) -> &'static str {
        self.transport.source_name()
    }

    /// Reserve a ticket for a nack of `ids` (see [`LeaseTable::reserve`]).
    fn ticket(&self, core: &mut Core, ids: &[String], secs: u32) -> Ticket {
        Ticket {
            shared: self.shared.clone(),
            seq: core.leases.reserve(ids, secs),
            ids: ids.to_vec(),
            handed: false,
        }
    }

    /// Unary settle straight on the transport (the settle channel is closed
    /// or the driver handed the settle back).
    ///
    /// Goes through the same per-id coordinator as the driver: a nack sends
    /// the ids still holding its `ticket` once that ticket is the oldest
    /// left for each of them (within `deadline`) — after every earlier
    /// `modifyAckDeadline` of those ids, queued, in flight or direct.  A
    /// positive one with an unknown outcome fences its ids.  A nack of an id
    /// still under an ambiguity fence is sent anyway, but reported as
    /// failed: the earlier request may still apply after it.  The ids
    /// `tracked` registered are split from the foreign ones before
    /// anything waits: the local ids wait for their own turn (per id, so an
    /// earlier pending request of a foreign id does not hold them up), are
    /// sent and resolved first; `tracked` is then dropped (ending its
    /// `Core::direct_open` count) before the foreign ids wait for their
    /// turn and are sent, in separate chunks, so neither a stalled foreign
    /// chunk nor an earlier request of a foreign id holds up a shutdown.
    /// The chunks are attempted sequentially within `deadline`, and the
    /// remaining chunks fail without being sent once it has passed.  The
    /// statistics follow the driver's rules (`acked` /
    /// `nacked` / `fenced_nacks` per id of a successful chunk,
    /// `settle_errors` per failed chunk, `unknown_settles` per id not
    /// outstanding here).  `prior`: an error the driver already reported
    /// for ids it resolved (it wins).  `tracked`: the settle's registrations
    /// in the lease table — made here (the driver still tracked the ids),
    /// or, on a hand-back, those of ids the shutdown left to it, which the
    /// driver transferred; their lease state and buffer entries follow
    /// each chunk's outcome as in the driver.  `None` when the driver
    /// resolved or dropped every registration (a hand-back of ids whose
    /// leases it dropped) or no longer tracks anything.
    #[allow(clippy::too_many_arguments)]
    async fn direct_settle(
        &self,
        ids: &[String],
        verb: Verb,
        ticket: Option<Ticket>,
        mut tracked: Option<Tracked>,
        deadline: Instant,
        wait: Duration,
        prior: Option<String>,
    ) -> Result<(), String> {
        let name = self.name();
        let timed_out = || {
            format!(
                "subscription[{}] {} timed out after {} ms",
                name,
                verb.name(),
                wait.as_millis()
            )
        };
        // 1. Split before waiting: the ids this settle registered locally
        //    form their own phase, waited for, sent and resolved first;
        //    then the guard is dropped (the shutdown stops waiting for this
        //    settle) and only then the foreign ids wait for their turn.  A
        //    nack's ticket orders each id on its own, so a pending earlier
        //    request of a foreign id never holds up the local ones.
        let seq = ticket.as_ref().map(|t| t.seq);
        let phases: Vec<Vec<String>> = match tracked.as_ref() {
            Some(tr) => {
                let mine: HashSet<&str> = tr.ids.iter().map(String::as_str).collect();
                let (local, foreign): (Vec<String>, Vec<String>) = ids
                    .iter()
                    .cloned()
                    .partition(|id| mine.contains(id.as_str()));
                vec![local, foreign]
            }
            None => vec![ids.to_vec()],
        };
        let t = self.transport.clone();
        let mut first_err: Option<String> = None;
        let mut fenced: Option<(usize, Duration)> = None;
        'phases: for (phase, ids) in phases.into_iter().enumerate() {
            if phase > 0 {
                // Every local registration is resolved (any left over — not
                // named in this call — ends as failed, as at the end).
                drop(tracked.take());
            }
            if ids.is_empty() {
                continue;
            }
            // 2. Per-id order: start once this ticket is the oldest left
            //    for every id of this phase it still holds.
            let (ids, fenced_ids) = loop {
                let notified = self.shared.ops_done.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut core = self.shared.core();
                    let now = Instant::now();
                    core.leases.prune_fences(now);
                    let ids = match seq {
                        Some(seq) => core.leases.ticket_ids(&ids, seq),
                        None => ids.clone(),
                    };
                    if ids.is_empty() {
                        // Everything was resolved by the driver.
                        continue 'phases;
                    }
                    if seq.is_none_or(|seq| core.leases.is_head(&ids, seq)) {
                        let unknown = ids.iter().filter(|id| !core.leases.contains(id)).count();
                        core.stats.unknown_settles += unknown as u64;
                        if verb == Verb::Ack {
                            break (ids, HashSet::new());
                        }
                        // One snapshot, taken when the request starts: an
                        // earlier ambiguous request may still apply after it.
                        let fenced_ids: HashSet<String> = ids
                            .iter()
                            .filter(|id| core.leases.fenced_until(id, now).is_some())
                            .cloned()
                            .collect();
                        if let Some((n, left)) = fenced_wait(&core.leases, &ids, now) {
                            let (n0, l0) = fenced.unwrap_or((0, Duration::ZERO));
                            fenced = Some((n0 + n, l0.max(left)));
                        }
                        break (ids, fenced_ids);
                    }
                }
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    // `tracked` (if still held) and `ticket` end as failed
                    // when dropped.
                    return Err(prior.or(first_err).unwrap_or_else(|| {
                        format!(
                            "subscription[{}] {} not sent within {} ms: an earlier \
                             modifyAckDeadline of the same id(s) is still pending",
                            name,
                            verb.name(),
                            wait.as_millis()
                        )
                    }));
                }
            };
            // 3. This phase's chunks, in order, within the deadline.
            for chunk in t.chunk_ack_ids(&ids) {
                // The time left is handed to the transport as its own (stage-
                // aware) deadline rather than imposed from outside, so running
                // out of it before anything was sent (credentials) is not
                // reported as ambiguous.  Nothing is sent once it is gone.
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    let (unbuffered, rel) = {
                        let mut core = self.shared.core();
                        core.stats.settle_errors += 1;
                        core.settle_failures += 1;
                        tracked
                            .as_mut()
                            .map_or((false, None), |tr| tr.resolve(&mut core, &chunk, |_| false))
                    };
                    if unbuffered {
                        self.shared.arrived.notify_waiters();
                    }
                    if let Some(tr) = tracked.as_ref() {
                        tr.release(rel);
                    }
                    first_err.get_or_insert_with(timed_out);
                    continue;
                }
                if let Some(seq) = seq {
                    self.shared
                        .core()
                        .leases
                        .mark_sent(&chunk, seq, Instant::now(), false);
                }
                let r = run_verb(&*t, verb, &chunk, self.settle_timeout.min(left)).await;
                let mut fenced_now = false;
                let mut cleared = false;
                let mut unbuffered = false;
                let mut rel = None;
                {
                    let mut core = self.shared.core();
                    if let Some(seq) = seq {
                        fenced_now = core.leases.end_ticket(
                            &chunk,
                            seq,
                            matches!(&r, Err(e) if e.ambiguous),
                        );
                    }
                    match (&r, verb) {
                        (Ok(()), Verb::Ack) => {
                            core.stats.acked += chunk.len() as u64;
                            core.settled_ok += chunk.len() as u64;
                            for id in &chunk {
                                cleared |= core.leases.clear_fence(id);
                            }
                        }
                        (Ok(()), Verb::Modack(_)) => {
                            let k =
                                chunk.iter().filter(|id| fenced_ids.contains(*id)).count() as u64;
                            core.stats.fenced_nacks += k;
                            core.stats.nacked += chunk.len() as u64 - k;
                            core.settled_ok += chunk.len() as u64 - k;
                        }
                        (Err(e), _) => {
                            core.stats.settle_errors += 1;
                            core.settle_failures += 1;
                            first_err.get_or_insert_with(|| e.message.clone());
                        }
                    }
                    // Lease state and buffer, per id: confirmed (a nack of a
                    // fenced id excepted) or failed, as in `Driver::on_chunk`.
                    if let Some(tr) = tracked.as_mut() {
                        (unbuffered, rel) = tr.resolve(&mut core, &chunk, |id| match (&r, verb) {
                            (Ok(()), Verb::Ack) => true,
                            (Ok(()), Verb::Modack(_)) => !fenced_ids.contains(id),
                            (Err(_), _) => false,
                        });
                    }
                }
                if unbuffered {
                    // A FIFO `poll` behind a settling buffered entry may proceed.
                    self.shared.arrived.notify_waiters();
                }
                if let Some(tr) = tracked.as_ref() {
                    tr.release(rel);
                }
                if seq.is_some() {
                    self.shared.ops_done.notify_waiters();
                }
                if fenced_now {
                    ensure_janitor(&self.shared);
                }
                if cleared {
                    fences_changed(&self.shared);
                }
            }
        }
        drop(ticket);
        drop(tracked);
        if let Some(e) = prior.or(first_err) {
            return Err(e);
        }
        match fenced {
            Some((n, left)) => Err(fenced_error(name, n, left)),
            None => Ok(()),
        }
    }

    /// Settle through the driver (opportunistic batching), waiting up to
    /// `wait` for confirmation; falls back to a direct call when the driver
    /// has exited or hands the settle back.  The settle channel is bounded:
    /// a caller waits (within `wait`) for room, and gets an error that
    /// nothing was sent when none frees up in time.
    ///
    /// A nack takes its coordinator ticket in the same step (under the
    /// shared lock) as it enters the channel, so tickets and the channel
    /// share one order; once the channel is closed it takes one for the
    /// direct path, after every nack already accepted.
    async fn settle(&self, ids: Vec<String>, verb: Verb, wait: Duration) -> Result<(), String> {
        let deadline = deadline_after(Instant::now(), wait);
        let permit = match tokio::time::timeout_at(deadline, self.cmd.reserve()).await {
            Ok(Ok(p)) => p,
            // The channel is closed (shutdown) or the driver exited: call
            // directly.  While the driver still tracks leases (a
            // `NackBuffered` shutdown still flushing), the settle is
            // registered in the lease table in the same step as its
            // ticket, as the driver registers a queued one: the shutdown's
            // buffer release then leaves the ids to it.
            Ok(Err(_)) => {
                let (ticket, tracked) = {
                    let mut core = self.shared.core();
                    let ticket = match verb {
                        Verb::Modack(secs) => Some(self.ticket(&mut core, &ids, secs)),
                        Verb::Ack => None,
                    };
                    // Only ids outstanding on this handle are registered,
                    // owned and waited for: a foreign id (settled here for
                    // another handle) cannot restore anything in the local
                    // buffer, so the shutdown never waits for it.  Every
                    // id is still attempted and counted below (local ones
                    // first, in their own chunks).
                    let local: Vec<String> = if core.finished {
                        Vec::new()
                    } else {
                        ids.iter()
                            .filter(|id| core.leases.contains(id))
                            .cloned()
                            .collect()
                    };
                    let tracked = (!local.is_empty()).then(|| {
                        core.leases.begin_settle(&local);
                        // Registered before the release phase: the
                        // shutdown waits for it before releasing.
                        let counted = !core.direct_closed;
                        if counted {
                            core.direct_open += 1;
                        }
                        Tracked::new(
                            self.shared.clone(),
                            &mut core,
                            local,
                            verb == Verb::Ack,
                            counted,
                            self.release.clone(),
                        )
                    });
                    (ticket, tracked)
                };
                return self
                    .direct_settle(&ids, verb, ticket, tracked, deadline, wait, None)
                    .await;
            }
            Err(_) => {
                return Err(format!(
                    "subscription[{}] {} not sent within {} ms: the settle queue is full",
                    self.name(),
                    verb.name(),
                    wait.as_millis()
                ))
            }
        };
        let (tx, rx) = oneshot::channel();
        let mut ticket = {
            let mut core = self.shared.core();
            let ticket = match verb {
                Verb::Modack(secs) => Some(self.ticket(&mut core, &ids, secs)),
                Verb::Ack => None,
            };
            permit.send(Command::Settle {
                ids: ids.clone(),
                verb,
                seq: ticket.as_ref().map(|t| t.seq),
                reply: tx,
            });
            ticket
        };
        if let Some(t) = ticket.as_mut() {
            t.handed = true;
        }
        let (prior, tracked, unresolved) = match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Reply::Done(r))) => return r,
            // The driver exited before resolving it: call directly, only
            // for the ids it had not resolved.  With the registrations of
            // ids the shutdown left to this settle (`Core::handoff`),
            // which now follow the direct outcome.
            Ok(Ok(Reply::Fallback {
                prior,
                tracked,
                unresolved,
            })) => (prior, tracked, unresolved),
            // Dropped without an answer (the driver died): what it may
            // have resolved is unknown.
            Ok(Err(_)) => {
                let missing = ticket.as_ref().is_some_and(|t| {
                    self.shared.core().leases.ticket_ids(&ids, t.seq).len() < ids.len()
                });
                let prior = missing.then(|| {
                    format!(
                        "subscription[{}] {} not confirmed: the source stopped while sending it \
                         (it may still apply)",
                        self.name(),
                        verb.name()
                    )
                });
                (prior, None, None)
            }
            Err(_) => {
                return Err(format!(
                    "subscription[{}] {} not confirmed within {} ms (it may still apply)",
                    self.name(),
                    verb.name(),
                    wait.as_millis()
                ))
            }
        };
        if let Some(t) = ticket.as_mut() {
            t.handed = false;
        }
        // The driver registered this settle itself (and dropped its
        // leases when it handed it back, but for handed-off ids, whose
        // registrations come back in `tracked`): not registered again.
        // Ids the driver already resolved (completed chunks of a
        // multi-chunk settle) are not sent again.
        let send = unresolved.unwrap_or(ids);
        self.direct_settle(&send, verb, ticket, tracked, deadline, wait, prior)
            .await
    }
}

#[async_trait]
impl<T: PullTransport> SourceClient for PersistentHandle<T> {
    fn source_name(&self) -> &'static str {
        self.name()
    }

    /// Drain up to `opts.batch` buffered messages, waiting at most
    /// `min(opts.timeout_ms, POLL_TIMEOUT_MAX_MS)` for the first one.  No
    /// network pull happens here, so there is no real-Pub/Sub floor.
    ///
    /// Expiry and hand-out are one step under the shared lock: leases that
    /// lapsed or reached `max_lease` are evicted first (a `max_lease` nack
    /// is left to the driver), and only messages whose lease is still valid
    /// at that instant are handed out.
    async fn poll(&self, opts: &PollOptions) -> Result<PollOutcome, ToolError> {
        let wait = Duration::from_millis(opts.timeout_ms.min(POLL_TIMEOUT_MAX_MS));
        let deadline = Instant::now() + wait;
        let batch = opts.batch.clamp(1, POLL_BATCH_MAX) as usize;
        let mut wake = false;
        let taken: Vec<Buffered> = loop {
            let notified = self.shared.arrived.notified();
            tokio::pin!(notified);
            // Register before checking, so a wake-up between the check and
            // the wait is not lost.
            notified.as_mut().enable();
            let got = {
                let mut guard = self.shared.core();
                let core = &mut *guard;
                // Shutting down: buffered messages are being released, not
                // handed out.
                if core.shut_down {
                    return Ok(empty_outcome());
                }
                let now = Instant::now();
                wake |= core.expire_due(now);
                // Strict FIFO: stop at the first buffered message that is not
                // deliverable right now instead of handing out later ones
                // first.  That is one whose assumed lease ran out while an
                // extension is in flight (it stays buffered until that
                // resolves), or one with a user settle pending (acked /
                // nacked while buffered): it leaves the buffer once the
                // settle is confirmed, or becomes deliverable again in place
                // if it fails — either way before any later entry is handed
                // out.  The driver wakes waiting polls when either resolves.
                let mut taken: Vec<Buffered> = Vec::new();
                while taken.len() < batch {
                    match core.buffer.front() {
                        Some(b) if core.leases.deliverable(&b.ack_id, now) => {
                            taken.extend(core.buffer.pop_front());
                        }
                        _ => break,
                    }
                }
                if !taken.is_empty() {
                    let ids: Vec<String> = taken.iter().map(|b| b.ack_id.clone()).collect();
                    match opts.ack {
                        AckMode::Defer | AckMode::OnSuccess | AckMode::Auto => {
                            core.leases.mark_handed_out(&ids)
                        }
                        AckMode::Manual | AckMode::None => {
                            // Dropped at once, or reset to 10 s by the
                            // driver first when the handle had extended it.
                            core.leases.hand_off(&ids);
                            wake = true;
                        }
                    }
                    core.stats.delivered += taken.len() as u64;
                    Some(taken)
                } else if core.buffer.is_empty() && core.failed.is_some() {
                    // After a permanent failure, already-buffered messages
                    // are returned first, then the error.
                    let reason = core.failed.clone().unwrap_or_default();
                    return Err(ToolError::ExecutionFailed(reason));
                } else {
                    None
                }
            };
            if let Some(taken) = got {
                break taken;
            }
            if wake {
                self.shared.wake.notify_one();
                wake = false;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Ok(empty_outcome());
            }
        };
        if wake {
            // Capacity was freed or a release is pending: let the driver act.
            self.shared.wake.notify_one();
        }

        let ack_ids: Vec<String> = taken.iter().map(|b| b.ack_id.clone()).collect();
        let messages: Vec<PolledMessage> = taken.into_iter().map(|b| b.message).collect();

        if opts.ack.should_ack() {
            return Ok(
                match self.settle(ack_ids.clone(), Verb::Ack, POLL_ACK_WAIT).await {
                    Ok(()) => PollOutcome {
                        messages,
                        acked: true,
                        ack_ids: Vec::new(),
                        ack_error: None,
                    },
                    Err(msg) => PollOutcome {
                        messages,
                        acked: false,
                        ack_ids,
                        ack_error: Some(ToolError::ExecutionFailed(msg).to_string()),
                    },
                },
            );
        }
        Ok(PollOutcome {
            messages,
            acked: false,
            ack_ids: if opts.ack.surfaces_ack_ids() {
                ack_ids
            } else {
                Vec::new()
            },
            ack_error: None,
        })
    }

    /// Settle ids through the handle.  Ids that are not outstanding here are
    /// forwarded anyway (handles are process-independent); duplicates within
    /// one call are collapsed.  `disposed` counts distinct ids.
    async fn ack(
        &self,
        ack_ids: &[String],
        disposition: AckDisposition,
    ) -> Result<AckReport, ToolError> {
        if ack_ids.is_empty() {
            return Ok(AckReport::default());
        }
        let verb = verb_for(disposition, self.name())?;
        let ids = dedup(ack_ids);
        let n = ids.len();
        let wait = self.settle_timeout + Duration::from_secs(1);
        self.settle(ids, verb, wait)
            .await
            .map(|()| AckReport {
                disposed: n,
                errors: Vec::new(),
            })
            .map_err(ToolError::ExecutionFailed)
    }
}

#[async_trait]
impl<T: PullTransport> PersistentSource for PersistentHandle<T> {
    fn stats(&self) -> PersistentStats {
        let core = self.shared.core();
        let mut s = core.stats.clone();
        let (msgs, bytes) = core.leases.outstanding();
        s.outstanding_messages = msgs;
        s.outstanding_bytes = bytes;
        s.buffered_messages = core.buffer.len() as u64;
        s.oldest_unsettled_age_ms = core
            .leases
            .oldest_age(Instant::now())
            .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        s.paused = core.paused;
        s
    }

    fn health(&self) -> SourceHealth {
        let core = self.shared.core();
        if core.finished {
            SourceHealth::ShutDown
        } else if let Some(reason) = &core.failed {
            SourceHealth::Failed {
                reason: reason.clone(),
            }
        } else if core.paused {
            SourceHealth::Paused
        } else {
            core.health.clone()
        }
    }

    async fn pause(&self) {
        {
            let mut core = self.shared.core();
            if core.finished || core.shut_down || core.failed.is_some() {
                return;
            }
            core.paused = true;
        }
        // Coalesced: repeated calls store at most one wake-up.
        self.shared.wake.notify_one();
    }

    async fn resume(&self) {
        {
            let mut core = self.shared.core();
            if core.finished || core.shut_down || core.failed.is_some() {
                return;
            }
            core.paused = false;
        }
        self.shared.wake.notify_one();
    }

    async fn shutdown(&self, mode: ShutdownMode, within: Duration) -> ShutdownReport {
        let deadline = deadline_after(Instant::now(), within);
        // Subscribe before electing, so a report published in between is
        // seen.
        let mut rx = self.shared.report.subscribe();
        // Election, parameters and submission are one synchronous step: a
        // caller cancelled after this point has already handed its mode and
        // deadline to the driver, which publishes the report itself.
        // The signal is separate from the settle channel, so it never waits
        // behind a settle backlog.
        let (first, wait_until) = {
            let mut req = self.shared.shutdown_req();
            match *req {
                Some((_, first_deadline)) => (false, deadline.min(first_deadline)),
                None => {
                    *req = Some((mode, deadline));
                    self.shared.shutdown_signal.notify_one();
                    if self.cmd.is_closed() {
                        // The driver is already gone (cannot normally happen
                        // while the handle lives); nothing left to do.
                        self.shared.publish_report(ShutdownReport::default());
                    }
                    (true, deadline)
                }
            }
        };
        // The driver honours its deadline itself; the small grace only
        // covers scheduling noise.
        let until = wait_until.checked_add(SHUTDOWN_GRACE).unwrap_or(wait_until);
        let published = tokio::time::timeout_at(until, rx.wait_for(Option::is_some))
            .await
            .ok()
            .and_then(Result::ok)
            .and_then(|r| (*r).clone());
        let mut report = published.unwrap_or(ShutdownReport {
            timed_out: true,
            ..Default::default()
        });
        report.repeat = !first;
        report
    }

    fn as_source_client(&self) -> &dyn SourceClient {
        self
    }
}
