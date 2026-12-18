//! The persistent source's driver task: one `tokio::select!` loop per source
//! over the in-flight pull, the command channel, the in-flight settle batch,
//! in-flight lease requests and a timer (lease deadlines / backoff).
//!
//! **modAck ordering.**  Every `modifyAckDeadline` the driver sends — lease
//! extensions, source releases (`max_lease` nack, `manual` / `none` reset)
//! and user nacks with or without a delay — is tracked per ack id in the
//! shared coordinator ([`super::lease::LeaseTable::reserve`]), which the
//! direct path uses too.  A user nack takes its ticket when it is
//! submitted, atomically with entering the settle channel, so the channel,
//! the driver's queue and the tickets share one order, and a direct call
//! (made once the channel is closed) always comes after every nack already
//! accepted.  A `modifyAckDeadline` for an id is only sent once every
//! earlier ticket of that id — queued, in flight or direct — has resolved
//! (user nacks of one id keep their submission order), and no extension is
//! started for an id that has one reserved or is settling or releasing, so
//! a positive request can never complete after — and undo — a nack.  When
//! the driver exits, the nacks it still holds unsent are handed back to
//! their callers with their tickets ([`Reply::Fallback`]), which send them
//! directly in their original place; the ones it sent are abandoned
//! (fenced).  A positive request whose outcome is unknown (timeout,
//! transport failure after sending, retryable HTTP status, or abandoned at
//! shutdown) leaves an ambiguity fence on its ids ([`super::lease`]): a later
//! nack of a fenced id is still sent but reported as failed, and a source
//! release is kept and re-sent after the fence instead of being reported
//! done.
//!
//! **Fairness and bounds.**  The event loop uses an unbiased
//! `tokio::select!`, so a sustained stream of settles cannot starve the pull,
//! the settle batch or lease completions.  Settles arrive over a bounded
//! channel ([`SETTLE_QUEUE_MAX`]) and the driver stops receiving while its own
//! queue is full, so callers feel backpressure instead of growing memory.
//! Wake-ups (`pause` / `resume`, capacity freed) are coalesced in a `Notify`,
//! and shutdown is a separate signal checked before every event, so it never
//! waits behind a settle backlog.
//!
//! **Shutdown report.**  The driver itself publishes the final
//! [`ShutdownReport`] into shared state, so it survives a cancelled
//! `shutdown()` caller.
//!
//! Logging uses static labels and counts only — never ids, URLs, resource
//! paths or error text.

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

/// Capacity of the settle channel, and the most settle callers the driver
/// queues before it stops receiving (backpressure).  At shutdown the driver
/// admits at most this many more already-sent commands into its queue (and
/// stops at the shutdown deadline), so the queue never holds more than twice
/// this.
pub(crate) const SETTLE_QUEUE_MAX: usize = 1024;

/// Chunks of one settle batch in flight at once.  A batch has one absolute
/// deadline (`settle_timeout` from its start); chunks not started by then
/// are failed without being sent.
pub(crate) const SETTLE_CHUNK_CONCURRENCY: usize = 4;

use super::backoff::Backoff;
use super::transport::{ErrorClass, PullTransport, Received, TransportError};
use super::{
    Buffered, PersistentConfig, Releaser, Shared, ShutdownMode, ShutdownReport, SourceHealth,
    Tracked, DROP_GRACE, EMPTY_PULL_MIN_SPACING, LEASE_RETRY,
};

/// A settle / lease request verb.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Verb {
    /// `acknowledge` (ack and term).
    Ack,
    /// `modifyAckDeadline` to the given seconds (`0` = nack now).
    Modack(u32),
}

impl Verb {
    pub fn name(&self) -> &'static str {
        match self {
            Verb::Ack => "acknowledge",
            Verb::Modack(_) => "modifyAckDeadline",
        }
    }
}

/// Slack [`run_verb`]'s backstop allows past the transport's own deadline.
/// Shorter than [`super::lease::FENCE_MARGIN`], so the ambiguity fence of a
/// request cut off by the backstop still covers it, and reserved (with
/// `settle_timeout`) by the `max_lease` calculation, so a success accepted
/// this late still never sets a deadline past `max_lease`.
pub(crate) const VERB_BACKSTOP_GRACE: Duration = Duration::from_secs(1);
const _: () = assert!(VERB_BACKSTOP_GRACE.as_millis() < super::lease::FENCE_MARGIN.as_millis());

/// Seconds of an extension scheduled with `secs`, sent at `now`: re-capped
/// (rounded down) by the time left until `limit`, the latest deadline it
/// may set (see [`super::lease::LeaseTable::ext_limit_of`]).
pub(crate) fn send_secs(secs: u32, limit: Option<Instant>, now: Instant) -> u32 {
    match limit {
        Some(limit) => {
            let left = limit.saturating_duration_since(now).as_secs();
            secs.min(u32::try_from(left).unwrap_or(u32::MAX))
        }
        None => secs,
    }
}

/// One request for one chunk, bounded by `timeout`.
///
/// The transport enforces `timeout` itself, as one absolute deadline over
/// credential acquisition, the request and the response, and it alone knows
/// whether transmission had begun when that deadline hit: a timeout while
/// acquiring credentials or connecting is non-`ambiguous`, one after the
/// request stage began is `ambiguous`.  `run_verb` therefore does not race the transport
/// with a second deadline of the same length (which, starting first, would
/// win and turn every pre-send timeout into an ambiguous one); it only adds
/// a backstop [`VERB_BACKSTOP_GRACE`] later for a transport that does not
/// honour its deadline, and that backstop's timeout is conservatively
/// `ambiguous` (the stage is unknown).
pub(crate) async fn run_verb<T: PullTransport>(
    t: &T,
    verb: Verb,
    ids: &[String],
    timeout: Duration,
) -> Result<(), TransportError> {
    let call = async {
        match verb {
            Verb::Ack => t.acknowledge(ids, timeout).await,
            Verb::Modack(secs) => t.modify_ack_deadline(ids, secs, timeout).await,
        }
    };
    match tokio::time::timeout(timeout.saturating_add(VERB_BACKSTOP_GRACE), call).await {
        Ok(r) => r,
        Err(_) => Err(TransportError::timeout(format!(
            "subscription[{}] {} timed out after {} ms",
            t.source_name(),
            verb.name(),
            timeout.as_millis()
        ))),
    }
}

/// Handle → driver messages over the bounded settle channel.  Wake-ups and
/// shutdown are not commands: they go through [`Shared`]'s `wake` /
/// `shutdown_signal` so they are coalesced and never queue behind settles.
pub(crate) enum Command {
    /// Settle ids (already de-duplicated and validated) and reply with the
    /// redacted error of any failed chunk containing them.  A nack carries
    /// its coordinator ticket (`seq`), reserved by its caller.
    Settle {
        ids: Vec<String>,
        verb: Verb,
        seq: Option<u64>,
        reply: oneshot::Sender<Reply>,
    },
}

/// The driver's answer to a settle caller.
#[derive(Debug)]
pub(crate) enum Reply {
    /// Every id resolved: the caller's outcome.
    Done(Result<(), String>),
    /// The driver exited before resolving every id.  The caller sends
    /// `unresolved` directly (every id when `None`); a nack only those of
    /// them still holding its ticket (in its original place).  The others
    /// were resolved (completed chunks of a multi-chunk settle, never sent
    /// again) or abandoned by the driver, with `prior`, the redacted error
    /// of a failed one, if any.  `tracked` carries the caller's
    /// still-pending registrations of ids the shutdown left to it
    /// (`Core::handoff`), so their leases follow the direct outcome;
    /// dropping it (the caller is gone or cancelled) resolves them as
    /// failed, which releases a buffered message whose ack failed.
    Fallback {
        prior: Option<String>,
        tracked: Option<Tracked>,
        unresolved: Option<Vec<String>>,
    },
}

impl Reply {
    /// Hand a settle back untouched: every id is re-sent directly.
    fn fallback() -> Self {
        Reply::Fallback {
            prior: None,
            tracked: None,
            unresolved: None,
        }
    }
}

struct PendingSettle {
    ids: Vec<String>,
    verb: Verb,
    seq: Option<u64>,
    reply: Option<oneshot::Sender<Reply>>,
}

/// `(verb, chunk, sent_at, result)` of one settle request.
type ChunkResult = (Verb, Vec<String>, Instant, Result<(), TransportError>);

/// What one caller of a settle batch is still waiting for.
#[derive(Default)]
struct CallerState {
    /// Ids not resolved yet (the caller is answered at zero).
    left: usize,
    /// The redacted error of the first failed chunk with one of its ids.
    err: Option<String>,
    /// Its nacks sent for ids under an ambiguity fence.
    fenced: usize,
}

/// The settle batch in flight: its chunks run grouped by verb (a group
/// starts once the previous one finished, so an `acknowledge` and a
/// `modifyAckDeadline` of one id keep their order), at most
/// [`SETTLE_CHUNK_CONCURRENCY`] at a time, all within one absolute
/// `deadline`.  Each chunk's outcome is applied (lease state, per-id
/// request tracking, fences) as soon as it completes, and a caller is
/// answered once all of its ids are resolved.
struct SettleBatch {
    deadline: Instant,
    /// Chunks not started yet, in send order.
    unsent: VecDeque<(Verb, Vec<String>)>,
    inflight: FuturesUnordered<BoxFut<ChunkResult>>,
    /// Verb of the chunks in `inflight`.
    inflight_verb: Option<Verb>,
    callers: Vec<PendingSettle>,
    state: Vec<CallerState>,
    /// `(verb, id)` -> the callers settling that id with that verb.
    index: HashMap<(Verb, String), Vec<usize>>,
    /// Nacked id -> the ticket its (single) caller in this batch holds.
    seq_of: HashMap<String, u64>,
    /// Nacked ids under an ambiguity fence when the batch was sent, with
    /// the longest time left on those fences.
    fenced: HashSet<String>,
    fence_left: Duration,
    /// Failed requests and fenced nacks so far (logged once at the end).
    failed: u64,
    fenced_nacks: u64,
}

#[derive(Debug, Clone, Copy)]
enum LeaseKind {
    /// A positive extension (receipt or periodic).
    Extend(u32),
    /// A source release: `0` = `max_lease` nack, otherwise the reset of a
    /// `manual` / `none` hand-out.
    Release(u32),
}

struct LeaseDone {
    kind: LeaseKind,
    ids: Vec<String>,
    sent_at: Instant,
    result: Result<(), TransportError>,
}

type BoxFut<O> = Pin<Box<dyn Future<Output = O> + Send>>;
type PullResult = (Instant, Result<Vec<Received>, TransportError>);

enum Event {
    Cmd(Option<Command>),
    Pull(PullResult),
    /// One chunk of the settle batch completed.
    Chunk(ChunkResult),
    Lease(LeaseDone),
    /// A timer, a coalesced wake-up or the shutdown signal.
    Timer,
}

enum Step {
    Continue,
    /// The handle was dropped.
    Closed,
    Shutdown {
        mode: ShutdownMode,
        deadline: Instant,
    },
}

async fn poll_opt<F: Future + Unpin>(f: &mut Option<F>) -> F::Output {
    match f.as_mut() {
        Some(f) => f.await,
        None => std::future::pending().await,
    }
}

/// The next completed chunk of the settle batch (pending without one in
/// flight).
async fn next_chunk(batch: &mut Option<SettleBatch>) -> ChunkResult {
    match batch.as_mut() {
        Some(b) if !b.inflight.is_empty() => match b.inflight.next().await {
            Some(r) => r,
            None => std::future::pending().await,
        },
        _ => std::future::pending().await,
    }
}

async fn sleep_opt(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

pub(crate) struct Driver<T: PullTransport> {
    t: Arc<T>,
    shared: Arc<Shared>,
    cfg: PersistentConfig,
    rx: mpsc::Receiver<Command>,
    pull: Option<BoxFut<PullResult>>,
    settle: Option<SettleBatch>,
    queue: Vec<PendingSettle>,
    lease_ops: FuturesUnordered<BoxFut<LeaseDone>>,
    backoff: Backoff,
    next_pull_at: Option<Instant>,
    /// Consecutive refreshable-credential 401s.
    auth_rejections: u32,
    /// Shutdown started: no more pulls.
    stopping: bool,
    /// `maxMessages` of the last pull started.
    last_pull_max: u32,
    /// Lowered `maxMessages` cap after a pull body over its byte limit;
    /// doubles back after each successful pull.
    pull_cap: Option<u32>,
    /// `(settled_ok, settle_failures)` when shutdown started: the report
    /// counts the settles confirmed (or failed) from then until it is
    /// published.
    settle_base: (u64, u64),
    /// Releases handed-off ids whose settle ended failed (see
    /// [`super::releaser`]).
    release: Releaser,
}

impl<T: PullTransport> Driver<T> {
    pub fn new(
        t: Arc<T>,
        shared: Arc<Shared>,
        cfg: PersistentConfig,
        rx: mpsc::Receiver<Command>,
    ) -> Self {
        // Built inside the runtime the driver runs on (see `spawn`).
        let release = super::releaser(
            &shared,
            &t,
            cfg.settle_timeout,
            tokio::runtime::Handle::current(),
        );
        Self {
            release,
            t,
            shared,
            cfg,
            rx,
            pull: None,
            settle: None,
            queue: Vec::new(),
            lease_ops: FuturesUnordered::new(),
            backoff: Backoff::new(),
            next_pull_at: None,
            auth_rejections: 0,
            stopping: false,
            last_pull_max: 0,
            pull_cap: None,
            settle_base: (0, 0),
        }
    }

    fn name(&self) -> &'static str {
        self.t.source_name()
    }

    pub async fn run(mut self) {
        loop {
            match self.step(None).await {
                Step::Continue => {}
                Step::Closed => {
                    tracing::warn!(
                        source = self.name(),
                        grace_ms = DROP_GRACE.as_millis() as u64,
                        "persistent source handle dropped without shutdown; releasing its buffer"
                    );
                    let r = self
                        .shutdown(ShutdownMode::NackBuffered, Instant::now() + DROP_GRACE)
                        .await;
                    self.publish(r);
                    return;
                }
                Step::Shutdown { mode, deadline } => {
                    let r = self.shutdown(mode, deadline).await;
                    // Published here, by the driver, so the report survives a
                    // cancelled or dropped `shutdown()` caller.
                    self.publish(r);
                    return;
                }
            }
        }
    }

    /// Publish the shutdown report.  The settle counts are read and the
    /// report published under one hold of the shared lock, which is also
    /// where every settle (driver or direct) is counted: the report holds
    /// exactly the settles confirmed (or failed) between the start of the
    /// shutdown and its publication.
    fn publish(&self, mut r: ShutdownReport) {
        let core = self.shared.core();
        r.acks_flushed = core.settled_ok - self.settle_base.0;
        r.settle_errors = core.settle_failures - self.settle_base.1;
        self.shared.publish_report(r);
    }

    /// One loop iteration: start whatever is due, wait for one event, handle it.
    async fn step(&mut self, until: Option<Instant>) -> Step {
        // Shutdown has priority over everything queued (checked before any
        // event; it is a separate signal, never behind the settle backlog).
        let shared = self.shared.clone();
        let shutdown_signal = shared.shutdown_signal.notified();
        tokio::pin!(shutdown_signal);
        shutdown_signal.as_mut().enable();
        if !self.stopping {
            if let Some((mode, deadline)) = self.shared.shutdown_requested() {
                return Step::Shutdown { mode, deadline };
            }
        }
        let now = Instant::now();
        self.housekeeping(now);
        let wake = self.next_wake(now, until);
        // Backpressure: stop receiving while the queue is full; senders then
        // wait on the bounded channel.
        let receive = self.queue.len() < SETTLE_QUEUE_MAX;
        let woken = shared.wake.notified();
        // Unbiased: a sustained command stream must not starve the network
        // futures (and vice versa).
        let ev = tokio::select! {
            c = self.rx.recv(), if receive => Event::Cmd(c),
            r = poll_opt(&mut self.pull) => Event::Pull(r),
            r = next_chunk(&mut self.settle) => Event::Chunk(r),
            Some(r) = self.lease_ops.next(), if !self.lease_ops.is_empty() => Event::Lease(r),
            () = sleep_opt(wake) => Event::Timer,
            () = woken => Event::Timer,
            () = &mut shutdown_signal, if !self.stopping => Event::Timer,
        };
        match ev {
            Event::Cmd(None) => return Step::Closed,
            Event::Cmd(Some(c)) => self.on_command(c),
            Event::Pull(r) => {
                self.pull = None;
                self.on_pull(r);
            }
            Event::Chunk(r) => {
                self.on_chunk(r);
                self.pump_settles();
            }
            Event::Lease(d) => self.on_lease(d),
            Event::Timer => {}
        }
        Step::Continue
    }

    /// Expire leases, start due extensions / releases, the next pull and
    /// the next settle batch.
    fn housekeeping(&mut self, now: Instant) {
        let (releases, due, evicted) = {
            let mut core = self.shared.core();
            core.leases.prune_fences(now);
            // Same transition `poll` applies under this lock before handing
            // anything out.
            let evictions = core.stats.buffer_evictions;
            core.expire_due(now);
            let evicted = core.stats.buffer_evictions != evictions;
            let due = core.leases.due_extensions(now);
            (core.leases.take_releases(now), due, evicted)
        };
        if evicted {
            // The buffer's front may have changed: a FIFO `poll` waiting
            // behind an evicted message can proceed.
            self.shared.arrived.notify_waiters();
        }
        for (secs, ids) in releases {
            self.spawn_lease(LeaseKind::Release(secs), ids);
        }
        for (secs, ids) in due {
            self.spawn_lease(LeaseKind::Extend(secs), ids);
        }
        self.maybe_start_pull(now);
        self.maybe_start_settles();
    }

    /// Start every source release that is ready (no request in flight for
    /// its id).
    fn start_releases(&mut self, now: Instant) {
        let releases = self.shared.core().leases.take_releases(now);
        for (secs, ids) in releases {
            self.spawn_lease(LeaseKind::Release(secs), ids);
        }
    }

    fn next_wake(&self, now: Instant, until: Option<Instant>) -> Option<Instant> {
        let mut wake = until;
        let mut consider = |t: Instant| wake = Some(wake.map_or(t, |w| w.min(t)));
        if self.pull.is_none() && !self.stopping {
            if let Some(at) = self.next_pull_at.filter(|at| *at > now) {
                consider(at);
            }
        }
        if let Some(d) = self.shared.core().leases.next_deadline() {
            // Never spin: everything due at `now` was just handled.
            consider(d.max(now + Duration::from_millis(1)));
        }
        wake
    }

    fn maybe_start_pull(&mut self, now: Instant) {
        if self.pull.is_some() || self.stopping {
            return;
        }
        if self.next_pull_at.is_some_and(|at| now < at) {
            return;
        }
        let (max, free_bytes) = {
            let core = self.shared.core();
            if core.paused || core.failed.is_some() || core.shut_down {
                return;
            }
            let (msgs, bytes) = core.leases.outstanding();
            let cap = u64::from(self.cfg.max_outstanding_messages);
            if msgs >= cap || bytes >= self.cfg.max_outstanding_bytes {
                return;
            }
            let per_pull = self.pull_cap.unwrap_or(self.cfg.max_messages_per_pull);
            (
                (cap - msgs).min(u64::from(per_pull)).max(1) as u32,
                self.cfg.max_outstanding_bytes - bytes,
            )
        };
        self.last_pull_max = max;
        let t = self.t.clone();
        let to = self.cfg.pull_timeout;
        self.pull = Some(Box::pin(async move {
            let started = Instant::now();
            let r = match tokio::time::timeout(to, t.pull(max, free_bytes, to)).await {
                Ok(r) => r,
                Err(_) => Err(TransportError::timeout(format!(
                    "subscription[{}] pull timed out after {} ms",
                    t.source_name(),
                    to.as_millis()
                ))),
            };
            (started, r)
        }));
    }

    fn on_pull(&mut self, (started, r): PullResult) {
        let now = Instant::now();
        match r {
            Ok(msgs) => {
                self.auth_rejections = 0;
                self.pull_cap = self
                    .pull_cap
                    .map(|c| c.saturating_mul(2))
                    .filter(|c| *c < self.cfg.max_messages_per_pull);
                let recovered = self.backoff.reset();
                let n = msgs.len();
                let mut new_ids = Vec::with_capacity(n);
                let receipt_secs = {
                    let mut core = self.shared.core();
                    core.stats.pulls += 1;
                    core.stats.received += n as u64;
                    if n == 0 {
                        core.stats.empty_pulls += 1;
                    }
                    if recovered {
                        core.stats.reconnects += 1;
                    }
                    core.health = SourceHealth::Connected;
                    let receipt_secs = core.leases.receipt_secs();
                    for m in msgs {
                        if core.recent.seen(&m.message_id) {
                            core.stats.redeliveries += 1;
                        }
                        if !core.leases.insert(&m.ack_id, m.size_bytes, now) {
                            continue; // same ack id twice: keep one copy
                        }
                        new_ids.push(m.ack_id.clone());
                        core.buffer.push_back(Buffered {
                            ack_id: m.ack_id,
                            message: m.message,
                        });
                    }
                    // `0`: `max_lease` leaves no room for one (see
                    // `LeaseTable::receipt_secs`).
                    let receipt_secs = if self.cfg.receipt_modack {
                        receipt_secs
                    } else {
                        0
                    };
                    if receipt_secs > 0 {
                        core.leases.begin_extension(&new_ids, receipt_secs);
                    }
                    receipt_secs
                };
                if recovered {
                    tracing::info!(source = self.name(), "persistent source pull recovered");
                }
                if !new_ids.is_empty() {
                    if receipt_secs > 0 {
                        self.spawn_lease(LeaseKind::Extend(receipt_secs), new_ids);
                    }
                    self.shared.arrived.notify_waiters();
                }
                self.next_pull_at = if n == 0 {
                    Some((started + EMPTY_PULL_MIN_SPACING).max(now))
                } else {
                    None
                };
            }
            Err(e) => {
                // Only *consecutive* refreshable-credential 401s count: any
                // other outcome resets the counter.
                if !(e.class == ErrorClass::Permanent && e.auth_rejected) {
                    self.auth_rejections = 0;
                }
                self.on_pull_error(e, now);
            }
        }
    }

    fn on_pull_error(&mut self, e: TransportError, now: Instant) {
        match e.class {
            ErrorClass::Timeout => {
                self.shared.core().stats.pull_timeouts += 1;
                self.next_pull_at = None;
            }
            ErrorClass::Transient => {
                if e.body_too_large {
                    // Ask for fewer messages next time (one message
                    // always fits the limit, so this converges).
                    self.pull_cap = Some((self.last_pull_max / 2).max(1));
                }
                self.on_transient(&e, now)
            }
            ErrorClass::Permanent if e.auth_rejected && self.auth_rejections == 0 => {
                // A refreshable credential gets one retry.
                self.auth_rejections += 1;
                self.on_transient(&e, now);
            }
            ErrorClass::Permanent => self.on_permanent(&e),
        }
    }

    fn on_transient(&mut self, e: &TransportError, now: Instant) {
        let jitter = self.backoff.jitter();
        let delay = self
            .backoff
            .next_delay(self.cfg.backoff_initial, self.cfg.backoff_max, jitter);
        let attempt = self.backoff.attempt();
        let retry_in_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.next_pull_at = Some(now + delay);
        {
            let mut core = self.shared.core();
            core.stats.transient_errors += 1;
            if e.invalid_response {
                core.stats.invalid_responses += 1;
            }
            core.health = SourceHealth::Backoff {
                attempt,
                retry_in_ms,
            };
        }
        tracing::warn!(
            source = self.name(),
            attempt,
            retry_in_ms,
            invalid_response = e.invalid_response,
            "persistent source pull failed; backing off"
        );
    }

    fn on_permanent(&mut self, e: &TransportError) {
        {
            let mut core = self.shared.core();
            core.failed = Some(format!(
                "{} (persistent source stopped; build a new source to recover)",
                e.message
            ));
        }
        self.shared.arrived.notify_waiters();
        tracing::error!(
            source = self.name(),
            "persistent source stopped after a permanent pull error"
        );
    }

    fn on_command(&mut self, c: Command) {
        match c {
            Command::Settle {
                ids,
                verb,
                seq,
                reply,
            } => {
                {
                    let mut core = self.shared.core();
                    // Tracked ids become `Settling`: still outstanding, no
                    // longer extended, until the backend confirms.  A
                    // buffered one keeps its buffer entry (`poll` stops in
                    // front of it) so a failure can restore it in place.
                    let unknown = core.leases.begin_settle(&ids);
                    core.stats.unknown_settles += unknown as u64;
                }
                self.queue.push(PendingSettle {
                    ids,
                    verb,
                    seq,
                    reply: Some(reply),
                });
                #[cfg(test)]
                {
                    let backlog = self.queue.len();
                    let mut core = self.shared.core();
                    core.settle_backlog_peak = core.settle_backlog_peak.max(backlog);
                }
            }
        }
    }

    /// Send everything queued as one batch (grouped by verb, chunked) when no
    /// batch is in flight.  A nack (`Modack`) caller whose ticket is not the
    /// oldest left for one of its ids (an earlier `modifyAckDeadline` of it
    /// is reserved or in flight), or with an id that an earlier queued nack
    /// also names, stays queued until that one resolves: per id, nacks are
    /// sent one at a time and in submission order, and the server sees each
    /// one after every earlier positive request.  Tickets enter the channel
    /// in their own order, so what blocks a queued nack is always in flight
    /// or queued ahead of it.
    fn maybe_start_settles(&mut self) {
        if self.settle.is_some() || self.queue.is_empty() {
            return;
        }
        let mut callers = Vec::new();
        let mut blocked = Vec::new();
        {
            let core = self.shared.core();
            // Modack ids named by an earlier caller of this pass (sent or not).
            let mut claimed: HashSet<String> = HashSet::new();
            for c in std::mem::take(&mut self.queue) {
                if !matches!(c.verb, Verb::Modack(_)) {
                    callers.push(c);
                    continue;
                }
                let busy = match c.seq {
                    Some(seq) => !core.leases.is_head(&c.ids, seq),
                    None => c.ids.iter().any(|id| core.leases.op_in_flight(id)),
                } || c.ids.iter().any(|id| claimed.contains(id));
                claimed.extend(c.ids.iter().cloned());
                if busy {
                    blocked.push(c);
                } else {
                    callers.push(c);
                }
            }
        }
        self.queue = blocked;
        if callers.is_empty() {
            return;
        }
        let mut groups: BTreeMap<Verb, Vec<String>> = BTreeMap::new();
        let mut seen: HashSet<(Verb, &str)> = HashSet::new();
        for c in &callers {
            for id in &c.ids {
                if seen.insert((c.verb, id.as_str())) {
                    groups.entry(c.verb).or_default().push(id.clone());
                }
            }
        }
        // Every nack keeps its ticket until it resolves (marked sent as its
        // chunk starts).  Nacks of fenced ids are still sent, but reported
        // as failed.
        let seq_of: HashMap<String, u64> = callers
            .iter()
            .filter_map(|c| c.seq.map(|q| (c, q)))
            .flat_map(|(c, q)| c.ids.iter().map(move |id| (id.clone(), q)))
            .collect();
        let (fenced, fence_left) = {
            let now = Instant::now();
            let core = self.shared.core();
            let mut fenced = HashSet::new();
            let mut left = Duration::ZERO;
            for (verb, ids) in &groups {
                if *verb == Verb::Ack {
                    continue;
                }
                for id in ids {
                    if let Some(until) = core.leases.fenced_until(id, now) {
                        left = left.max(until.saturating_duration_since(now));
                        fenced.insert(id.clone());
                    }
                }
            }
            (fenced, left)
        };
        let unsent: VecDeque<(Verb, Vec<String>)> = groups
            .into_iter()
            .flat_map(|(v, ids)| self.t.chunk_ack_ids(&ids).into_iter().map(move |c| (v, c)))
            .collect();
        let mut index: HashMap<(Verb, String), Vec<usize>> = HashMap::new();
        let mut state = Vec::with_capacity(callers.len());
        for (i, c) in callers.iter_mut().enumerate() {
            for id in &c.ids {
                index.entry((c.verb, id.clone())).or_default().push(i);
            }
            state.push(CallerState {
                left: c.ids.len(),
                ..CallerState::default()
            });
            if c.ids.is_empty() {
                if let Some(reply) = c.reply.take() {
                    let _ = reply.send(Reply::Done(Ok(())));
                }
            }
        }
        self.settle = Some(SettleBatch {
            deadline: Instant::now() + self.cfg.settle_timeout,
            unsent,
            inflight: FuturesUnordered::new(),
            inflight_verb: None,
            callers,
            state,
            index,
            seq_of,
            fenced,
            fence_left,
            failed: 0,
            fenced_nacks: 0,
        });
        self.pump_settles();
    }

    /// Start the settle batch's next chunks (same verb group, up to
    /// [`SETTLE_CHUNK_CONCURRENCY`] in flight), each with the time left
    /// until the batch deadline as its own deadline.  Once that deadline has
    /// passed, every chunk not started yet fails without being sent (a
    /// definitive, non-ambiguous outcome).  Ends the batch when nothing is
    /// left.
    fn pump_settles(&mut self) {
        let name = self.name();
        loop {
            let Some(b) = self.settle.as_mut() else {
                return;
            };
            let now = Instant::now();
            let mut unsent_failed: Vec<ChunkResult> = Vec::new();
            while let Some(&(verb, _)) = b.unsent.front() {
                if now >= b.deadline {
                    let (verb, chunk) = b.unsent.pop_front().expect("front");
                    let e = TransportError::timeout(format!(
                        "subscription[{}] {} not sent: the settle batch used up its {} ms \
                         deadline on earlier requests",
                        name,
                        verb.name(),
                        self.cfg.settle_timeout.as_millis()
                    ))
                    .with_ambiguous(false);
                    unsent_failed.push((verb, chunk, now, Err(e)));
                    continue;
                }
                if !b.inflight.is_empty()
                    && (b.inflight_verb != Some(verb)
                        || b.inflight.len() >= SETTLE_CHUNK_CONCURRENCY)
                {
                    break;
                }
                let (verb, chunk) = b.unsent.pop_front().expect("front");
                b.inflight_verb = Some(verb);
                if matches!(verb, Verb::Modack(_)) {
                    let mut core = self.shared.core();
                    for id in &chunk {
                        if let Some(q) = b.seq_of.get(id) {
                            core.leases
                                .mark_sent(std::slice::from_ref(id), *q, now, true);
                        }
                    }
                }
                let t = self.t.clone();
                let left = b.deadline.saturating_duration_since(now);
                b.inflight.push(Box::pin(async move {
                    let sent_at = Instant::now();
                    let r = run_verb(&*t, verb, &chunk, left).await;
                    (verb, chunk, sent_at, r)
                }));
            }
            let progressed = !unsent_failed.is_empty();
            for r in unsent_failed {
                self.on_chunk(r);
            }
            let done = self
                .settle
                .as_ref()
                .is_some_and(|b| b.inflight.is_empty() && b.unsent.is_empty());
            if done {
                let b = self.settle.take().expect("batch");
                if b.failed > 0 || b.fenced_nacks > 0 {
                    tracing::warn!(
                        source = name,
                        failed_requests = b.failed,
                        fenced_nacks = b.fenced_nacks,
                        "persistent source settle request(s) failed or not confirmed"
                    );
                }
                return;
            }
            if !progressed {
                return;
            }
        }
    }

    /// Apply one completed (or unsent) chunk of the settle batch: per-id
    /// request tracking, fences, lease state, buffer and statistics; answer
    /// every caller whose ids are now all resolved.
    fn on_chunk(&mut self, (verb, chunk, sent_at, r): ChunkResult) {
        let name = self.name();
        let Some(b) = self.settle.as_mut() else {
            return;
        };
        let failed = u64::from(r.is_err());
        let (mut acked, mut nacked, mut fenced) = (0u64, 0u64, 0u64);
        let mut complete: Vec<usize> = Vec::new();
        let (fenced_now, cleared, rel) = {
            let mut core = self.shared.core();
            // The nack's ticket ends; one with an unknown outcome may still
            // apply: a positive one fences its ids.  A confirmed ack clears
            // its ids' fences.
            let mut fenced_now = false;
            let mut cleared = false;
            match (verb, &r) {
                (Verb::Modack(secs), r) => {
                    let ambiguous = matches!(r, Err(e) if e.ambiguous);
                    for id in &chunk {
                        let one = std::slice::from_ref(id);
                        match b.seq_of.get(id) {
                            Some(q) => fenced_now |= core.leases.end_ticket(one, *q, ambiguous),
                            None if ambiguous => {
                                fenced_now |= core.leases.fence_ambiguous(one, sent_at, secs)
                            }
                            None => {}
                        }
                    }
                }
                (Verb::Ack, Ok(())) => {
                    for id in &chunk {
                        cleared |= core.leases.clear_fence(id);
                    }
                }
                (Verb::Ack, Err(_)) => {}
            }
            // Only now does a settled id stop counting as outstanding.  Each
            // caller's settle of each id resolves exactly one pending settle
            // begun by `begin_settle`: any success removes the lease; once
            // all failed, the prior state is restored (see
            // `LeaseTable::settle_failed`).  Outcome per id: the request
            // result, except that a nack of a fenced id is never reported as
            // cleanly applied (`Err(None)`).
            let mut unbuffer: HashSet<&str> = HashSet::new();
            for id in &chunk {
                let o: Result<(), Option<&str>> = match (&r, verb) {
                    (Err(e), _) => Err(Some(e.message.as_str())),
                    (Ok(()), Verb::Ack) => {
                        acked += 1;
                        Ok(())
                    }
                    (Ok(()), Verb::Modack(_)) if b.fenced.contains(id) => {
                        fenced += 1;
                        Err(None)
                    }
                    (Ok(()), Verb::Modack(_)) => {
                        nacked += 1;
                        Ok(())
                    }
                };
                let Some(callers) = b.index.remove(&(verb, id.clone())) else {
                    continue;
                };
                for i in callers {
                    let drop_entry = match o {
                        Ok(()) => core.leases.settle_ok(id),
                        Err(_) => core.leases.settle_failed(id, verb == Verb::Ack),
                    };
                    if drop_entry {
                        unbuffer.insert(id.as_str());
                    }
                    let st = &mut b.state[i];
                    match o {
                        Err(Some(m)) => {
                            st.err.get_or_insert_with(|| m.to_string());
                        }
                        Err(None) => st.fenced += 1,
                        Ok(()) => {}
                    }
                    st.left = st.left.saturating_sub(1);
                    if st.left == 0 {
                        complete.push(i);
                    }
                }
            }
            if !unbuffer.is_empty() {
                core.buffer
                    .retain(|e| !unbuffer.contains(e.ack_id.as_str()));
            }
            core.stats.acked += acked;
            core.stats.nacked += nacked;
            core.stats.fenced_nacks += fenced;
            core.stats.settle_errors += failed;
            core.settled_ok += acked + nacked;
            core.settle_failures += failed;
            // A handed-off id (only once a shutdown released the buffer)
            // restored to buffered by a failed ack is released, as on the
            // direct path.
            let rel = super::settle_handoff(&mut core, &chunk);
            (fenced_now, cleared, rel)
        };
        b.failed += failed;
        b.fenced_nacks += fenced;
        for i in complete {
            let st = std::mem::take(&mut b.state[i]);
            let mut err = st.err;
            if err.is_none() && st.fenced > 0 {
                err = Some(super::fenced_error(name, st.fenced, b.fence_left));
            }
            if let Some(reply) = b.callers[i].reply.take() {
                let _ = reply.send(Reply::Done(err.map_or(Ok(()), Err)));
            }
        }
        if let Some((ids, seq)) = rel {
            (self.release)(ids, seq);
        }
        if fenced_now {
            super::ensure_janitor(&self.shared);
        }
        if cleared {
            super::fences_changed(&self.shared);
        }
        // Per-id waiters (direct settles) and a FIFO `poll` behind a
        // settling buffered entry may proceed.
        self.shared.ops_done.notify_waiters();
        self.shared.arrived.notify_waiters();
    }

    /// Send a lease request for `ids`, whose requests were already begun in
    /// the lease table (`begin_extension` / `due_extensions` /
    /// `take_releases`); `on_lease` ends them.
    ///
    /// An extension's seconds were computed when it was scheduled; they are
    /// re-capped right before the request is sent by the time left until
    /// the chunk's earliest extension limit (`received_at + max_lease -
    /// request_timeout`), so a request delayed by scheduling never sets a
    /// deadline past `max_lease`.  One with nothing left is not sent (a
    /// definitive failure; the lease then ends at `max_lease`).
    fn spawn_lease(&mut self, kind: LeaseKind, ids: Vec<String>) {
        let name = self.name();
        for chunk in self.t.chunk_ack_ids(&ids) {
            let limit = match kind {
                LeaseKind::Extend(_) => self.shared.core().leases.ext_limit_of(&chunk),
                LeaseKind::Release(_) => None,
            };
            let t = self.t.clone();
            let to = self.cfg.settle_timeout;
            self.lease_ops.push(Box::pin(async move {
                let sent_at = Instant::now();
                let kind = match kind {
                    LeaseKind::Extend(secs) => LeaseKind::Extend(send_secs(secs, limit, sent_at)),
                    k => k,
                };
                let result = match kind {
                    LeaseKind::Extend(0) => Err(TransportError::timeout(format!(
                        "subscription[{name}] modifyAckDeadline not sent: max_lease reached"
                    ))
                    .with_ambiguous(false)),
                    LeaseKind::Extend(secs) | LeaseKind::Release(secs) => {
                        run_verb(&*t, Verb::Modack(secs), &chunk, to).await
                    }
                };
                LeaseDone {
                    kind,
                    ids: chunk,
                    sent_at,
                    result,
                }
            }));
        }
    }

    fn on_lease(&mut self, d: LeaseDone) {
        let now = Instant::now();
        let mut fenced = false;
        let extended = {
            let mut core = self.shared.core();
            core.leases.end_op(&d.ids);
            if matches!(&d.result, Err(e) if e.ambiguous) {
                // It may still apply: fence the ids (positive requests only).
                let (LeaseKind::Extend(secs) | LeaseKind::Release(secs)) = d.kind;
                fenced = core.leases.fence_ambiguous(&d.ids, d.sent_at, secs);
            }
            match (d.kind, &d.result) {
                (LeaseKind::Extend(secs), Ok(())) => {
                    core.leases.apply_extension(&d.ids, d.sent_at, now, secs);
                    core.stats.lease_extensions += d.ids.len() as u64;
                    true
                }
                (LeaseKind::Extend(_), Err(_)) => {
                    core.leases
                        .extension_failed(&d.ids, Instant::now() + LEASE_RETRY);
                    core.stats.lease_extension_errors += 1;
                    false
                }
                (LeaseKind::Release(_), r) => {
                    // Kept (still outstanding) and retried unless confirmed.
                    core.leases.release_done(&d.ids, r.is_ok(), now);
                    if r.is_err() {
                        core.stats.settle_errors += 1;
                    }
                    false
                }
            }
        };
        if fenced {
            super::ensure_janitor(&self.shared);
        }
        self.shared.ops_done.notify_waiters();
        if extended {
            // A buffered message past its assumed lease may be deliverable
            // again.
            self.shared.arrived.notify_waiters();
        }
    }

    /// Run queued and in-flight settles, in-flight lease requests and every
    /// pending source release (including retries of failed ones) until all
    /// are done (`true`) or `deadline`.  Starts no new extension.  A queued
    /// nack waiting for an earlier ticket of its id keeps the flush going
    /// (it is woken whenever a request of the coordinator ends).
    /// `direct`: also wait for the direct settles registered before the
    /// release phase (`Core::direct_open`; each wakes it when it ends).
    async fn flush(&mut self, deadline: Instant, direct: bool) -> bool {
        let shared = self.shared.clone();
        loop {
            let ops_done = shared.ops_done.notified();
            tokio::pin!(ops_done);
            ops_done.as_mut().enable();
            let now = Instant::now();
            {
                let mut core = self.shared.core();
                core.leases.prune_fences(now);
                // Gives up releases whose known lease ended.
                core.expire_due(now);
            }
            self.start_releases(now);
            self.maybe_start_settles();
            let retry = self.shared.core().leases.next_release_deadline();
            if self.settle.is_none()
                && self.queue.is_empty()
                && self.lease_ops.is_empty()
                && retry.is_none()
                && (!direct || self.shared.core().direct_open == 0)
            {
                return true;
            }
            let retry = retry.map(|at| at.max(now + Duration::from_millis(1)));
            let ev = tokio::select! {
                biased;
                r = next_chunk(&mut self.settle) => Event::Chunk(r),
                Some(d) = self.lease_ops.next(), if !self.lease_ops.is_empty() => Event::Lease(d),
                () = tokio::time::sleep_until(deadline) => return false,
                () = sleep_opt(retry) => Event::Timer,
                () = &mut ops_done => Event::Timer,
            };
            match ev {
                Event::Chunk(r) => {
                    self.on_chunk(r);
                    self.pump_settles();
                }
                Event::Lease(d) => self.on_lease(d),
                _ => {}
            }
        }
    }

    /// The bounded shutdown sequence (design §1.8).
    async fn shutdown(&mut self, mode: ShutdownMode, deadline: Instant) -> ShutdownReport {
        let start = Instant::now();
        let within = deadline.saturating_duration_since(start);
        let mut r = ShutdownReport::default();
        self.stopping = true;
        self.shared.core().shut_down = true;
        self.shared.arrived.notify_waiters();
        // Settles confirmed while shutting down: the driver's and direct
        // ones alike (callers go direct once the channel is closed); the
        // counts are taken when the report is published (`publish`).
        self.settle_base = {
            let core = self.shared.core();
            (core.settled_ok, core.settle_failures)
        };

        let given_up_before = self.shared.core().stats.releases_unconfirmed;

        if within.is_zero() {
            let had_work = self.pull.is_some()
                || self.settle.is_some()
                || !self.queue.is_empty()
                || !self.lease_ops.is_empty();
            let (n, releasing) = self.teardown();
            r.unsettled_released = n;
            r.releases_unconfirmed = releasing;
            r.timed_out = had_work || n > 0;
            self.finish();
            return r;
        }

        // 1. An in-flight pull gets at most half the budget; what it returns
        //    is buffered and released with the buffer below.  Cut off, its
        //    leases expire server-side.  The loop keeps servicing settles and
        //    lease extensions meanwhile (no new pull starts: `stopping`).
        let cut = deadline.min(start + within / 2);
        while self.pull.is_some() && Instant::now() < cut {
            match self.step(Some(cut)).await {
                Step::Continue | Step::Shutdown { .. } => {}
                Step::Closed => break,
            }
        }
        self.pull = None;

        // 2. Flush queued settles, pending source releases and in-flight
        //    lease requests, so no extension can land after the release
        //    below.  Commands already sent are admitted first — at most
        //    `SETTLE_QUEUE_MAX` of them and only before the deadline, so the
        //    queue stays within twice that even while callers keep sending.
        //    Outside `Drain` (which keeps servicing settles) the channel is
        //    closed first: later callers, and any command left in it, fall
        //    back to a direct call instead of waiting for the driver.
        if mode != ShutdownMode::Drain {
            self.rx.close();
        }
        for _ in 0..SETTLE_QUEUE_MAX {
            if Instant::now() >= deadline {
                break;
            }
            match self.rx.try_recv() {
                Ok(c) => self.on_command(c),
                Err(_) => break,
            }
        }
        if !self.flush(deadline, false).await {
            r.timed_out = true;
        }

        // 2b. Direct settles (callers once the channel closed) registered
        //     so far may still restore buffered entries (a failed ack):
        //     close registration for the release phase, then wait for those
        //     already registered (servicing releases meanwhile) within the
        //     deadline.  Later ones, and any still pending at the deadline,
        //     are handed off below.
        self.shared.core().direct_closed = true;
        if !self.flush(deadline, true).await {
            r.timed_out = true;
        }

        // 3. Release (nack) every buffered message.  An id whose extension
        //    is still in flight (only after the deadline was hit) is not
        //    nacked: it keeps its lease.  One with a user nack reserved or
        //    in flight (a direct call) is left to that nack.  The release
        //    is recorded in the coordinator while it is sent, so a later
        //    direct nack of the id waits for it.
        let held = self.held_ids();
        let (release, stuck): (Vec<String>, u64) = {
            let mut core = self.shared.core();
            // A buffered entry with a settle still pending (the deadline
            // was hit, or a direct one registered after the wait above) is
            // handed off to that settle: its lease is kept past teardown,
            // and should the settle end as a failed ack, it is released
            // (see `Tracked`).  Ownership is explicit: a direct settle's
            // live guard (`Core::direct_owned`), or a settle the driver
            // holds, whose registration teardown transfers to its caller
            // with `Reply::Fallback` (or, its caller gone, resolves as
            // failed).  A settling entry with neither (cannot normally
            // happen) is not handed off: teardown drops it.
            let entries: Vec<String> = core.buffer.drain(..).map(|b| b.ack_id).collect();
            let (buffered, settling): (Vec<String>, Vec<String>) = entries
                .into_iter()
                .filter(|id| core.leases.contains(id))
                .partition(|id| core.leases.is_buffered(id));
            let owned: Vec<String> = settling
                .into_iter()
                .filter(|id| core.direct_owner(id) || held.contains(id))
                .collect();
            r.left_to_direct_settles = owned.len() as u64;
            core.handoff.extend(owned);
            core.leases.release(&buffered);
            let (busy, free): (Vec<String>, Vec<String>) = buffered
                .into_iter()
                .partition(|id| core.leases.op_in_flight(id));
            let stuck = busy
                .iter()
                .filter(|id| core.leases.lease_op_in_flight(id))
                .count();
            core.leases.begin_op(&free, 0);
            (free, stuck as u64)
        };
        if stuck > 0 {
            r.nack_errors += stuck;
            r.timed_out = true;
        }
        if !release.is_empty() {
            for chunk in self.t.chunk_ack_ids(&release) {
                let n = chunk.len() as u64;
                if Instant::now() >= deadline {
                    self.shared.core().leases.end_op(&chunk);
                    self.shared.ops_done.notify_waiters();
                    r.nack_errors += n;
                    r.timed_out = true;
                    continue;
                }
                let call = run_verb(&*self.t, Verb::Modack(0), &chunk, self.cfg.settle_timeout);
                let res = tokio::time::timeout_at(deadline, call).await;
                // A nack: no fence whatever the outcome.
                self.shared.core().leases.end_op(&chunk);
                self.shared.ops_done.notify_waiters();
                match res {
                    Ok(Ok(())) => {
                        // A fenced id's nack may be overtaken: not confirmed.
                        let fenced = {
                            let core = self.shared.core();
                            super::fenced_wait(&core.leases, &chunk, Instant::now())
                                .map_or(0, |(k, _)| k as u64)
                        };
                        r.nacked_buffered += n - fenced;
                        r.nack_errors += fenced;
                    }
                    Ok(Err(_)) => {
                        r.nack_errors += n;
                        self.shared.core().stats.settle_errors += 1;
                    }
                    Err(_) => {
                        r.nack_errors += n;
                        r.timed_out = true;
                    }
                }
            }
        }

        // 4. Drain: keep extending handed-out leases and servicing settles.
        if mode == ShutdownMode::Drain {
            loop {
                if self.shared.core().leases.unsettled_count() == 0 {
                    break;
                }
                if Instant::now() >= deadline {
                    r.timed_out = true;
                    break;
                }
                match self.step(Some(deadline)).await {
                    Step::Continue => {}
                    // Nobody can settle any more.
                    Step::Closed => break,
                    Step::Shutdown { .. } => {}
                }
            }
            if !self.flush(deadline, false).await {
                r.timed_out = true;
            }
        }

        // 5. Whatever is still outstanding is left to its current lease.
        //    Requests still in flight (only after the deadline was hit) are
        //    abandoned: their ids are fenced, and nothing is left in the
        //    in-flight or lease maps.
        // (`teardown` counts the still-unconfirmed releases in the stats.)
        let (n, _) = self.teardown();
        r.unsettled_released = n;
        r.releases_unconfirmed = self.shared.core().stats.releases_unconfirmed - given_up_before;
        self.finish();
        tracing::info!(
            source = self.name(),
            nacked_buffered = r.nacked_buffered,
            unsettled_released = r.unsettled_released,
            timed_out = r.timed_out,
            "persistent source shut down"
        );
        r
    }

    /// Ids with a settle the driver holds unresolved (queued, or in the
    /// settle batch).
    fn held_ids(&self) -> HashSet<String> {
        let mut held: HashSet<String> = HashSet::new();
        for c in &self.queue {
            held.extend(c.ids.iter().cloned());
        }
        if let Some(b) = &self.settle {
            held.extend(b.index.keys().map(|(_, id)| id.clone()));
        }
        held
    }

    /// Final cleanup: drop every in-flight lease request and settle chunk
    /// (fencing positive ones, whose outcome is now unknown), hand every
    /// settle caller not answered yet back to the direct path
    /// ([`Reply::Fallback`]: a nack keeps its ticket for the ids not sent,
    /// so it is sent in its original place), then drop every lease.  A
    /// caller's still-pending registrations of handed-off ids
    /// (`Core::handoff`) go back with it in a [`Tracked`] guard, so their
    /// leases are kept and follow its direct outcome; only handed-off ids a
    /// live guard owns keep their leases.  Direct callers' requests in the
    /// coordinator are not touched.
    /// Returns `(leases dropped, unconfirmed releases among them)`; the
    /// latter are also counted in `releases_unconfirmed`.
    fn teardown(&mut self) -> (u64, u64) {
        let name = self.name();
        self.lease_ops = FuturesUnordered::new();
        let batch = self.settle.take();
        let queue = std::mem::take(&mut self.queue);
        let mut replies: Vec<(oneshot::Sender<Reply>, Reply)> = Vec::new();
        let out = {
            let mut guard = self.shared.core();
            let core = &mut *guard;
            core.buffer.clear();
            // The caller's still-pending registrations of handed-off ids,
            // transferred to it.
            let release = &self.release;
            let shared = &self.shared;
            let transfer =
                |core: &mut super::Core, c: &PendingSettle, pending: &dyn Fn(&str) -> bool| {
                    let ids: Vec<String> = c
                        .ids
                        .iter()
                        .filter(|id| core.handoff.contains(*id) && pending(id))
                        .cloned()
                        .collect();
                    (!ids.is_empty()).then(|| {
                        Tracked::new(
                            shared.clone(),
                            core,
                            ids,
                            c.verb == Verb::Ack,
                            false,
                            release.clone(),
                        )
                    })
                };
            if let Some(mut b) = batch {
                for i in 0..b.callers.len() {
                    let Some(reply) = b.callers[i].reply.take() else {
                        continue;
                    };
                    let c = &b.callers[i];
                    let index = &b.index;
                    let tracked = transfer(core, c, &|id: &str| {
                        index
                            .get(&(c.verb, id.to_string()))
                            .is_some_and(|v| v.contains(&i))
                    });
                    let st = &b.state[i];
                    // Only the ids not resolved yet are re-sent (a nack
                    // only those it still holds a ticket for): ids of
                    // completed chunks are neither sent nor counted again.
                    let unresolved: Vec<String> = c
                        .ids
                        .iter()
                        .filter(|id| {
                            index
                                .get(&(c.verb, (*id).clone()))
                                .is_some_and(|v| v.contains(&i))
                        })
                        .cloned()
                        .collect();
                    let err = match c.seq {
                        Some(seq) if matches!(c.verb, Verb::Modack(_)) => {
                            let abandoned = c
                                .ids
                                .iter()
                                .filter(|id| core.leases.driver_sent(id, seq))
                                .count();
                            st.err.clone().or_else(|| {
                                if abandoned > 0 {
                                    Some(super::abandoned_error(name, abandoned))
                                } else if st.fenced > 0 {
                                    Some(super::fenced_error(name, st.fenced, b.fence_left))
                                } else {
                                    None
                                }
                            })
                        }
                        // An ack: the error of a completed chunk that
                        // failed (its ids are not re-sent).
                        _ => st.err.clone(),
                    };
                    replies.push((
                        reply,
                        Reply::Fallback {
                            prior: err,
                            tracked,
                            unresolved: Some(unresolved),
                        },
                    ));
                }
            }
            for mut c in queue {
                if let Some(reply) = c.reply.take() {
                    let tracked = transfer(core, &c, &|_: &str| true);
                    replies.push((
                        reply,
                        Reply::Fallback {
                            prior: None,
                            tracked,
                            unresolved: None,
                        },
                    ));
                }
            }
            // The driver's lease requests and the settle chunks it sent;
            // tickets still reserved stay with their callers.
            core.leases.abandon_ops(Instant::now());
            let releasing = core.leases.releasing_count() as u64;
            core.stats.releases_unconfirmed += releasing;
            // Handed-off leases stay until their settles resolve — only
            // those a live guard owns (any other would never be resolved).
            let owned: HashSet<String> = core
                .handoff
                .iter()
                .filter(|id| core.direct_owner(id))
                .cloned()
                .collect();
            core.handoff = owned;
            (core.leases.clear_except(&core.handoff) as u64, releasing)
        };
        for (reply, r) in replies {
            // A caller already gone gets its guard dropped here: its
            // handed-off ids resolve as failed (and are released).
            let _ = reply.send(r);
        }
        // Fences outlive the driver: the janitor prunes them on time.
        super::ensure_janitor(&self.shared);
        self.shared.ops_done.notify_waiters();
        out
    }

    /// Mark the source finished.  Commands still in the channel are
    /// handed back to their callers ([`Reply::Fallback`], tickets kept), so
    /// they fall back to a direct call in their original place; then, under
    /// the same lock that marks the source finished, every ticket whose
    /// caller gave up while the driver held it is ended.
    fn finish(&mut self) {
        self.pull = None;
        self.settle = None;
        for mut c in self.queue.drain(..) {
            if let Some(reply) = c.reply.take() {
                let _ = reply.send(Reply::fallback());
            }
        }
        self.rx.close();
        while let Ok(Command::Settle { reply, .. }) = self.rx.try_recv() {
            let _ = reply.send(Reply::fallback());
        }
        let fenced = {
            let mut core = self.shared.core();
            core.shut_down = true;
            core.finished = true;
            core.buffer.clear();
            core.leases.release_orphans()
        };
        if fenced {
            super::ensure_janitor(&self.shared);
        }
        self.shared.ops_done.notify_waiters();
        self.shared.arrived.notify_waiters();
    }
}

impl<T: PullTransport> Drop for Driver<T> {
    /// Safety net for a driver that did not reach [`Driver::finish`] (it
    /// panicked or its task was dropped, e.g. by its runtime shutting
    /// down): the same local cleanup as a shutdown's teardown, so nothing
    /// it sent or holds may block an id forever and a retained handle
    /// keeps no buffered payload or driver-owned lease — only hand-offs a
    /// live direct guard owns (see [`Driver::teardown`]).  Abandoned
    /// requests are fenced (the janitor prunes them), settle callers are
    /// handed back to the direct path, and the source is marked finished.
    fn drop(&mut self) {
        if self.shared.core().finished {
            return;
        }
        self.stopping = true;
        self.shared.core().shut_down = true;
        self.teardown();
        self.finish();
    }
}
