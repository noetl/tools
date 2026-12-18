//! The persistent source's driver task: one `tokio::select!` loop per source
//! over the in-flight pull, the command channel, the in-flight settle batch,
//! in-flight lease requests and a timer (lease deadlines / backoff).
//!
//! **modAck ordering.**  Every `modifyAckDeadline` the driver sends — lease
//! extensions, source releases (`max_lease` nack, `manual` / `none` reset)
//! and user nacks with or without a delay — is tracked per ack id in the
//! shared coordinator ([`super::lease::LeaseTable::begin_op`]), which the
//! direct post-shutdown path uses too.  A `modifyAckDeadline` for an id is
//! only sent once no other one for that id is in flight (user nacks of one id
//! keep their submission order), and no extension is started for an id that
//! is settling or releasing, so a positive request can never complete after —
//! and undo — a nack.  A positive request whose outcome is unknown (timeout,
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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

/// Capacity of the settle channel, and the most settle callers the driver
/// queues before it stops receiving (backpressure).  At shutdown the driver
/// drains the whole channel into its queue, which then holds at most twice
/// this.
pub(crate) const SETTLE_QUEUE_MAX: usize = 1024;

use super::backoff::Backoff;
use super::transport::{ErrorClass, PullTransport, Received, TransportError};
use super::{
    Buffered, PersistentConfig, Shared, ShutdownMode, ShutdownReport, SourceHealth, DROP_GRACE,
    EMPTY_PULL_MIN_SPACING, LEASE_RETRY,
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
/// request cut off by the backstop still covers it.
pub(crate) const VERB_BACKSTOP_GRACE: Duration = Duration::from_secs(1);
const _: () = assert!(VERB_BACKSTOP_GRACE.as_millis() < super::lease::FENCE_MARGIN.as_millis());

/// One request for one chunk, bounded by `timeout`.
///
/// The transport enforces `timeout` itself, as one absolute deadline over
/// credential acquisition, the request and the response, and it alone knows
/// whether transmission had begun when that deadline hit: a timeout while
/// acquiring credentials is non-`ambiguous`, one after the request stage
/// began is `ambiguous`.  `run_verb` therefore does not race the transport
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
    /// redacted error of any failed chunk containing them.
    Settle {
        ids: Vec<String>,
        verb: Verb,
        reply: oneshot::Sender<Result<(), String>>,
    },
}

struct PendingSettle {
    ids: Vec<String>,
    verb: Verb,
    reply: Option<oneshot::Sender<Result<(), String>>>,
}

/// `(verb, chunk, sent_at, result)` of one settle request.
type ChunkResult = (Verb, Vec<String>, Instant, Result<(), TransportError>);

struct SettleDone {
    callers: Vec<PendingSettle>,
    results: Vec<ChunkResult>,
    /// Nacked ids under an ambiguity fence when the batch was sent, with
    /// the longest time left on those fences.
    fenced: HashSet<String>,
    fence_left: Duration,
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
    Settled(SettleDone),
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
    settle: Option<BoxFut<SettleDone>>,
    queue: Vec<PendingSettle>,
    lease_ops: FuturesUnordered<BoxFut<LeaseDone>>,
    backoff: Backoff,
    next_pull_at: Option<Instant>,
    /// Consecutive refreshable-credential 401s.
    auth_rejections: u32,
    /// Shutdown started: no more pulls.
    stopping: bool,
    /// Ids settled successfully (for the shutdown report).
    settled_ok: u64,
    /// Failed settle requests (for the shutdown report).
    settle_failures: u64,
    /// `maxMessages` of the last pull started.
    last_pull_max: u32,
    /// Lowered `maxMessages` cap after a pull body over its byte limit;
    /// doubles back after each successful pull.
    pull_cap: Option<u32>,
}

impl<T: PullTransport> Driver<T> {
    pub fn new(
        t: Arc<T>,
        shared: Arc<Shared>,
        cfg: PersistentConfig,
        rx: mpsc::Receiver<Command>,
    ) -> Self {
        Self {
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
            settled_ok: 0,
            settle_failures: 0,
            last_pull_max: 0,
            pull_cap: None,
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
                    self.shared.publish_report(r);
                    return;
                }
                Step::Shutdown { mode, deadline } => {
                    let r = self.shutdown(mode, deadline).await;
                    // Published here, by the driver, so the report survives a
                    // cancelled or dropped `shutdown()` caller.
                    self.shared.publish_report(r);
                    return;
                }
            }
        }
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
            r = poll_opt(&mut self.settle) => Event::Settled(r),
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
            Event::Settled(d) => {
                self.settle = None;
                self.on_settled(d);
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
            Command::Settle { ids, verb, reply } => {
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
    /// batch is in flight.  A nack (`Modack`) caller with an id that has a
    /// `modifyAckDeadline` in flight, or that an earlier queued nack also
    /// names, stays queued until that one resolves: per id, nacks are sent
    /// one at a time and in submission order, and the server sees each one
    /// after every earlier positive request.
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
                let busy = c
                    .ids
                    .iter()
                    .any(|id| core.leases.op_in_flight(id) || claimed.contains(id));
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
        // Every nack is a `modifyAckDeadline` in flight for its ids until it
        // resolves.  Nacks of fenced ids are still sent, but reported as
        // failed.
        let (fenced, fence_left) = {
            let now = Instant::now();
            let mut core = self.shared.core();
            for (verb, ids) in &groups {
                if let Verb::Modack(secs) = verb {
                    core.leases.begin_op(ids, *secs);
                }
            }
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
        let chunks: Vec<(Verb, Vec<String>)> = groups
            .into_iter()
            .flat_map(|(v, ids)| self.t.chunk_ack_ids(&ids).into_iter().map(move |c| (v, c)))
            .collect();
        let t = self.t.clone();
        let to = self.cfg.settle_timeout;
        self.settle = Some(Box::pin(async move {
            let mut results = Vec::with_capacity(chunks.len());
            for (verb, chunk) in chunks {
                let sent_at = Instant::now();
                let r = run_verb(&*t, verb, &chunk, to).await;
                results.push((verb, chunk, sent_at, r));
            }
            SettleDone {
                callers,
                results,
                fenced,
                fence_left,
            }
        }));
    }

    fn on_settled(&mut self, d: SettleDone) {
        let name = self.name();
        // Outcome per (verb, id): the request result, except that a nack of
        // a fenced id is never reported as cleanly applied.
        let mut outcome: HashMap<(Verb, &str), Result<(), String>> = HashMap::new();
        let (mut acked, mut nacked, mut fenced, mut failed) = (0u64, 0u64, 0u64, 0u64);
        for (verb, chunk, _, r) in &d.results {
            if r.is_err() {
                failed += 1;
            }
            for id in chunk {
                let o = match (r, verb) {
                    (Err(e), _) => Err(e.message.clone()),
                    (Ok(()), Verb::Ack) => {
                        acked += 1;
                        Ok(())
                    }
                    (Ok(()), Verb::Modack(_)) if d.fenced.contains(id) => {
                        fenced += 1;
                        Err(String::new()) // filled in per caller below
                    }
                    (Ok(()), Verb::Modack(_)) => {
                        nacked += 1;
                        Ok(())
                    }
                };
                outcome.insert((*verb, id.as_str()), o);
            }
        }
        self.settled_ok += acked + nacked;
        self.settle_failures += failed;
        let fenced_now = {
            let mut core = self.shared.core();
            // The nacks are no longer in flight; one with an unknown outcome
            // may still apply: a positive one fences its ids.  A confirmed
            // ack clears its ids' fences.
            let mut fenced_now = false;
            for (verb, chunk, sent_at, r) in &d.results {
                match (verb, r) {
                    (Verb::Modack(secs), r) => {
                        core.leases.end_op(chunk);
                        if matches!(r, Err(e) if e.ambiguous) {
                            fenced_now |= core.leases.fence_ambiguous(chunk, *sent_at, *secs);
                        }
                    }
                    (Verb::Ack, Ok(())) => {
                        for id in chunk {
                            core.leases.clear_fence(id);
                        }
                    }
                    (Verb::Ack, Err(_)) => {}
                }
            }
            // Only now does a settled id stop counting as outstanding.  Each
            // caller's settle of each id resolves exactly one pending settle
            // begun by `begin_settle`: any success removes the lease; once
            // all failed, the prior state is restored (see
            // `LeaseTable::settle_failed`).
            let mut unbuffer: HashSet<&str> = HashSet::new();
            for c in &d.callers {
                for id in &c.ids {
                    let drop_entry = match outcome.get(&(c.verb, id.as_str())) {
                        Some(Ok(())) => core.leases.settle_ok(id),
                        _ => core.leases.settle_failed(id, c.verb == Verb::Ack),
                    };
                    if drop_entry {
                        unbuffer.insert(id.as_str());
                    }
                }
            }
            if !unbuffer.is_empty() {
                core.buffer
                    .retain(|b| !unbuffer.contains(b.ack_id.as_str()));
            }
            core.stats.acked += acked;
            core.stats.nacked += nacked;
            core.stats.fenced_nacks += fenced;
            core.stats.settle_errors += failed;
            fenced_now
        };
        if fenced_now {
            super::ensure_janitor(&self.shared);
        }
        // Per-id waiters (direct settles) and a FIFO `poll` behind a
        // settling buffered entry may proceed.
        self.shared.ops_done.notify_waiters();
        self.shared.arrived.notify_waiters();
        if failed > 0 || fenced > 0 {
            tracing::warn!(
                source = name,
                failed_requests = failed,
                fenced_nacks = fenced,
                "persistent source settle request(s) failed or not confirmed"
            );
        }
        for caller in d.callers {
            let mut fenced_mine = 0usize;
            let mut err: Option<String> = None;
            for id in &caller.ids {
                match outcome.get(&(caller.verb, id.as_str())) {
                    Some(Err(m)) if m.is_empty() => fenced_mine += 1,
                    Some(Err(m)) => {
                        err.get_or_insert_with(|| m.clone());
                    }
                    _ => {}
                }
            }
            if err.is_none() && fenced_mine > 0 {
                err = Some(super::fenced_error(name, fenced_mine, d.fence_left));
            }
            if let Some(reply) = caller.reply {
                let _ = reply.send(err.map_or(Ok(()), Err));
            }
        }
    }

    /// Send a lease request for `ids`, whose requests were already begun in
    /// the lease table (`begin_extension` / `due_extensions` /
    /// `take_releases`); `on_lease` ends them.
    fn spawn_lease(&mut self, kind: LeaseKind, ids: Vec<String>) {
        let verb = match kind {
            LeaseKind::Extend(secs) | LeaseKind::Release(secs) => Verb::Modack(secs),
        };
        for chunk in self.t.chunk_ack_ids(&ids) {
            let t = self.t.clone();
            let to = self.cfg.settle_timeout;
            self.lease_ops.push(Box::pin(async move {
                let sent_at = Instant::now();
                let result = run_verb(&*t, verb, &chunk, to).await;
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
    /// are done (`true`) or `deadline`.  Starts no new extension.
    async fn flush(&mut self, deadline: Instant) -> bool {
        loop {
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
            // A still-queued (blocked) nack always waits for a lease request
            // in `lease_ops`, so this is "everything done".
            if self.settle.is_none() && self.lease_ops.is_empty() && retry.is_none() {
                return true;
            }
            let retry = retry.map(|at| at.max(now + Duration::from_millis(1)));
            let ev = tokio::select! {
                biased;
                d = poll_opt(&mut self.settle) => Event::Settled(d),
                Some(d) = self.lease_ops.next(), if !self.lease_ops.is_empty() => Event::Lease(d),
                () = tokio::time::sleep_until(deadline) => return false,
                () = sleep_opt(retry) => Event::Timer,
            };
            match ev {
                Event::Settled(d) => {
                    self.settle = None;
                    self.on_settled(d);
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
        let ok_before = self.settled_ok;
        let err_before = self.settle_failures;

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

        // 2. Flush queued settles (including commands already sent, at most
        //    the channel's capacity), pending source releases and in-flight
        //    lease requests, so no extension can land after the release
        //    below.
        while let Ok(c) = self.rx.try_recv() {
            self.on_command(c);
        }
        if !self.flush(deadline).await {
            r.timed_out = true;
        }

        // 3. Release (nack) every buffered message.  An id whose extension
        //    is still in flight (only after the deadline was hit) is not
        //    nacked: it keeps its lease.
        let (release, stuck): (Vec<String>, u64) = {
            let mut core = self.shared.core();
            // A buffered entry whose user settle is still pending (only
            // after the deadline was hit) is left to that settle.
            let entries: Vec<String> = core.buffer.drain(..).map(|b| b.ack_id).collect();
            let buffered: Vec<String> = entries
                .into_iter()
                .filter(|id| core.leases.is_buffered(id))
                .collect();
            core.leases.release(&buffered);
            let (busy, free): (Vec<String>, Vec<String>) = buffered
                .into_iter()
                .partition(|id| core.leases.op_in_flight(id));
            (free, busy.len() as u64)
        };
        if stuck > 0 {
            r.nack_errors += stuck;
            r.timed_out = true;
        }
        if !release.is_empty() {
            for chunk in self.t.chunk_ack_ids(&release) {
                let n = chunk.len() as u64;
                if Instant::now() >= deadline {
                    r.nack_errors += n;
                    r.timed_out = true;
                    continue;
                }
                let call = run_verb(&*self.t, Verb::Modack(0), &chunk, self.cfg.settle_timeout);
                match tokio::time::timeout_at(deadline, call).await {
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
            if !self.flush(deadline).await {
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
        r.acks_flushed = self.settled_ok - ok_before;
        r.settle_errors = self.settle_failures - err_before;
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

    /// Final cleanup: drop every in-flight lease request (fencing positive
    /// ones, whose outcome is now unknown), then every lease.  Returns
    /// `(leases dropped, unconfirmed releases among them)`; the latter are
    /// also counted in `releases_unconfirmed`.
    fn teardown(&mut self) -> (u64, u64) {
        self.lease_ops = FuturesUnordered::new();
        let out = {
            let mut core = self.shared.core();
            core.buffer.clear();
            // Includes the nacks of a settle batch still in flight (dropped
            // by `finish`).
            core.leases.abandon_ops(Instant::now());
            let releasing = core.leases.releasing_count() as u64;
            core.stats.releases_unconfirmed += releasing;
            (core.leases.clear() as u64, releasing)
        };
        // Fences outlive the driver: the janitor prunes them on time.
        super::ensure_janitor(&self.shared);
        self.shared.ops_done.notify_waiters();
        out
    }

    /// Mark the source finished.  Dropping queued / in-flight settles drops
    /// their reply channels, so those callers fall back to a direct call.
    fn finish(&mut self) {
        self.pull = None;
        self.settle = None;
        self.queue.clear();
        {
            let mut core = self.shared.core();
            core.shut_down = true;
            core.finished = true;
            core.buffer.clear();
        }
        self.shared.arrived.notify_waiters();
    }
}
