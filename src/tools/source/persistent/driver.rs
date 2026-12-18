//! The persistent source's driver task: one `tokio::select!` loop per source
//! over the in-flight pull, the command channel, the in-flight settle batch,
//! in-flight lease requests and a timer (lease deadlines / backoff).
//!
//! Logging uses static labels and counts only — never ids, URLs, resource
//! paths or error text.

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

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

/// One request for one chunk, bounded by `timeout`.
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
    match tokio::time::timeout(timeout, call).await {
        Ok(r) => r,
        Err(_) => Err(TransportError::timeout(format!(
            "subscription[{}] {} timed out after {} ms",
            t.source_name(),
            verb.name(),
            timeout.as_millis()
        ))),
    }
}

/// Handle → driver messages.
pub(crate) enum Command {
    /// Settle ids (already de-duplicated and validated) and reply with the
    /// redacted error of any failed chunk containing them.
    Settle {
        ids: Vec<String>,
        verb: Verb,
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Re-evaluate (capacity freed, pause / resume changed).
    Wake,
    /// Run the shutdown sequence and exit.
    Shutdown {
        mode: ShutdownMode,
        deadline: Instant,
        reply: oneshot::Sender<ShutdownReport>,
    },
}

struct PendingSettle {
    ids: Vec<String>,
    verb: Verb,
    reply: Option<oneshot::Sender<Result<(), String>>>,
}

struct SettleDone {
    callers: Vec<PendingSettle>,
    results: Vec<(Verb, Vec<String>, Result<(), TransportError>)>,
}

#[derive(Debug, Clone, Copy)]
enum LeaseKind {
    Extend(u32),
    Nack,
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
    Timer,
}

enum Step {
    Continue,
    /// The handle was dropped.
    Closed,
    Shutdown {
        mode: ShutdownMode,
        deadline: Instant,
        reply: oneshot::Sender<ShutdownReport>,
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
    rx: mpsc::UnboundedReceiver<Command>,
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
}

impl<T: PullTransport> Driver<T> {
    pub fn new(
        t: Arc<T>,
        shared: Arc<Shared>,
        cfg: PersistentConfig,
        rx: mpsc::UnboundedReceiver<Command>,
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
                    let _ = self
                        .shutdown(ShutdownMode::NackBuffered, Instant::now() + DROP_GRACE)
                        .await;
                    return;
                }
                Step::Shutdown {
                    mode,
                    deadline,
                    reply,
                } => {
                    let r = self.shutdown(mode, deadline).await;
                    let _ = reply.send(r);
                    return;
                }
            }
        }
    }

    /// One loop iteration: start whatever is due, wait for one event, handle it.
    async fn step(&mut self, until: Option<Instant>) -> Step {
        let now = Instant::now();
        self.housekeeping(now);
        let wake = self.next_wake(now, until);
        let ev = tokio::select! {
            biased;
            c = self.rx.recv() => Event::Cmd(c),
            r = poll_opt(&mut self.pull) => Event::Pull(r),
            r = poll_opt(&mut self.settle) => Event::Settled(r),
            Some(r) = self.lease_ops.next(), if !self.lease_ops.is_empty() => Event::Lease(r),
            () = sleep_opt(wake) => Event::Timer,
        };
        match ev {
            Event::Cmd(None) => return Step::Closed,
            Event::Cmd(Some(Command::Shutdown {
                mode,
                deadline,
                reply,
            })) => {
                return Step::Shutdown {
                    mode,
                    deadline,
                    reply,
                }
            }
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

    /// Expire leases, start due extensions / nacks, the next pull and the
    /// next settle batch.
    fn housekeeping(&mut self, now: Instant) {
        let (nack_ids, due) = {
            let mut core = self.shared.core();
            let ex = core.leases.expire(now);
            let evicted: HashSet<&String> = ex
                .buffered_lapsed
                .iter()
                .chain(&ex.buffered_max_lease)
                .collect();
            if !evicted.is_empty() {
                core.buffer.retain(|b| !evicted.contains(&b.ack_id));
            }
            core.stats.buffer_evictions += evicted.len() as u64;
            core.stats.lease_expirations += ex.handed_out as u64;
            let due = core.leases.due_extensions(now);
            (ex.buffered_max_lease, due)
        };
        if !nack_ids.is_empty() {
            self.spawn_lease(LeaseKind::Nack, nack_ids);
        }
        for (secs, ids) in due {
            self.spawn_lease(LeaseKind::Extend(secs), ids);
        }
        self.maybe_start_pull(now);
        self.maybe_start_settles();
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
        let max = {
            let core = self.shared.core();
            if core.paused || core.failed.is_some() || core.shut_down {
                return;
            }
            let (msgs, bytes) = core.leases.outstanding();
            let cap = u64::from(self.cfg.max_outstanding_messages);
            if msgs >= cap || bytes >= self.cfg.max_outstanding_bytes {
                return;
            }
            (cap - msgs).min(u64::from(self.cfg.max_messages_per_pull)) as u32
        };
        let t = self.t.clone();
        let to = self.cfg.pull_timeout;
        self.pull = Some(Box::pin(async move {
            let started = Instant::now();
            let r = match tokio::time::timeout(to, t.pull(max, to)).await {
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
                    if self.cfg.receipt_modack {
                        core.leases.mark_extending(&new_ids);
                    }
                    core.leases.receipt_secs()
                };
                if recovered {
                    tracing::info!(source = self.name(), "persistent source pull recovered");
                }
                if !new_ids.is_empty() {
                    if self.cfg.receipt_modack {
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
            Err(e) => match e.class {
                ErrorClass::Timeout => {
                    self.shared.core().stats.pull_timeouts += 1;
                    self.next_pull_at = None;
                }
                ErrorClass::Transient => self.on_transient(&e, now),
                ErrorClass::Permanent if e.auth_rejected && self.auth_rejections == 0 => {
                    // A refreshable credential gets one retry.
                    self.auth_rejections += 1;
                    self.on_transient(&e, now);
                }
                ErrorClass::Permanent => self.on_permanent(&e),
            },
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
                    let (known, unknown) = core.leases.settle(&ids);
                    core.stats.unknown_settles += unknown as u64;
                    if !known.is_empty() {
                        // An id settled while still buffered must not be
                        // delivered afterwards.
                        let set: HashSet<&String> = known.iter().collect();
                        core.buffer.retain(|b| !set.contains(&b.ack_id));
                    }
                }
                self.queue.push(PendingSettle {
                    ids,
                    verb,
                    reply: Some(reply),
                });
            }
            Command::Wake => {}
            // Handled by `step`; a second one (cannot normally happen) is dropped.
            Command::Shutdown { .. } => {}
        }
    }

    /// Send everything queued as one batch (grouped by verb, chunked) when no
    /// batch is in flight.
    fn maybe_start_settles(&mut self) {
        if self.settle.is_some() || self.queue.is_empty() {
            return;
        }
        let callers = std::mem::take(&mut self.queue);
        let mut groups: BTreeMap<Verb, Vec<String>> = BTreeMap::new();
        let mut seen: HashSet<(Verb, &str)> = HashSet::new();
        for c in &callers {
            for id in &c.ids {
                if seen.insert((c.verb, id.as_str())) {
                    groups.entry(c.verb).or_default().push(id.clone());
                }
            }
        }
        let chunks: Vec<(Verb, Vec<String>)> = groups
            .into_iter()
            .flat_map(|(v, ids)| self.t.chunk_ack_ids(&ids).into_iter().map(move |c| (v, c)))
            .collect();
        let t = self.t.clone();
        let to = self.cfg.settle_timeout;
        self.settle = Some(Box::pin(async move {
            let mut results = Vec::with_capacity(chunks.len());
            for (verb, chunk) in chunks {
                let r = run_verb(&*t, verb, &chunk, to).await;
                results.push((verb, chunk, r));
            }
            SettleDone { callers, results }
        }));
    }

    fn on_settled(&mut self, d: SettleDone) {
        let (mut acked, mut nacked, mut failed) = (0u64, 0u64, 0u64);
        for (verb, chunk, r) in &d.results {
            match (r, verb) {
                (Ok(()), Verb::Ack) => acked += chunk.len() as u64,
                (Ok(()), Verb::Modack(_)) => nacked += chunk.len() as u64,
                (Err(_), _) => failed += 1,
            }
        }
        self.settled_ok += acked + nacked;
        self.settle_failures += failed;
        {
            let mut core = self.shared.core();
            core.stats.acked += acked;
            core.stats.nacked += nacked;
            core.stats.settle_errors += failed;
        }
        if failed > 0 {
            tracing::warn!(
                source = self.name(),
                failed_requests = failed,
                "persistent source settle request(s) failed"
            );
        }
        for caller in d.callers {
            let mine: HashSet<&String> = caller.ids.iter().collect();
            let err = d.results.iter().find_map(|(v, chunk, r)| match r {
                Err(e) if *v == caller.verb && chunk.iter().any(|id| mine.contains(id)) => {
                    Some(e.message.clone())
                }
                _ => None,
            });
            if let Some(reply) = caller.reply {
                let _ = reply.send(err.map_or(Ok(()), Err));
            }
        }
    }

    fn spawn_lease(&mut self, kind: LeaseKind, ids: Vec<String>) {
        let verb = match kind {
            LeaseKind::Extend(secs) => Verb::Modack(secs),
            LeaseKind::Nack => Verb::Modack(0),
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
        let mut core = self.shared.core();
        match (d.kind, &d.result) {
            (LeaseKind::Extend(secs), Ok(())) => {
                core.leases.apply_extension(&d.ids, d.sent_at, secs);
                core.stats.lease_extensions += d.ids.len() as u64;
            }
            (LeaseKind::Extend(_), Err(_)) => {
                core.leases
                    .extension_failed(&d.ids, Instant::now() + LEASE_RETRY);
                core.stats.lease_extension_errors += 1;
            }
            (LeaseKind::Nack, Ok(())) => {}
            (LeaseKind::Nack, Err(_)) => core.stats.settle_errors += 1,
        }
    }

    /// Run queued and in-flight settles until done (`true`) or `deadline`.
    async fn flush_settles(&mut self, deadline: Instant) -> bool {
        loop {
            self.maybe_start_settles();
            let Some(f) = self.settle.as_mut() else {
                return true;
            };
            match tokio::time::timeout_at(deadline, f).await {
                Ok(done) => {
                    self.settle = None;
                    self.on_settled(done);
                }
                Err(_) => return false,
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

        if within.is_zero() {
            let had_work = self.pull.is_some()
                || self.settle.is_some()
                || !self.queue.is_empty()
                || !self.lease_ops.is_empty();
            self.lease_ops = FuturesUnordered::new();
            let n = {
                let mut core = self.shared.core();
                core.buffer.clear();
                core.leases.clear() as u64
            };
            r.unsettled_released = n;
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

        // 2. Flush queued settles (including commands already sent).
        while let Ok(c) = self.rx.try_recv() {
            self.on_command(c);
        }
        if !self.flush_settles(deadline).await {
            r.timed_out = true;
        }

        // In-flight lease requests finish first, so no extension can land
        // after the release below.
        while !self.lease_ops.is_empty() {
            match tokio::time::timeout_at(deadline, self.lease_ops.next()).await {
                Ok(Some(d)) => self.on_lease(d),
                Ok(None) => break,
                Err(_) => {
                    r.timed_out = true;
                    break;
                }
            }
        }

        // 3. Release (nack) every buffered message.
        let release: Vec<String> = {
            let mut core = self.shared.core();
            let buffered: Vec<String> = core.buffer.drain(..).map(|b| b.ack_id).collect();
            core.leases.release(&buffered);
            buffered
        };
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
                    Ok(Ok(())) => r.nacked_buffered += n,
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
                if self.shared.core().leases.handed_out_count() == 0 {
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
            if !self.flush_settles(deadline).await {
                r.timed_out = true;
            }
        }

        // 5. Whatever is still outstanding is left to its current lease.
        r.unsettled_released = self.shared.core().leases.clear() as u64;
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
