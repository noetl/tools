//! Lease bookkeeping for the persistent source (pure, no I/O).
//!
//! Every outstanding message (buffered, handed out by `poll` and not yet
//! settled, or being settled / released) has a [`Lease`].  The table decides
//! which leases are due for a `modifyAckDeadline` extension, which have hit
//! `max_lease`, which have lapsed because extensions failed, and which
//! source-initiated releases are ready to be sent.  The driver performs the
//! I/O and reports back.
//!
//! **Per-id modAck coordinator.**  The table records every
//! `modifyAckDeadline` per ack id — lease extensions, source releases, user
//! nacks (with or without a delay) whether the driver or a direct call
//! sends them — independently of whether the id is still tracked.  A user
//! nack takes a *ticket* (a global sequence number) when it is submitted,
//! before it is queued anywhere, and the driver's own requests take one
//! when they start; the table lives in the handle's shared state, so it
//! outlives the driver.  A `modifyAckDeadline` for an id is only sent once
//! its ticket is the oldest one left for that id — every earlier one, queued
//! or in flight, driver or direct, has resolved — so the server sees them in
//! submission order and a positive request can never land after — and undo
//! — a later nack.  Each entry records its owner: the driver's lease
//! requests (and user nacks the driver sent) are abandoned at driver
//! teardown, a user nack still queued stays with its caller (which then
//! sends it directly, in its original place), and one whose caller gave up
//! while the driver still held it is ended by the driver.
//!
//! **Ambiguity fences.**  A positive `modifyAckDeadline` whose outcome is
//! unknown (client timeout, a transport failure after sending, a retryable
//! HTTP status such as 5xx / 408 / 429, or a request abandoned at shutdown)
//! may still be applied server-side after a later nack.  Its id is then
//! *fenced* until the deadline it requested has conservatively elapsed
//! (`sent_at + request_timeout + secs +` [`FENCE_MARGIN`]).  A
//! `modifyAckDeadline` for a fenced id is still sent, but never reported as
//! cleanly applied: a user nack is reported as failed and a source release
//! is kept (and re-sent once the fence ends).  A confirmed ack clears the
//! id's fence (nothing can resurrect an acknowledged message).
//!
//! Fences are bounded in time (pruned once they end, by the driver and,
//! after it exited, by a janitor task that runs only while fences remain)
//! and in space: at most [`FENCE_MAX`] ids are fenced individually.  Past
//! that cap, a further fence is folded into one *overflow fence* that
//! applies to every id until it ends: nothing is dropped early, every nack
//! in that window is conservatively reported as unconfirmed.

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use tokio::time::Instant;

/// Pub/Sub's minimum ack deadline.  A freshly received message is assumed to
/// be leased for only this long until an extension succeeds (the
/// subscription's real deadline is unknown without an extra admin call).
pub(crate) const MIN_ACK_DEADLINE: Duration = Duration::from_secs(10);
/// Pub/Sub's maximum `ackDeadlineSeconds`.
pub(crate) const MAX_ACK_DEADLINE_SECS: u32 = 600;
/// Lease a `manual` / `none` hand-out is reset to (Pub/Sub's minimum ack
/// deadline) when the handle had already set a longer one.
pub(crate) const RELEASE_RESET_SECS: u32 = 10;
/// An extension is only worth sending when it adds at least this much.
const MIN_EXTENSION_GAIN: Duration = Duration::from_secs(1);
/// Slack added to an ambiguity fence (clock skew, network delivery).
pub(crate) const FENCE_MARGIN: Duration = Duration::from_secs(5);
/// Most ids fenced individually (see the module docs for what happens past
/// it).  Equal to the largest `max_outstanding_messages`.
pub(crate) const FENCE_MAX: usize = 10_000;
/// First retry delay of a failed source release; doubles per attempt.
const RELEASE_RETRY_INITIAL: Duration = Duration::from_secs(1);
/// Largest retry delay of a failed source release.
pub(crate) const RELEASE_RETRY_MAX: Duration = Duration::from_secs(30);

/// Lease policy (from `PersistentConfig`, already validated).
#[derive(Debug, Clone, Copy)]
pub(crate) struct LeaseParams {
    /// Largest value sent to `modifyAckDeadline` on an extension.
    pub extension: Duration,
    /// Extend once this fraction of the current lease has elapsed.
    pub refresh_ratio: f64,
    /// Total lease per message, counted from receipt.  No request ever sets
    /// a deadline past it, even when applied as late as its client deadline.
    pub max_lease: Duration,
    /// How late a lease request's outcome may still be accepted: the client
    /// deadline (`settle_timeout`) plus the driver's transport backstop
    /// grace.  Bounds how late a request may still be applied.
    pub request_timeout: Duration,
}

/// What a settling lease was before its first pending user settle, restored
/// (exactly) when every pending settle failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Prior {
    /// Buffered: its buffer entry stays in place (`poll` stops in front of it).
    Buffered,
    HandedOut,
    /// A pending source release (retry metadata stays on the lease).
    Releasing {
        secs: u32,
    },
    /// A source release confirmed while settling: nothing to restore.
    Released,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseState {
    /// In the local buffer, not yet returned by `poll`.
    Buffered,
    /// Returned by a `defer` / `on_success` / `auto` poll, not yet settled.
    HandedOut,
    /// `pending` user settles (`ack` / `nack`) are queued or in flight.
    /// Still counted as outstanding and no longer extended.  The first
    /// success removes the lease, whatever the others do.  Only once every
    /// pending settle failed is the `prior` state restored: a pending
    /// release always (its reset is still needed), a buffered or handed-out
    /// lease when at least one failed settle was an ack (`ack_failed`).
    /// Otherwise (only nacks failed, or the release was confirmed meanwhile)
    /// the lease is dropped (it redelivers when the current lease ends).
    Settling {
        prior: Prior,
        pending: u32,
        ack_failed: bool,
    },
    /// A source-initiated `modifyAckDeadline(secs)` (a `max_lease` nack of a
    /// buffered message, or the reset of a `manual` / `none` hand-out) is
    /// pending (`sent == false`: waiting for in-flight requests on the id or
    /// for its retry time) or in flight.  Counted as outstanding until it is
    /// confirmed, or — after a failure — until the lease the server may
    /// still hold is known to have ended.
    Releasing { secs: u32, sent: bool },
}

#[derive(Debug, Clone)]
pub(crate) struct Lease {
    pub bytes: u64,
    pub received_at: Instant,
    /// When the current lease was (last) set.
    pub last_set: Instant,
    /// Length of the current lease.
    pub lease_len: Duration,
    /// `last_set + lease_len`: the **earliest** the server lease may end
    /// (the request was applied as soon as it was sent).  Drives delivery,
    /// refresh and lapse.
    pub expires_at: Instant,
    /// The **latest** a confirmed lease may end: the completion time of a
    /// successful extension plus its seconds (it may have been applied just
    /// before the answer).  Drives when a failing release is given up.
    pub held_until: Instant,
    pub state: LeaseState,
    /// The handle has sent a `modifyAckDeadline` extension for this id
    /// (receipt or periodic), so the server deadline may exceed the
    /// subscription's own.
    pub extended: bool,
    /// After a failed extension or release, do not retry before this.
    pub not_before: Option<Instant>,
    /// Release attempts that did not cleanly complete (failed, ambiguous or
    /// fenced).  A release with attempts is given up once its known lease
    /// has ended.
    pub release_attempts: u32,
}

impl Lease {
    fn max_at(&self, p: &LeaseParams) -> Instant {
        self.received_at + p.max_lease
    }

    /// Latest deadline a request sent now may set: one applied as late as
    /// its client deadline must still end by `max_lease`.
    fn ext_limit(&self, p: &LeaseParams) -> Instant {
        self.received_at + p.max_lease.saturating_sub(p.request_timeout)
    }

    fn refresh_at(&self, p: &LeaseParams) -> Instant {
        let due = self.last_set + self.lease_len.mul_f64(p.refresh_ratio);
        match self.not_before {
            Some(nb) if nb > due => nb,
            _ => due,
        }
    }

    /// Still managed (extended / expired) by the table.
    fn managed(&self) -> bool {
        matches!(self.state, LeaseState::Buffered | LeaseState::HandedOut)
    }

    /// Another extension would still move the deadline (by at least
    /// [`MIN_EXTENSION_GAIN`]) without passing `max_lease`, even if applied
    /// as late as its client deadline.
    fn extendable(&self, p: &LeaseParams) -> bool {
        self.expires_at + MIN_EXTENSION_GAIN <= self.ext_limit(p)
    }
}

/// Whole seconds of `min(extension, max_at - (now + request_timeout))`,
/// rounded **down** and capped at [`MAX_ACK_DEADLINE_SECS`], so a request
/// sent at `now` never sets a deadline past `max_lease` even when the server
/// applies it as late as its client deadline.  `0` means "nothing left to
/// extend".
fn capped_secs(p: &LeaseParams, max_at: Instant, now: Instant) -> u32 {
    let left = max_at
        .saturating_duration_since(now)
        .saturating_sub(p.request_timeout);
    let want = p.extension.min(left);
    want.as_secs().min(u64::from(MAX_ACK_DEADLINE_SECS)) as u32
}

/// Delay before retry `attempt` (1-based) of a failed release.
fn release_backoff(attempt: u32) -> Duration {
    let factor = 1u32 << attempt.saturating_sub(1).min(16);
    RELEASE_RETRY_INITIAL
        .saturating_mul(factor)
        .min(RELEASE_RETRY_MAX)
}

/// Who ends a coordinator entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpOwner {
    /// A lease request of the driver (extension, release): the driver ends
    /// it, or abandons it at teardown.
    Lease,
    /// A user nack: its caller's ticket ends it (the driver ends the ids it
    /// sent as their requests resolve).
    Caller,
    /// A user nack whose caller gave up while the driver still held it: the
    /// driver ends it (at the latest when it exits).
    Orphan,
}

/// One `modifyAckDeadline` reserved or in flight for an ack id.
#[derive(Debug, Clone, Copy)]
struct Op {
    secs: u32,
    owner: OpOwner,
    /// When it was sent (`None`: reserved, not sent yet).
    sent_at: Option<Instant>,
    /// Sent by the driver (abandoned, and fenced, at teardown).
    by_driver: bool,
}

/// What [`LeaseTable::expire`] changed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Expired {
    /// Buffered messages whose lease lapsed (extensions failed): evicted
    /// without a nack — Pub/Sub already considers them expired.
    pub buffered_lapsed: Vec<String>,
    /// Buffered messages that reached `max_lease`: evicted from the buffer
    /// and moved to `Releasing { secs: 0 }` (nacked once no request for the
    /// id is in flight).
    pub buffered_max_lease: Vec<String>,
    /// Handed-out messages dropped from lease management (lapsed or
    /// `max_lease`); a later ack is still forwarded.
    pub handed_out: usize,
    /// Source releases given up: they failed (or were fenced) and the
    /// lease the server may still hold has ended.
    pub releases_given_up: usize,
}

/// All leases, keyed by ack id, with running outstanding totals.
#[derive(Debug)]
pub(crate) struct LeaseTable {
    params: LeaseParams,
    leases: HashMap<String, Lease>,
    bytes: u64,
    /// `modifyAckDeadline` requests reserved or in flight per ack id, by
    /// ticket (sequence number, submission order), whether or not the id
    /// is still tracked in `leases`.  Never holds an empty map.
    ops: HashMap<String, BTreeMap<u64, Op>>,
    /// Next ticket.
    next_seq: u64,
    /// Ambiguity fences: until when an earlier positive request for the id
    /// with an unknown outcome may still apply (tracked or not).  At most
    /// `fence_cap` entries.
    fences: HashMap<String, Instant>,
    /// Earliest fence end (prune hint).
    fence_next: Option<Instant>,
    /// Individual fences kept at most ([`FENCE_MAX`]).
    fence_cap: usize,
    /// The overflow fence: fences past `fence_cap`, folded into one that
    /// applies to every id until it ends.
    overflow_until: Option<Instant>,
}

impl LeaseTable {
    pub fn new(params: LeaseParams) -> Self {
        Self {
            params,
            leases: HashMap::new(),
            bytes: 0,
            ops: HashMap::new(),
            next_seq: 0,
            fences: HashMap::new(),
            fence_next: None,
            fence_cap: FENCE_MAX,
            overflow_until: None,
        }
    }

    #[cfg(test)]
    pub fn set_fence_cap(&mut self, cap: usize) {
        self.fence_cap = cap;
    }

    #[cfg(test)]
    pub fn overflow_until(&self) -> Option<Instant> {
        self.overflow_until
    }

    /// `id` is tracked (outstanding on this handle).
    pub fn contains(&self, id: &str) -> bool {
        self.leases.contains_key(id)
    }

    /// `id` is buffered and not settling.
    pub fn is_buffered(&self, id: &str) -> bool {
        self.leases
            .get(id)
            .is_some_and(|l| l.state == LeaseState::Buffered)
    }

    /// `id` has a user settle pending (a buffered one stays in the buffer
    /// until it is confirmed; `poll` stops in front of it).
    #[cfg(test)]
    pub fn is_settling(&self, id: &str) -> bool {
        self.leases
            .get(id)
            .is_some_and(|l| matches!(l.state, LeaseState::Settling { .. }))
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.leases.is_empty()
    }

    #[cfg(test)]
    pub fn inflight_len(&self) -> usize {
        self.ops.len()
    }

    #[cfg(test)]
    pub fn fence_len(&self) -> usize {
        self.fences.len()
    }

    #[cfg(test)]
    pub fn get(&self, ack_id: &str) -> Option<&Lease> {
        self.leases.get(ack_id)
    }

    /// `(messages, bytes)` currently outstanding (buffered, handed out,
    /// settling or releasing).
    pub fn outstanding(&self) -> (u64, u64) {
        (self.leases.len() as u64, self.bytes)
    }

    /// Handed-out messages not yet confirmed settled (`HandedOut` or
    /// `Settling`): what a `Drain` shutdown waits for.
    pub fn unsettled_count(&self) -> usize {
        self.leases
            .values()
            .filter(|l| matches!(l.state, LeaseState::HandedOut | LeaseState::Settling { .. }))
            .count()
    }

    /// Age of the oldest outstanding message.
    pub fn oldest_age(&self, now: Instant) -> Option<Duration> {
        self.leases
            .values()
            .map(|l| l.received_at)
            .min()
            .map(|t| now.saturating_duration_since(t))
    }

    /// Track a just-received message with the conservative
    /// [`MIN_ACK_DEADLINE`] lease (never past `max_lease`).  Returns `false`
    /// (and changes nothing) for an ack id that is already tracked.
    pub fn insert(&mut self, ack_id: &str, bytes: u64, now: Instant) -> bool {
        if self.leases.contains_key(ack_id) {
            return false;
        }
        let len = MIN_ACK_DEADLINE.min(self.params.max_lease);
        self.bytes = self.bytes.saturating_add(bytes);
        self.leases.insert(
            ack_id.to_string(),
            Lease {
                bytes,
                received_at: now,
                last_set: now,
                lease_len: len,
                expires_at: now + len,
                held_until: now + len,
                state: LeaseState::Buffered,
                extended: false,
                not_before: None,
                release_attempts: 0,
            },
        );
        true
    }

    fn remove(&mut self, ack_id: &str) -> Option<Lease> {
        let l = self.leases.remove(ack_id)?;
        self.bytes = self.bytes.saturating_sub(l.bytes);
        Some(l)
    }

    // -- per-id request ordering --------------------------------------------

    fn push_op(&mut self, ids: &[String], op: Op) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        for id in ids {
            self.ops.entry(id.clone()).or_default().insert(seq, op);
        }
        seq
    }

    /// A driver lease request `modifyAckDeadline(secs)` for `ids` was
    /// started (only for ids with nothing reserved or in flight, so it is
    /// the only lease request of each id).
    pub fn begin_op(&mut self, ids: &[String], secs: u32) {
        self.push_op(
            ids,
            Op {
                secs,
                owner: OpOwner::Lease,
                sent_at: None,
                by_driver: true,
            },
        );
    }

    /// The driver lease request of `ids` finished (success, failure or
    /// timeout); the caller fences an ambiguous outcome.
    pub fn end_op(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(m) = self.ops.get_mut(id) {
                m.retain(|_, op| op.owner != OpOwner::Lease);
                if m.is_empty() {
                    self.ops.remove(id);
                }
            }
        }
    }

    /// Reserve a ticket for a user `modifyAckDeadline(secs)` of `ids`, at
    /// submission (before it is queued anywhere).  Its caller's guard ends
    /// it.
    pub fn reserve(&mut self, ids: &[String], secs: u32) -> u64 {
        self.push_op(
            ids,
            Op {
                secs,
                owner: OpOwner::Caller,
                sent_at: None,
                by_driver: false,
            },
        )
    }

    /// No ticket older than `seq` is left for any of `ids` (ticket `seq` is
    /// the oldest one, or already gone): it may be sent now.
    pub fn is_head(&self, ids: &[String], seq: u64) -> bool {
        ids.iter().all(|id| {
            self.ops
                .get(id)
                .and_then(|m| m.keys().next())
                .is_none_or(|k| *k >= seq)
        })
    }

    /// The ids among `ids` still holding ticket `seq`.
    pub fn ticket_ids(&self, ids: &[String], seq: u64) -> Vec<String> {
        ids.iter()
            .filter(|id| self.ops.get(*id).is_some_and(|m| m.contains_key(&seq)))
            .cloned()
            .collect()
    }

    /// `id`'s ticket `seq` was sent by the driver (in flight).
    pub fn driver_sent(&self, id: &str, seq: u64) -> bool {
        self.ops
            .get(id)
            .and_then(|m| m.get(&seq))
            .is_some_and(|op| op.by_driver && op.sent_at.is_some())
    }

    /// Ticket `seq` of `ids` was sent at `at` (`by_driver`: by the driver).
    pub fn mark_sent(&mut self, ids: &[String], seq: u64, at: Instant, by_driver: bool) {
        for id in ids {
            if let Some(op) = self.ops.get_mut(id).and_then(|m| m.get_mut(&seq)) {
                op.sent_at = Some(at);
                op.by_driver = by_driver;
            }
        }
    }

    /// End ticket `seq` of `ids`.  `ambiguous`: a sent request had an
    /// unknown outcome — a positive one fences its ids from when it was
    /// sent.  Returns `true` when a fence was recorded.
    pub fn end_ticket(&mut self, ids: &[String], seq: u64, ambiguous: bool) -> bool {
        let mut fenced = false;
        for id in ids {
            let Some(m) = self.ops.get_mut(id) else {
                continue;
            };
            let op = m.remove(&seq);
            if m.is_empty() {
                self.ops.remove(id);
            }
            if let Some(Op {
                secs,
                sent_at: Some(at),
                ..
            }) = op
            {
                if ambiguous {
                    fenced |= self.fence_ambiguous(std::slice::from_ref(id), at, secs);
                }
            }
        }
        fenced
    }

    /// The caller of ticket `seq` gave up while the driver held it: the
    /// driver ends it from now on.
    pub fn orphan(&mut self, ids: &[String], seq: u64) {
        for id in ids {
            if let Some(op) = self.ops.get_mut(id).and_then(|m| m.get_mut(&seq)) {
                op.owner = OpOwner::Orphan;
            }
        }
    }

    /// The driver exited: end every orphaned ticket (one already sent is
    /// fenced as ambiguous from when it was sent).  Returns `true` when a
    /// fence was recorded.
    pub fn release_orphans(&mut self) -> bool {
        let mut gone: Vec<(String, u64, Op)> = Vec::new();
        for (id, m) in &self.ops {
            for (seq, op) in m {
                if op.owner == OpOwner::Orphan {
                    gone.push((id.clone(), *seq, *op));
                }
            }
        }
        let mut fenced = false;
        for (id, seq, _) in gone {
            fenced |= self.end_ticket(std::slice::from_ref(&id), seq, true);
        }
        fenced
    }

    /// A request for `id` is reserved or in flight (anyone's).
    pub fn op_in_flight(&self, id: &str) -> bool {
        self.ops.contains_key(id)
    }

    /// A driver lease request for `id` is in flight.
    pub fn lease_op_in_flight(&self, id: &str) -> bool {
        self.ops
            .get(id)
            .is_some_and(|m| m.values().any(|op| op.owner == OpOwner::Lease))
    }

    /// Every request the driver sent was abandoned at `now` (its future
    /// dropped, outcome unknown): each positive one fences its id as if it
    /// had just been sent.  Afterwards no driver request is in flight;
    /// tickets still reserved, and direct callers' requests, are kept (their
    /// callers end them).  Returns `true` when a fence was recorded.
    pub fn abandon_ops(&mut self, now: Instant) -> bool {
        let mut gone: Vec<(String, u32)> = Vec::new();
        self.ops.retain(|id, m| {
            m.retain(|_, op| {
                let drop = op.owner == OpOwner::Lease || (op.by_driver && op.sent_at.is_some());
                if drop {
                    gone.push((id.clone(), op.secs));
                }
                !drop
            });
            !m.is_empty()
        });
        let mut fenced = false;
        for (id, secs) in gone {
            fenced |= self.fence_ambiguous(std::slice::from_ref(&id), now, secs);
        }
        fenced
    }

    // -- ambiguity fences -----------------------------------------------------

    /// A `modifyAckDeadline(secs)` for `ids`, sent at `sent_at`, ended with
    /// an unknown outcome.  A positive one may still be applied up to the
    /// client deadline and then hold the message for `secs`: fence the ids
    /// until that has conservatively elapsed.  A nack (`secs == 0`) needs
    /// no fence.  Past `fence_cap` individual fences, the overflow fence is
    /// extended instead (never dropping one).  Returns `true` when a fence
    /// was recorded.
    pub fn fence_ambiguous(&mut self, ids: &[String], sent_at: Instant, secs: u32) -> bool {
        if secs == 0 || ids.is_empty() {
            return false;
        }
        let until = sent_at
            + self.params.request_timeout
            + Duration::from_secs(u64::from(secs))
            + FENCE_MARGIN;
        for id in ids {
            if let Some(e) = self.fences.get_mut(id) {
                if *e < until {
                    *e = until;
                }
            } else if self.fences.len() < self.fence_cap {
                self.fences.insert(id.clone(), until);
                self.fence_next = Some(self.fence_next.map_or(until, |n| n.min(until)));
            } else {
                self.overflow_until = Some(self.overflow_until.map_or(until, |o| o.max(until)));
            }
        }
        true
    }

    /// The end of `id`'s fence (its own or the overflow fence), ended or not.
    fn fence_end(&self, id: &str) -> Option<Instant> {
        match (self.fences.get(id).copied(), self.overflow_until) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    /// Until when `id` is fenced, if it still is at `now`.
    pub fn fenced_until(&self, id: &str, now: Instant) -> Option<Instant> {
        self.fence_end(id).filter(|u| *u > now)
    }

    /// A confirmed ack: nothing can resurrect the message, drop its fence.
    /// The prune hint follows, so the janitor sleeps only for fences that
    /// remain.  Returns `true` when a fence was dropped.
    pub fn clear_fence(&mut self, id: &str) -> bool {
        let Some(until) = self.fences.remove(id) else {
            return false;
        };
        if self.fence_next.is_none_or(|n| n >= until) {
            self.fence_next = self.fences.values().min().copied();
        }
        true
    }

    /// Drop the fences that ended by `now` (cheap unless one did).
    pub fn prune_fences(&mut self, now: Instant) {
        if self.overflow_until.is_some_and(|o| o <= now) {
            self.overflow_until = None;
        }
        if self.fence_next.is_none_or(|n| now < n) {
            return;
        }
        self.fences.retain(|_, u| *u > now);
        self.fence_next = self.fences.values().min().copied();
    }

    /// When the next fence ends (the janitor's wake-up), if any remains.
    pub fn next_fence_end(&self) -> Option<Instant> {
        match (self.fence_next, self.overflow_until) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    // -- hand-out -------------------------------------------------------------

    /// `id` may be handed out at `now`: buffered, its lease not lapsed and
    /// `max_lease` not reached.
    pub fn deliverable(&self, id: &str, now: Instant) -> bool {
        let p = self.params;
        self.leases.get(id).is_some_and(|l| {
            l.state == LeaseState::Buffered && now < l.expires_at && now < l.max_at(&p)
        })
    }

    pub fn mark_handed_out(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.state = LeaseState::HandedOut;
            }
        }
    }

    /// A `manual` / `none` hand-out leaves lease management.  An id whose
    /// lease the handle never set is dropped at once (it redelivers at the
    /// subscription's ack deadline); an id the handle extended moves to
    /// `Releasing { secs: RELEASE_RESET_SECS }` so its deadline is reset
    /// (after any in-flight extension) before it is dropped.  Returns `true`
    /// when a reset is pending.
    pub fn hand_off(&mut self, ids: &[String]) -> bool {
        let mut pending = false;
        for id in ids {
            let extended = match self.leases.get_mut(id) {
                Some(l) if l.extended => {
                    l.state = LeaseState::Releasing {
                        secs: RELEASE_RESET_SECS,
                        sent: false,
                    };
                    true
                }
                Some(_) => false,
                None => continue,
            };
            if extended {
                pending = true;
            } else {
                self.remove(id);
            }
        }
        pending
    }

    /// Stop managing `ids` (no extension, no nack).  Returns how many were tracked.
    pub fn release(&mut self, ids: &[String]) -> usize {
        ids.iter().filter(|id| self.remove(id).is_some()).count()
    }

    // -- user settles -----------------------------------------------------------

    /// A user settle for `ids` was queued (one per id and caller; each is
    /// later resolved by exactly one [`Self::settle_ok`] or
    /// [`Self::settle_failed`]).  Tracked ids move to `Settling` (still
    /// outstanding, no longer extended, a pending source release paused),
    /// remembering their prior state, or count one more pending settle.  A
    /// buffered id keeps its buffer entry.  Returns how many ids are not
    /// tracked; ids already settling count as known.
    pub fn begin_settle(&mut self, ids: &[String]) -> usize {
        let mut unknown = 0;
        for id in ids {
            let Some(l) = self.leases.get_mut(id) else {
                unknown += 1;
                continue;
            };
            let prior = match l.state {
                LeaseState::Buffered => Prior::Buffered,
                LeaseState::HandedOut => Prior::HandedOut,
                LeaseState::Releasing { secs, .. } => Prior::Releasing { secs },
                LeaseState::Settling {
                    prior,
                    pending,
                    ack_failed,
                } => {
                    l.state = LeaseState::Settling {
                        prior,
                        pending: pending.saturating_add(1),
                        ack_failed,
                    };
                    continue;
                }
            };
            l.state = LeaseState::Settling {
                prior,
                pending: 1,
                ack_failed: false,
            };
        }
        unknown
    }

    /// The backend confirmed a settle of `id`: stop tracking it, whatever
    /// other settles of it still pending (or already failed) do.  Returns
    /// `true` when it was buffered (the caller drops its buffer entry).
    pub fn settle_ok(&mut self, id: &str) -> bool {
        let prior = match self.leases.get(id).map(|l| l.state) {
            Some(LeaseState::Settling { prior, .. }) => prior,
            _ => return false,
        };
        self.remove(id);
        prior == Prior::Buffered
    }

    /// A settle of `id` failed (`was_ack`: it was an ack / term).  Nothing
    /// changes while other settles of the id are pending.  Once all failed,
    /// the prior state is restored exactly — a pending release always (with
    /// its retry metadata), a buffered (entry still in place) or handed-out
    /// lease when an ack failed — and otherwise the lease is dropped.
    /// Returns `true` when a buffered id was dropped (the caller drops its
    /// buffer entry).
    pub fn settle_failed(&mut self, id: &str, was_ack: bool) -> bool {
        let Some(l) = self.leases.get_mut(id) else {
            return false;
        };
        let LeaseState::Settling {
            prior,
            pending,
            ack_failed,
        } = l.state
        else {
            return false;
        };
        let ack_failed = ack_failed || was_ack;
        let pending = pending.saturating_sub(1);
        if pending > 0 {
            l.state = LeaseState::Settling {
                prior,
                pending,
                ack_failed,
            };
            return false;
        }
        let restored = match prior {
            Prior::Releasing { secs } => Some(LeaseState::Releasing { secs, sent: false }),
            Prior::Buffered if ack_failed => Some(LeaseState::Buffered),
            Prior::HandedOut if ack_failed => Some(LeaseState::HandedOut),
            Prior::Buffered | Prior::HandedOut | Prior::Released => None,
        };
        match restored {
            Some(state) => {
                l.state = state;
                false
            }
            None => {
                self.remove(id);
                prior == Prior::Buffered
            }
        }
    }

    // -- source releases --------------------------------------------------------

    /// Source releases ready to send at `now` (no request in flight for
    /// the id, retry time reached), grouped by seconds.  They are marked
    /// sent and their requests begun.
    pub fn take_releases(&mut self, now: Instant) -> Vec<(u32, Vec<String>)> {
        let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
        for (id, l) in self.leases.iter_mut() {
            if let LeaseState::Releasing { secs, sent: false } = l.state {
                if !self.ops.contains_key(id) && l.not_before.is_none_or(|nb| nb <= now) {
                    l.state = LeaseState::Releasing { secs, sent: true };
                    groups.entry(secs).or_default().push(id.clone());
                }
            }
        }
        let out: Vec<(u32, Vec<String>)> = groups
            .into_iter()
            .map(|(s, mut ids)| {
                ids.sort();
                (s, ids)
            })
            .collect();
        for (secs, ids) in &out {
            self.begin_op(ids, *secs);
        }
        out
    }

    /// A source release of `ids` completed at `now` (`ok`: confirmed).  Ids
    /// still releasing (a user settle may have superseded it) stop being
    /// tracked when it was confirmed and no ambiguity fence covers them.
    /// Otherwise the release stays pending — still outstanding — and is
    /// re-sent: after a bounded backoff when it failed, or once the fence
    /// ends when a fence made the success inconclusive.  It is given up
    /// ([`Self::expire`]) once the lease the server may still hold ended.
    pub fn release_done(&mut self, ids: &[String], ok: bool, now: Instant) {
        for id in ids {
            let fence = self.fenced_until(id, now);
            let Some(l) = self.leases.get_mut(id) else {
                continue;
            };
            // A release paused by a pending user settle is updated in the
            // state that settle restores if it fails.
            let settling = match l.state {
                LeaseState::Releasing { .. } => None,
                LeaseState::Settling {
                    prior: Prior::Releasing { .. },
                    pending,
                    ack_failed,
                } => Some((pending, ack_failed)),
                _ => continue,
            };
            let clean = ok && fence.is_none();
            if let Some((pending, ack_failed)) = settling {
                if clean {
                    l.state = LeaseState::Settling {
                        prior: Prior::Released,
                        pending,
                        ack_failed,
                    };
                    continue;
                }
            } else if clean {
                self.remove(id);
                continue;
            }
            l.release_attempts = l.release_attempts.saturating_add(1);
            if let LeaseState::Releasing { secs, .. } = l.state {
                l.state = LeaseState::Releasing { secs, sent: false };
            }
            l.not_before = Some(match fence {
                Some(until) if ok => until,
                _ => now + release_backoff(l.release_attempts),
            });
        }
    }

    /// When the lease the server may hold for a releasing `id` ends: the
    /// latest its last confirmed extension may end, or the end of its
    /// ambiguity fence.
    fn known_end(&self, id: &str, l: &Lease) -> Instant {
        match self.fence_end(id) {
            Some(f) if f > l.held_until => f,
            _ => l.held_until,
        }
    }

    /// Releases not yet confirmed (pending or in flight), including one
    /// whose id is being settled by the user meanwhile (`Settling` with a
    /// `Releasing` prior): that release is restored if the settle fails, so
    /// it is still unconfirmed.
    pub fn releasing_count(&self) -> usize {
        self.leases
            .values()
            .filter(|l| {
                matches!(
                    l.state,
                    LeaseState::Releasing { .. }
                        | LeaseState::Settling {
                            prior: Prior::Releasing { .. },
                            ..
                        }
                )
            })
            .count()
    }

    /// The next instant a pending release (not blocked by an in-flight
    /// request) becomes ready to re-send or is given up.
    pub fn next_release_deadline(&self) -> Option<Instant> {
        self.leases
            .iter()
            .filter(|(id, l)| {
                matches!(l.state, LeaseState::Releasing { sent: false, .. })
                    && !self.ops.contains_key(*id)
            })
            .filter_map(|(id, l)| {
                let end = (l.release_attempts > 0).then(|| self.known_end(id, l));
                match (l.not_before, end) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                }
            })
            .min()
    }

    // -- extensions ---------------------------------------------------------------

    /// Seconds for the receipt `modifyAckDeadline` of messages received at
    /// `now`: `min(lease_extension, max_lease - request_timeout)`, rounded
    /// down (a receipt modAck applied as late as its client deadline still
    /// ends by `max_lease`).  `0`: no receipt modAck.
    pub fn receipt_secs(&self) -> u32 {
        let p = self.params;
        p.extension
            .min(p.max_lease.saturating_sub(p.request_timeout))
            .as_secs()
            .min(u64::from(MAX_ACK_DEADLINE_SECS)) as u32
    }

    /// The latest deadline an extension of `ids` sent now may set (the
    /// earliest `received_at + max_lease - request_timeout` among those
    /// still tracked).  The driver re-checks its seconds against it right
    /// before sending, so time spent between scheduling and sending is
    /// never added past `max_lease`.
    pub fn ext_limit_of(&self, ids: &[String]) -> Option<Instant> {
        let p = self.params;
        ids.iter()
            .filter_map(|id| self.leases.get(id))
            .map(|l| l.ext_limit(&p))
            .min()
    }

    /// Mark ids as having an extension to `secs` in flight (receipt modAck).
    pub fn begin_extension(&mut self, ids: &[String], secs: u32) {
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.extended = true;
            }
        }
        self.begin_op(ids, secs);
    }

    /// Leases due for an extension at `now`, grouped by the seconds to send
    /// (`min(extension, time left to max_lease - request_timeout)`, rounded
    /// down).  The
    /// returned ids are marked extended and their requests begun.  Leases
    /// not managed, with a request in flight, at or past `max_lease`, or
    /// whose deadline already reaches `max_lease` are skipped.
    pub fn due_extensions(&mut self, now: Instant) -> Vec<(u32, Vec<String>)> {
        let p = self.params;
        let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
        for (id, l) in self.leases.iter_mut() {
            if !l.managed()
                || self.ops.contains_key(id)
                || now >= l.max_at(&p)
                || !l.extendable(&p)
                || now < l.refresh_at(&p)
            {
                continue;
            }
            let secs = capped_secs(&p, l.max_at(&p), now);
            if secs == 0 || now + Duration::from_secs(u64::from(secs)) <= l.expires_at {
                continue;
            }
            l.extended = true;
            groups.entry(secs).or_default().push(id.clone());
        }
        let out: Vec<(u32, Vec<String>)> = groups
            .into_iter()
            .map(|(s, mut ids)| {
                ids.sort();
                (s, ids)
            })
            .collect();
        for (secs, ids) in &out {
            self.begin_op(ids, *secs);
        }
        out
    }

    /// An extension of `ids` to `secs`, sent at `sent_at`, was confirmed at
    /// `done_at`.  The server set the deadline somewhere in between: the
    /// lease is assumed to end at the earliest (`sent_at + secs`) for
    /// delivery and refresh, and at the latest (`done_at + secs`) for how
    /// long the server may hold it.  The request is ended by the caller
    /// ([`Self::end_op`]).
    pub fn apply_extension(
        &mut self,
        ids: &[String],
        sent_at: Instant,
        done_at: Instant,
        secs: u32,
    ) {
        let len = Duration::from_secs(u64::from(secs));
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.not_before = None;
                l.last_set = sent_at;
                l.lease_len = len;
                l.expires_at = sent_at + len;
                l.held_until = l.held_until.max(done_at + len);
            }
        }
    }

    /// An extension of `ids` failed; retry no earlier than `retry_at`.
    pub fn extension_failed(&mut self, ids: &[String], retry_at: Instant) {
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.not_before = Some(retry_at);
            }
        }
    }

    /// Expire managed leases at `now`: a lease at `max_lease`, or lapsed
    /// (`now >= expires_at` with no request in flight).  Handed-out ones
    /// are dropped; buffered lapsed ones are dropped; buffered ones at
    /// `max_lease` move to `Releasing { secs: 0 }`.  Settling leases are
    /// left to their request; a release that did not cleanly complete is
    /// given up once the lease the server may hold has ended.
    pub fn expire(&mut self, now: Instant) -> Expired {
        let p = self.params;
        let mut out = Expired::default();
        let mut gone: Vec<(String, LeaseState, bool)> = Vec::new();
        let mut given_up: Vec<String> = Vec::new();
        for (id, l) in &self.leases {
            if let LeaseState::Releasing { sent: false, .. } = l.state {
                if l.release_attempts > 0
                    && !self.ops.contains_key(id)
                    && now >= self.known_end(id, l)
                {
                    given_up.push(id.clone());
                }
                continue;
            }
            if !l.managed() {
                continue;
            }
            let max = now >= l.max_at(&p);
            let lapsed = !self.ops.contains_key(id) && now >= l.expires_at;
            if max || lapsed {
                gone.push((id.clone(), l.state, max));
            }
        }
        for (id, state, max) in gone {
            match (state, max) {
                (LeaseState::Buffered, true) => {
                    if let Some(l) = self.leases.get_mut(&id) {
                        l.state = LeaseState::Releasing {
                            secs: 0,
                            sent: false,
                        };
                    }
                    out.buffered_max_lease.push(id);
                }
                (LeaseState::Buffered, false) => {
                    self.remove(&id);
                    out.buffered_lapsed.push(id);
                }
                _ => {
                    self.remove(&id);
                    out.handed_out += 1;
                }
            }
        }
        for id in given_up {
            self.remove(&id);
            out.releases_given_up += 1;
        }
        out.buffered_lapsed.sort();
        out.buffered_max_lease.sort();
        out
    }

    /// The next instant at which [`Self::due_extensions`] or [`Self::expire`]
    /// has work, if any.  Settling / releasing leases are driven by their
    /// request's completion, not by time.
    pub fn next_deadline(&self) -> Option<Instant> {
        let p = self.params;
        let managed = self
            .leases
            .iter()
            .filter(|(_, l)| l.managed())
            .map(|(id, l)| {
                let max = l.max_at(&p);
                if self.ops.contains_key(id) {
                    max
                } else if l.extendable(&p) {
                    max.min(l.refresh_at(&p)).min(l.expires_at)
                } else {
                    max.min(l.expires_at)
                }
            })
            .min();
        match (managed, self.next_release_deadline()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Ids in a given state.
    #[cfg(test)]
    pub fn ids_in(&self, state: LeaseState) -> Vec<String> {
        let mut v: Vec<String> = self
            .leases
            .iter()
            .filter(|(_, l)| l.state == state)
            .map(|(id, _)| id.clone())
            .collect();
        v.sort();
        v
    }

    /// Drop every lease but those of `keep` (ambiguity fences are kept:
    /// they outlive the driver).  Returns how many were dropped.
    pub fn clear_except(&mut self, keep: &HashSet<String>) -> usize {
        if keep.is_empty() {
            let n = self.leases.len();
            self.leases.clear();
            self.bytes = 0;
            return n;
        }
        let gone: Vec<String> = self
            .leases
            .keys()
            .filter(|id| !keep.contains(*id))
            .cloned()
            .collect();
        for id in &gone {
            self.remove(id);
        }
        gone.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> LeaseParams {
        LeaseParams {
            extension: Duration::from_secs(60),
            refresh_ratio: 0.5,
            max_lease: Duration::from_secs(600),
            request_timeout: Duration::from_secs(10),
        }
    }

    fn s(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// Driver-style completion of an extension.
    fn done(t: &mut LeaseTable, i: &[String], at: Instant, secs: u32) {
        t.apply_extension(i, at, at, secs);
        t.end_op(i);
    }

    #[test]
    fn receipt_lease_is_ten_seconds_until_extended() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        assert!(t.insert("a", 10, t0));
        assert!(!t.insert("a", 10, t0), "duplicate ack id");
        assert_eq!(t.get("a").unwrap().expires_at, t0 + s(10));
        // Refresh due at ratio x 10 s = 5 s.
        assert!(t
            .due_extensions(t0 + Duration::from_millis(4999))
            .is_empty());
        assert_eq!(t.next_deadline(), Some(t0 + s(5)));
        let due = t.due_extensions(t0 + s(5));
        assert_eq!(due, vec![(60, ids(&["a"]))]);
        assert!(t.op_in_flight("a") && t.get("a").unwrap().extended);
        // While extending it is neither due again nor lapsed.
        assert!(t.due_extensions(t0 + s(6)).is_empty());
        assert_eq!(t.expire(t0 + s(11)), Expired::default());
        done(&mut t, &ids(&["a"]), t0 + s(5), 60);
        let l = t.get("a").unwrap();
        assert_eq!(l.expires_at, t0 + s(65));
        assert!(!t.op_in_flight("a"));
        // Next refresh at 5 + 30.
        assert_eq!(t.next_deadline(), Some(t0 + s(35)));
        assert!(t.due_extensions(t0 + s(34)).is_empty());
        assert_eq!(t.due_extensions(t0 + s(35)).len(), 1);
    }

    /// noetl/tools#143 review: no request ever sets a deadline past
    /// `max_lease`, even when the server applies it as late as its client
    /// deadline (`request_timeout`, 10 s here) — the remaining budget minus
    /// that deadline is rounded down, and once the deadline reaches it
    /// nothing more is scheduled.
    #[test]
    fn extension_value_is_capped_by_remaining_max_lease_never_past_it() {
        let t0 = Instant::now();
        let mut p = params();
        p.max_lease = s(100);
        let mut t = LeaseTable::new(p);
        t.insert("a", 1, t0);
        t.begin_extension(&ids(&["a"]), 60);
        assert_eq!(t.receipt_secs(), 60);
        done(&mut t, &ids(&["a"]), t0, 60);
        // At 30 s, 70 s remain, 60 s once the client deadline is reserved.
        assert_eq!(t.due_extensions(t0 + s(30)), vec![(60, ids(&["a"]))]);
        done(&mut t, &ids(&["a"]), t0 + s(30), 60);
        assert_eq!(t.get("a").unwrap().expires_at, t0 + s(90));
        // 90 s is max_lease minus the client deadline: nothing further, and
        // the timer only waits for the lease to end.
        for at in [60, 80, 89] {
            assert!(t.due_extensions(t0 + s(at)).is_empty(), "{at}");
        }
        assert_eq!(t.next_deadline(), Some(t0 + s(90)));

        // A later refresh gets less: 100 - 70 - 10 = 20 s.
        let mut t = LeaseTable::new(p);
        t.insert("c", 1, t0);
        done(&mut t, &ids(&["c"]), t0 + s(60), 10);
        assert_eq!(t.due_extensions(t0 + s(70)), vec![(20, ids(&["c"]))]);

        // A sub-second remainder rounds down.
        let mut t = LeaseTable::new(p);
        t.insert("b", 1, t0);
        done(&mut t, &ids(&["b"]), t0, 60);
        let due = t.due_extensions(t0 + s(59) + Duration::from_millis(500));
        assert_eq!(due, vec![(30, ids(&["b"]))]);
    }

    /// Codex review round 3 P2-4: a confirmed extension is assumed to end at
    /// the earliest from its send time (delivery, refresh) but at the
    /// latest from its completion time (how long the server may hold it).
    #[test]
    fn confirmed_lease_end_counts_from_completion() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("a", 1, t0);
        t.begin_extension(&ids(&["a"]), 60);
        // Sent at t0, answered 9 s later.
        t.apply_extension(&ids(&["a"]), t0, t0 + s(9), 60);
        t.end_op(&ids(&["a"]));
        let l = t.get("a").unwrap();
        assert_eq!((l.expires_at, l.held_until), (t0 + s(60), t0 + s(69)));
        assert!(!t.deliverable("a", t0 + s(60)), "earliest end");
    }

    /// `max_lease` below `lease_extension`: the receipt modAck is capped at
    /// `max_lease - request_timeout` (none at all when that is zero), and no
    /// extension follows once the deadline reaches it.
    #[test]
    fn max_lease_shorter_than_extension_caps_receipt_and_skips_extensions() {
        let t0 = Instant::now();
        let mut p = params();
        p.extension = s(600);
        p.max_lease = s(10);
        let mut t = LeaseTable::new(p);
        assert_eq!(t.receipt_secs(), 0, "no room for a receipt modAck");
        t.insert("a", 1, t0);
        assert_eq!(t.get("a").unwrap().expires_at, t0 + s(10));
        for at in [0, 5, 9] {
            assert!(t.due_extensions(t0 + s(at)).is_empty(), "{at}");
        }
        assert_eq!(t.next_deadline(), Some(t0 + s(10)));
        let mut p1 = p;
        p1.max_lease = s(40);
        assert_eq!(LeaseTable::new(p1).receipt_secs(), 30);
        // Without a receipt modAck either.
        let mut p2 = p;
        p2.max_lease = s(25);
        let mut t = LeaseTable::new(p2);
        t.insert("b", 1, t0);
        // 10 s lease, refresh at 5 s: 25 - 5 - 10 = 10 s left -> 10, which
        // ends by max_lease even if applied 10 s late.
        assert_eq!(t.due_extensions(t0 + s(5)), vec![(10, ids(&["b"]))]);
        done(&mut t, &ids(&["b"]), t0 + s(5), 10);
        assert_eq!(t.get("b").unwrap().expires_at, t0 + s(15));
        assert!(t.due_extensions(t0 + s(12)).is_empty());
    }

    #[test]
    fn max_lease_moves_buffered_to_release_and_drops_handed_out() {
        let t0 = Instant::now();
        let mut p = params();
        p.max_lease = s(30);
        let mut t = LeaseTable::new(p);
        t.insert("buf", 1, t0);
        t.insert("out", 1, t0);
        t.mark_handed_out(&ids(&["out"]));
        for id in ["buf", "out"] {
            t.apply_extension(&ids(&[id]), t0, t0, 30);
        }
        // At max_lease nothing is due for extension any more.
        assert!(t.due_extensions(t0 + s(30)).is_empty());
        let ex = t.expire(t0 + s(30));
        assert_eq!(ex.buffered_max_lease, ids(&["buf"]));
        assert!(ex.buffered_lapsed.is_empty());
        assert_eq!(ex.handed_out, 1);
        // The buffered one stays outstanding until its nack completes.
        assert_eq!(t.outstanding(), (1, 1));
        assert!(!t.deliverable("buf", t0 + s(30)));
        assert_eq!(t.take_releases(t0), vec![(0, ids(&["buf"]))]);
        assert!(t.take_releases(t0).is_empty(), "sent once");
        t.end_op(&ids(&["buf"]));
        t.release_done(&ids(&["buf"]), true, t0);
        assert!(t.is_empty());
        assert_eq!(t.outstanding(), (0, 0));
    }

    /// A release (or a user nack, see the driver) waits for an in-flight
    /// extension of the same id.
    #[test]
    fn release_waits_for_in_flight_extension() {
        let t0 = Instant::now();
        let mut p = params();
        p.max_lease = s(30);
        let mut t = LeaseTable::new(p);
        t.insert("a", 1, t0);
        let due = t.due_extensions(t0 + s(5));
        assert_eq!(due, vec![(15, ids(&["a"]))]);
        let ex = t.expire(t0 + s(30));
        assert_eq!(ex.buffered_max_lease, ids(&["a"]));
        assert!(t.take_releases(t0).is_empty(), "extension still in flight");
        t.apply_extension(&ids(&["a"]), t0 + s(5), t0 + s(5), 15);
        t.end_op(&ids(&["a"]));
        assert_eq!(t.take_releases(t0), vec![(0, ids(&["a"]))]);
        assert!(t.op_in_flight("a"));
    }

    #[test]
    fn lapsed_lease_evicts_buffered_without_nack() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("buf", 1, t0);
        t.insert("out", 1, t0);
        t.mark_handed_out(&ids(&["out"]));
        let due = t.due_extensions(t0 + s(5));
        assert_eq!(due[0].1.len(), 2);
        t.extension_failed(&ids(&["buf", "out"]), t0 + s(6));
        t.end_op(&ids(&["buf", "out"]));
        // Retry not before 6 s.
        assert!(t
            .due_extensions(t0 + Duration::from_millis(5500))
            .is_empty());
        assert_eq!(t.next_deadline(), Some(t0 + s(6)));
        let again = t.due_extensions(t0 + s(6));
        t.extension_failed(&again[0].1, t0 + s(20));
        t.end_op(&again[0].1);
        assert!(!t.deliverable("buf", t0 + s(10)), "past its lease");
        let ex = t.expire(t0 + s(10));
        assert_eq!(ex.buffered_lapsed, ids(&["buf"]));
        assert!(ex.buffered_max_lease.is_empty());
        assert_eq!(ex.handed_out, 1);
        assert!(t.take_releases(t0).is_empty());
    }

    /// Settling ids stay outstanding until confirmed; a failed ack restores
    /// lease management, a failed nack drops the id.
    #[test]
    fn settling_is_outstanding_until_confirmed() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("a", 100, t0);
        t.insert("b", 50, t0 + s(1));
        t.insert("c", 7, t0 + s(2));
        t.mark_handed_out(&ids(&["a", "b"]));
        assert_eq!(t.outstanding(), (3, 157));
        assert_eq!(t.oldest_age(t0 + s(10)), Some(s(10)));
        let unknown = t.begin_settle(&ids(&["a", "b", "c", "zzz"]));
        assert_eq!(unknown, 1);
        assert!(t.is_settling("c"), "a buffered id settles in place");
        assert_eq!(t.outstanding(), (3, 157), "still counted while settling");
        assert_eq!(t.unsettled_count(), 3, "a Drain waits for every settle");
        // Not extended, not expired while settling.
        assert!(t.due_extensions(t0 + s(8)).is_empty());
        assert_eq!(t.expire(t0 + s(100)), Expired::default());
        assert_eq!(t.next_deadline(), None);
        t.settle_ok("a");
        assert_eq!(t.outstanding(), (2, 57));
        t.settle_failed("b", true);
        assert_eq!(t.ids_in(LeaseState::HandedOut), ids(&["b"]));
        t.settle_failed("c", false);
        assert_eq!(t.outstanding(), (1, 50));
        assert_eq!(t.release(&ids(&["b", "nope"])), 1);
        assert_eq!(t.outstanding(), (0, 0));
        assert_eq!(t.oldest_age(t0), None);
        assert_eq!(t.next_deadline(), None);
    }

    /// `manual` / `none`: a lease the handle set is reset; one it never set
    /// is dropped at once.  A user settle supersedes a pending reset.
    #[test]
    fn hand_off_resets_extended_leases_only() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("x", 1, t0);
        t.insert("y", 1, t0);
        t.insert("z", 1, t0);
        t.begin_extension(&ids(&["x", "z"]), 60);
        assert!(t.hand_off(&ids(&["x", "y", "z"])));
        assert_eq!(t.outstanding().0, 2, "y dropped at once");
        let unknown = t.begin_settle(&ids(&["z"]));
        assert_eq!(unknown, 0);
        assert!(t.take_releases(t0).is_empty(), "receipt still in flight");
        t.end_op(&ids(&["x", "z"]));
        assert_eq!(t.take_releases(t0), vec![(RELEASE_RESET_SECS, ids(&["x"]))]);
        t.end_op(&ids(&["x"]));
        t.release_done(&ids(&["x"]), true, t0);
        assert_eq!(t.outstanding().0, 1);
        t.settle_failed("z", true);
        assert_eq!(
            t.get("z").map(|l| l.state),
            Some(LeaseState::Releasing {
                secs: RELEASE_RESET_SECS,
                sent: false
            }),
            "a release paused by a failed settle is restored"
        );
        assert!(!t.hand_off(&ids(&["nope"])));
    }

    /// Overlapping settles of one id: an earlier failure never restores
    /// management while another is pending, and any success removes it.
    #[test]
    fn overlapping_settles_count_pending_and_any_success_wins() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("a", 1, t0);
        t.mark_handed_out(&ids(&["a"]));
        t.begin_settle(&ids(&["a"]));
        t.begin_settle(&ids(&["a"]));
        t.settle_failed("a", true);
        assert!(matches!(
            t.get("a").unwrap().state,
            LeaseState::Settling { pending: 1, .. }
        ));
        t.settle_ok("a");
        assert!(t.is_empty(), "the later success removes it");

        // All fail: restored only when an ack failed.
        for (first_ack, second_ack, restored) in [
            (true, false, true),
            (false, false, false),
            (false, true, true),
        ] {
            let mut t = LeaseTable::new(params());
            t.insert("b", 1, t0);
            t.mark_handed_out(&ids(&["b"]));
            t.begin_settle(&ids(&["b"]));
            t.begin_settle(&ids(&["b"]));
            t.settle_failed("b", first_ack);
            t.settle_failed("b", second_ack);
            assert_eq!(
                t.get("b").map(|l| l.state),
                restored.then_some(LeaseState::HandedOut)
            );
        }
    }

    /// A failed release stays outstanding, is retried with a doubling
    /// backoff, and is given up once the known lease ended.
    #[test]
    fn failed_release_is_retried_then_given_up_at_known_lease_end() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("x", 1, t0);
        t.begin_extension(&ids(&["x"]), 60);
        done(&mut t, &ids(&["x"]), t0, 60); // known lease: t0 + 60 s
        assert!(t.hand_off(&ids(&["x"])));
        let mut at = t0;
        let mut sends = Vec::new();
        loop {
            let ex = t.expire(at);
            if ex.releases_given_up == 1 {
                break;
            }
            let r = t.take_releases(at);
            if !r.is_empty() {
                sends.push(at - t0);
                t.end_op(&r[0].1);
                t.release_done(&r[0].1, false, at);
                assert_eq!(t.outstanding().0, 1, "still outstanding");
            }
            at = t.next_deadline().expect("a retry or the lease end");
        }
        assert_eq!(sends, vec![s(0), s(1), s(3), s(7), s(15), s(31)]);
        assert_eq!(at, t0 + s(60));
        assert!(t.is_empty());
        assert_eq!(release_backoff(30), RELEASE_RETRY_MAX);
    }

    /// Fences: only positive ambiguous requests fence; abandoned requests
    /// are fenced; fences survive `clear` and are pruned once they end.
    #[test]
    fn ambiguity_fences_are_bounded_and_survive_clear() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.fence_ambiguous(&ids(&["n"]), t0, 0);
        assert_eq!(t.fence_len(), 0, "a nack needs no fence");
        t.fence_ambiguous(&ids(&["a"]), t0, 60);
        let end = t0 + s(10) + s(60) + FENCE_MARGIN;
        assert_eq!(t.fenced_until("a", t0), Some(end));
        t.begin_op(&ids(&["b"]), 20);
        t.abandon_ops(t0 + s(1));
        assert_eq!(t.inflight_len(), 0);
        assert_eq!(
            t.fenced_until("b", t0),
            Some(t0 + s(1) + s(10) + s(20) + FENCE_MARGIN)
        );
        t.insert("c", 1, t0);
        t.insert("d", 1, t0);
        let keep: HashSet<String> = ["d".to_string()].into_iter().collect();
        assert_eq!(t.clear_except(&keep), 1);
        assert!(t.contains("d") && !t.contains("c"), "only `keep` stays");
        assert_eq!(t.clear_except(&HashSet::new()), 1);
        assert!(t.is_empty());
        assert_eq!(t.fence_len(), 2, "kept across clear");
        t.prune_fences(t0 + s(40));
        assert_eq!(t.fence_len(), 1);
        assert_eq!(t.fenced_until("a", end), None);
        t.prune_fences(end);
        assert_eq!(t.fence_len(), 0);
    }
}
