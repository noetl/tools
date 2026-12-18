//! Lease bookkeeping for the persistent source (pure, no I/O).
//!
//! Every outstanding message (buffered, handed out by `poll` and not yet
//! settled, or being settled / released) has a [`Lease`].  The table decides
//! which leases are due for a `modifyAckDeadline` extension, which have hit
//! `max_lease`, which have lapsed because extensions failed, and which
//! source-initiated releases are ready to be sent.  The driver performs the
//! I/O and reports back.
//!
//! **Per-id modAck ordering.**  The table also counts the lease requests
//! (`modifyAckDeadline` extensions and releases) in flight per ack id,
//! independently of whether the id is still tracked.  A terminal
//! `modifyAckDeadline` (a user nack or a source release) is only sent for an
//! id with no request in flight, so a positive extension can never land
//! after — and undo — a nack.
//!
//! **Ambiguity fences.**  A positive `modifyAckDeadline` whose outcome is
//! unknown (client timeout or a transport failure after sending, or a
//! request abandoned at shutdown) may still be applied server-side after a
//! later nack.  Its id is then *fenced* until the deadline it requested has
//! conservatively elapsed (`sent_at + request_timeout + secs +`
//! [`FENCE_MARGIN`]).  A terminal `modifyAckDeadline` for a fenced id is
//! still sent, but never reported as cleanly applied: a user nack is
//! reported as failed and a source release is kept (and re-sent once the
//! fence ends).  Fences survive shutdown (the direct-settle fallback checks
//! them) and are pruned once they end, so they are bounded in time.

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::{BTreeMap, HashMap};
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
    /// a deadline past it.
    pub max_lease: Duration,
    /// Client deadline of one lease request (`settle_timeout`): bounds how
    /// late an ambiguous request may still be applied.
    pub request_timeout: Duration,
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
    /// pending settle failed is the outcome applied: when `restore` (it was
    /// managed before) and at least one failed settle was an ack
    /// (`ack_failed`), lease management resumes (`HandedOut`); otherwise
    /// the lease is dropped (it redelivers when the current lease ends).
    Settling {
        restore: bool,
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
    /// `last_set + lease_len`.
    pub expires_at: Instant,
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
    /// [`MIN_EXTENSION_GAIN`]) without passing `max_lease`.
    fn extendable(&self, p: &LeaseParams) -> bool {
        self.expires_at + MIN_EXTENSION_GAIN <= self.max_at(p)
    }
}

/// Whole seconds of `min(extension, max_at - now)`, rounded **down** so the
/// request never sets a deadline past `max_lease`, capped at
/// [`MAX_ACK_DEADLINE_SECS`].  `0` means "nothing left to extend".
fn capped_secs(p: &LeaseParams, max_at: Instant, now: Instant) -> u32 {
    let want = p.extension.min(max_at.saturating_duration_since(now));
    want.as_secs().min(u64::from(MAX_ACK_DEADLINE_SECS)) as u32
}

/// Delay before retry `attempt` (1-based) of a failed release.
fn release_backoff(attempt: u32) -> Duration {
    let factor = 1u32 << attempt.saturating_sub(1).min(16);
    RELEASE_RETRY_INITIAL
        .saturating_mul(factor)
        .min(RELEASE_RETRY_MAX)
}

/// Lease requests in flight for one ack id.
#[derive(Debug, Clone, Copy)]
struct Inflight {
    n: u32,
    /// Largest positive seconds among them (`0`: only nacks).
    max_secs: u32,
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
    /// Lease requests (`modifyAckDeadline`) in flight per ack id, whether or
    /// not the id is still tracked in `leases`.
    inflight: HashMap<String, Inflight>,
    /// Ambiguity fences: until when an earlier positive request for the id
    /// with an unknown outcome may still apply (tracked or not).
    fences: HashMap<String, Instant>,
    /// Earliest fence end (prune hint).
    fence_next: Option<Instant>,
}

impl LeaseTable {
    pub fn new(params: LeaseParams) -> Self {
        Self {
            params,
            leases: HashMap::new(),
            bytes: 0,
            inflight: HashMap::new(),
            fences: HashMap::new(),
            fence_next: None,
        }
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.leases.is_empty()
    }

    #[cfg(test)]
    pub fn inflight_len(&self) -> usize {
        self.inflight.len()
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

    /// A lease request `modifyAckDeadline(secs)` for `ids` was started.
    pub fn begin_op(&mut self, ids: &[String], secs: u32) {
        for id in ids {
            let e = self
                .inflight
                .entry(id.clone())
                .or_insert(Inflight { n: 0, max_secs: 0 });
            e.n += 1;
            e.max_secs = e.max_secs.max(secs);
        }
    }

    /// A lease request for `ids` finished (success, failure or timeout).
    pub fn end_op(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(e) = self.inflight.get_mut(id) {
                e.n -= 1;
                if e.n == 0 {
                    self.inflight.remove(id);
                }
            }
        }
    }

    /// A lease request for `id` is in flight.
    pub fn op_in_flight(&self, id: &str) -> bool {
        self.inflight.contains_key(id)
    }

    /// Every in-flight request was abandoned at `now` (its future dropped,
    /// outcome unknown): each id with a positive one in flight is fenced as
    /// if that request had just been sent.  Afterwards nothing is in flight.
    pub fn abandon_ops(&mut self, now: Instant) {
        let ops: Vec<(String, u32)> = self
            .inflight
            .drain()
            .map(|(id, e)| (id, e.max_secs))
            .collect();
        for (id, secs) in ops {
            self.fence_ambiguous(std::slice::from_ref(&id), now, secs);
        }
    }

    // -- ambiguity fences -----------------------------------------------------

    /// A `modifyAckDeadline(secs)` for `ids`, sent at `sent_at`, ended with
    /// an unknown outcome.  A positive one may still be applied up to the
    /// client deadline and then hold the message for `secs`: fence the ids
    /// until that has conservatively elapsed.  A nack (`secs == 0`) needs
    /// no fence.
    pub fn fence_ambiguous(&mut self, ids: &[String], sent_at: Instant, secs: u32) {
        if secs == 0 {
            return;
        }
        let until = sent_at
            + self.params.request_timeout
            + Duration::from_secs(u64::from(secs))
            + FENCE_MARGIN;
        for id in ids {
            let e = self.fences.entry(id.clone()).or_insert(until);
            if *e < until {
                *e = until;
            }
        }
        self.fence_next = Some(self.fence_next.map_or(until, |n| n.min(until)));
    }

    /// Until when `id` is fenced, if it still is at `now`.
    pub fn fenced_until(&self, id: &str, now: Instant) -> Option<Instant> {
        self.fences.get(id).copied().filter(|u| *u > now)
    }

    /// Drop the fences that ended by `now` (cheap unless one did).
    pub fn prune_fences(&mut self, now: Instant) {
        if self.fence_next.is_none_or(|n| now < n) {
            return;
        }
        self.fences.retain(|_, u| *u > now);
        self.fence_next = self.fences.values().min().copied();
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
    /// outstanding, no longer extended; a pending source release is
    /// superseded), or count one more pending settle.  Returns `(ids that
    /// were buffered, unknown count)`; ids already settling count as known.
    pub fn begin_settle(&mut self, ids: &[String]) -> (Vec<String>, usize) {
        let mut buffered = Vec::new();
        let mut unknown = 0;
        let settling = |restore| LeaseState::Settling {
            restore,
            pending: 1,
            ack_failed: false,
        };
        for id in ids {
            match self.leases.get_mut(id) {
                None => unknown += 1,
                Some(l) => match l.state {
                    LeaseState::Buffered => {
                        buffered.push(id.clone());
                        l.state = settling(true);
                    }
                    LeaseState::HandedOut => l.state = settling(true),
                    LeaseState::Releasing { .. } => l.state = settling(false),
                    LeaseState::Settling {
                        restore,
                        pending,
                        ack_failed,
                    } => {
                        l.state = LeaseState::Settling {
                            restore,
                            pending: pending.saturating_add(1),
                            ack_failed,
                        };
                    }
                },
            }
        }
        (buffered, unknown)
    }

    /// The backend confirmed a settle of `id`: stop tracking it, whatever
    /// other settles of it still pending (or already failed) do.
    pub fn settle_ok(&mut self, id: &str) {
        if matches!(
            self.leases.get(id).map(|l| l.state),
            Some(LeaseState::Settling { .. })
        ) {
            self.remove(id);
        }
    }

    /// A settle of `id` failed (`was_ack`: it was an ack / term).  Nothing
    /// changes while other settles of the id are pending.  Once all failed,
    /// a previously managed id with a failed ack goes back under lease
    /// management (`HandedOut`, so it keeps being extended and can be acked
    /// again); otherwise (only nacks failed, or it was being released) it
    /// is dropped.
    pub fn settle_failed(&mut self, id: &str, was_ack: bool) {
        let Some(l) = self.leases.get_mut(id) else {
            return;
        };
        let LeaseState::Settling {
            restore,
            pending,
            ack_failed,
        } = l.state
        else {
            return;
        };
        let ack_failed = ack_failed || was_ack;
        let pending = pending.saturating_sub(1);
        if pending > 0 {
            l.state = LeaseState::Settling {
                restore,
                pending,
                ack_failed,
            };
        } else if restore && ack_failed {
            l.state = LeaseState::HandedOut;
        } else {
            self.remove(id);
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
                if !self.inflight.contains_key(id) && l.not_before.is_none_or(|nb| nb <= now) {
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
            let LeaseState::Releasing { secs, .. } = l.state else {
                continue;
            };
            if ok && fence.is_none() {
                self.remove(id);
                continue;
            }
            l.release_attempts = l.release_attempts.saturating_add(1);
            l.state = LeaseState::Releasing { secs, sent: false };
            l.not_before = Some(match fence {
                Some(until) if ok => until,
                _ => now + release_backoff(l.release_attempts),
            });
        }
    }

    /// When the lease the server may hold for a releasing `id` ends: its
    /// last confirmed deadline or the end of its ambiguity fence.
    fn known_end(&self, id: &str, l: &Lease) -> Instant {
        match self.fences.get(id) {
            Some(f) if *f > l.expires_at => *f,
            _ => l.expires_at,
        }
    }

    /// Releases not yet confirmed (pending or in flight).
    pub fn releasing_count(&self) -> usize {
        self.leases
            .values()
            .filter(|l| matches!(l.state, LeaseState::Releasing { .. }))
            .count()
    }

    /// The next instant a pending release (not blocked by an in-flight
    /// request) becomes ready to re-send or is given up.
    pub fn next_release_deadline(&self) -> Option<Instant> {
        self.leases
            .iter()
            .filter(|(id, l)| {
                matches!(l.state, LeaseState::Releasing { sent: false, .. })
                    && !self.inflight.contains_key(*id)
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
    /// `now`: `min(lease_extension, max_lease)`, rounded down.
    pub fn receipt_secs(&self) -> u32 {
        let p = self.params;
        p.extension
            .min(p.max_lease)
            .as_secs()
            .min(u64::from(MAX_ACK_DEADLINE_SECS)) as u32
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
    /// (`min(extension, time left to max_lease)`, rounded down).  The
    /// returned ids are marked extended and their requests begun.  Leases
    /// not managed, with a request in flight, at or past `max_lease`, or
    /// whose deadline already reaches `max_lease` are skipped.
    pub fn due_extensions(&mut self, now: Instant) -> Vec<(u32, Vec<String>)> {
        let p = self.params;
        let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
        for (id, l) in self.leases.iter_mut() {
            if !l.managed()
                || self.inflight.contains_key(id)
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

    /// An extension of `ids` to `secs`, sent at `sent_at`, succeeded.  The
    /// request is ended by the caller ([`Self::end_op`]).
    pub fn apply_extension(&mut self, ids: &[String], sent_at: Instant, secs: u32) {
        let len = Duration::from_secs(u64::from(secs));
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.not_before = None;
                l.last_set = sent_at;
                l.lease_len = len;
                l.expires_at = sent_at + len;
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
                    && !self.inflight.contains_key(id)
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
            let lapsed = !self.inflight.contains_key(id) && now >= l.expires_at;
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
                if self.inflight.contains_key(id) {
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

    /// Drop every lease (ambiguity fences are kept: they outlive the
    /// driver).  Returns how many there were.
    pub fn clear(&mut self) -> usize {
        let n = self.leases.len();
        self.leases.clear();
        self.bytes = 0;
        n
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
        t.apply_extension(i, at, secs);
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
    /// `max_lease` — the remaining budget is rounded down, and once the
    /// deadline reaches `max_lease` nothing more is scheduled.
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
        // At 30 s, 70 s remain: extend by 60.
        assert_eq!(t.due_extensions(t0 + s(30)), vec![(60, ids(&["a"]))]);
        done(&mut t, &ids(&["a"]), t0 + s(30), 60);
        // At 60 s, 40 s remain: extend by 40 (not 60) -> exactly max_lease.
        assert_eq!(t.due_extensions(t0 + s(60)), vec![(40, ids(&["a"]))]);
        done(&mut t, &ids(&["a"]), t0 + s(60), 40);
        assert_eq!(t.get("a").unwrap().expires_at, t0 + s(100));
        // Nothing further, and the timer only waits for max_lease.
        for at in [80, 95, 99] {
            assert!(t.due_extensions(t0 + s(at)).is_empty(), "{at}");
        }
        assert_eq!(t.next_deadline(), Some(t0 + s(100)));

        // A sub-second remainder rounds down.
        let mut t = LeaseTable::new(p);
        t.insert("b", 1, t0);
        done(&mut t, &ids(&["b"]), t0, 60);
        let due = t.due_extensions(t0 + s(59) + Duration::from_millis(500));
        assert_eq!(due, vec![(40, ids(&["b"]))]);
    }

    /// `max_lease` below `lease_extension`: the receipt modAck and the
    /// first lease are capped at `max_lease`, and no extension follows.
    #[test]
    fn max_lease_shorter_than_extension_caps_receipt_and_skips_extensions() {
        let t0 = Instant::now();
        let mut p = params();
        p.extension = s(600);
        p.max_lease = s(10);
        let mut t = LeaseTable::new(p);
        assert_eq!(t.receipt_secs(), 10);
        t.insert("a", 1, t0);
        assert_eq!(t.get("a").unwrap().expires_at, t0 + s(10));
        t.begin_extension(&ids(&["a"]), 60);
        let secs = t.receipt_secs();
        done(&mut t, &ids(&["a"]), t0, secs);
        for at in [0, 5, 9] {
            assert!(t.due_extensions(t0 + s(at)).is_empty(), "{at}");
        }
        assert_eq!(t.next_deadline(), Some(t0 + s(10)));
        // Without a receipt modAck either.
        let mut p2 = p;
        p2.max_lease = s(15);
        let mut t = LeaseTable::new(p2);
        t.insert("b", 1, t0);
        // 10 s lease, refresh at 5 s: 10 s left -> 10, reaching max_lease.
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
            t.apply_extension(&ids(&[id]), t0, 30);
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
        assert_eq!(due, vec![(25, ids(&["a"]))]);
        let ex = t.expire(t0 + s(30));
        assert_eq!(ex.buffered_max_lease, ids(&["a"]));
        assert!(t.take_releases(t0).is_empty(), "extension still in flight");
        t.apply_extension(&ids(&["a"]), t0 + s(5), 25);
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
        let (buffered, unknown) = t.begin_settle(&ids(&["a", "b", "c", "zzz"]));
        assert_eq!(buffered, ids(&["c"]));
        assert_eq!(unknown, 1);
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
        let (_, unknown) = t.begin_settle(&ids(&["z"]));
        assert_eq!(unknown, 0);
        assert!(t.take_releases(t0).is_empty(), "receipt still in flight");
        t.end_op(&ids(&["x", "z"]));
        assert_eq!(t.take_releases(t0), vec![(RELEASE_RESET_SECS, ids(&["x"]))]);
        t.end_op(&ids(&["x"]));
        t.release_done(&ids(&["x"]), true, t0);
        assert_eq!(t.outstanding().0, 1);
        t.settle_failed("z", true);
        assert_eq!(t.outstanding().0, 0, "a superseded release is not restored");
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
        t.clear();
        assert_eq!(t.fence_len(), 2, "kept across clear");
        t.prune_fences(t0 + s(40));
        assert_eq!(t.fence_len(), 1);
        assert_eq!(t.fenced_until("a", end), None);
        t.prune_fences(end);
        assert_eq!(t.fence_len(), 0);
    }
}
