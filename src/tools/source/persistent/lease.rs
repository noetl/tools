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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseState {
    /// In the local buffer, not yet returned by `poll`.
    Buffered,
    /// Returned by a `defer` / `on_success` / `auto` poll, not yet settled.
    HandedOut,
    /// A user settle (`ack` / `nack`) is queued or in flight.  Still counted
    /// as outstanding and no longer extended.  On success the lease is
    /// removed; on failure an ack restores lease management (`HandedOut`,
    /// when `restore`) and a nack drops it (it redelivers when the current
    /// lease ends).
    Settling { restore: bool },
    /// A source-initiated `modifyAckDeadline(secs)` (a `max_lease` nack of a
    /// buffered message, or the reset of a `manual` / `none` hand-out) is
    /// pending (`sent == false`, waiting for in-flight requests on the id) or
    /// in flight.  Counted as outstanding until it completes.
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
    /// After a failed extension, do not retry before this.
    pub not_before: Option<Instant>,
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
}

/// All leases, keyed by ack id, with running outstanding totals.
#[derive(Debug)]
pub(crate) struct LeaseTable {
    params: LeaseParams,
    leases: HashMap<String, Lease>,
    bytes: u64,
    /// Lease requests (`modifyAckDeadline`) in flight per ack id, whether or
    /// not the id is still tracked in `leases`.
    inflight: HashMap<String, u32>,
}

impl LeaseTable {
    pub fn new(params: LeaseParams) -> Self {
        Self {
            params,
            leases: HashMap::new(),
            bytes: 0,
            inflight: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.leases.is_empty()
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

    /// A lease request for `ids` was started.
    pub fn begin_op(&mut self, ids: &[String]) {
        for id in ids {
            *self.inflight.entry(id.clone()).or_insert(0) += 1;
        }
    }

    /// A lease request for `ids` finished (success, failure or timeout).
    pub fn end_op(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(n) = self.inflight.get_mut(id) {
                *n -= 1;
                if *n == 0 {
                    self.inflight.remove(id);
                }
            }
        }
    }

    /// A lease request for `id` is in flight.
    pub fn op_in_flight(&self, id: &str) -> bool {
        self.inflight.contains_key(id)
    }

    /// Forget every in-flight request (their futures were dropped).
    pub fn clear_ops(&mut self) {
        self.inflight.clear();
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

    /// A user settle for `ids` was queued.  Tracked ids move to `Settling`
    /// (still outstanding, no longer extended; a pending source release is
    /// superseded).  Returns `(ids that were buffered, unknown count)`; ids
    /// already settling count as known.
    pub fn begin_settle(&mut self, ids: &[String]) -> (Vec<String>, usize) {
        let mut buffered = Vec::new();
        let mut unknown = 0;
        for id in ids {
            match self.leases.get_mut(id) {
                None => unknown += 1,
                Some(l) => match l.state {
                    LeaseState::Buffered => {
                        buffered.push(id.clone());
                        l.state = LeaseState::Settling { restore: true };
                    }
                    LeaseState::HandedOut => {
                        l.state = LeaseState::Settling { restore: true };
                    }
                    LeaseState::Releasing { .. } => {
                        l.state = LeaseState::Settling { restore: false };
                    }
                    LeaseState::Settling { .. } => {}
                },
            }
        }
        (buffered, unknown)
    }

    /// The backend confirmed a settle of `id`: stop tracking it.
    pub fn settle_ok(&mut self, id: &str) {
        if matches!(
            self.leases.get(id).map(|l| l.state),
            Some(LeaseState::Settling { .. })
        ) {
            self.remove(id);
        }
    }

    /// A settle of `id` failed.  A failed ack (`restore_on_failure`) puts a
    /// previously managed id back under lease management (`HandedOut`, so
    /// it keeps being extended and can be acked again); a failed nack, or an
    /// id that was being released, is dropped.
    pub fn settle_failed(&mut self, id: &str, restore_on_failure: bool) {
        let Some(l) = self.leases.get_mut(id) else {
            return;
        };
        match l.state {
            LeaseState::Settling { restore: true } if restore_on_failure => {
                l.state = LeaseState::HandedOut;
            }
            LeaseState::Settling { .. } => {
                self.remove(id);
            }
            _ => {}
        }
    }

    // -- source releases --------------------------------------------------------

    /// Source releases ready to send now (no request in flight for the id),
    /// grouped by seconds.  They are marked sent and their requests begun.
    pub fn take_releases(&mut self) -> Vec<(u32, Vec<String>)> {
        let mut groups: BTreeMap<u32, Vec<String>> = BTreeMap::new();
        for (id, l) in self.leases.iter_mut() {
            if let LeaseState::Releasing { secs, sent: false } = l.state {
                if !self.inflight.contains_key(id) {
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
        for (_, ids) in &out {
            self.begin_op(ids);
        }
        out
    }

    /// A source release of `ids` completed (either way): stop tracking the
    /// ids that are still releasing (a user settle may have superseded it).
    pub fn release_done(&mut self, ids: &[String]) {
        for id in ids {
            if matches!(
                self.leases.get(id).map(|l| l.state),
                Some(LeaseState::Releasing { .. })
            ) {
                self.remove(id);
            }
        }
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

    /// Mark ids as having an extension in flight (receipt modAck).
    pub fn begin_extension(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.extended = true;
            }
        }
        self.begin_op(ids);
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
        for (_, ids) in &out {
            self.begin_op(ids);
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
    /// `max_lease` move to `Releasing { secs: 0 }`.  Settling / releasing
    /// leases are left to their request.
    pub fn expire(&mut self, now: Instant) -> Expired {
        let p = self.params;
        let mut out = Expired::default();
        let mut gone: Vec<(String, LeaseState, bool)> = Vec::new();
        for (id, l) in &self.leases {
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
        out.buffered_lapsed.sort();
        out.buffered_max_lease.sort();
        out
    }

    /// The next instant at which [`Self::due_extensions`] or [`Self::expire`]
    /// has work, if any.  Settling / releasing leases are driven by their
    /// request's completion, not by time.
    pub fn next_deadline(&self) -> Option<Instant> {
        let p = self.params;
        self.leases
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
            .min()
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

    /// Drop every lease.  Returns how many there were.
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
        t.begin_extension(&ids(&["a"]));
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
        t.begin_extension(&ids(&["a"]));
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
        assert_eq!(t.take_releases(), vec![(0, ids(&["buf"]))]);
        assert!(t.take_releases().is_empty(), "sent once");
        t.end_op(&ids(&["buf"]));
        t.release_done(&ids(&["buf"]));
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
        assert!(t.take_releases().is_empty(), "extension still in flight");
        t.apply_extension(&ids(&["a"]), t0 + s(5), 25);
        t.end_op(&ids(&["a"]));
        assert_eq!(t.take_releases(), vec![(0, ids(&["a"]))]);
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
        assert!(t.take_releases().is_empty());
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
        t.begin_extension(&ids(&["x", "z"]));
        assert!(t.hand_off(&ids(&["x", "y", "z"])));
        assert_eq!(t.outstanding().0, 2, "y dropped at once");
        let (_, unknown) = t.begin_settle(&ids(&["z"]));
        assert_eq!(unknown, 0);
        assert!(t.take_releases().is_empty(), "receipt still in flight");
        t.end_op(&ids(&["x", "z"]));
        assert_eq!(t.take_releases(), vec![(RELEASE_RESET_SECS, ids(&["x"]))]);
        t.end_op(&ids(&["x"]));
        t.release_done(&ids(&["x"]));
        assert_eq!(t.outstanding().0, 1);
        t.settle_failed("z", true);
        assert_eq!(t.outstanding().0, 0, "a superseded release is not restored");
        assert!(!t.hand_off(&ids(&["nope"])));
    }
}
