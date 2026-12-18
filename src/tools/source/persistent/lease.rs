//! Lease bookkeeping for the persistent source (pure, no I/O).
//!
//! Every outstanding message (buffered, or handed out by `poll` and not yet
//! settled) has a [`Lease`].  The table decides which leases are due for a
//! `modifyAckDeadline` extension, which have hit `max_lease`, and which have
//! lapsed because extensions failed.  The driver performs the I/O and reports
//! back with [`LeaseTable::apply_extension`] / [`LeaseTable::extension_failed`].

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;

/// Pub/Sub's minimum ack deadline.  A freshly received message is assumed to
/// be leased for only this long until an extension succeeds (the
/// subscription's real deadline is unknown without an extra admin call).
pub(crate) const MIN_ACK_DEADLINE: Duration = Duration::from_secs(10);
/// Pub/Sub's maximum `ackDeadlineSeconds`.
pub(crate) const MAX_ACK_DEADLINE_SECS: u32 = 600;

/// Lease policy (from `PersistentConfig`, already validated).
#[derive(Debug, Clone, Copy)]
pub(crate) struct LeaseParams {
    /// Value sent to `modifyAckDeadline` on every extension.
    pub extension: Duration,
    /// Extend once this fraction of the current lease has elapsed.
    pub refresh_ratio: f64,
    /// Total lease per message, counted from receipt.
    pub max_lease: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseState {
    /// In the local buffer, not yet returned by `poll`.
    Buffered,
    /// Returned by a `defer` poll, not yet settled.
    HandedOut,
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
    /// A `modifyAckDeadline` for this lease is in flight.
    pub extending: bool,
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
}

/// What [`LeaseTable::expire`] removed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Expired {
    /// Buffered messages whose lease lapsed (extensions failed): evict
    /// without a nack — Pub/Sub already considers them expired.
    pub buffered_lapsed: Vec<String>,
    /// Buffered messages that reached `max_lease`: evict and nack.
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
}

impl LeaseTable {
    pub fn new(params: LeaseParams) -> Self {
        Self {
            params,
            leases: HashMap::new(),
            bytes: 0,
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

    /// `(messages, bytes)` currently outstanding (buffered + handed out).
    pub fn outstanding(&self) -> (u64, u64) {
        (self.leases.len() as u64, self.bytes)
    }

    pub fn handed_out_count(&self) -> usize {
        self.leases
            .values()
            .filter(|l| l.state == LeaseState::HandedOut)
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
    /// [`MIN_ACK_DEADLINE`] lease.  Returns `false` (and changes nothing) for
    /// an ack id that is already tracked.
    pub fn insert(&mut self, ack_id: &str, bytes: u64, now: Instant) -> bool {
        if self.leases.contains_key(ack_id) {
            return false;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.leases.insert(
            ack_id.to_string(),
            Lease {
                bytes,
                received_at: now,
                last_set: now,
                lease_len: MIN_ACK_DEADLINE,
                expires_at: now + MIN_ACK_DEADLINE,
                state: LeaseState::Buffered,
                extending: false,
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

    pub fn mark_handed_out(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.state = LeaseState::HandedOut;
            }
        }
    }

    /// Stop managing `ids` (no extension, no nack).  Returns how many were tracked.
    pub fn release(&mut self, ids: &[String]) -> usize {
        ids.iter().filter(|id| self.remove(id).is_some()).count()
    }

    /// Remove settled ids.  Returns `(known ids, unknown count)`.
    pub fn settle(&mut self, ids: &[String]) -> (Vec<String>, usize) {
        let mut known = Vec::new();
        let mut unknown = 0;
        for id in ids {
            if self.remove(id).is_some() {
                known.push(id.clone());
            } else {
                unknown += 1;
            }
        }
        (known, unknown)
    }

    /// Mark ids as having an extension in flight (receipt modAck).
    pub fn mark_extending(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.extending = true;
            }
        }
    }

    /// Seconds to send for an extension of `l` at `now`:
    /// `min(extension, remaining-to-max_lease)`, rounded up, at least
    /// [`MIN_ACK_DEADLINE`] and at most [`MAX_ACK_DEADLINE_SECS`].
    fn extension_secs(&self, l: &Lease, now: Instant) -> u32 {
        let remaining = l.max_at(&self.params).saturating_duration_since(now);
        let want = self.params.extension.min(remaining);
        let secs = want.as_secs() + u64::from(want.subsec_nanos() > 0);
        (secs.max(MIN_ACK_DEADLINE.as_secs()) as u32).min(MAX_ACK_DEADLINE_SECS)
    }

    /// The configured extension in whole seconds (receipt modAck value).
    pub fn receipt_secs(&self) -> u32 {
        let e = self.params.extension;
        let secs = e.as_secs() + u64::from(e.subsec_nanos() > 0);
        (secs.max(MIN_ACK_DEADLINE.as_secs()) as u32).min(MAX_ACK_DEADLINE_SECS)
    }

    /// Leases due for an extension at `now`, grouped by the seconds to send.
    /// The returned ids are marked `extending`.  Leases at or past
    /// `max_lease`, or already extending, are skipped.
    pub fn due_extensions(&mut self, now: Instant) -> Vec<(u32, Vec<String>)> {
        let p = self.params;
        let mut due: Vec<(String, u32)> = Vec::new();
        for (id, l) in &self.leases {
            if l.extending || now >= l.max_at(&p) || now < l.refresh_at(&p) {
                continue;
            }
            due.push((id.clone(), self.extension_secs(l, now)));
        }
        let mut groups: std::collections::BTreeMap<u32, Vec<String>> = Default::default();
        for (id, secs) in due {
            if let Some(l) = self.leases.get_mut(&id) {
                l.extending = true;
            }
            groups.entry(secs).or_default().push(id);
        }
        groups.into_iter().collect()
    }

    /// An extension of `ids` to `secs`, sent at `sent_at`, succeeded.
    pub fn apply_extension(&mut self, ids: &[String], sent_at: Instant, secs: u32) {
        let len = Duration::from_secs(u64::from(secs));
        for id in ids {
            if let Some(l) = self.leases.get_mut(id) {
                l.extending = false;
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
                l.extending = false;
                l.not_before = Some(retry_at);
            }
        }
    }

    /// Remove leases that hit `max_lease` or lapsed (`now >= expires_at` with
    /// no extension in flight).
    pub fn expire(&mut self, now: Instant) -> Expired {
        let p = self.params;
        let mut out = Expired::default();
        let mut gone: Vec<(String, LeaseState, bool)> = Vec::new();
        for (id, l) in &self.leases {
            let max = now >= l.max_at(&p);
            let lapsed = !l.extending && now >= l.expires_at;
            if max || lapsed {
                gone.push((id.clone(), l.state, max));
            }
        }
        for (id, state, max) in gone {
            self.remove(&id);
            match (state, max) {
                (LeaseState::HandedOut, _) => out.handed_out += 1,
                (LeaseState::Buffered, true) => out.buffered_max_lease.push(id),
                (LeaseState::Buffered, false) => out.buffered_lapsed.push(id),
            }
        }
        out.buffered_lapsed.sort();
        out.buffered_max_lease.sort();
        out
    }

    /// The next instant at which [`Self::due_extensions`] or [`Self::expire`]
    /// has work, if any.
    pub fn next_deadline(&self) -> Option<Instant> {
        let p = self.params;
        self.leases
            .values()
            .map(|l| {
                let max = l.max_at(&p);
                if l.extending {
                    max
                } else {
                    max.min(l.refresh_at(&p)).min(l.expires_at)
                }
            })
            .min()
    }

    /// Ids in a given state.
    #[cfg(test)]
    pub fn ids_in(&self, state: LeaseState) -> Vec<String> {
        self.leases
            .iter()
            .filter(|(_, l)| l.state == state)
            .map(|(id, _)| id.clone())
            .collect()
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
        assert!(t.get("a").unwrap().extending);
        // While extending it is neither due again nor lapsed.
        assert!(t.due_extensions(t0 + s(6)).is_empty());
        assert_eq!(t.expire(t0 + s(11)), Expired::default());
        t.apply_extension(&ids(&["a"]), t0 + s(5), 60);
        let l = t.get("a").unwrap();
        assert_eq!(l.expires_at, t0 + s(65));
        assert!(!l.extending);
        // Next refresh at 5 + 30.
        assert_eq!(t.next_deadline(), Some(t0 + s(35)));
        assert!(t.due_extensions(t0 + s(34)).is_empty());
        assert_eq!(t.due_extensions(t0 + s(35)).len(), 1);
    }

    #[test]
    fn extension_value_is_capped_by_remaining_max_lease_and_floored_at_10s() {
        let t0 = Instant::now();
        let mut p = params();
        p.max_lease = s(100);
        let mut t = LeaseTable::new(p);
        t.insert("a", 1, t0);
        t.apply_extension(&ids(&["a"]), t0, 60);
        // At 60 s, 40 s remain: extend by 40 (not 60).
        assert_eq!(t.due_extensions(t0 + s(60)), vec![(40, ids(&["a"]))]);
        t.apply_extension(&ids(&["a"]), t0 + s(60), 40);
        // At 95 s, 5 s remain: floored to 10.
        assert_eq!(t.due_extensions(t0 + s(95)), vec![(10, ids(&["a"]))]);
        // Sub-second remainder rounds up.
        let mut t = LeaseTable::new(p);
        t.insert("b", 1, t0);
        t.apply_extension(&ids(&["b"]), t0, 60);
        let due = t.due_extensions(t0 + s(60) + Duration::from_millis(500));
        assert_eq!(due, vec![(40, ids(&["b"]))]);
        assert_eq!(t.receipt_secs(), 60);
    }

    #[test]
    fn max_lease_evicts_buffered_for_nack_and_counts_handed_out() {
        let t0 = Instant::now();
        let mut p = params();
        p.max_lease = s(30);
        let mut t = LeaseTable::new(p);
        t.insert("buf", 1, t0);
        t.insert("out", 1, t0);
        t.mark_handed_out(&ids(&["out"]));
        for id in ["buf", "out"] {
            t.apply_extension(&ids(&[id]), t0, 60);
        }
        // At max_lease nothing is due for extension any more.
        assert!(t.due_extensions(t0 + s(30)).is_empty());
        let ex = t.expire(t0 + s(30));
        assert_eq!(ex.buffered_max_lease, ids(&["buf"]));
        assert!(ex.buffered_lapsed.is_empty());
        assert_eq!(ex.handed_out, 1);
        assert!(t.is_empty());
        assert_eq!(t.outstanding(), (0, 0));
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
        // Retry not before 6 s.
        assert!(t
            .due_extensions(t0 + Duration::from_millis(5500))
            .is_empty());
        assert_eq!(t.next_deadline(), Some(t0 + s(6)));
        let again = t.due_extensions(t0 + s(6));
        t.extension_failed(&again[0].1, t0 + s(20));
        let ex = t.expire(t0 + s(10));
        assert_eq!(ex.buffered_lapsed, ids(&["buf"]));
        assert!(ex.buffered_max_lease.is_empty());
        assert_eq!(ex.handed_out, 1);
    }

    #[test]
    fn settle_release_outstanding_and_oldest_age() {
        let t0 = Instant::now();
        let mut t = LeaseTable::new(params());
        t.insert("a", 100, t0);
        t.insert("b", 50, t0 + s(1));
        t.insert("c", 7, t0 + s(2));
        assert_eq!(t.outstanding(), (3, 157));
        assert_eq!(t.oldest_age(t0 + s(10)), Some(s(10)));
        let (known, unknown) = t.settle(&ids(&["a", "zzz"]));
        assert_eq!(known, ids(&["a"]));
        assert_eq!(unknown, 1);
        assert_eq!(t.outstanding(), (2, 57));
        assert_eq!(t.oldest_age(t0 + s(10)), Some(s(9)));
        t.mark_handed_out(&ids(&["b"]));
        assert_eq!(t.handed_out_count(), 1);
        assert_eq!(t.ids_in(LeaseState::HandedOut), ids(&["b"]));
        assert_eq!(t.release(&ids(&["b", "nope"])), 1);
        assert_eq!(t.outstanding(), (1, 7));
        assert_eq!(t.clear(), 1);
        assert_eq!(t.outstanding(), (0, 0));
        assert_eq!(t.oldest_age(t0), None);
        assert_eq!(t.next_deadline(), None);
    }
}
