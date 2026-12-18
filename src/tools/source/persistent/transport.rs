//! The network seam under the persistent source (noetl/tools#143).
//!
//! [`PullTransport`] is what the driver needs from a backend: a bounded
//! long-pull, `acknowledge`, `modifyAckDeadline` and request chunking.  The
//! REST implementation (`RestLongPull`, feature `pubsub`) lives next to the
//! Pub/Sub client; a future gRPC StreamingPull transport implements the same
//! trait, so the driver, leases, buffer, stats and public API do not change.
//! Tests drive the driver through a scripted fake.

#![cfg_attr(not(feature = "pubsub"), allow(dead_code))]

use std::time::Duration;

use async_trait::async_trait;

use crate::tools::source::PolledMessage;

/// One message received by a pull, already validated and normalized.
#[derive(Debug, Clone)]
pub(crate) struct Received {
    /// Opaque, validated lease handle (never empty).
    pub ack_id: String,
    /// Server message id (may be empty when the backend has none).
    pub message_id: String,
    /// Approximate size used for byte flow control.
    pub size_bytes: u64,
    /// The normalized message, identical to the bounded drain's shape.
    pub message: PolledMessage,
}

/// How the driver reacts to a failed transport call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorClass {
    /// Retry with backoff (429 / 5xx / connect / decode / invalid body / ADC fetch).
    Transient,
    /// Stop the source (400 / 401 with a literal token / 403 / 404).
    Permanent,
    /// The client deadline elapsed; pull again without backoff.
    Timeout,
}

/// A classified transport failure.  `message` is **already redacted**: it is
/// built only from static text, canonical status names and counts, never from
/// a token, a URL, a resource path or server-provided text.
#[derive(Debug, Clone)]
pub(crate) struct TransportError {
    pub class: ErrorClass,
    pub message: String,
    /// `401` for a credential that can be refreshed (ADC).  The driver treats
    /// the first such rejection as transient (so the provider can refresh the
    /// token) and a second consecutive one as permanent.
    pub auth_rejected: bool,
    /// The response body was rejected (implausible ids, missing ackId, bad
    /// JSON); counted as `invalid_responses`.
    pub invalid_response: bool,
}

impl TransportError {
    pub fn new(class: ErrorClass, message: impl Into<String>) -> Self {
        Self {
            class,
            message: message.into(),
            auth_rejected: false,
            invalid_response: false,
        }
    }

    pub fn transient(message: impl Into<String>) -> Self {
        Self::new(ErrorClass::Transient, message)
    }

    pub fn permanent(message: impl Into<String>) -> Self {
        Self::new(ErrorClass::Permanent, message)
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(ErrorClass::Timeout, message)
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        let mut e = Self::transient(message);
        e.invalid_response = true;
        e
    }
}

/// The calls the persistent driver makes against a backend.
#[async_trait]
pub(crate) trait PullTransport: Send + Sync + 'static {
    /// Static source label (`"pubsub"`), never a configured value.
    fn source_name(&self) -> &'static str;

    /// Up to `max` messages, waiting at most `timeout`.  An empty `Vec` means
    /// nothing arrived (the server's long-poll ended).
    async fn pull(&self, max: u32, timeout: Duration) -> Result<Vec<Received>, TransportError>;

    /// Acknowledge one request-sized chunk of ids (see [`Self::chunk_ack_ids`]).
    async fn acknowledge(
        &self,
        ack_ids: &[String],
        timeout: Duration,
    ) -> Result<(), TransportError>;

    /// Set the lease of one chunk of ids to `secs` from now (`0` = release).
    async fn modify_ack_deadline(
        &self,
        ack_ids: &[String],
        secs: u32,
        timeout: Duration,
    ) -> Result<(), TransportError>;

    /// Split ids into request-sized chunks (REST: each encoded body fits the
    /// 512 KB `acknowledge` / `modifyAckDeadline` limit).
    fn chunk_ack_ids(&self, ids: &[String]) -> Vec<Vec<String>>;
}
