//! Google Pub/Sub pull source backend for the `subscription` tool.
//!
//! Feature-gated (`pubsub`).  Implements a bounded pull drain over the
//! Pub/Sub REST API (`subscriptions:pull` + `subscriptions:acknowledge`),
//! reusing the existing `reqwest` client and [`crate::auth::gcp::GcpAuth`]
//! ADC token provider — no gRPC dependency.
//!
//! Bounded semantics: a synchronous pull with `maxMessages = batch` and a
//! client-side deadline of the effective `timeout_ms` (real Pub/Sub raises a
//! short value to a 5000 ms floor, noetl/tools#57; the emulator keeps it) plus a
//! 500 ms buffer.  When the deadline elapses with no
//! messages the drain returns an empty batch (not an error) — exactly the
//! bounded "fetch up to N / until empty / until timeout" contract.
//!
//! ### Emulator
//!
//! Set `endpoint` (or the `PUBSUB_EMULATOR_HOST` env var) to a plaintext
//! emulator base URL to run without GCP credentials — the backend never
//! sends an `Authorization` header to an emulator endpoint, even when a
//! token is configured.  This is the path the unit/integration tests drive.

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::auth::GcpAuth;
use crate::error::ToolError;
use crate::redact;

use super::persistent::transport::{ErrorClass, PullTransport, Received, TransportError};
use super::{
    decode_payload, normalize_headers, pubsub_effective_timeout_ms, AckDisposition, AckReport,
    PollOptions, PollOutcome, PolledMessage, SourceClient,
};

/// Pub/Sub scope (covered by the broader cloud-platform scope ADC returns).
const PUBSUB_SCOPE: &str = "https://www.googleapis.com/auth/pubsub";

/// How the backend authenticates to the Pub/Sub endpoint.
enum PubSubAuth {
    /// Application Default Credentials (real Pub/Sub).
    Adc(GcpAuth),
    /// A literal bearer token resolved from a credential alias.
    Token(String),
    /// Emulator — no `Authorization` header.
    Emulator,
}

/// Maximum messages in one `topics:publish` request (Pub/Sub API limit).
pub const PUBLISH_BATCH_MAX: usize = 1000;
/// Maximum encoded size of one `topics:publish` request (Pub/Sub: 10 MB).
pub const PUBLISH_REQUEST_MAX_BYTES: usize = 10_000_000;
/// Maximum attributes on one message.
pub const ATTRIBUTES_MAX: usize = 100;
/// Maximum attribute key size in bytes.
pub const ATTRIBUTE_KEY_MAX_BYTES: usize = 256;
/// Maximum attribute value size in bytes.
pub const ATTRIBUTE_VALUE_MAX_BYTES: usize = 1024;
/// Maximum ordering key size in bytes (Pub/Sub: 1 KB).
pub const ORDERING_KEY_MAX_BYTES: usize = 1024;
/// Maximum encoded size of one `acknowledge` / `modifyAckDeadline` request
/// (Pub/Sub: 512 KB).
pub const ACK_REQUEST_MAX_BYTES: usize = 512 * 1024;
/// Maximum bytes of a non-2xx response body read to summarize it.
const ERROR_BODY_MAX_BYTES: usize = 64 * 1024;

/// Longest accepted server-assigned message id (real ids are short).
const MESSAGE_ID_MAX_BYTES: usize = 1024;

/// Cap on a 2xx `topics:publish` response body: room for
/// `PUBLISH_BATCH_MAX` ids of [`MESSAGE_ID_MAX_BYTES`] plus JSON overhead.
const PUBLISH_RESPONSE_MAX_BYTES: usize =
    PUBLISH_BATCH_MAX * (MESSAGE_ID_MAX_BYTES + 8) + 64 * 1024;
/// Maximum `ackDeadlineSeconds` accepted by `modifyAckDeadline`.
pub const ACK_DEADLINE_MAX_SECS: i64 = 600;
/// Budget added after the pull for the in-drain `acknowledge`: the pull (and
/// credential lookup) is bounded by `timeout_ms + 500` ms and the whole poll
/// by that plus `ACK_RESERVE`, so the acknowledge always gets at least this
/// much.
const ACK_RESERVE: Duration = Duration::from_millis(500);
/// Maximum `nack_delay_ms` (Pub/Sub's 600 s ack-deadline ceiling).
pub const NACK_DELAY_MAX_MS: u64 = 600_000;
/// Client deadline for the out-of-band `ack` / `nack` / `term` calls, so a
/// stalled connection cannot hold the worker slot forever.
const DISPOSE_TIMEOUT_SECS: u64 = 10;

/// Shared Pub/Sub REST plumbing: endpoint resolution (real API / emulator /
/// `PUBSUB_EMULATOR_HOST`), auth (ADC / bearer token / emulator no-auth),
/// one `reqwest` client, and redacted error mapping.
///
/// Every Pub/Sub HTTP call — `pull`, `acknowledge`, `modifyAckDeadline`,
/// `publish` — goes through [`PubSubClient::post`] so a token or a full URL
/// can never reach an error message by a path that forgot to redact.
pub struct PubSubClient {
    /// API base URL (real or emulator), no trailing slash.
    endpoint: String,
    auth: PubSubAuth,
    client: reqwest::Client,
}

impl PubSubClient {
    /// Resolve endpoint + auth.
    ///
    /// `endpoint` overrides the API base (emulator); an explicit blank
    /// `endpoint` is rejected.  When `endpoint` is absent the
    /// `PUBSUB_EMULATOR_HOST` env var is honored, otherwise the real API.
    /// `bearer_token`, when present, is used verbatim instead of ADC.
    /// Emulator mode (a plaintext `http://` endpoint, including a bare
    /// `PUBSUB_EMULATOR_HOST` host:port) takes precedence: no
    /// `Authorization` header is ever sent there, even with a token.  An
    /// endpoint carrying userinfo, a query or a fragment is rejected.
    pub(crate) fn new(
        endpoint: Option<String>,
        bearer_token: Option<String>,
    ) -> Result<Self, ToolError> {
        // Resolve the emulator host from explicit config or the standard env
        // var the Google SDKs honor.
        // An explicit but blank `endpoint` (for example an empty templated
        // value) is a configuration error: it must never fall through to
        // production or to `PUBSUB_EMULATOR_HOST`.  Only an absent endpoint
        // uses the env var (a blank env var means production).
        let emulator_host = match endpoint {
            Some(e) if e.trim().is_empty() => return Err(bad_endpoint()),
            Some(e) => Some(e),
            None => std::env::var("PUBSUB_EMULATOR_HOST").ok(),
        };

        let (endpoint, is_emulator, host) = match emulator_host {
            Some(host) if !host.trim().is_empty() => {
                let base = normalize_endpoint(host.trim())?;
                let (host, is_emu) = check_endpoint(&base)?;
                (base.trim_end_matches('/').to_string(), is_emu, host)
            }
            _ => (
                "https://pubsub.googleapis.com".to_string(),
                false,
                "pubsub.googleapis.com".to_string(),
            ),
        };

        Ok(Self {
            endpoint,
            auth: select_auth(is_emulator, bearer_token, &host)?,
            client: reqwest::Client::new(),
        })
    }

    /// True when this client talks to the Pub/Sub **emulator**: a plaintext
    /// `http://` endpoint or a bare `host:port` (explicit or from
    /// `PUBSUB_EMULATOR_HOST`).  An `https://` endpoint, or no endpoint at
    /// all, is real Pub/Sub.  Derived from the auth mode [`Self::new`]
    /// selects, so the two can never disagree.
    pub(crate) fn is_emulator(&self) -> bool {
        matches!(self.auth, PubSubAuth::Emulator)
    }

    /// Resolve the `Authorization` header value, if any.
    async fn bearer(&self) -> Result<Option<String>, ToolError> {
        match &self.auth {
            PubSubAuth::Emulator => Ok(None),
            PubSubAuth::Token(t) => Ok(Some(format!("Bearer {}", t))),
            PubSubAuth::Adc(gcp) => {
                // Never forward the provider error text: it can carry the
                // credential's token URI or token-endpoint response
                // content.  Only a fixed category is reported.
                let token = gcp
                    .get_token(&[PUBSUB_SCOPE])
                    .await
                    .map_err(|_| adc_error())?;
                Ok(Some(format!("Bearer {}", token)))
            }
        }
    }

    /// `{endpoint}/v1/{resource}:{verb}`.
    fn url(&self, resource: &str, verb: &str) -> String {
        format!("{}/v1/{}:{}", self.endpoint, resource, verb)
    }

    /// Build a POST with the JSON body, optional timeout and auth header.
    fn request(
        &self,
        url: &str,
        body: &serde_json::Value,
        timeout: Option<Duration>,
        bearer: Option<&str>,
    ) -> reqwest::RequestBuilder {
        self.request_on(&self.client, url, body, timeout, bearer)
    }

    /// [`Self::request`] on a given HTTP client (same endpoint / auth).
    fn request_on(
        &self,
        http: &reqwest::Client,
        url: &str,
        body: &serde_json::Value,
        timeout: Option<Duration>,
        bearer: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let mut req = http.post(url).json(body);
        if let Some(t) = timeout {
            req = req.timeout(t);
        }
        if let Some(auth) = bearer {
            req = req.header("Authorization", auth);
        }
        req
    }

    /// Turn a non-2xx response into a redacted error.
    ///
    /// The body is server-controlled text and is never echoed raw: see
    /// [`error_detail`].
    async fn http_error(&self, verb: &str, mut resp: reqwest::Response) -> ToolError {
        let status = resp.status();
        // Read at most a bounded prefix; a truncated body is length-only.
        let mut body: Vec<u8> = Vec::new();
        let mut truncated = false;
        while let Ok(Some(chunk)) = resp.chunk().await {
            let room = ERROR_BODY_MAX_BYTES - body.len();
            if chunk.len() > room {
                body.extend_from_slice(&chunk[..room]);
                truncated = true;
                break;
            }
            body.extend_from_slice(&chunk);
        }
        let detail = if truncated {
            format!("<error body over {} bytes>", ERROR_BODY_MAX_BYTES)
        } else {
            error_detail(&body)
        };
        // A `publish` answered with 5xx, 408 or 499 may still have been
        // committed; other 4xx statuses are definitive rejections.
        let code = status.as_u16();
        let hint = if verb == "publish" && (status.is_server_error() || code == 408 || code == 499)
        {
            PUBLISH_AMBIGUOUS_HINT
        } else {
            ""
        };
        publish_error(
            !hint.is_empty(),
            format!(
                "subscription[pubsub] {} HTTP {}: {}{}",
                verb, status, detail, hint
            ),
        )
    }

    /// POST `body` to `{resource}:{verb}` and decode the JSON response
    /// (an empty 2xx body decodes to `{}`).
    ///
    /// `timeout` is one deadline over credential acquisition (ADC), the
    /// request and the response body.  A timed-out `publish` may still have
    /// been accepted by the server.
    async fn post(
        &self,
        resource: &str,
        verb: &str,
        body: &serde_json::Value,
        timeout: Option<Duration>,
    ) -> Result<serde_json::Value, ToolError> {
        let deadline = timeout.map(|t| Instant::now() + t);
        self.post_until(resource, verb, body, deadline, None).await
    }

    /// [`Self::post`] against an absolute `deadline`.  `bearer` is an
    /// already-resolved `Authorization` header (`Some`), or `None` to
    /// resolve it now (inside the deadline).
    async fn post_until(
        &self,
        resource: &str,
        verb: &str,
        body: &serde_json::Value,
        deadline: Option<Instant>,
        bearer: Option<Option<&str>>,
    ) -> Result<serde_json::Value, ToolError> {
        let Some(deadline) = deadline else {
            return self
                .post_inner(&self.client, resource, verb, body, None, bearer)
                .await
                .map_err(|f| f.error);
        };
        let budget = deadline.saturating_duration_since(Instant::now());
        tokio::time::timeout_at(
            deadline.into(),
            self.post_inner(
                &self.client,
                resource,
                verb,
                body,
                Some((deadline, budget)),
                bearer,
            ),
        )
        .await
        .unwrap_or_else(|_| Err(PostFailure::plain(timeout_error(verb, budget))))
        .map_err(|f| f.error)
    }

    /// [`Self::post`] for the persistent source: the same request and the
    /// same redacted error text, plus a [`TransportError`] class derived from
    /// the HTTP status / transport failure (never from server text).
    ///
    /// One deadline covers every stage, but they are told apart: nothing is
    /// sent while acquiring credentials, building the request or connecting
    /// (DNS, TCP, TLS), so running out of time — or failing — there is
    /// non-`ambiguous`; only once the connection is up can a timeout be
    /// `ambiguous`.  With `staged` (the persistent source's client, whose
    /// connection stage is bounded by its own connect timeout), the request
    /// is only started while the time left still covers that whole connect
    /// timeout plus a margin, so a stalled connect always ends in reqwest's
    /// own connect error before the request deadline, and the outer deadline
    /// here is only a backstop [`POST_BACKSTOP_GRACE`] later.  Without
    /// `staged` an outer deadline hit after credentials is conservatively
    /// `ambiguous` (the stage is unknown).
    pub(crate) async fn post_classified(
        &self,
        staged: Option<&StagedHttp>,
        resource: &str,
        verb: &str,
        body: &serde_json::Value,
        timeout: Duration,
    ) -> Result<(), TransportError> {
        let deadline = Instant::now() + timeout;
        let bearer = match tokio::time::timeout_at(deadline.into(), self.bearer()).await {
            Ok(Ok(b)) => b,
            // ADC fetch failures (metadata-server hiccups) are transient;
            // nothing was sent.
            Ok(Err(e)) => return Err(TransportError::transient(error_text(&e))),
            Err(_) => {
                return Err(TransportError::timeout(format!(
                    "subscription[pubsub] {} timed out acquiring credentials after {} ms; \
                     nothing was sent",
                    verb,
                    timeout.as_millis()
                ))
                .with_ambiguous(false))
            }
        };
        let (http, backstop) = match staged {
            Some(st) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left < st.connect_timeout.saturating_add(CONNECT_STAGE_MARGIN) {
                    return Err(TransportError::timeout(format!(
                        "subscription[pubsub] {} not sent: {} ms left of its {} ms deadline \
                         cannot cover connecting ({} ms); nothing was sent",
                        verb,
                        left.as_millis(),
                        timeout.as_millis(),
                        st.connect_timeout.as_millis()
                    ))
                    .with_ambiguous(false));
                }
                (&st.client, deadline + POST_BACKSTOP_GRACE)
            }
            None => (&self.client, deadline),
        };
        let res = tokio::time::timeout_at(
            backstop.into(),
            self.post_inner(
                http,
                resource,
                verb,
                body,
                Some((deadline, timeout)),
                Some(bearer.as_deref()),
            ),
        )
        .await;
        match res {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(f)) => Err(self.classify(f)),
            // The outer deadline in the request stage: the request may be
            // in flight (ambiguous).
            Err(_) => Err(TransportError::timeout(error_text(&timeout_error(
                verb, timeout,
            )))),
        }
    }

    /// Classify a failed request.  Only the status code and transport flags
    /// are inspected; the message is the already-redacted error text.
    ///
    /// A failure before sending (credentials, connect) and an HTTP status
    /// that definitively rejects the request (400, 401, 403, 404 and the
    /// other permanent 4xx) are definitive.  A timeout or transport failure
    /// after the request may have been sent, and a retryable status (5xx,
    /// 408, 409, 429, 499 — possibly from a proxy, after the server already
    /// applied the request), are `ambiguous`: it may still apply.
    fn classify(&self, f: PostFailure) -> TransportError {
        let message = error_text(&f.error);
        match f.status {
            Some(code) => {
                let (class, auth_rejected) = classify_status(code, self.refreshable_auth());
                let mut e = TransportError::new(class, message)
                    .with_ambiguous(f.maybe_sent && class == ErrorClass::Transient);
                e.auth_rejected = auth_rejected;
                e
            }
            None if f.timed_out => TransportError::timeout(message).with_ambiguous(f.maybe_sent),
            None => TransportError::transient(message).with_ambiguous(f.maybe_sent),
        }
    }

    /// True when the credential can be refreshed by the provider (ADC), so a
    /// 401 may be transient.
    fn refreshable_auth(&self) -> bool {
        matches!(self.auth, PubSubAuth::Adc(_))
    }

    /// One long-pull for the persistent source: `{"maxMessages": max}` (no
    /// `returnImmediately`), bounded by `timeout` over credential lookup,
    /// request and body.  The successful body is read incrementally and
    /// rejected (redacted `invalid_response`, `body_too_large`) as soon as it
    /// exceeds `body_limit` bytes, before any JSON parsing.  It is then
    /// validated with the same fail-closed id checks as the bounded drain and
    /// normalized by [`normalize_received`].
    pub(crate) async fn pull_once(
        &self,
        subscription: &str,
        max: u32,
        body_limit: usize,
        timeout: Duration,
    ) -> Result<Vec<Received>, TransportError> {
        let deadline = Instant::now() + timeout;
        let bearer = match tokio::time::timeout_at(deadline.into(), self.bearer()).await {
            // Nothing was sent: not ambiguous.
            Err(_) => {
                return Err(TransportError::timeout(
                    "subscription[pubsub] pull timed out acquiring credentials",
                )
                .with_ambiguous(false))
            }
            // ADC fetch failures (metadata-server hiccups) are transient.
            Ok(Err(e)) => return Err(TransportError::transient(error_text(&e))),
            Ok(Ok(b)) => b,
        };
        let url = self.url(subscription, "pull");
        let req = self.request(
            &url,
            &serde_json::json!({ "maxMessages": max }),
            Some(deadline.saturating_duration_since(Instant::now())),
            bearer.as_deref(),
        );
        let work = async {
            let resp = req.send().await.map_err(|e| {
                if e.is_timeout() {
                    TransportError::timeout(format!(
                        "subscription[pubsub] pull timed out after {} ms",
                        timeout.as_millis()
                    ))
                } else {
                    TransportError::transient(format!(
                        "subscription[pubsub] pull failed: {}",
                        redact::reqwest_error_without_url(e)
                    ))
                }
            })?;
            if !resp.status().is_success() {
                let code = resp.status().as_u16();
                let f = PostFailure {
                    status: Some(code),
                    timed_out: false,
                    maybe_sent: true,
                    error: self.http_error("pull", resp).await,
                };
                return Err(self.classify(f));
            }
            let too_large = || {
                let mut e = TransportError::invalid(format!(
                    "subscription[pubsub] pull response body over {} bytes; nothing was buffered",
                    body_limit
                ));
                e.body_too_large = true;
                e
            };
            if resp.content_length().is_some_and(|n| n > body_limit as u64) {
                return Err(too_large());
            }
            // Read the server-controlled body incrementally, within the cap.
            let mut resp = resp;
            let mut text: Vec<u8> = Vec::new();
            loop {
                let chunk = resp.chunk().await.map_err(|e| {
                    if e.is_timeout() {
                        TransportError::timeout(format!(
                            "subscription[pubsub] pull timed out after {} ms",
                            timeout.as_millis()
                        ))
                    } else {
                        TransportError::invalid(format!(
                            "subscription[pubsub] pull decode: {}",
                            redact::reqwest_error_without_url(e)
                        ))
                    }
                })?;
                let Some(chunk) = chunk else { break };
                if chunk.len() > body_limit - text.len() {
                    return Err(too_large());
                }
                text.extend_from_slice(&chunk);
            }
            serde_json::from_slice::<serde_json::Value>(&text).map_err(|e| {
                TransportError::invalid(format!(
                    "subscription[pubsub] pull decode: invalid JSON response ({} error at line {} \
                     column {}); nothing was buffered",
                    match e.classify() {
                        serde_json::error::Category::Io => "io",
                        serde_json::error::Category::Syntax => "syntax",
                        serde_json::error::Category::Data => "data",
                        serde_json::error::Category::Eof => "eof",
                    },
                    e.line(),
                    e.column()
                ))
            })
        };
        let body = match tokio::time::timeout_at(deadline.into(), work).await {
            Ok(r) => r?,
            Err(_) => {
                return Err(TransportError::timeout(format!(
                    "subscription[pubsub] pull timed out after {} ms",
                    timeout.as_millis()
                )))
            }
        };
        let received = pull_response_messages(&body, max)?;
        validate_pulled_ids(&received, bearer.as_deref())
            .map_err(|e| TransportError::invalid(error_text(&e)))?;
        let mut out = Vec::with_capacity(received.len());
        for (i, rm) in received.iter().enumerate() {
            let (message, ack_id, size_bytes) = normalize_received(rm);
            if ack_id.is_empty() {
                return Err(TransportError::invalid(format!(
                    "subscription[pubsub] pull response receivedMessages[{}] has no ackId; \
                     nothing was buffered",
                    i
                )));
            }
            out.push(Received {
                ack_id,
                message_id: message.id.clone(),
                size_bytes,
                message,
            });
        }
        Ok(out)
    }

    async fn post_inner(
        &self,
        http: &reqwest::Client,
        resource: &str,
        verb: &str,
        body: &serde_json::Value,
        deadline: Option<(Instant, Duration)>,
        bearer: Option<Option<&str>>,
    ) -> Result<serde_json::Value, PostFailure> {
        let resolved;
        let bearer = match bearer {
            Some(b) => b,
            None => {
                resolved = self.bearer().await.map_err(PostFailure::plain)?;
                resolved.as_deref()
            }
        };
        let url = self.url(resource, verb);
        let remaining = deadline.map(|(d, _)| d.saturating_duration_since(Instant::now()));
        // A reqwest timeout can win the race with the outer deadline; report
        // it the same way (keeping the may-have-been-published hint).
        // Once a `publish` request has been attempted, any transport or
        // decode failure leaves the outcome unknown.
        let hint = if verb == "publish" {
            PUBLISH_AMBIGUOUS_HINT
        } else {
            ""
        };
        let transport = |what: &str, e: reqwest::Error| {
            let timed_out = e.is_timeout();
            // Nothing was sent: a connect failure (refused, DNS, TLS
            // handshake, connect timeout) never reached the server, and a
            // request-builder failure (an invalid header value) never left
            // the client.
            let pre_send = e.is_connect() || e.is_builder();
            let error = match deadline {
                Some((_, budget)) if timed_out && !pre_send => timeout_error(verb, budget),
                _ => {
                    // Nothing can have been published before sending.
                    let hint = if pre_send { "" } else { hint };
                    publish_error(
                        !hint.is_empty(),
                        format!(
                            "subscription[pubsub] {} {}: {}{}",
                            verb,
                            what,
                            redact::reqwest_error_without_url(e),
                            hint
                        ),
                    )
                }
            };
            PostFailure {
                status: None,
                timed_out,
                maybe_sent: !pre_send,
                error,
            }
        };
        let resp = self
            .request_on(http, &url, body, remaining, bearer)
            .send()
            .await
            .map_err(|e| transport("failed", e))?;
        if !resp.status().is_success() {
            let code = resp.status().as_u16();
            return Err(PostFailure {
                status: Some(code),
                timed_out: false,
                maybe_sent: true,
                error: self.http_error(verb, resp).await,
            });
        }
        // Only `publish` returns data we use; any 2xx `acknowledge` /
        // `modifyAckDeadline` is a success, whatever (or no) body it has.
        if verb != "publish" {
            return Ok(serde_json::json!({}));
        }
        // Read the server-controlled body incrementally, within a fixed cap.
        let mut resp = resp;
        let mut text: Vec<u8> = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| transport("decode", e))? {
            if chunk.len() > PUBLISH_RESPONSE_MAX_BYTES - text.len() {
                return Err(PostFailure::plain(ToolError::AmbiguousSideEffect(format!(
                    "subscription[pubsub] {} decode: response body over {} bytes{}",
                    verb, PUBLISH_RESPONSE_MAX_BYTES, hint
                ))));
            }
            text.extend_from_slice(&chunk);
        }
        if text.trim_ascii().is_empty() {
            return Ok(serde_json::json!({}));
        }
        let value: serde_json::Value = serde_json::from_slice(&text).map_err(|e| {
            PostFailure::plain(ToolError::AmbiguousSideEffect(format!(
                "subscription[pubsub] {} decode: invalid JSON response ({} error at line {} \
                 column {}){}",
                verb,
                match e.classify() {
                    serde_json::error::Category::Io => "io",
                    serde_json::error::Category::Syntax => "syntax",
                    serde_json::error::Category::Data => "data",
                    serde_json::error::Category::Eof => "eof",
                },
                e.line(),
                e.column(),
                hint
            )))
        })?;
        // A returned id must never reflect the credential we sent.
        if let Some(i) = reflected_token_index(&value, bearer) {
            return Err(PostFailure::plain(ToolError::AmbiguousSideEffect(format!(
                "subscription[pubsub] publish response messageIds[{}] is not a \
                 plausible message id (not echoed){}",
                i, hint
            ))));
        }
        Ok(value)
    }

    /// `topics:publish` — publish already-encoded REST messages
    /// (`{data?, attributes?, orderingKey?}`, `data` base64) to `topic`
    /// (full `projects/<p>/topics/<t>` path).  Returns the server-assigned
    /// message ids, in request order.
    pub(crate) async fn publish(
        &self,
        topic: &str,
        messages: &[serde_json::Value],
        timeout: Option<Duration>,
    ) -> Result<Vec<String>, ToolError> {
        if messages.is_empty() {
            return Err(ToolError::Configuration(
                "subscription[pubsub] publish requires at least one message".into(),
            ));
        }
        if messages.len() > PUBLISH_BATCH_MAX {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] publish batch of {} exceeds the Pub/Sub limit of {}",
                messages.len(),
                PUBLISH_BATCH_MAX
            )));
        }
        let body = serde_json::json!({ "messages": messages });
        check_publish_size(&body)?;
        let resp = self.post(topic, "publish", &body, timeout).await?;
        parse_message_ids(&resp, messages.len())
    }

    /// `subscriptions:modifyAckDeadline` — set the lease of `ack_ids` on
    /// `subscription` (full path) to `ack_deadline_seconds` from now
    /// (`0` = release for immediate redelivery).
    pub(crate) async fn modify_ack_deadline(
        &self,
        subscription: &str,
        ack_ids: &[String],
        ack_deadline_seconds: i64,
        timeout: Option<Duration>,
    ) -> Result<(), ToolError> {
        if !(0..=ACK_DEADLINE_MAX_SECS).contains(&ack_deadline_seconds) {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] ack_deadline_seconds must be within 0..={}",
                ACK_DEADLINE_MAX_SECS
            )));
        }
        if ack_ids.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({
            "ackIds": ack_ids,
            "ackDeadlineSeconds": ack_deadline_seconds,
        });
        check_ack_request_size("modifyAckDeadline", &body)?;
        self.post(subscription, "modifyAckDeadline", &body, timeout)
            .await
            .map(|_| ())
    }
}

/// Reject a `topics:publish` body whose JSON encoding exceeds
/// [`PUBLISH_REQUEST_MAX_BYTES`].
pub fn check_publish_size(body: &serde_json::Value) -> Result<(), ToolError> {
    let len = serde_json::to_vec(body)
        .map(|v| v.len())
        .unwrap_or(usize::MAX);
    if len > PUBLISH_REQUEST_MAX_BYTES {
        return Err(ToolError::Configuration(format!(
            "subscription[pubsub] publish request is {} bytes encoded; the Pub/Sub limit is {}",
            len, PUBLISH_REQUEST_MAX_BYTES
        )));
    }
    Ok(())
}

/// Reject an `acknowledge` / `modifyAckDeadline` body whose JSON encoding
/// exceeds [`ACK_REQUEST_MAX_BYTES`], before any I/O.
pub fn check_ack_request_size(verb: &str, body: &serde_json::Value) -> Result<(), ToolError> {
    let len = serde_json::to_vec(body)
        .map(|v| v.len())
        .unwrap_or(usize::MAX);
    if len > ACK_REQUEST_MAX_BYTES {
        return Err(ToolError::Configuration(format!(
            "subscription[pubsub] {} request is {} bytes encoded; the Pub/Sub limit is {}",
            verb, len, ACK_REQUEST_MAX_BYTES
        )));
    }
    Ok(())
}

/// A failed [`PubSubClient`] request: the (already redacted) error the
/// tool reports, plus what [`PubSubClient::classify`] needs to classify it.
struct PostFailure {
    /// HTTP status of a non-2xx answer; `None` when no response was received.
    status: Option<u16>,
    /// The client deadline elapsed.
    timed_out: bool,
    /// The request may have reached the server without an answer being
    /// received (anything but a failure before sending).
    maybe_sent: bool,
    error: ToolError,
}

impl PostFailure {
    /// A failure with no HTTP status that is not a timeout, raised before
    /// the request was sent (credentials, validation).
    fn plain(error: ToolError) -> Self {
        Self {
            status: None,
            timed_out: false,
            maybe_sent: false,
            error,
        }
    }
}

/// The inner (already redacted) message of a [`ToolError`], without the
/// `Display` prefix (`Execution failed: ...`).
fn error_text(e: &ToolError) -> String {
    match e {
        ToolError::ExecutionFailed(m)
        | ToolError::AmbiguousSideEffect(m)
        | ToolError::Configuration(m) => m.clone(),
        other => other.to_string(),
    }
}

/// Error class for an HTTP status (design §1.5).  Returns the class and
/// whether it is a 401 for a refreshable credential (`refreshable_auth`),
/// which the driver retries once before treating it as permanent.
///
/// - permanent: 400 (INVALID_ARGUMENT / FAILED_PRECONDITION), 401, 403, 404,
///   and any other 4xx not listed as transient;
/// - transient: 408, 409 (ABORTED), 429, 499, every 5xx and anything else.
pub(crate) fn classify_status(code: u16, refreshable_auth: bool) -> (ErrorClass, bool) {
    match code {
        401 => (ErrorClass::Permanent, refreshable_auth),
        408 | 409 | 429 | 499 => (ErrorClass::Transient, false),
        400..=499 => (ErrorClass::Permanent, false),
        _ => (ErrorClass::Transient, false),
    }
}

/// Bytes of the `acknowledge` / `modifyAckDeadline` body around the ids:
/// `{"ackIds":[],"ackDeadlineSeconds":600}` plus margin.
const ACK_BODY_OVERHEAD: usize = 64;

/// Greedily pack `ids` into chunks whose encoded request body stays within
/// `limit` bytes (each id costs its JSON-encoded length plus a comma).  An
/// id too large on its own still gets a chunk (the request is then rejected
/// by [`check_ack_request_size`] before any I/O).
pub(crate) fn chunk_ack_ids_by_size(ids: &[String], limit: usize) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = Vec::new();
    let mut cur: Vec<String> = Vec::new();
    let mut size = ACK_BODY_OVERHEAD;
    for id in ids {
        let cost = serde_json::to_string(id).map_or(id.len() + 2, |s| s.len()) + 1;
        if !cur.is_empty() && size + cost > limit {
            out.push(std::mem::take(&mut cur));
            size = ACK_BODY_OVERHEAD;
        }
        size += cost;
        cur.push(id.clone());
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Timeout error for `verb`; a `publish` may still have been accepted.
fn timeout_error(verb: &str, budget: Duration) -> ToolError {
    let publish = verb == "publish";
    publish_error(
        publish,
        format!(
            "subscription[pubsub] {} timed out after {} ms{}",
            verb,
            budget.as_millis(),
            if publish { PUBLISH_AMBIGUOUS_HINT } else { "" }
        ),
    )
}

/// A failure whose outcome is unknown (`ambiguous`: a `publish` that may
/// already have been committed) is a non-retryable
/// [`ToolError::AmbiguousSideEffect`], so a step `retry:` block cannot
/// republish; anything else stays a retryable `ExecutionFailed`.
fn publish_error(ambiguous: bool, msg: String) -> ToolError {
    if ambiguous {
        ToolError::AmbiguousSideEffect(msg)
    } else {
        ToolError::ExecutionFailed(msg)
    }
}

/// JSON type name of `v`, for errors that must not echo the value.
fn json_type(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// Validate a 2xx `topics:publish` response: `messageIds` must be an array
/// with exactly one non-empty string per message, in request order.  Errors
/// report only counts, the index and the JSON type, never an id value.
fn parse_message_ids(resp: &serde_json::Value, expected: usize) -> Result<Vec<String>, ToolError> {
    const HINT: &str = "(the messages may still have been published)";
    let fail = |what: String| {
        Err(ToolError::AmbiguousSideEffect(format!(
            "subscription[pubsub] publish response {} {}",
            what, HINT
        )))
    };
    let arr = match resp.get("messageIds") {
        Some(serde_json::Value::Array(a)) => a,
        Some(other) => {
            return fail(format!(
                "messageIds is {}, expected array",
                json_type(other)
            ))
        }
        None => return fail("has no messageIds".into()),
    };
    if arr.len() != expected {
        return fail(format!(
            "returned {} message id(s) for {} message(s)",
            arr.len(),
            expected
        ));
    }
    let mut ids = Vec::with_capacity(arr.len());
    for (i, v) in arr.iter().enumerate() {
        match v.as_str() {
            Some("") => return fail(format!("messageIds[{}] is empty", i)),
            Some(id) if !plausible_message_id(id) => {
                return fail(format!(
                    "messageIds[{}] is not a plausible message id (not echoed)",
                    i
                ))
            }
            Some(id) => ids.push(id.to_string()),
            None => {
                return fail(format!(
                    "messageIds[{}] is {}, expected string",
                    i,
                    json_type(v)
                ))
            }
        }
    }
    Ok(ids)
}

/// Index of the first `messageIds` string that contains the bearer token
/// (`bearer` is the `Authorization` header value that was sent).
fn reflected_token_index(resp: &serde_json::Value, bearer: Option<&str>) -> Option<usize> {
    let token = bearer.map(|b| b.strip_prefix("Bearer ").unwrap_or(b))?;
    if token.is_empty() {
        return None;
    }
    resp.get("messageIds")?
        .as_array()?
        .iter()
        .position(|v| v.as_str().is_some_and(|id| id.contains(token)))
}

/// Whether a server-returned message id is plausible output.  Ids are
/// opaque strings (normally short digit strings) and are not required to be
/// numeric, but one that is long, URL-like, credential-shaped or contains
/// whitespace / control characters is refused, so a hostile or broken
/// endpoint cannot reflect a URL or token into tool output.
fn plausible_message_id(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    id.len() <= MESSAGE_ID_MAX_BYTES
        && !id.chars().any(|c| c.is_whitespace() || c.is_control())
        && !id.contains("://")
        && !(id.contains('@') && id.contains(':'))
        && reqwest::Url::parse(id).is_err()
        && !lower.starts_with("ya29.")
        && !lower.starts_with("bearer")
        && !lower.starts_with("eyj") // JWT header
}

/// Largest server-returned `ackId` copied into output / acknowledge bodies.
const ACK_ID_MAX_BYTES: usize = 4096;

/// Whether a server-assigned poll id (`ackId` / `messageId`) is safe to put
/// into tool output: bounded, no whitespace / control characters, not
/// URL-shaped and not containing the bearer token that was sent.  Opaque
/// ackId characters (`-_+/=:`) are allowed — the emulator uses
/// `projects/p/subscriptions/s:1`.
fn safe_server_id(id: &str, max: usize, bearer: Option<&str>) -> bool {
    let token = bearer.map(|b| b.strip_prefix("Bearer ").unwrap_or(b));
    id.len() <= max
        && !id.chars().any(|c| c.is_whitespace() || c.is_control())
        && !id.contains("://")
        && reqwest::Url::parse(id).is_err()
        && token.is_none_or(|t| t.is_empty() || !id.contains(t))
}

/// Validate every string `ackId` / `message.messageId` in a pull response.
/// Errors carry only the index, never a value.
fn validate_pulled_ids(
    received: &[serde_json::Value],
    bearer: Option<&str>,
) -> Result<(), ToolError> {
    for (i, rm) in received.iter().enumerate() {
        let bad = |what: &str| {
            Err(ToolError::ExecutionFailed(format!(
                "subscription[pubsub] pull response receivedMessages[{}] has an implausible \
                 {} (not echoed); nothing was acknowledged",
                i, what
            )))
        };
        if let Some(a) = rm.get("ackId").and_then(|v| v.as_str()) {
            if !safe_server_id(a, ACK_ID_MAX_BYTES, bearer) {
                return bad("ackId");
            }
        }
        if let Some(m) = rm
            .get("message")
            .and_then(|m| m.get("messageId"))
            .and_then(|v| v.as_str())
        {
            if !(safe_server_id(m, MESSAGE_ID_MAX_BYTES, bearer) && plausible_message_id(m)) {
                return bad("messageId");
            }
        }
    }
    Ok(())
}

/// Pick the auth mode.  Emulator mode wins over a configured token, so a
/// credential is never sent over a plaintext emulator connection.  Ambient
/// ADC credentials are used only for a Google API host
/// (`pubsub.googleapis.com` / `*.googleapis.com`); any other `https` endpoint
/// needs an explicit token, so ADC can never be sent to a templated host.
fn select_auth(
    is_emulator: bool,
    bearer_token: Option<String>,
    host: &str,
) -> Result<PubSubAuth, ToolError> {
    if is_emulator {
        Ok(PubSubAuth::Emulator)
    } else if let Some(token) = bearer_token {
        Ok(PubSubAuth::Token(token))
    } else if is_google_api_host(host) {
        Ok(PubSubAuth::Adc(GcpAuth::new()))
    } else {
        Err(ToolError::Configuration(
            "subscription[pubsub] a custom https 'endpoint' that is not a Google API host \
             (*.googleapis.com) requires an explicit auth token (configure 'auth'); \
             Application Default Credentials are only sent to Google API hosts"
                .into(),
        ))
    }
}

/// `pubsub.googleapis.com` or any `*.googleapis.com` host.
fn is_google_api_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host == "googleapis.com" || host.ends_with(".googleapis.com")
}

/// Appended to a `publish` failure whose outcome is unknown.
const PUBLISH_AMBIGUOUS_HINT: &str = " (the messages may still have been published)";

/// Fixed, category-only error for an ADC credential failure.
fn adc_error() -> ToolError {
    ToolError::ExecutionFailed("subscription[pubsub] failed to obtain GCP credentials (ADC)".into())
}

fn bad_endpoint() -> ToolError {
    ToolError::Configuration(
        "subscription[pubsub] 'endpoint' is invalid: expected \
         http(s)://host[:port][/path] (or host:port for an emulator) with no \
         userinfo, query or fragment"
            .into(),
    )
}

/// Give an endpoint an explicit scheme.  A value with `://` must use
/// `http` or `https` (any case; normalized to lower case); a scheme-less
/// `host[:port]` is an emulator and gets `http://`.  Any other scheme is
/// rejected (never re-read as a host named after the scheme).
///
/// Anything starting with an RFC 3986 scheme prefix
/// (`ALPHA *(ALPHA / DIGIT / "+" / "-" / ".") ":"`) counts as a scheme, even
/// a malformed one such as `https:/host` or `ftp:host`, and must be exactly
/// `http://` or `https://`.  The exception is `host:port` (the prefix is
/// followed only by digits, then the end or `/`), which stays scheme-less,
/// unless the prefix is `http` / `https` (`https:443` is rejected).
fn normalize_endpoint(raw: &str) -> Result<String, ToolError> {
    let Some((scheme, rest)) = scheme_prefix(raw) else {
        return Ok(format!("http://{}", raw));
    };
    let scheme = scheme.to_ascii_lowercase();
    if (scheme != "http" && scheme != "https") || !rest.starts_with("//") {
        return Err(bad_endpoint());
    }
    Ok(format!("{}:{}", scheme, rest))
}

/// Split `raw` into `(scheme, rest-after-colon)` if it starts with an RFC
/// 3986 scheme prefix that is not a `host:port`.
fn scheme_prefix(raw: &str) -> Option<(&str, &str)> {
    let colon = raw.find(':')?;
    let (scheme, rest) = (&raw[..colon], &raw[colon + 1..]);
    let mut chars = scheme.chars();
    if !chars.next()?.is_ascii_alphabetic()
        || !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    {
        return None;
    }
    if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        return Some((scheme, rest)); // `https:443` is a (malformed) scheme
    }
    let port_end = rest.find('/').unwrap_or(rest.len());
    let port = &rest[..port_end];
    if !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) {
        return None; // `host:port[/path]`
    }
    Some((scheme, rest))
}

/// Reject an endpoint that is not a plain `http(s)://host[:port][/path]`:
/// userinfo (which reqwest would turn into a Basic `Authorization` header),
/// a query or a fragment.  The value itself is never echoed.  Returns the
/// host and whether it is a plaintext (`http`, emulator) endpoint.
fn check_endpoint(base: &str) -> Result<(String, bool), ToolError> {
    let bad = bad_endpoint;
    if base.contains(['@', '?', '#']) || base.chars().any(|c| c.is_whitespace()) {
        return Err(bad());
    }
    let url = reqwest::Url::parse(base).map_err(|_| bad())?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none_or(str::is_empty)
    {
        return Err(bad());
    }
    let is_emulator = match url.scheme() {
        "http" => true,
        "https" => false,
        _ => return Err(bad()),
    };
    Ok((url.host_str().unwrap_or_default().to_string(), is_emulator))
}

/// Canonical `google.rpc.Code` names — the only `status` values ever reported.
const GRPC_CODE_NAMES: [&str; 17] = [
    "OK",
    "CANCELLED",
    "UNKNOWN",
    "INVALID_ARGUMENT",
    "DEADLINE_EXCEEDED",
    "NOT_FOUND",
    "ALREADY_EXISTS",
    "PERMISSION_DENIED",
    "RESOURCE_EXHAUSTED",
    "FAILED_PRECONDITION",
    "ABORTED",
    "OUT_OF_RANGE",
    "UNIMPLEMENTED",
    "INTERNAL",
    "UNAVAILABLE",
    "DATA_LOSS",
    "UNAUTHENTICATED",
];

/// Summarize a non-2xx response body without echoing any server text.
///
/// Fail closed: a Google error envelope (`{"error":{"code","status",...}}`)
/// contributes only its `status` when it is exactly one of the canonical
/// `google.rpc.Code` names (emitted as our own static string, never the
/// server's), and its numeric `code` when it is `0..=16`; `message` and
/// `details` are never kept.  Anything else is reported by length only.
fn error_detail(body: &[u8]) -> String {
    let envelope = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("error").cloned())
        .filter(|e| e.is_object());
    let Some(err) = envelope else {
        return format!("<non-JSON error body, {} bytes>", body.len());
    };
    let status = err
        .get("status")
        .and_then(|v| v.as_str())
        .and_then(|s| GRPC_CODE_NAMES.iter().copied().find(|c| *c == s));
    let code = err
        .get("code")
        .and_then(|v| v.as_u64())
        .filter(|c| *c <= 16);
    match (status, code) {
        (Some(s), Some(c)) => format!("{} (code {})", s, c),
        (Some(s), None) => s.to_string(),
        (None, Some(c)) => format!("code {}", c),
        (None, None) => "<unrecognized error status>".to_string(),
    }
}

/// Minimum length of a topic / subscription id (Pub/Sub naming rules).
const RESOURCE_ID_MIN_LEN: usize = 3;
/// Maximum length of a topic / subscription id (Pub/Sub naming rules).
const RESOURCE_ID_MAX_LEN: usize = 255;
/// Generous upper bound for a project id (plain ids are at most 30 chars;
/// domain-scoped `example.com:proj` ids are longer).
const PROJECT_ID_MAX_LEN: usize = 128;

/// Validate a topic / subscription id against Pub/Sub's naming rules: starts
/// with an ASCII letter, 3 to 255 chars of `[A-Za-z0-9-_.~+]`, and not
/// starting with `goog`.
///
/// This is stricter than Google on one point: `%` is rejected, so a name can
/// never carry a percent-encoded sequence (`%2F`, `%3F`, ...) into the
/// request path.  Together the rules make URL injection impossible: no `/`, `?`,
/// `#`, `%`, `:`, `\`, whitespace, control characters or `.` / `..`
/// segments can reach the `{endpoint}/v1/{resource}:{verb}` URL.
fn check_resource_id(field: &str, kind: &str, id: &str) -> Result<(), ToolError> {
    let first_ok = id.chars().next().is_some_and(|c| c.is_ascii_alphabetic());
    let chars_ok = id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~' | '+'));
    if first_ok
        && chars_ok
        && (RESOURCE_ID_MIN_LEN..=RESOURCE_ID_MAX_LEN).contains(&id.len())
        && !id.to_ascii_lowercase().starts_with("goog")
    {
        return Ok(());
    }
    Err(ToolError::Configuration(format!(
        "subscription[pubsub] '{}' {} id is invalid: it must start with a letter, \
         be {} to {} characters of [A-Za-z0-9-_.~+] ('%' is not accepted) and not start \
         with 'goog' (or pass the full 'projects/<project>/{}/<name>' path)",
        field,
        kind.trim_end_matches('s'),
        RESOURCE_ID_MIN_LEN,
        RESOURCE_ID_MAX_LEN,
        kind
    )))
}

/// Validate a project id: starts with a lowercase letter or digit, then
/// `[a-z0-9-.:]` (the `.` / `:` allow domain-scoped `example.com:proj`
/// ids).  Rejects `.` / `..` and every URL-syntax character.
///
/// `origin` names where the value came from, for the error message.
fn check_project_id(origin: &str, project: &str) -> Result<(), ToolError> {
    let first_ok = project
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    let chars_ok = project
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '.' | ':'));
    if first_ok && chars_ok && project.len() <= PROJECT_ID_MAX_LEN {
        return Ok(());
    }
    Err(ToolError::Configuration(format!(
        "subscription[pubsub] {} is invalid: a project id must start with a lowercase \
         letter or digit and contain only [a-z0-9-.:] (at most {} characters)",
        origin, PROJECT_ID_MAX_LEN
    )))
}

/// Resolve a Pub/Sub resource name to its full path.
///
/// `kind` is the collection (`"topics"` / `"subscriptions"`).  `value` is
/// either the full `projects/<p>/<kind>/<name>` path (used as is once its
/// shape and segments are validated) or a short `<name>` combined with
/// `project`.  Every segment is checked by [`check_project_id`] /
/// [`check_resource_id`], so the result is safe to paste into a URL path.
pub fn resolve_resource(
    kind: &str,
    field: &str,
    value: &str,
    project: Option<&str>,
) -> Result<String, ToolError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(ToolError::Configuration(format!(
            "subscription[pubsub] '{}' must not be empty",
            field
        )));
    }
    if value.starts_with("projects/") {
        let parts: Vec<&str> = value.split('/').collect();
        let ok = parts.len() == 4 && parts[0] == "projects" && parts[2] == kind;
        if !ok {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] '{}' must be 'projects/<project>/{}/<name>' or a short \
                 name with 'project'",
                field, kind
            )));
        }
        check_project_id(&format!("project in '{}'", field), parts[1])?;
        check_resource_id(field, kind, parts[3])?;
        return Ok(value.to_string());
    }
    if value.contains('/') {
        return Err(ToolError::Configuration(format!(
            "subscription[pubsub] '{}' short name must not contain '/' \
             (use the full 'projects/<project>/{}/<name>' path)",
            field, kind
        )));
    }
    check_resource_id(field, kind, value)?;
    let project = project
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| {
            ToolError::Configuration(format!(
                "subscription[pubsub] short '{}' name requires 'project' \
             (or pass the full 'projects/<project>/{}/<name>' path)",
                field, kind
            ))
        })?;
    check_project_id("'project'", project)?;
    Ok(format!("projects/{}/{}/{}", project, kind, value))
}

/// Normalize one `receivedMessages[]` entry into the uniform envelope.
///
/// Returns the message, its ack id (`""` when absent) and an approximate
/// size for flow control (encoded `message` JSON length).  Shared by the
/// bounded drain and the persistent source so both produce exactly the same
/// shape (`id` / `data` / `headers` / `attributes` / `metadata{messageId,
/// publishTime, deliveryAttempt, ackId}` / `ack_id`).  The ids must already
/// have passed [`validate_pulled_ids`].
pub(crate) fn normalize_received(rm: &serde_json::Value) -> (PolledMessage, String, u64) {
    let ack_id = rm.get("ackId").and_then(|v| v.as_str()).unwrap_or("");
    let msg = rm
        .get("message")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let size = serde_json::to_vec(&msg).map_or(0, |v| v.len()) as u64;

    let message_id = msg
        .get("messageId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    // `data` is base64; decode then JSON-or-string normalize.
    let data = match msg.get("data").and_then(|v| v.as_str()) {
        Some(b64) => match BASE64.decode(b64) {
            Ok(bytes) => decode_payload(&bytes),
            Err(_) => serde_json::Value::Null,
        },
        None => serde_json::Value::Null,
    };

    // Attributes are a flat string→string map.
    let attributes = msg
        .get("attributes")
        .cloned()
        .unwrap_or(serde_json::Value::Object(serde_json::Map::new()));
    let header_entries: Vec<(String, Vec<String>)> = attributes
        .as_object()
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), vec![v.as_str().unwrap_or("").to_string()]))
                .collect()
        })
        .unwrap_or_default();

    let message = PolledMessage {
        id: message_id,
        data,
        headers: normalize_headers(header_entries),
        attributes,
        metadata: serde_json::json!({
            "messageId": msg.get("messageId").and_then(|v| v.as_str()).map_or(serde_json::Value::Null, |v| v.into()),
            "publishTime": msg.get("publishTime").cloned().unwrap_or(serde_json::Value::Null),
            "deliveryAttempt": rm.get("deliveryAttempt").cloned().unwrap_or(serde_json::Value::Null),
            "ackId": ack_id,
        }),
        ack_id: if ack_id.is_empty() {
            None
        } else {
            Some(ack_id.to_string())
        },
    };
    (message, ack_id.to_string(), size)
}

/// The `receivedMessages` of a successful long-pull body, fail-closed: the
/// top level must be a JSON object; an absent (or, per the proto3 JSON
/// mapping, `null`) `receivedMessages` is an empty pull; a present value that
/// is not an array, or an array longer than the requested `max`, is an
/// `invalid_response` (transient).  Errors carry static text and counts only.
fn pull_response_messages(
    body: &serde_json::Value,
    max: u32,
) -> Result<Vec<serde_json::Value>, TransportError> {
    let Some(obj) = body.as_object() else {
        return Err(TransportError::invalid(
            "subscription[pubsub] pull response is not a JSON object; nothing was buffered",
        ));
    };
    let received = match obj.get("receivedMessages") {
        None | Some(serde_json::Value::Null) => return Ok(Vec::new()),
        Some(serde_json::Value::Array(a)) => a,
        Some(_) => {
            return Err(TransportError::invalid(
                "subscription[pubsub] pull response receivedMessages is not an array; \
                 nothing was buffered",
            ))
        }
    };
    if received.len() > max as usize {
        return Err(TransportError::invalid(format!(
            "subscription[pubsub] pull response has {} messages, more than the {} requested; \
             nothing was buffered",
            received.len(),
            max
        )));
    }
    Ok(received.clone())
}

/// Headroom for one message beyond the free byte allowance in a pull body:
/// a maximal (10 MB) Pub/Sub message, base64-encoded (~13.4 MB), plus its
/// attributes (escaped), ordering key and envelope.
const PULL_ONE_MESSAGE_HEADROOM: u64 = 16 * 1024 * 1024;
/// Per-message envelope of a pull body: `ackId` (up to 4 KiB),
/// `deliveryAttempt`, `publishTime`, JSON framing and pretty-printing.
const PULL_PER_MESSAGE_FRAMING: u64 = 16 * 1024;
/// Absolute cap on one pull body (the largest byte allowance is 1 GiB).
const PULL_BODY_HARD_MAX: u64 = 1536 * 1024 * 1024;

/// Byte cap of one long-pull response for `max` messages when `free_bytes`
/// of the flow-control byte allowance are left: the allowance, plus a
/// one-message overshoot, plus per-message framing, never above
/// [`PULL_BODY_HARD_MAX`].  With `max == 1` it always admits any single
/// valid message, so the driver's shrinking `maxMessages` cannot livelock.
pub(crate) fn pull_body_limit(max: u32, free_bytes: u64) -> usize {
    let limit = free_bytes
        .saturating_add(PULL_ONE_MESSAGE_HEADROOM)
        .saturating_add(u64::from(max).saturating_mul(PULL_PER_MESSAGE_FRAMING))
        .min(PULL_BODY_HARD_MAX);
    usize::try_from(limit).unwrap_or(usize::MAX)
}

/// REST long-pull transport for the persistent source (noetl/tools#143):
/// `subscriptions:pull` without `returnImmediately` and a long client
/// deadline, plus `acknowledge` / `modifyAckDeadline`, all through the shared
/// [`PubSubClient`] (same endpoint / auth / redaction rules as the bounded
/// drain).
pub(crate) struct RestLongPull {
    client: Arc<PubSubClient>,
    /// Full `projects/<p>/subscriptions/<s>` path (validated).
    subscription: String,
    /// The `acknowledge` / `modifyAckDeadline` client, with a bounded
    /// connection stage (`None` until [`Self::for_settle_timeout`], or if it
    /// could not be built: requests then use the shared client, and an
    /// outer-deadline timeout is conservatively ambiguous).
    settle_http: Option<StagedHttp>,
}

impl RestLongPull {
    /// A transport whose settles use the shared client (an outer-deadline
    /// timeout after credentials is then conservatively ambiguous); the
    /// persistent source enables a bounded connect stage with
    /// [`Self::for_settle_timeout`].
    pub(crate) fn new(client: Arc<PubSubClient>, subscription: String) -> Self {
        Self {
            client,
            subscription,
            settle_http: None,
        }
    }

    /// Size the settle client's connect timeout for requests of
    /// `settle_timeout` (half of it, so a connection stall is reported by
    /// the connect stage — nothing sent — well before the request deadline).
    pub(crate) fn for_settle_timeout(mut self, settle_timeout: Duration) -> Self {
        self.settle_http = StagedHttp::new(settle_timeout / 2);
        self
    }
}

/// Slack between the end of the connect stage and the request deadline: a
/// request is only started while the time left exceeds the connect timeout
/// by at least this, so a stalled connect always ends first.
pub(crate) const CONNECT_STAGE_MARGIN: Duration = Duration::from_millis(100);

/// How long after its deadline [`PubSubClient::post_classified`]'s outer
/// backstop fires, leaving reqwest's own (stage-aware) error to win.  Within
/// the driver's own backstop grace.
pub(crate) const POST_BACKSTOP_GRACE: Duration = Duration::from_millis(200);
const _: () = assert!(
    POST_BACKSTOP_GRACE.as_millis() < super::persistent::driver::VERB_BACKSTOP_GRACE.as_millis()
);

/// An HTTP client whose connection stage (DNS, TCP, TLS) is bounded by
/// `connect_timeout`: a stall there ends in a connect error (nothing sent).
pub(crate) struct StagedHttp {
    client: reqwest::Client,
    connect_timeout: Duration,
}

impl StagedHttp {
    fn new(connect_timeout: Duration) -> Option<Self> {
        reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .ok()
            .map(|client| Self {
                client,
                connect_timeout,
            })
    }
}

#[async_trait]
impl PullTransport for RestLongPull {
    fn source_name(&self) -> &'static str {
        "pubsub"
    }

    async fn pull(
        &self,
        max: u32,
        free_bytes: u64,
        timeout: Duration,
    ) -> Result<Vec<Received>, TransportError> {
        self.client
            .pull_once(
                &self.subscription,
                max,
                pull_body_limit(max, free_bytes),
                timeout,
            )
            .await
    }

    async fn acknowledge(
        &self,
        ack_ids: &[String],
        timeout: Duration,
    ) -> Result<(), TransportError> {
        if ack_ids.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({ "ackIds": ack_ids });
        check_ack_request_size("acknowledge", &body)
            .map_err(|e| TransportError::permanent(error_text(&e)))?;
        self.client
            .post_classified(
                self.settle_http.as_ref(),
                &self.subscription,
                "acknowledge",
                &body,
                timeout,
            )
            .await
    }

    async fn modify_ack_deadline(
        &self,
        ack_ids: &[String],
        secs: u32,
        timeout: Duration,
    ) -> Result<(), TransportError> {
        if i64::from(secs) > ACK_DEADLINE_MAX_SECS {
            return Err(TransportError::permanent(format!(
                "subscription[pubsub] ack_deadline_seconds must be within 0..={}",
                ACK_DEADLINE_MAX_SECS
            )));
        }
        if ack_ids.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({ "ackIds": ack_ids, "ackDeadlineSeconds": secs });
        check_ack_request_size("modifyAckDeadline", &body)
            .map_err(|e| TransportError::permanent(error_text(&e)))?;
        self.client
            .post_classified(
                self.settle_http.as_ref(),
                &self.subscription,
                "modifyAckDeadline",
                &body,
                timeout,
            )
            .await
    }

    fn chunk_ack_ids(&self, ids: &[String]) -> Vec<Vec<String>> {
        chunk_ack_ids_by_size(ids, ACK_REQUEST_MAX_BYTES)
    }
}

/// A bounded Google Pub/Sub pull drain.
pub struct PubSubSource {
    /// Full subscription resource: `projects/<p>/subscriptions/<s>`.
    subscription: String,
    http: PubSubClient,
    /// Set the first time the real-Pub/Sub poll floor raises a caller's
    /// `timeout_ms`, so the warning is logged once per source, not per poll.
    floor_warned: AtomicBool,
}

impl PubSubSource {
    /// Build a Pub/Sub source.
    ///
    /// `subscription` is the full resource path.  `endpoint` overrides the
    /// API base (emulator); `bearer_token`, when present, is used verbatim
    /// instead of ADC.  When the endpoint is a plaintext emulator, auth is
    /// skipped even if a token is supplied.
    pub(crate) fn new(
        subscription: String,
        endpoint: Option<String>,
        bearer_token: Option<String>,
    ) -> Result<Self, ToolError> {
        Ok(Self {
            subscription,
            http: PubSubClient::new(endpoint, bearer_token)?,
            floor_warned: AtomicBool::new(false),
        })
    }

    /// The poll wait to use for `requested`, after the real-Pub/Sub floor
    /// (noetl/tools#57).  Warns once per source when the floor raises the
    /// caller's value.
    fn effective_timeout_ms(&self, requested: u64) -> u64 {
        let effective = pubsub_effective_timeout_ms(requested, self.http.is_emulator());
        if effective > requested && !self.floor_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                requested_timeout_ms = requested,
                effective_timeout_ms = effective,
                "subscription[pubsub] poll timeout_ms below the real Pub/Sub floor was \
                 raised; shorter synchronous pulls can lease and release messages \
                 without delivering them (noetl/tools#57)"
            );
        }
        effective
    }
}

#[async_trait]
impl SourceClient for PubSubSource {
    fn source_name(&self) -> &'static str {
        "pubsub"
    }

    async fn poll(&self, opts: &PollOptions) -> Result<PollOutcome, ToolError> {
        let http = &self.http;
        // One absolute deadline bounds the whole poll: credential
        // acquisition, the pull and the in-drain acknowledge.  The pull
        // (with credential lookup) gets `timeout_ms + 500` ms — the buffer
        // lets the server's own short wait return first, and keeps
        // `timeout_ms: 0` a usable pull — and ACK_RESERVE is added on top for
        // the acknowledge (whole poll: `timeout_ms + 1000` ms).
        //
        // `timeout_ms` here is the effective value: against real Pub/Sub it
        // is floored at PUBSUB_REAL_POLL_FLOOR_MS (5.5s pull, 6s poll) for
        // every caller, because the worker builds its options without the
        // pubsub kind default and a shorter pull silently stalls
        // (noetl/tools#57).  The emulator keeps the caller's value.
        let timeout_ms = self.effective_timeout_ms(opts.timeout_ms);
        let pull_budget = Duration::from_millis(timeout_ms.saturating_add(500));
        let pull_deadline = Instant::now() + pull_budget;
        let deadline = pull_deadline + ACK_RESERVE;
        let bearer = tokio::time::timeout_at(pull_deadline.into(), http.bearer())
            .await
            .map_err(|_| {
                ToolError::ExecutionFailed(
                    "subscription[pubsub] pull timed out acquiring credentials".into(),
                )
            })??;
        let pull_url = http.url(&self.subscription, "pull");

        // Synchronous pull; the client deadline (`pull_deadline`, above)
        // bounds the wait so the call never blocks past the worker-slot cap.
        let req = http.request(
            &pull_url,
            &serde_json::json!({ "maxMessages": opts.batch }),
            Some(pull_deadline.saturating_duration_since(Instant::now())),
            bearer.as_deref(),
        );

        let resp = match req.send().await {
            Ok(r) => r,
            // A client-side timeout with no messages is a normal empty drain,
            // not a failure.
            Err(e) if e.is_timeout() => {
                return Ok(PollOutcome {
                    messages: Vec::new(),
                    acked: false,
                    ack_ids: Vec::new(),
                    ack_error: None,
                });
            }
            Err(e) => {
                return Err(ToolError::ExecutionFailed(format!(
                    "subscription[pubsub] pull failed: {}",
                    redact::reqwest_error_without_url(e)
                )));
            }
        };

        if !resp.status().is_success() {
            return Err(http.http_error("pull", resp).await);
        }

        let body: serde_json::Value = resp.json().await.map_err(|e| {
            ToolError::ExecutionFailed(format!(
                "subscription[pubsub] decode: {}",
                redact::reqwest_error_without_url(e)
            ))
        })?;

        let received = body
            .get("receivedMessages")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        // Server-assigned ids go into tool output and the acknowledge body:
        // fail closed (nothing acked, no value echoed) on an implausible one.
        validate_pulled_ids(&received, bearer.as_deref())?;

        let mut messages: Vec<PolledMessage> = Vec::with_capacity(received.len());
        let mut ack_ids: Vec<String> = Vec::with_capacity(received.len());

        for rm in &received {
            let (message, ack_id, _) = normalize_received(rm);
            if !ack_id.is_empty() {
                ack_ids.push(ack_id);
            }
            messages.push(message);
        }

        // Ack within the drain when requested and there's something to ack.
        // A failed / timed-out acknowledge never discards the batch: the
        // messages come back with `acked: false`, their `ack_ids` and a
        // redacted `ack_error`, so the workflow can ack out of band or let
        // them redeliver.
        let mut ack_error = None;
        let acked = if opts.ack.should_ack() && !ack_ids.is_empty() {
            let body = serde_json::json!({ "ackIds": ack_ids });
            let res = match check_ack_request_size("acknowledge", &body) {
                Ok(()) => {
                    http.post_until(
                        &self.subscription,
                        "acknowledge",
                        &body,
                        Some(deadline),
                        Some(bearer.as_deref()),
                    )
                    .await
                }
                Err(e) => Err(e),
            };
            match res {
                Ok(_) => true,
                Err(e) => {
                    ack_error = Some(e.to_string());
                    false
                }
            }
        } else {
            false
        };

        Ok(PollOutcome {
            messages,
            acked,
            // Surface ack ids whenever the drain did NOT ack (manual / defer
            // mode, or a failed in-drain acknowledge).
            ack_ids: if acked { Vec::new() } else { ack_ids },
            ack_error,
        })
    }

    /// Dispose deferred ack ids out of band (the back half of the
    /// deferred-ack capability for Pub/Sub).
    ///
    /// - `Ack` → `subscriptions:acknowledge` (cursor advances; never
    ///   redelivered).
    /// - `Nack` → `subscriptions:modifyAckDeadline` with `ackDeadlineSeconds`
    ///   = `delay_ms/1000`, floored (so a sub-second delay is `0` = redeliver
    ///   now) — Pub/Sub's redelivery knob.  `delay_ms` above
    ///   [`NACK_DELAY_MAX_MS`] (600 s) is rejected before any I/O.
    /// - `Term` → best-effort `acknowledge` (removes the message from the
    ///   subscription). True dead-lettering needs a DLQ policy on the
    ///   subscription; Pub/Sub has no out-of-band terminate verb.
    async fn ack(
        &self,
        ack_ids: &[String],
        disposition: AckDisposition,
    ) -> Result<AckReport, ToolError> {
        if ack_ids.is_empty() {
            return Ok(AckReport::default());
        }
        let (verb, payload): (&str, serde_json::Value) = match disposition {
            AckDisposition::Ack | AckDisposition::Term => {
                ("acknowledge", serde_json::json!({ "ackIds": ack_ids }))
            }
            AckDisposition::Nack { delay_ms } => {
                let ms = delay_ms.unwrap_or(0);
                let secs = (ms <= NACK_DELAY_MAX_MS)
                    .then(|| i64::try_from(ms / 1000).ok())
                    .flatten()
                    .ok_or_else(|| {
                        ToolError::Configuration(format!(
                            "subscription[pubsub] nack_delay_ms must be within 0..={}",
                            NACK_DELAY_MAX_MS
                        ))
                    })?;
                (
                    "modifyAckDeadline",
                    serde_json::json!({ "ackIds": ack_ids, "ackDeadlineSeconds": secs }),
                )
            }
        };

        check_ack_request_size(verb, &payload)?;
        self.http
            .post(
                &self.subscription,
                verb,
                &payload,
                Some(Duration::from_secs(DISPOSE_TIMEOUT_SECS)),
            )
            .await?;
        Ok(AckReport {
            disposed: ack_ids.len(),
            errors: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emulator_endpoint_from_host_without_scheme() {
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some("localhost:8085".into()),
            None,
        )
        .unwrap();
        assert_eq!(src.http.endpoint, "http://localhost:8085");
        assert!(matches!(src.http.auth, PubSubAuth::Emulator));
    }

    #[test]
    fn explicit_https_endpoint_is_not_emulator() {
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some("https://us-east1-pubsub.googleapis.com".into()),
            None,
        )
        .unwrap();
        assert_eq!(src.http.endpoint, "https://us-east1-pubsub.googleapis.com");
        assert!(matches!(src.http.auth, PubSubAuth::Adc(_)));
        assert!(!src.http.is_emulator());
        // A token does not change that: still real Pub/Sub.
        let c = PubSubClient::new(
            Some("https://pubsub.googleapis.com".into()),
            Some("tok".into()),
        )
        .unwrap();
        assert!(!c.is_emulator());
    }

    /// noetl/tools#57: emulator detection drives the real-Pub/Sub poll floor,
    /// so it must follow the endpoint scheme exactly.
    #[test]
    fn is_emulator_follows_the_endpoint() {
        for emu in [
            "http://localhost:8085",
            "localhost:8085",
            "HTTP://pubsub.example.com:8085",
        ] {
            assert!(
                PubSubClient::new(Some(emu.into()), None)
                    .unwrap()
                    .is_emulator(),
                "{emu}"
            );
            // A token never turns a plaintext endpoint into real Pub/Sub.
            assert!(
                PubSubClient::new(Some(emu.into()), Some("tok".into()))
                    .unwrap()
                    .is_emulator(),
                "{emu} with token"
            );
        }
        // No endpoint and no PUBSUB_EMULATOR_HOST: the real API.
        if std::env::var("PUBSUB_EMULATOR_HOST").is_err() {
            assert!(!PubSubClient::new(None, None).unwrap().is_emulator());
        }
    }

    #[test]
    fn adc_only_for_google_api_hosts() {
        for ok in [
            "https://pubsub.googleapis.com",
            "https://pubsub.googleapis.com:443/",
            "https://europe-west1-pubsub.googleapis.com",
            "https://PUBSUB.GOOGLEAPIS.COM",
        ] {
            let c = PubSubClient::new(Some(ok.into()), None).unwrap();
            assert!(matches!(c.auth, PubSubAuth::Adc(_)), "{ok}");
        }
        for bad in [
            "https://pubsub.example.com",
            "https://googleapis.com.evil-secret.example",
            "https://evilgoogleapis.com",
            "https://10.0.0.1:8443",
        ] {
            let e = PubSubClient::new(Some(bad.into()), None)
                .err()
                .unwrap_or_else(|| panic!("{bad:?} accepted with ADC"));
            assert!(matches!(e, ToolError::Configuration(_)), "{e}");
            let e = e.to_string();
            assert!(e.contains("explicit auth token"), "{e}");
            assert!(
                !e.contains("example") && !e.contains("evil") && !e.contains("10.0"),
                "{e}"
            );
            // An explicit token makes the custom endpoint usable.
            let c = PubSubClient::new(Some(bad.into()), Some("tok".into())).unwrap();
            assert!(matches!(c.auth, PubSubAuth::Token(_)), "{bad}");
        }
        // HTTP emulator endpoints stay anonymous.
        let c = PubSubClient::new(Some("http://pubsub.example.com:8085".into()), None).unwrap();
        assert!(matches!(c.auth, PubSubAuth::Emulator));
    }

    #[test]
    fn explicit_blank_endpoint_is_a_config_error() {
        for blank in ["", "  ", "\t\n"] {
            for tok in [None, Some("tok".to_string())] {
                let e = PubSubClient::new(Some(blank.into()), tok.clone())
                    .err()
                    .unwrap_or_else(|| panic!("{blank:?} accepted"));
                assert!(matches!(e, ToolError::Configuration(_)), "{e}");
                assert!(e.to_string().contains("'endpoint' is invalid"), "{e}");
            }
        }
    }

    #[test]
    fn default_endpoint_uses_adc() {
        let src = PubSubSource::new("projects/p/subscriptions/sub".into(), None, None).unwrap();
        // With no emulator env var the default is the real API + ADC.
        if std::env::var("PUBSUB_EMULATOR_HOST").is_err() {
            assert_eq!(src.http.endpoint, "https://pubsub.googleapis.com");
            assert!(matches!(src.http.auth, PubSubAuth::Adc(_)));
        }
    }

    #[test]
    fn explicit_token_overrides_adc() {
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some("https://pubsub.googleapis.com".into()),
            Some("tok123".into()),
        )
        .unwrap();
        assert!(matches!(src.http.auth, PubSubAuth::Token(_)));
    }

    #[test]
    fn resolve_resource_full_and_short() {
        assert_eq!(
            resolve_resource("topics", "topic", "projects/p/topics/tpc", None).unwrap(),
            "projects/p/topics/tpc"
        );
        assert_eq!(
            resolve_resource("topics", "topic", "tpc", Some("p")).unwrap(),
            "projects/p/topics/tpc"
        );
        // A full path wins over `project`.
        assert_eq!(
            resolve_resource(
                "subscriptions",
                "subscription",
                "projects/a/subscriptions/sub",
                Some("b")
            )
            .unwrap(),
            "projects/a/subscriptions/sub"
        );
        for bad in [
            "",
            "a/b",
            "projects/p/topics",
            "projects/p/topics/tpc/x",
            "projects/p/subscriptions/tpc",
            "t x",
        ] {
            assert!(
                resolve_resource("topics", "topic", bad, Some("p")).is_err(),
                "{bad:?} should be rejected"
            );
        }
        assert!(resolve_resource("topics", "topic", "tpc", None).is_err());
        assert!(resolve_resource("topics", "topic", "tpc", Some("")).is_err());
    }

    #[test]
    fn resolve_resource_rejects_url_injection() {
        // Short topic / subscription names.
        for bad in [
            "t?x=1",
            "t#",
            "t#frag",
            "t%2F..",
            "t%3Fx",
            "..",
            ".",
            ".t",
            "t:publish",
            "t\\x",
            "t\tx",
            "t\nx",
            "t\u{7f}",
            "t x",
            "1topic",
            "-t",
            "goog-t",
            "GOOGt",
            "t&x",
            "t;x",
            "t@x",
            "t=x",
            "t\"x",
            "t\u{e9}",
        ] {
            for (kind, field) in [("topics", "topic"), ("subscriptions", "subscription")] {
                assert!(
                    resolve_resource(kind, field, bad, Some("p")).is_err(),
                    "short {kind} {bad:?} should be rejected"
                );
            }
        }
        // Full paths with a bad id or project segment.
        for bad in [
            "projects/p/topics/tpc?x=1",
            "projects/p/topics/tpc#",
            "projects/p/topics/tpc%2F..",
            "projects/../topics/tpc",
            "projects/./topics/tpc",
            "projects/p?x/topics/tpc",
            "projects/p#/topics/tpc",
            "projects/p%2F/topics/tpc",
            "projects/P/topics/tpc",
            "projects/p q/topics/tpc",
            "projects/p/topics/..",
            "projects/p/topics/.",
        ] {
            assert!(
                resolve_resource("topics", "topic", bad, None).is_err(),
                "full path {bad:?} should be rejected"
            );
        }
        // Bad `project` with a short name.
        for bad in [
            "..", ".", "p?x", "p#", "p%2F", "p/q", "P", "p q", "p\\q", "-p", ":p", "p\u{0}",
        ] {
            let e = resolve_resource("topics", "topic", "tpc", Some(bad))
                .unwrap_err()
                .to_string();
            assert!(e.contains("'project'"), "{bad:?}: {e}");
        }
        // Over-long id.
        let long = format!("t{}", "a".repeat(RESOURCE_ID_MAX_LEN));
        assert!(resolve_resource("topics", "topic", &long, Some("p")).is_err());
    }

    #[test]
    fn resolve_resource_accepts_documented_charset() {
        for ok in ["tpc", "orders", "A-b_c.d~e+f", "sub_0123abc", "Topic.v2"] {
            assert_eq!(
                resolve_resource("topics", "topic", ok, Some("my-proj")).unwrap(),
                format!("projects/my-proj/topics/{ok}")
            );
        }
        let max = format!("t{}", "a".repeat(RESOURCE_ID_MAX_LEN - 1));
        assert!(resolve_resource("topics", "topic", &max, Some("p")).is_ok());
        // Domain-scoped and numeric projects.
        assert_eq!(
            resolve_resource(
                "topics",
                "topic",
                "projects/example.com:proj/topics/tpc",
                None
            )
            .unwrap(),
            "projects/example.com:proj/topics/tpc"
        );
        assert_eq!(
            resolve_resource("subscriptions", "subscription", "sub", Some("123456789")).unwrap(),
            "projects/123456789/subscriptions/sub"
        );
    }

    #[test]
    fn error_detail_fails_closed() {
        // `message` / `details` are never kept, even when they hold secrets.
        let body = serde_json::json!({ "error": {
            "code": 404, "status": "NOT_FOUND",
            "message": "client_secret=s3cret Bearer=tok-x https://h/v1/x -----BEGIN PRIVATE KEY-----",
            "details": [{ "k": "s3cret" }],
        } })
        .to_string();
        assert_eq!(error_detail(body.as_bytes()), "NOT_FOUND");
        // A hostile `status` / `code` is not echoed.
        let body = r#"{"error":{"status":"x?sig=s3cret","code":"s3cret","message":"m"}}"#;
        assert_eq!(error_detail(body.as_bytes()), "<unrecognized error status>");
        let body = r#"{"error":{"status":"DENIED","code":123456}}"#;
        assert_eq!(error_detail(body.as_bytes()), "<unrecognized error status>");
        // An uppercase, token-shaped status (e.g. an echoed bearer token) is
        // not a canonical google.rpc.Code name, so it is dropped; an
        // out-of-range code is dropped too.
        let body = r#"{"error":{"status":"TOKENSECRET","code":403}}"#;
        assert_eq!(error_detail(body.as_bytes()), "<unrecognized error status>");
        let body = r#"{"error":{"status":"YA29_TOKEN_SECRET","code":7}}"#;
        assert_eq!(error_detail(body.as_bytes()), "code 7");
        let body = r#"{"error":{"status":"PERMISSION_DENIED","code":7}}"#;
        assert_eq!(error_detail(body.as_bytes()), "PERMISSION_DENIED (code 7)");
        assert_eq!(
            error_detail(b"token=s3cret"),
            "<non-JSON error body, 12 bytes>"
        );
        assert_eq!(
            error_detail(br#"{"error":"s3cret"}"#),
            "<non-JSON error body, 18 bytes>"
        );
    }

    #[tokio::test]
    async fn oversized_error_body_is_bounded_and_length_only() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let body = format!(
            r#"{{"error":{{"status":"NOT_FOUND","message":"{}s3cret"}}}}"#,
            "m".repeat(2 * ERROR_BODY_MAX_BYTES)
        );
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(404).set_body_string(body))
            .mount(&server)
            .await;
        let c = PubSubClient::new(Some(server.uri()), None).unwrap();
        let e = c
            .publish(
                "projects/p/topics/tpc",
                &[serde_json::json!({ "data": "eA==" })],
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("error body over 65536 bytes"), "{e}");
        assert!(!e.contains("s3cret") && !e.contains("mmm"), "{e}");
    }

    #[tokio::test]
    async fn publish_hint_only_on_ambiguous_http_statuses() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        for (status, hinted) in [
            (503, true),
            (500, true),
            (504, true),
            (408, true),
            (499, true),
            (403, false),
            (400, false),
            (429, false),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status))
                .mount(&server)
                .await;
            let c = PubSubClient::new(Some(server.uri()), None).unwrap();
            let e = c
                .publish(
                    "projects/p/topics/tpc",
                    &[serde_json::json!({ "data": "eA==" })],
                    None,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(e.contains(&format!("HTTP {status}")), "{e}");
            assert_eq!(e.contains("may still have been published"), hinted, "{e}");
            // Never on non-publish verbs.
            let e = c
                .modify_ack_deadline("projects/p/subscriptions/sub", &["abc".into()], 10, None)
                .await
                .unwrap_err()
                .to_string();
            assert!(!e.contains("may still have been published"), "{e}");
        }
    }

    #[tokio::test]
    async fn post_timeout_covers_whole_call() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "messageIds": ["1"] }))
                    .set_delay(Duration::from_secs(5)),
            )
            .mount(&server)
            .await;
        let c = PubSubClient::new(Some(server.uri()), None).unwrap();
        let start = Instant::now();
        let e = c
            .publish(
                "projects/p/topics/tpc",
                &[serde_json::json!({ "data": "eA==" })],
                Some(Duration::from_millis(200)),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(start.elapsed() < Duration::from_secs(3), "{e}");
        assert!(e.contains("publish"), "{e}");
    }

    #[tokio::test]
    async fn ack_requests_over_512kb_rejected_before_io() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;
        let c = PubSubClient::new(Some(server.uri()), None).unwrap();
        // {"ackDeadlineSeconds":10,"ackIds":["<id>"]}: size one id to the limit.
        let overhead = r#"{"ackDeadlineSeconds":10,"ackIds":[""]}"#.len();
        let fits = vec!["a".repeat(ACK_REQUEST_MAX_BYTES - overhead)];
        c.modify_ack_deadline("projects/p/subscriptions/sub", &fits, 10, None)
            .await
            .unwrap();
        let over = vec!["a".repeat(ACK_REQUEST_MAX_BYTES - overhead + 1)];
        let e = c
            .modify_ack_deadline("projects/p/subscriptions/sub", &over, 10, None)
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::Configuration(_)), "{e}");
        assert!(e.to_string().contains("modifyAckDeadline"), "{e}");
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        // The shared helper also guards acknowledge (whose body has no
        // `ackDeadlineSeconds`, so use a clearly oversized id).
        let over = vec!["a".repeat(ACK_REQUEST_MAX_BYTES)];
        let ack = serde_json::json!({ "ackIds": over });
        assert!(check_ack_request_size("acknowledge", &ack).is_err());
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some(server.uri()),
            None,
        )
        .unwrap();
        assert!(src.ack(&over, AckDisposition::Ack).await.is_err());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[test]
    fn emulator_mode_wins_over_token() {
        let c = PubSubClient::new(Some("localhost:8085".into()), Some("tok".into())).unwrap();
        assert!(matches!(c.auth, PubSubAuth::Emulator));
        let c =
            PubSubClient::new(Some("http://10.0.0.1:8085/".into()), Some("tok".into())).unwrap();
        assert!(matches!(c.auth, PubSubAuth::Emulator));
        assert_eq!(c.endpoint, "http://10.0.0.1:8085");
        assert!(matches!(
            select_auth(true, Some("t".into()), "h.example.com"),
            Ok(PubSubAuth::Emulator)
        ));
        assert!(matches!(
            select_auth(false, Some("t".into()), "h.example.com"),
            Ok(PubSubAuth::Token(_))
        ));
    }

    #[tokio::test]
    async fn bearer_header_selection_and_request_builder() {
        // Emulator: no header even with a token.
        let emu = PubSubClient::new(Some("localhost:8085".into()), Some("tok".into())).unwrap();
        assert_eq!(emu.bearer().await.unwrap(), None);
        // Non-emulator (https) with a token: `Bearer <token>`.
        let real = PubSubClient::new(
            Some("https://pubsub.example.com".into()),
            Some("tok".into()),
        )
        .unwrap();
        let bearer = real.bearer().await.unwrap();
        assert_eq!(bearer.as_deref(), Some("Bearer tok"));
        let req = real
            .request(
                &real.url("projects/p/topics/tpc", "publish"),
                &serde_json::json!({}),
                None,
                bearer.as_deref(),
            )
            .build()
            .unwrap();
        assert_eq!(
            req.url().as_str(),
            "https://pubsub.example.com/v1/projects/p/topics/tpc:publish"
        );
        assert_eq!(req.headers().get("authorization").unwrap(), "Bearer tok");
        let req = emu
            .request(
                "http://localhost:8085/v1/x:pull",
                &serde_json::json!({}),
                None,
                None,
            )
            .build()
            .unwrap();
        assert!(req.headers().get("authorization").is_none());
    }

    #[test]
    fn endpoint_scheme_must_be_http_or_https() {
        for bad in [
            "ftp://api-secret.example/base",
            "file:///etc/secret",
            "gopher://h-secret:70",
            // Malformed scheme prefixes are schemes, never a host named
            // `https` / `http` / `ftp`.
            "https:/host-secret",
            "http:/host-secret",
            "ftp:/host-secret",
            "http:host-secret",
            "HTTPS:host-secret:443",
            "https:443",
            "HTTP:8085/x",
            "https:",
        ] {
            let e = PubSubClient::new(Some(bad.into()), Some("tok".into()))
                .err()
                .unwrap_or_else(|| panic!("{bad:?} accepted"))
                .to_string();
            assert!(e.contains("'endpoint' is invalid"), "{e}");
            assert!(!e.contains("secret"), "{e}");
        }
        // Mixed-case http(s) schemes are normalized, not read as a host.
        let c =
            PubSubClient::new(Some("HTTPS://api.example.com/".into()), Some("tok".into())).unwrap();
        assert_eq!(c.endpoint, "https://api.example.com");
        assert!(matches!(c.auth, PubSubAuth::Token(_)));
        let c =
            PubSubClient::new(Some("HtTp://localhost:8085".into()), Some("tok".into())).unwrap();
        assert_eq!(c.endpoint, "http://localhost:8085");
        assert!(matches!(c.auth, PubSubAuth::Emulator));
        // A scheme-less host:port is an emulator.
        let c = PubSubClient::new(Some("localhost:8085".into()), Some("tok".into())).unwrap();
        assert_eq!(c.endpoint, "http://localhost:8085");
        assert!(matches!(c.auth, PubSubAuth::Emulator));
        let c = PubSubClient::new(Some("pubsub-emu:8085/base".into()), None).unwrap();
        assert_eq!(c.endpoint, "http://pubsub-emu:8085/base");
        assert!(matches!(c.auth, PubSubAuth::Emulator));
    }

    /// A token provider whose errors carry a token URI and a secret.
    struct FailingProvider;

    #[async_trait::async_trait]
    impl gcp_auth::TokenProvider for FailingProvider {
        async fn token(
            &self,
            _: &[&str],
        ) -> Result<std::sync::Arc<gcp_auth::Token>, gcp_auth::Error> {
            Err(gcp_auth::Error::Other(
                "token request failed",
                "https://u:pw-secret@token-secret.example/token?sig=SECRET body ya29.SECRET".into(),
            ))
        }
        async fn project_id(&self) -> Result<std::sync::Arc<str>, gcp_auth::Error> {
            Err(gcp_auth::Error::Str("no project"))
        }
    }

    #[tokio::test]
    async fn adc_failure_is_category_only() {
        // A provider whose error text carries a token URI and a secret.
        let gcp = GcpAuth::with_provider(std::sync::Arc::new(FailingProvider));
        let c = PubSubClient {
            endpoint: "https://pubsub.googleapis.com".into(),
            auth: PubSubAuth::Adc(gcp),
            client: reqwest::Client::new(),
        };
        let e = c.bearer().await.unwrap_err().to_string();
        assert_eq!(
            e,
            "Execution failed: subscription[pubsub] failed to obtain GCP credentials (ADC)"
        );
    }

    /// An `http://127.0.0.1:<port>` endpoint nothing listens on.
    fn refused_endpoint(path: &str) -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        drop(l);
        format!("http://127.0.0.1:{port}{path}")
    }

    #[tokio::test]
    async fn transport_errors_omit_url_and_connect_errors_have_no_hint() {
        let ep = refused_endpoint("/base-secret");
        let port = ep
            .rsplit(':')
            .next()
            .unwrap()
            .split('/')
            .next()
            .unwrap()
            .to_string();
        let port = port.as_str();
        let c = PubSubClient::new(Some(ep.clone()), None).unwrap();
        let e = c
            .publish(
                "projects/prj/topics/topic-secret",
                &[serde_json::json!({ "data": "eA==" })],
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("publish failed"), "{e}");
        // A refused connection never reached the server.
        assert!(!e.contains("may still have been published"), "{e}");
        for leak in [
            "127.0.0.1",
            port,
            "base-secret",
            "topic-secret",
            "prj",
            "http",
        ] {
            assert!(!e.contains(leak), "{leak} in {e}");
        }
        // Non-publish transport errors: no URL, no publish hint.
        let e = c
            .modify_ack_deadline(
                "projects/prj/subscriptions/sub-secret",
                &["a".into()],
                10,
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(!e.contains("may still have been published"), "{e}");
        for leak in ["127.0.0.1", port, "base-secret", "sub-secret", "http"] {
            assert!(!e.contains(leak), "{leak} in {e}");
        }
        // The pull path too.
        let src = PubSubSource::new(
            "projects/prj/subscriptions/sub-secret".into(),
            Some(ep),
            None,
        )
        .unwrap();
        let e = src.poll(&on_success(100)).await.unwrap_err().to_string();
        assert!(e.contains("pull failed"), "{e}");
        for leak in ["127.0.0.1", port, "base-secret", "sub-secret", "http"] {
            assert!(!e.contains(leak), "{leak} in {e}");
        }
    }

    #[tokio::test]
    async fn publish_non_json_2xx_body_keeps_hint() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{\"messageIds\": [s3cret"))
            .mount(&server)
            .await;
        let c = PubSubClient::new(Some(server.uri()), None).unwrap();
        let e = c
            .publish(
                "projects/p/topics/tpc",
                &[serde_json::json!({ "data": "eA==" })],
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("publish decode"), "{e}");
        assert!(e.contains("may still have been published"), "{e}");
        assert!(!e.contains("s3cret"), "{e}");
    }

    /// Codex R8 P1-1: a hostile success response cannot reflect the bearer
    /// token, a URL or a credential-shaped value as a message id.
    #[tokio::test]
    async fn publish_rejects_hostile_message_ids_without_echo() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let long = "9".repeat(MESSAGE_ID_MAX_BYTES + 1);
        for id in [
            "https://user:pw-secret@host/p",
            "user:pw-secret@host",
            "host-secret://x",
            "mailto:secret",
            "ya29.secret",
            "Bearer secret",
            "eyJsecret.x.y",
            "id\nsecret",
            long.as_str(),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({ "messageIds": [id] })),
                )
                .mount(&server)
                .await;
            let c = PubSubClient::new(Some(server.uri()), None).unwrap();
            let e = c
                .publish(
                    "projects/p/topics/tpc",
                    &[serde_json::json!({ "data": "eA==" })],
                    None,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(e.contains("not a plausible message id"), "{e}");
            assert!(e.contains("may still have been published"), "{e}");
            assert!(!e.contains("secret") && !e.contains(&long), "{e}");
        }
        // Opaque, non-numeric ids remain accepted.
        for id in ["123456789", "m1", "abc-DEF_123", "x.y"] {
            assert!(plausible_message_id(id), "{id}");
        }
        // An id containing the bearer token that was sent is refused.
        let resp = serde_json::json!({ "messageIds": ["1", "xx-tok-secret-xx"] });
        assert_eq!(
            reflected_token_index(&resp, Some("Bearer tok-secret")),
            Some(1)
        );
        assert_eq!(reflected_token_index(&resp, Some("Bearer other")), None);
        assert_eq!(reflected_token_index(&resp, None), None);
        assert_eq!(reflected_token_index(&resp, Some("Bearer ")), None);
    }

    /// Codex R8 P2-1: an oversized 2xx publish body is refused with a fixed
    /// error and the ambiguity hint.
    #[tokio::test]
    async fn publish_oversized_2xx_body_is_bounded() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let big = format!(
            "{{\"messageIds\": [\"{}\"]}}",
            "7".repeat(PUBLISH_RESPONSE_MAX_BYTES)
        );
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(big))
            .mount(&server)
            .await;
        let c = PubSubClient::new(Some(server.uri()), None).unwrap();
        let e = c
            .publish(
                "projects/p/topics/tpc",
                &[serde_json::json!({ "data": "eA==" })],
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("response body over"), "{e}");
        assert!(e.contains("may still have been published"), "{e}");
        assert!(e.len() < 300, "{e}");
    }

    #[test]
    fn endpoint_rejects_userinfo_query_fragment_without_echo() {
        for bad in [
            "http://user:pw-secret@localhost:8085",
            "user:pw-secret@localhost:8085",
            "https://pubsub.example.com/?token=tok-secret",
            "http://localhost:8085#tok-secret",
            "http://",
            "http://exa mple",
        ] {
            let e = PubSubClient::new(Some(bad.into()), None)
                .err()
                .unwrap_or_else(|| panic!("{bad:?} accepted"))
                .to_string();
            assert!(e.contains("'endpoint' is invalid"), "{e}");
            assert!(!e.contains("secret"), "{e}");
        }
        for ok in [
            "localhost:8085",
            "http://127.0.0.1:8085",
            "https://h.example.com/base",
        ] {
            assert!(
                PubSubClient::new(Some(ok.into()), Some("tok".into())).is_ok(),
                "{ok}"
            );
        }
    }

    #[test]
    fn validation_errors_do_not_echo_values() {
        let hostile = "https://user:pw-secret@host/p?token=tok-secret";
        for (value, project) in [
            (hostile, Some("p")),
            ("tpc", Some(hostile)),
            ("projects/x?token=tok-secret/topics/tpc", None),
            ("projects/p/topics/tpc?token=tok-secret", None),
        ] {
            let e = resolve_resource("topics", "topic", value, project)
                .unwrap_err()
                .to_string();
            assert!(!e.contains("secret") && !e.contains("user:"), "{e}");
        }
    }

    #[tokio::test]
    async fn publish_rejects_empty_and_oversized_batches_and_id_mismatch() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "messageIds": ["1"] })),
            )
            .mount(&server)
            .await;
        let c = PubSubClient::new(Some(server.uri()), None).unwrap();
        assert!(c.publish("projects/p/topics/tpc", &[], None).await.is_err());
        let big = vec![serde_json::json!({ "data": "eA==" }); PUBLISH_BATCH_MAX + 1];
        assert!(c
            .publish("projects/p/topics/tpc", &big, None)
            .await
            .is_err());
        let two = vec![serde_json::json!({ "data": "eA==" }); 2];
        let e = c
            .publish("projects/p/topics/tpc", &two, None)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("1 message id(s) for 2"), "{e}");
        let ok = c
            .publish("projects/p/topics/tpc", &two[..1], None)
            .await
            .unwrap();
        assert_eq!(ok, vec!["1"]);
        // Out-of-range deadline is rejected before any request.
        assert!(c
            .modify_ack_deadline("projects/p/subscriptions/sub", &["a".into()], 601, None)
            .await
            .is_err());
    }

    #[test]
    fn message_ids_must_be_one_non_empty_string_per_message() {
        let ok = parse_message_ids(&serde_json::json!({ "messageIds": ["a", "b"] }), 2);
        assert_eq!(ok.unwrap(), vec!["a", "b"]);
        let secret = "id-secret";
        for (resp, n, want) in [
            (serde_json::json!({}), 1, "has no messageIds"),
            (
                serde_json::json!({ "messageIds": secret }),
                1,
                "messageIds is string",
            ),
            (
                serde_json::json!({ "messageIds": [secret] }),
                2,
                "1 message id(s) for 2",
            ),
            (
                serde_json::json!({ "messageIds": [secret, "x"] }),
                1,
                "2 message id(s) for 1",
            ),
            (
                serde_json::json!({ "messageIds": [null, secret] }),
                1,
                "2 message id(s) for 1",
            ),
            (
                serde_json::json!({ "messageIds": [secret, null] }),
                2,
                "messageIds[1] is null",
            ),
            (
                serde_json::json!({ "messageIds": [7, secret] }),
                2,
                "messageIds[0] is number",
            ),
            (
                serde_json::json!({ "messageIds": [secret, ""] }),
                2,
                "messageIds[1] is empty",
            ),
        ] {
            let e = parse_message_ids(&resp, n).unwrap_err().to_string();
            assert!(e.contains(want), "{e}");
            assert!(e.contains("may still have been published"), "{e}");
            assert!(!e.contains("secret"), "{e}");
        }
    }

    /// Mount a pull returning one message after `pull_delay`, and an
    /// acknowledge answering `ack` after `ack_delay`.
    async fn poll_server(
        pull_delay: Duration,
        ack: wiremock::ResponseTemplate,
    ) -> (wiremock::MockServer, PubSubSource) {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let pulled = serde_json::json!({ "receivedMessages": [
            { "ackId": "a1", "message": { "messageId": "1", "data": "eA==" } }
        ]});
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:pull"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(pulled)
                    .set_delay(pull_delay),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:acknowledge"))
            .respond_with(ack)
            .mount(&server)
            .await;
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some(server.uri()),
            None,
        )
        .unwrap();
        (server, src)
    }

    fn on_success(timeout_ms: u64) -> PollOptions {
        PollOptions {
            batch: 1,
            timeout_ms,
            ack: crate::tools::source::AckMode::OnSuccess,
        }
    }

    async fn ack_requests(server: &wiremock::MockServer) -> usize {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path().ends_with(":acknowledge"))
            .count()
    }

    #[tokio::test]
    async fn late_pull_still_acks_within_reserve() {
        use wiremock::ResponseTemplate;
        // The pull gets timeout_ms + 500 = 900 ms and the whole poll 1400 ms.
        // A pull answering at ~timeout_ms + 300 (700 ms) still returns its
        // messages, and the ack keeps >= ACK_RESERVE; a 2xx ack with a
        // non-JSON body counts as success.
        let (server, src) = poll_server(
            Duration::from_millis(700),
            ResponseTemplate::new(200)
                .set_body_string("not json")
                .set_delay(Duration::from_millis(300)),
        )
        .await;
        let start = Instant::now();
        let out = src.poll(&on_success(400)).await.unwrap();
        let took = start.elapsed();
        assert!(out.acked, "{:?}", out.ack_error);
        assert!(out.ack_error.is_none());
        assert!(out.ack_ids.is_empty());
        assert_eq!(out.messages.len(), 1);
        assert_eq!(ack_requests(&server).await, 1);
        assert!(took < Duration::from_millis(2500), "{took:?}");
    }

    #[tokio::test]
    async fn zero_timeout_still_gets_a_usable_pull() {
        use wiremock::ResponseTemplate;
        // `timeout_ms: 0` keeps the 500 ms pull buffer.
        let (_server, src) =
            poll_server(Duration::from_millis(150), ResponseTemplate::new(200)).await;
        let out = src.poll(&on_success(0)).await.unwrap();
        assert_eq!(out.messages.len(), 1);
        assert!(out.acked, "{:?}", out.ack_error);
    }

    #[tokio::test]
    async fn pull_side_stops_before_the_ack_reserve() {
        use wiremock::ResponseTemplate;
        // A pull slower than timeout_ms + 500 is cut there (an empty drain),
        // never eating into the ack's reserve.
        let (_server, src) =
            poll_server(Duration::from_millis(2000), ResponseTemplate::new(200)).await;
        let start = Instant::now();
        let out = src.poll(&on_success(100)).await.unwrap();
        let took = start.elapsed();
        assert!(out.messages.is_empty());
        assert!(took < Duration::from_millis(1100), "{took:?}");
    }

    /// ⭐ noetl/tools#57. Against real Pub/Sub a short `timeout_ms` (the
    /// worker passes its runtime value straight through `PollOptions::new`)
    /// is floored, so a pull answering after 3 s — past the old 2.5 s window
    /// for `timeout_ms: 2000`, inside the floored 5.5 s one — still returns
    /// and acks its messages instead of silently dropping them.
    #[tokio::test]
    async fn real_pubsub_floors_a_short_timeout() {
        use wiremock::ResponseTemplate;
        let (server, _emulator_src) =
            poll_server(Duration::from_millis(3000), ResponseTemplate::new(200)).await;
        // Token auth over the wiremock's plain http: the client is in real
        // (non-emulator) mode, which is what the floor keys on.
        let src = token_source(server.uri());
        assert!(!src.http.is_emulator());
        let start = Instant::now();
        let out = src.poll(&on_success(2000)).await.unwrap();
        let took = start.elapsed();
        assert_eq!(out.messages.len(), 1, "floored pull must deliver");
        assert!(out.acked, "{:?}", out.ack_error);
        assert_eq!(ack_requests(&server).await, 1);
        // Whole-poll bound with the floor: 5000 + 500 pull + 500 ack reserve.
        assert!(took < Duration::from_millis(6000), "{took:?}");
    }

    /// The floor warning is logged once per source, not on every poll, and
    /// only when the floor actually raises the caller's value.
    #[test]
    fn floor_warning_is_set_once_per_source() {
        // Real Pub/Sub: the first raised value sets the flag; later polls
        // keep the floor without re-arming it.
        let src = token_source("http://127.0.0.1:9".into());
        assert!(!src.floor_warned.load(Ordering::Relaxed));
        assert_eq!(src.effective_timeout_ms(5_000), 5_000);
        assert!(
            !src.floor_warned.load(Ordering::Relaxed),
            "a value at the floor is not raised and must not warn"
        );
        assert_eq!(src.effective_timeout_ms(2_000), 5_000);
        assert!(src.floor_warned.load(Ordering::Relaxed));
        assert_eq!(src.effective_timeout_ms(0), 5_000);
        assert!(src.floor_warned.load(Ordering::Relaxed));

        // Emulator: the value is honoured and nothing is flagged.
        let emu = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some("localhost:8085".into()),
            None,
        )
        .unwrap();
        assert_eq!(emu.effective_timeout_ms(0), 0);
        assert_eq!(emu.effective_timeout_ms(2_000), 2_000);
        assert!(!emu.floor_warned.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn failed_ack_keeps_messages_and_ack_ids() {
        use wiremock::ResponseTemplate;
        // Timed-out ack: overall poll bound still holds.
        let (_server, src) = poll_server(
            Duration::from_millis(50),
            ResponseTemplate::new(200).set_delay(Duration::from_secs(5)),
        )
        .await;
        let start = Instant::now();
        let out = src.poll(&on_success(100)).await.unwrap();
        let took = start.elapsed();
        assert!(!out.acked);
        assert_eq!(out.messages.len(), 1);
        assert_eq!(out.ack_ids, vec!["a1"]);
        let e = out.ack_error.unwrap();
        assert!(e.contains("acknowledge timed out"), "{e}");
        assert!(took < Duration::from_millis(2000), "{took:?}");

        // HTTP error ack: redacted, batch still returned.
        let body =
            r#"{"error":{"code":403,"status":"PERMISSION_DENIED","message":"token=s3cret"}}"#;
        let (_server, src) = poll_server(
            Duration::from_millis(0),
            ResponseTemplate::new(403).set_body_string(body),
        )
        .await;
        let out = src.poll(&on_success(100)).await.unwrap();
        assert!(!out.acked);
        assert_eq!(out.messages.len(), 1);
        assert_eq!(out.ack_ids, vec!["a1"]);
        let e = out.ack_error.unwrap();
        assert!(e.contains("PERMISSION_DENIED"), "{e}");
        assert!(!e.contains("s3cret"), "{e}");

        // Manual mode: no ack attempted, no ack_error.
        let out = src
            .poll(&PollOptions {
                batch: 1,
                timeout_ms: 100,
                ack: crate::tools::source::AckMode::Manual,
            })
            .await
            .unwrap();
        assert_eq!(out.ack_ids, vec!["a1"]);
        assert!(out.ack_error.is_none());
    }

    #[tokio::test]
    async fn nack_delay_bounds_checked_before_io() {
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some(server.uri()),
            None,
        )
        .unwrap();
        let ids = vec!["a1".to_string()];
        // Sub-second delays floor to whole seconds (999 ms -> 0 = now).
        for (ms, secs) in [
            (None, 0),
            (Some(0), 0),
            (Some(999), 0),
            (Some(1999), 1),
            (Some(NACK_DELAY_MAX_MS), 600),
        ] {
            server.reset().await;
            Mock::given(method("POST"))
                .and(path("/v1/projects/p/subscriptions/sub:modifyAckDeadline"))
                .and(body_json(
                    serde_json::json!({ "ackIds": ["a1"], "ackDeadlineSeconds": secs }),
                ))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;
            let r = src
                .ack(&ids, AckDisposition::Nack { delay_ms: ms })
                .await
                .unwrap_or_else(|e| panic!("{ms:?}: {e}"));
            assert_eq!(r.disposed, 1);
            server.verify().await;
        }
        server.reset().await;
        for ms in [NACK_DELAY_MAX_MS + 1, u64::MAX] {
            let e = src
                .ack(&ids, AckDisposition::Nack { delay_ms: Some(ms) })
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::Configuration(_)), "{e}");
            assert!(e.to_string().contains("nack_delay_ms"), "{e}");
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[test]
    fn resource_ids_need_three_to_255_chars() {
        for bad in ["t", "ab", "projects/p/topics/ab"] {
            let e = resolve_resource("topics", "topic", bad, Some("p"))
                .unwrap_err()
                .to_string();
            assert!(e.contains("3 to 255"), "{e}");
        }
        assert!(resolve_resource("subscriptions", "subscription", "su", Some("p")).is_err());
        assert!(resolve_resource("topics", "topic", "abc", Some("p")).is_ok());
    }

    /// Codex R9 P1-1: publish failures whose outcome is unknown are
    /// non-retryable `AmbiguousSideEffect`s (keeping the hint); failures known
    /// to happen before transmission keep their retryable class.
    #[tokio::test]
    async fn ambiguous_publish_errors_are_not_retryable() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let msgs = [serde_json::json!({ "data": "eA==" })];
        let ambiguous = [
            ResponseTemplate::new(503),
            ResponseTemplate::new(408),
            ResponseTemplate::new(499),
            ResponseTemplate::new(200).set_body_string("{not json"),
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "messageIds": [] })),
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "messageIds": ["https://h/x"] })),
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "messageIds": ["1"] }))
                .set_delay(Duration::from_millis(1500)),
        ];
        for resp in ambiguous {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(resp)
                .mount(&server)
                .await;
            let c = PubSubClient::new(Some(server.uri()), None).unwrap();
            let e = c
                .publish(
                    "projects/p/topics/tpc",
                    &msgs,
                    Some(Duration::from_millis(300)),
                )
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::AmbiguousSideEffect(_)), "{e}");
            assert!(!e.is_retryable(), "{e}");
            let text = e.to_string();
            assert!(text.starts_with("Execution failed: "), "{text}");
            assert!(text.contains("may still have been published"), "{text}");
        }
        // Definitive rejections stay ExecutionFailed.
        for status in [400u16, 403, 404, 429] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status))
                .mount(&server)
                .await;
            let c = PubSubClient::new(Some(server.uri()), None).unwrap();
            let e = c
                .publish("projects/p/topics/tpc", &msgs, None)
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::ExecutionFailed(_)), "{e}");
        }
        // A connect error never reached the server: still retryable.
        let c = PubSubClient::new(Some(refused_endpoint("")), None).unwrap();
        let e = c
            .publish("projects/p/topics/tpc", &msgs, None)
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::ExecutionFailed(_)), "{e}");
        assert!(e.is_retryable(), "{e}");
        // Non-publish timeouts are unaffected.
        assert!(matches!(
            timeout_error("acknowledge", Duration::from_millis(5)),
            ToolError::ExecutionFailed(_)
        ));
    }

    /// A source whose client sends `Bearer tok-secret` to `endpoint`.
    fn token_source(endpoint: String) -> PubSubSource {
        PubSubSource {
            subscription: "projects/p/subscriptions/sub".into(),
            http: PubSubClient {
                endpoint,
                auth: PubSubAuth::Token("tok-secret".into()),
                client: reqwest::Client::new(),
            },
            floor_warned: AtomicBool::new(false),
        }
    }

    async fn pull_one(
        ack_id: &str,
        message_id: &str,
    ) -> (wiremock::MockServer, Result<PollOutcome, ToolError>) {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "receivedMessages": [
                    { "ackId": ack_id, "message": { "messageId": message_id, "data": "eA==" } }
                ]
            })))
            .mount(&server)
            .await;
        let out = token_source(server.uri()).poll(&on_success(200)).await;
        (server, out)
    }

    /// Codex R9 P1-2: hostile pull ids fail closed, unechoed and unacked.
    #[tokio::test]
    async fn poll_rejects_hostile_ids_without_echo() {
        let long = "A".repeat(ACK_ID_MAX_BYTES + 1);
        for (ack, mid, what) in [
            ("xx-tok-secret-xx", "1", "ackId"),
            ("https://u:pw@evil.example/x?sig=SECRETQ", "1", "ackId"),
            ("ab cd", "1", "ackId"),
            (long.as_str(), "1", "ackId"),
            ("a1", "tok-secret", "messageId"),
            ("a1", "https://evil.example/SECRETQ", "messageId"),
            ("a1", "mailto:SECRETQ", "messageId"),
        ] {
            let (server, out) = pull_one(ack, mid).await;
            let Err(e) = out else {
                panic!("hostile {what} accepted")
            };
            let e = e.to_string();
            assert!(e.contains(&format!("implausible {}", what)), "{e}");
            assert!(
                !e.contains("tok-secret") && !e.contains("SECRETQ") && !e.contains("AAAA"),
                "{e}"
            );
            assert_eq!(ack_requests(&server).await, 0);
        }
    }

    #[tokio::test]
    async fn poll_accepts_realistic_ids() {
        let b64 = format!("{}-_+/=", "RVNEUwYgVJxhZXN0LXBy".repeat(10));
        for (ack, mid) in [
            (b64.as_str(), "1234567890123456"),
            ("projects/p/subscriptions/sub:1", "7"),
        ] {
            let (server, out) = pull_one(ack, mid).await;
            let out = out.unwrap();
            assert!(out.acked, "{:?}", out.ack_error);
            assert_eq!(out.messages[0].id, mid);
            assert_eq!(out.messages[0].ack_id.as_deref(), Some(ack));
            assert_eq!(out.messages[0].metadata["messageId"], mid);
            assert_eq!(ack_requests(&server).await, 1);
        }
    }

    // -----------------------------------------------------------------
    // Persistent source REST transport (noetl/tools#143)
    // -----------------------------------------------------------------

    /// A client sending `Bearer tok-secret` to `endpoint` (real, non-emulator mode).
    fn token_client(endpoint: String) -> Arc<PubSubClient> {
        Arc::new(PubSubClient {
            endpoint,
            auth: PubSubAuth::Token("tok-secret".into()),
            client: reqwest::Client::new(),
        })
    }

    /// A free byte allowance far above every test body.
    const TEST_FREE_BYTES: u64 = 64 * 1024 * 1024;

    fn rest(client: Arc<PubSubClient>) -> RestLongPull {
        RestLongPull::new(client, "projects/p/subscriptions/sub".into())
    }

    fn two_messages() -> serde_json::Value {
        serde_json::json!({ "receivedMessages": [
            { "ackId": "a1", "deliveryAttempt": 2, "message": {
                "messageId": "11", "data": "eyJrIjoxfQ==", "publishTime": "2026-12-17T00:00:00Z",
                "attributes": { "X-Trace": "t1" } } },
            { "ackId": "a2", "message": { "messageId": "12", "data": "aGVsbG8=" } }
        ]})
    }

    /// The long-pull sends exactly `{"maxMessages": max}` — no
    /// `returnImmediately` — and normalizes messages exactly like the
    /// bounded drain (shared `normalize_received`).
    #[tokio::test]
    async fn long_pull_body_and_shape_match_the_bounded_drain() {
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:pull"))
            .and(body_json(serde_json::json!({ "maxMessages": 7 })))
            .respond_with(ResponseTemplate::new(200).set_body_json(two_messages()))
            .expect(1)
            .mount(&server)
            .await;
        let client = Arc::new(PubSubClient::new(Some(server.uri()), None).unwrap());
        let got = rest(client)
            .pull(7, TEST_FREE_BYTES, Duration::from_secs(10))
            .await
            .unwrap();
        server.verify().await;
        // No Authorization header to an emulator endpoint.
        let req = &server.received_requests().await.unwrap()[0];
        assert!(req.headers.get("authorization").is_none());
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].ack_id, "a1");
        assert_eq!(got[0].message_id, "11");
        assert!(got[0].size_bytes > 0);
        assert_eq!(got[0].message.data, serde_json::json!({ "k": 1 }));
        assert_eq!(got[0].message.headers["x-trace"], "t1");
        assert_eq!(got[0].message.metadata["deliveryAttempt"], 2);
        assert_eq!(got[1].message.data, serde_json::json!("hello"));

        // Same body through the bounded drain: identical messages.
        let server2 = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:pull"))
            .respond_with(ResponseTemplate::new(200).set_body_json(two_messages()))
            .mount(&server2)
            .await;
        let src = PubSubSource::new(
            "projects/p/subscriptions/sub".into(),
            Some(server2.uri()),
            None,
        )
        .unwrap();
        let out = src
            .poll(&PollOptions {
                batch: 10,
                timeout_ms: 100,
                ack: crate::tools::source::AckMode::Defer,
            })
            .await
            .unwrap();
        let bounded: Vec<PolledMessage> = out.messages;
        let persistent: Vec<PolledMessage> = got.into_iter().map(|r| r.message).collect();
        assert_eq!(bounded, persistent);
        assert_eq!(out.ack_ids, vec!["a1", "a2"]);
    }

    #[tokio::test]
    async fn ack_and_modack_bodies() {
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:acknowledge"))
            .and(body_json(serde_json::json!({ "ackIds": ["a1", "a2"] })))
            .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:modifyAckDeadline"))
            .and(body_json(
                serde_json::json!({ "ackIds": ["a1"], "ackDeadlineSeconds": 60 }),
            ))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let t = rest(Arc::new(
            PubSubClient::new(Some(server.uri()), None).unwrap(),
        ));
        let ids = vec!["a1".to_string(), "a2".to_string()];
        t.acknowledge(&ids, Duration::from_secs(5)).await.unwrap();
        t.modify_ack_deadline(&ids[..1], 60, Duration::from_secs(5))
            .await
            .unwrap();
        // Empty is a no-op; an out-of-range deadline is rejected before I/O.
        t.acknowledge(&[], Duration::from_secs(5)).await.unwrap();
        let e = t
            .modify_ack_deadline(&ids, 601, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Permanent);
        server.verify().await;
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    /// Chunks keep every id, in order, and each encoded request body stays
    /// within Pub/Sub's 512 KB limit.
    #[test]
    fn ack_ids_are_chunked_under_512kb() {
        let ids: Vec<String> = (0..400)
            .map(|i| format!("{i:04}{}", "A".repeat(ACK_ID_MAX_BYTES - 4)))
            .collect();
        let t = rest(Arc::new(
            PubSubClient::new(Some("http://localhost:8085".into()), None).unwrap(),
        ));
        let chunks = t.chunk_ack_ids(&ids);
        assert!(chunks.len() >= 3, "{}", chunks.len());
        let flat: Vec<String> = chunks.iter().flatten().cloned().collect();
        assert_eq!(flat, ids);
        for c in &chunks {
            let body = serde_json::json!({ "ackIds": c, "ackDeadlineSeconds": 600 });
            check_ack_request_size("modifyAckDeadline", &body).unwrap();
        }
        // Small sets stay in one chunk; empty input gives no chunk.
        assert_eq!(t.chunk_ack_ids(&ids[..3]).len(), 1);
        assert!(t.chunk_ack_ids(&[]).is_empty());
        // An oversized single id gets its own chunk (rejected before I/O later).
        let huge = vec!["x".repeat(ACK_REQUEST_MAX_BYTES + 1), "y".into()];
        assert_eq!(chunk_ack_ids_by_size(&huge, ACK_REQUEST_MAX_BYTES).len(), 2);
    }

    #[test]
    fn status_classes() {
        for code in [400u16, 403, 404, 405, 412] {
            assert_eq!(
                classify_status(code, true),
                (ErrorClass::Permanent, false),
                "{code}"
            );
        }
        assert_eq!(classify_status(401, false), (ErrorClass::Permanent, false));
        assert_eq!(classify_status(401, true), (ErrorClass::Permanent, true));
        for code in [408u16, 409, 429, 499, 500, 502, 503, 504, 302] {
            assert_eq!(
                classify_status(code, true),
                (ErrorClass::Transient, false),
                "{code}"
            );
        }
    }

    /// Status → class over the wire, and redaction: a hostile error body,
    /// the bearer token and the endpoint URL never reach the error text.
    #[tokio::test]
    async fn rest_errors_are_classified_and_redacted() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let hostile = r#"{"error":{"code":7,"status":"PERMISSION_DENIED","message":"tok-secret at https://evil.example/SECRETQ","details":[{"x":"SECRETQ"}]}}"#;
        for (status, class) in [
            (400u16, ErrorClass::Permanent),
            (401, ErrorClass::Permanent),
            (403, ErrorClass::Permanent),
            (404, ErrorClass::Permanent),
            (408, ErrorClass::Transient),
            (429, ErrorClass::Transient),
            (500, ErrorClass::Transient),
            (503, ErrorClass::Transient),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_string(hostile))
                .mount(&server)
                .await;
            let t = rest(token_client(server.uri()));
            let pulled = t
                .pull(10, TEST_FREE_BYTES, Duration::from_secs(5))
                .await
                .unwrap_err();
            let acked = t
                .acknowledge(&["a1".into()], Duration::from_secs(5))
                .await
                .unwrap_err();
            let modacked = t
                .modify_ack_deadline(&["a1".into()], 0, Duration::from_secs(5))
                .await
                .unwrap_err();
            for e in [&pulled, &acked, &modacked] {
                assert_eq!(e.class, class, "{status}: {e:?}");
                assert!(!e.auth_rejected, "literal token: 401 is not refreshable");
                let m = &e.message;
                assert!(m.contains(&format!("HTTP {status}")), "{m}");
                for leak in [
                    "tok-secret",
                    "SECRETQ",
                    "evil.example",
                    "127.0.0.1",
                    "Bearer",
                ] {
                    assert!(!m.contains(leak), "{status} leaked {leak}: {m}");
                }
                assert!(!m.contains(&server.uri()), "{m}");
            }
            assert!(pulled.message.starts_with("subscription[pubsub] pull HTTP"));
        }
    }

    #[tokio::test]
    async fn rest_timeouts_and_connect_errors_are_classified() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(two_messages())
                    .set_delay(Duration::from_secs(3)),
            )
            .mount(&server)
            .await;
        let t = rest(token_client(server.uri()));
        let start = Instant::now();
        let e = t
            .pull(10, TEST_FREE_BYTES, Duration::from_millis(300))
            .await
            .unwrap_err();
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(e.class, ErrorClass::Timeout, "{e:?}");
        let e = t
            .acknowledge(&["a1".into()], Duration::from_millis(300))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Timeout, "{e:?}");
        assert!(!e.message.contains("127.0.0.1"), "{}", e.message);

        let refused = rest(token_client(refused_endpoint("")));
        let e = refused
            .pull(10, TEST_FREE_BYTES, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Transient, "{e:?}");
        assert!(!e.message.contains("127.0.0.1") && !e.message.contains("tok-secret"));
        let e = refused
            .acknowledge(&["a1".into()], Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Transient, "{e:?}");
    }

    /// Hostile or incomplete pull bodies fail closed: the whole batch is an
    /// `invalid_response` (transient), no value is echoed, nothing is acked.
    #[tokio::test]
    async fn rest_pull_rejects_hostile_ids_and_missing_ack_ids() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let bodies = [
            serde_json::json!({ "receivedMessages": [
                { "ackId": "xx-tok-secret-xx", "message": { "messageId": "1" } } ]}),
            serde_json::json!({ "receivedMessages": [
                { "ackId": "https://u:pw@evil.example/SECRETQ", "message": { "messageId": "1" } } ]}),
            serde_json::json!({ "receivedMessages": [
                { "ackId": "a1", "message": { "messageId": "https://evil.example/SECRETQ" } } ]}),
            serde_json::json!({ "receivedMessages": [ { "message": { "messageId": "1" } } ]}),
        ];
        for body in bodies {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .mount(&server)
                .await;
            let e = rest(token_client(server.uri()))
                .pull(10, TEST_FREE_BYTES, Duration::from_secs(5))
                .await
                .unwrap_err();
            assert_eq!(e.class, ErrorClass::Transient);
            assert!(e.invalid_response, "{e:?}");
            assert!(
                !e.message.contains("tok-secret") && !e.message.contains("SECRETQ"),
                "{}",
                e.message
            );
            assert_eq!(ack_requests(&server).await, 0);
        }
        // A non-JSON 2xx body is invalid too.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("<html>SECRETQ"))
            .mount(&server)
            .await;
        let e = rest(token_client(server.uri()))
            .pull(10, TEST_FREE_BYTES, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            e.invalid_response && !e.message.contains("SECRETQ"),
            "{e:?}"
        );
        // An empty 2xx object is just an empty pull.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;
        let got = rest(token_client(server.uri()))
            .pull(10, TEST_FREE_BYTES, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(got.is_empty());
    }

    /// Codex review P2-4: a successful pull body that is not an object, has a
    /// non-array `receivedMessages`, or more messages than requested is a
    /// redacted `invalid_response`; nothing is buffered or acked.  An absent
    /// or `null` `receivedMessages` is an empty pull.
    #[tokio::test]
    async fn rest_pull_rejects_malformed_or_oversized_bodies() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let cases: Vec<(serde_json::Value, u32, &str)> = vec![
            // Non-object top level.
            (
                serde_json::json!([{ "ackId": "a1" }]),
                10,
                "not a JSON object",
            ),
            (serde_json::json!("SECRETQ"), 10, "not a JSON object"),
            (serde_json::json!(7), 10, "not a JSON object"),
            // Present, non-array receivedMessages.
            (
                serde_json::json!({ "receivedMessages": "SECRETQ" }),
                10,
                "receivedMessages is not an array",
            ),
            (
                serde_json::json!({ "receivedMessages": { "ackId": "SECRETQ" } }),
                10,
                "receivedMessages is not an array",
            ),
            (
                serde_json::json!({ "receivedMessages": 3 }),
                10,
                "receivedMessages is not an array",
            ),
            // More messages than maxMessages.
            (
                two_messages(),
                1,
                "has 2 messages, more than the 1 requested",
            ),
        ];
        for (body, max, want) in cases {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body.clone()))
                .mount(&server)
                .await;
            let e = rest(token_client(server.uri()))
                .pull(max, TEST_FREE_BYTES, Duration::from_secs(5))
                .await
                .unwrap_err();
            assert_eq!(e.class, ErrorClass::Transient, "{body}: {e:?}");
            assert!(e.invalid_response, "{body}: {e:?}");
            assert!(e.message.contains(want), "{body}: {}", e.message);
            for leak in ["SECRETQ", "tok-secret", "a1", "127.0.0.1"] {
                assert!(
                    !e.message.contains(leak),
                    "{body} leaked {leak}: {}",
                    e.message
                );
            }
            assert_eq!(ack_requests(&server).await, 0);
        }
        // Absent / null receivedMessages: an empty pull.  Exactly `max`
        // messages is fine.
        for (body, max, n) in [
            (serde_json::json!({}), 10, 0),
            (serde_json::json!({ "receivedMessages": null }), 10, 0),
            (serde_json::json!({ "receivedMessages": [] }), 10, 0),
            (two_messages(), 2, 2),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body.clone()))
                .mount(&server)
                .await;
            let got = rest(token_client(server.uri()))
                .pull(max, TEST_FREE_BYTES, Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(got.len(), n, "{body}");
        }
    }

    /// Codex review round 2 P2-5: a successful pull body larger than the
    /// byte limit (free allowance + one-message headroom + framing) is
    /// rejected while streaming, before any JSON parsing, as a redacted
    /// `invalid_response` (`body_too_large`); nothing is buffered or acked.
    #[tokio::test]
    async fn rest_pull_rejects_oversized_200_body_before_parsing() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        // Through the transport: no allowance left, one message requested.
        let limit = pull_body_limit(1, 0);
        assert_eq!(
            limit as u64,
            PULL_ONE_MESSAGE_HEADROOM + PULL_PER_MESSAGE_FRAMING
        );
        let huge = format!(
            r#"{{"receivedMessages":[{{"ackId":"a1-SECRETQ","message":{{"messageId":"1","data":"{}"}}}}]}}"#,
            "A".repeat(limit + 1)
        );
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "application/json")
                    .set_body_string(huge),
            )
            .mount(&server)
            .await;
        let e = rest(token_client(server.uri()))
            .pull(1, 0, Duration::from_secs(30))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Transient, "{e:?}");
        assert!(e.invalid_response && e.body_too_large, "{e:?}");
        assert!(
            e.message
                .contains(&format!("pull response body over {limit} bytes")),
            "{}",
            e.message
        );
        for leak in ["SECRETQ", "a1", "tok-secret", "127.0.0.1", "AAAA"] {
            assert!(!e.message.contains(leak), "leaked {leak}: {}", e.message);
        }
        assert_eq!(ack_requests(&server).await, 0);

        // A small explicit cap: one byte short fails, exactly at it passes.
        let body = serde_json::to_vec(&two_messages()).unwrap();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "application/json")
                    .set_body_bytes(body.clone()),
            )
            .mount(&server)
            .await;
        let client = token_client(server.uri());
        let sub = "projects/p/subscriptions/sub";
        let e = client
            .pull_once(sub, 10, body.len() - 1, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(e.invalid_response && e.body_too_large, "{e:?}");
        let got = client
            .pull_once(sub, 10, body.len(), Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(got.len(), 2);
    }

    /// The pull body limit grows with the free allowance and `max`, and is
    /// capped.
    #[test]
    fn pull_body_limit_tracks_allowance_and_is_capped() {
        let base = PULL_ONE_MESSAGE_HEADROOM as usize;
        let framing = PULL_PER_MESSAGE_FRAMING as usize;
        assert_eq!(pull_body_limit(1, 0), base + framing);
        assert_eq!(pull_body_limit(100, 1000), 1000 + base + 100 * framing);
        assert_eq!(pull_body_limit(1000, u64::MAX) as u64, PULL_BODY_HARD_MAX);
    }

    /// Codex review round 2 P1-1: a timeout or post-send transport failure of
    /// `acknowledge` / `modifyAckDeadline` is `ambiguous` (it may still
    /// apply); an HTTP status answer or a connect failure is definitive.
    #[tokio::test]
    async fn rest_settle_outcomes_are_classified_ambiguous_or_definitive() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let slow = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(3)))
            .mount(&slow)
            .await;
        let e = rest(token_client(slow.uri()))
            .modify_ack_deadline(&["a1".into()], 60, Duration::from_millis(300))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Timeout, "{e:?}");
        assert!(e.ambiguous, "{e:?}");

        // Codex review round 3 P1-1: a retryable status (possibly from a
        // proxy, after the server applied the request) is ambiguous; a
        // status that rejects the request is definitive.
        for (code, class, ambiguous) in [
            (503, ErrorClass::Transient, true),
            (500, ErrorClass::Transient, true),
            (502, ErrorClass::Transient, true),
            (408, ErrorClass::Transient, true),
            (429, ErrorClass::Transient, true),
            (499, ErrorClass::Transient, true),
            (400, ErrorClass::Permanent, false),
            (401, ErrorClass::Permanent, false),
            (403, ErrorClass::Permanent, false),
            (404, ErrorClass::Permanent, false),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(code))
                .mount(&server)
                .await;
            let e = rest(token_client(server.uri()))
                .modify_ack_deadline(&["a1".into()], 60, Duration::from_secs(5))
                .await
                .unwrap_err();
            assert_eq!(e.class, class, "{code}: {e:?}");
            assert_eq!(e.ambiguous, ambiguous, "{code}: {e:?}");
        }

        let e = rest(token_client(refused_endpoint("")))
            .modify_ack_deadline(&["a1".into()], 60, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(!e.ambiguous, "a connect failure sent nothing: {e:?}");
        // Rejected before any I/O.
        let e = rest(token_client(refused_endpoint("")))
            .modify_ack_deadline(&["a1".into()], 601, Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(!e.ambiguous, "{e:?}");
    }

    /// A token provider that never answers.
    struct StalledProvider;

    #[async_trait::async_trait]
    impl gcp_auth::TokenProvider for StalledProvider {
        async fn token(
            &self,
            _: &[&str],
        ) -> Result<std::sync::Arc<gcp_auth::Token>, gcp_auth::Error> {
            std::future::pending().await
        }
        async fn project_id(&self) -> Result<std::sync::Arc<str>, gcp_auth::Error> {
            std::future::pending().await
        }
    }

    /// Codex review round 3 P2-6: running out of time while acquiring
    /// credentials sends nothing, so the timeout is not ambiguous (no
    /// fence, no unconfirmed nack) — for settles and for the pull.
    #[tokio::test]
    async fn credential_timeout_before_sending_is_not_ambiguous() {
        let server = wiremock::MockServer::start().await;
        let client = Arc::new(PubSubClient {
            endpoint: server.uri(),
            auth: PubSubAuth::Adc(GcpAuth::with_provider(std::sync::Arc::new(StalledProvider))),
            client: reqwest::Client::new(),
        });
        let t = rest(client);
        let to = Duration::from_millis(200);
        let e = t
            .modify_ack_deadline(&["a1".into()], 60, to)
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Timeout, "{e:?}");
        assert!(!e.ambiguous, "nothing was sent: {e:?}");
        assert!(e.message.contains("acquiring credentials"), "{e:?}");
        let e = t.acknowledge(&["a1".into()], to).await.unwrap_err();
        assert!(!e.ambiguous, "{e:?}");
        let e = t.pull(1, 1024, to).await.unwrap_err();
        assert_eq!(e.class, ErrorClass::Timeout, "{e:?}");
        assert!(!e.ambiguous, "{e:?}");
        assert!(
            server
                .received_requests()
                .await
                .unwrap_or_default()
                .is_empty(),
            "no request was sent"
        );
    }

    /// A token provider that answers the first `grants` calls, then stalls
    /// every call made while `open` is false (and answers once it is true).
    struct GatedProvider {
        grants: std::sync::Mutex<usize>,
        open: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl gcp_auth::TokenProvider for GatedProvider {
        async fn token(
            &self,
            _: &[&str],
        ) -> Result<std::sync::Arc<gcp_auth::Token>, gcp_auth::Error> {
            use std::sync::atomic::Ordering;
            let granted = {
                let mut g = self.grants.lock().unwrap();
                let some = *g > 0;
                *g = g.saturating_sub(1);
                some
            };
            if !granted && !self.open.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            let token: gcp_auth::Token = serde_json::from_value(
                serde_json::json!({ "access_token": "tok-secret", "expires_in": 3600 }),
            )
            .expect("token");
            Ok(std::sync::Arc::new(token))
        }
        async fn project_id(&self) -> Result<std::sync::Arc<str>, gcp_auth::Error> {
            std::future::pending().await
        }
    }

    /// A transport whose settle requests start late (as under scheduling
    /// delay): its own deadline, measured from when it starts, ends `lag`
    /// after the one `run_verb` was given.  Before round 4, `run_verb`'s
    /// equal-length outer deadline then always won and reported the
    /// credential-stage timeout as ambiguous.
    struct Lagging(RestLongPull, Duration);

    #[async_trait]
    impl PullTransport for Lagging {
        fn source_name(&self) -> &'static str {
            self.0.source_name()
        }
        async fn pull(
            &self,
            max: u32,
            free_bytes: u64,
            timeout: Duration,
        ) -> Result<Vec<Received>, TransportError> {
            self.0.pull(max, free_bytes, timeout).await
        }
        async fn acknowledge(
            &self,
            ids: &[String],
            timeout: Duration,
        ) -> Result<(), TransportError> {
            tokio::time::sleep(self.1).await;
            self.0.acknowledge(ids, timeout).await
        }
        async fn modify_ack_deadline(
            &self,
            ids: &[String],
            secs: u32,
            timeout: Duration,
        ) -> Result<(), TransportError> {
            tokio::time::sleep(self.1).await;
            self.0.modify_ack_deadline(ids, secs, timeout).await
        }
        fn chunk_ack_ids(&self, ids: &[String]) -> Vec<Vec<String>> {
            self.0.chunk_ack_ids(ids)
        }
    }

    /// Codex review round 4 P2-1: through `run_verb` (the driver's request
    /// path, which used to race the transport with a second deadline of the
    /// same length and win), a credential-stage timeout stays non-ambiguous
    /// for every verb.
    #[tokio::test]
    async fn run_verb_keeps_a_credential_timeout_non_ambiguous() {
        use super::super::persistent::driver::{run_verb, Verb};
        let server = wiremock::MockServer::start().await;
        let client = Arc::new(PubSubClient {
            endpoint: server.uri(),
            auth: PubSubAuth::Adc(GcpAuth::with_provider(std::sync::Arc::new(StalledProvider))),
            client: reqwest::Client::new(),
        });
        let t = Lagging(rest(client), Duration::from_millis(50));
        for verb in [Verb::Modack(60), Verb::Modack(0), Verb::Ack] {
            let started = Instant::now();
            let e = run_verb(&t, verb, &["a1".into()], Duration::from_millis(300))
                .await
                .unwrap_err();
            assert_eq!(e.class, ErrorClass::Timeout, "{verb:?}: {e:?}");
            assert!(!e.ambiguous, "{verb:?}: nothing was sent: {e:?}");
            assert!(e.message.contains("acquiring credentials"), "{e:?}");
            assert!(started.elapsed() < Duration::from_millis(900), "{verb:?}");
        }
        assert!(server
            .received_requests()
            .await
            .unwrap_or_default()
            .is_empty());
    }

    /// Codex review round 4 P2-1, end to end through the driver: a stalled
    /// metadata server during the receipt extension and during a user
    /// `nack` with a delay (both positive `modifyAckDeadline`s) times out
    /// before anything is sent, so neither leaves an ambiguity fence: later
    /// nacks of both ids are confirmed, not reported as unconfirmed.
    #[tokio::test]
    async fn driver_credential_timeouts_create_no_ambiguity_fence() {
        use crate::tools::source::persistent::{spawn, PersistentConfig};
        use crate::tools::source::{AckDisposition, AckMode, PollOptions};
        use std::sync::atomic::Ordering;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let sub = "projects/p/subscriptions/sub";
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(ResponseTemplate::new(200).set_body_json(two_messages()))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({}))
                    .set_delay(Duration::from_millis(300)),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:modifyAckDeadline")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        // The first pull gets a token; then the metadata server stalls.
        let provider = std::sync::Arc::new(GatedProvider {
            grants: std::sync::Mutex::new(1),
            open: std::sync::atomic::AtomicBool::new(false),
        });
        let client = Arc::new(PubSubClient {
            endpoint: server.uri(),
            auth: PubSubAuth::Adc(GcpAuth::with_provider(provider.clone())),
            client: reqwest::Client::new(),
        });
        let cfg = PersistentConfig {
            settle_timeout: Duration::from_secs(1),
            ..PersistentConfig::default()
        };
        let src = spawn(Lagging(rest(client), Duration::from_millis(50)), cfg).unwrap();

        // The receipt extension of a1 / a2 times out acquiring credentials.
        tokio::time::sleep(Duration::from_millis(1_400)).await;
        let st = src.stats();
        assert!(st.lease_extension_errors >= 1, "{st:?}");
        let out = src
            .poll(&PollOptions {
                batch: 10,
                timeout_ms: 2_000,
                ack: AckMode::Defer,
            })
            .await
            .unwrap();
        assert_eq!(out.ack_ids, vec!["a1".to_string(), "a2".to_string()]);

        // A user nack with a delay of a2 times out the same way.
        let e = src
            .ack(
                &["a2".into()],
                AckDisposition::Nack {
                    delay_ms: Some(30_000),
                },
            )
            .await;
        assert!(e.is_err(), "{e:?}");

        // Nothing was sent by either: nacks of both are confirmed.
        provider.open.store(true, Ordering::SeqCst);
        for id in ["a1", "a2"] {
            src.ack(&[id.into()], AckDisposition::Nack { delay_ms: None })
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"));
        }
        let st = src.stats();
        assert_eq!((st.fenced_nacks, st.nacked), (0, 2), "{st:?}");
        let modacks: Vec<serde_json::Value> = server
            .received_requests()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|r| r.url.path().ends_with(":modifyAckDeadline"))
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect();
        assert!(
            modacks.iter().all(|b| b["ackDeadlineSeconds"] == 0),
            "only the two nacks were sent: {modacks:?}"
        );
        src.shutdown(
            crate::tools::source::ShutdownMode::NackBuffered,
            Duration::from_secs(2),
        )
        .await;
    }

    /// The bearer token is sent to a real (non-emulator) endpoint on every
    /// persistent-source request.
    #[tokio::test]
    async fn rest_sends_bearer_to_real_endpoint() {
        use wiremock::matchers::{header, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("authorization", "Bearer tok-secret"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(3)
            .mount(&server)
            .await;
        let t = rest(token_client(server.uri()));
        t.pull(1, TEST_FREE_BYTES, Duration::from_secs(5))
            .await
            .unwrap();
        t.acknowledge(&["a".into()], Duration::from_secs(5))
            .await
            .unwrap();
        t.modify_ack_deadline(&["a".into()], 10, Duration::from_secs(5))
            .await
            .unwrap();
        server.verify().await;
    }

    // -----------------------------------------------------------------
    // Codex review round 5 P2-1: connect-stage timeouts (noetl/tools#143)
    // -----------------------------------------------------------------

    /// An `https://` endpoint whose TLS handshake never completes: the
    /// listener lets the kernel finish the TCP handshake (backlog) but
    /// never answers the ClientHello.  Keep the listener alive.
    async fn stalled_tls_endpoint() -> (tokio::net::TcpListener, String) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", l.local_addr().unwrap());
        (l, url)
    }

    /// A stalled connect (TLS never completes) through the persistent
    /// source's staged client ends in reqwest's connect timeout well before
    /// the request deadline and is non-ambiguous: nothing was sent.  A
    /// budget too short to cover the connect stage is refused up front
    /// (non-ambiguous), and a request-builder failure is pre-send too.
    #[tokio::test]
    async fn stalled_connect_and_builder_failures_are_not_ambiguous() {
        use super::super::persistent::driver::{run_verb, Verb};
        let (_listener, url) = stalled_tls_endpoint().await;
        let t = rest(token_client(url.clone())).for_settle_timeout(Duration::from_secs(1));
        for verb in [Verb::Modack(60), Verb::Modack(0), Verb::Ack] {
            let started = Instant::now();
            let e = run_verb(&t, verb, &["a1".into()], Duration::from_secs(1))
                .await
                .unwrap_err();
            let took = started.elapsed();
            assert!(!e.ambiguous, "{verb:?}: nothing was sent: {e:?}");
            assert_eq!(e.class, ErrorClass::Timeout, "{verb:?}: {e:?}");
            assert!(
                took >= Duration::from_millis(450) && took < Duration::from_millis(900),
                "{verb:?}: the connect stage (500 ms) ended first: {took:?}"
            );
            assert!(!e.message.contains("127.0.0.1"), "redacted: {e:?}");
        }

        // Less time left than the connect stage may take: not started.
        let started = Instant::now();
        let e = t
            .modify_ack_deadline(&["a1".into()], 60, Duration::from_millis(550))
            .await
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_millis(100), "{e:?}");
        assert_eq!(e.class, ErrorClass::Timeout, "{e:?}");
        assert!(!e.ambiguous && e.message.contains("not sent"), "{e:?}");

        // An invalid header value fails in the request builder, before
        // anything is sent — with or without the staged client.
        for staged in [false, true] {
            let client = Arc::new(PubSubClient {
                endpoint: url.clone(),
                auth: PubSubAuth::Token("tok\nsecret".into()),
                client: reqwest::Client::new(),
            });
            let t = if staged {
                rest(client).for_settle_timeout(Duration::from_secs(1))
            } else {
                rest(client)
            };
            let e = t
                .modify_ack_deadline(&["a1".into()], 60, Duration::from_secs(1))
                .await
                .unwrap_err();
            assert!(!e.ambiguous, "staged {staged}: {e:?}");
            assert!(!e.message.contains("secret"), "{e:?}");
        }
    }

    /// Pulls from `pull`; settles through `stalled` until `open`, then
    /// through `ok`.
    struct SplitSettles {
        pull: RestLongPull,
        stalled: RestLongPull,
        ok: RestLongPull,
        open: std::sync::atomic::AtomicBool,
    }

    impl SplitSettles {
        fn settle(&self) -> &RestLongPull {
            if self.open.load(std::sync::atomic::Ordering::SeqCst) {
                &self.ok
            } else {
                &self.stalled
            }
        }
    }

    #[async_trait]
    impl PullTransport for Arc<SplitSettles> {
        fn source_name(&self) -> &'static str {
            "pubsub"
        }
        async fn pull(
            &self,
            max: u32,
            free_bytes: u64,
            timeout: Duration,
        ) -> Result<Vec<Received>, TransportError> {
            self.pull.pull(max, free_bytes, timeout).await
        }
        async fn acknowledge(
            &self,
            ids: &[String],
            timeout: Duration,
        ) -> Result<(), TransportError> {
            self.settle().acknowledge(ids, timeout).await
        }
        async fn modify_ack_deadline(
            &self,
            ids: &[String],
            secs: u32,
            timeout: Duration,
        ) -> Result<(), TransportError> {
            self.settle().modify_ack_deadline(ids, secs, timeout).await
        }
        fn chunk_ack_ids(&self, ids: &[String]) -> Vec<Vec<String>> {
            self.ok.chunk_ack_ids(ids)
        }
    }

    /// Codex review round 5 P2-1, end to end through the driver: during a
    /// connection stall (TLS never completes) the receipt extension and a
    /// user `nack` with a delay — both positive `modifyAckDeadline`s — fail
    /// in the connect stage, so neither leaves an ambiguity fence: once
    /// connectivity is back, nacks of both ids are confirmed, not reported
    /// as unconfirmed.
    #[tokio::test]
    async fn driver_connect_stalls_create_no_ambiguity_fence() {
        use crate::tools::source::persistent::{spawn, PersistentConfig};
        use crate::tools::source::{AckDisposition, AckMode, PollOptions};
        use std::sync::atomic::Ordering;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let sub = "projects/p/subscriptions/sub";
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(ResponseTemplate::new(200).set_body_json(two_messages()))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({}))
                    .set_delay(Duration::from_millis(300)),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:modifyAckDeadline")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        let (_listener, stalled_url) = stalled_tls_endpoint().await;
        let settle = Duration::from_secs(1);
        let emulator = || Arc::new(PubSubClient::new(Some(server.uri()), None).unwrap());
        let split = Arc::new(SplitSettles {
            pull: rest(emulator()),
            stalled: rest(token_client(stalled_url)).for_settle_timeout(settle),
            ok: rest(emulator()).for_settle_timeout(settle),
            open: std::sync::atomic::AtomicBool::new(false),
        });
        let cfg = PersistentConfig {
            settle_timeout: settle,
            ..PersistentConfig::default()
        };
        let src = spawn(split.clone(), cfg).unwrap();

        // The receipt extension of a1 / a2 stalls in the connect stage.
        tokio::time::sleep(Duration::from_millis(1_400)).await;
        let st = src.stats();
        assert!(st.lease_extension_errors >= 1, "{st:?}");
        let out = src
            .poll(&PollOptions {
                batch: 10,
                timeout_ms: 2_000,
                ack: AckMode::Defer,
            })
            .await
            .unwrap();
        assert_eq!(out.ack_ids, vec!["a1".to_string(), "a2".to_string()]);

        // A user nack with a delay of a2 fails the same way, reported as
        // not sent rather than "may still apply".
        let started = Instant::now();
        let e = src
            .ack(
                &["a2".into()],
                AckDisposition::Nack {
                    delay_ms: Some(30_000),
                },
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(started.elapsed() < Duration::from_secs(2), "{e}");
        assert!(!e.contains("may still apply"), "{e}");

        // Nothing was sent by either: nacks of both are confirmed.
        split.open.store(true, Ordering::SeqCst);
        for id in ["a1", "a2"] {
            src.ack(&[id.into()], AckDisposition::Nack { delay_ms: None })
                .await
                .unwrap_or_else(|e| panic!("{id}: {e}"));
        }
        let st = src.stats();
        assert_eq!((st.fenced_nacks, st.nacked), (0, 2), "{st:?}");
        src.shutdown(
            crate::tools::source::ShutdownMode::NackBuffered,
            Duration::from_secs(2),
        )
        .await;
    }
}
