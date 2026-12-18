//! `subscription` tool — bounded-drain message subscription poll.
//!
//! Phase 1 of the subscription/listener RFC
//! ([noetl/ai-meta#90](https://github.com/noetl/ai-meta/issues/90)).
//!
//! This is the atomic registry tool that lets a playbook *fetch* a bounded
//! batch from a message source — NATS JetStream, Google Pub/Sub (pull), or
//! Kafka — ack it, and return the batch as the tool result.  It is
//! `js_consume` generalised across backends behind the
//! [`SourceClient`](super::source::SourceClient) abstraction.
//!
//! It is **not** a long-lived listener: every operation is a bounded drain
//! that returns within `timeout_ms` (hard-capped), so it fits the worker
//! slot contract exactly like every other tool.  The continuous runtime,
//! gateway push ingress, spool, and header directives are later RFC phases.
//!
//! ### Playbook config shape
//!
//! ```yaml
//! - step: drain_telemetry
//!   tool:
//!     kind: subscription
//!     source: nats                  # nats | pubsub | kafka
//!     operation: poll               # bounded fetch — returns immediately
//!     auth: "nats_main"             # credential alias (no default connection)
//!     stream: "ORDERS"              # NATS
//!     consumer: "orders-drain"      # NATS durable consumer (must exist)
//!     batch: 100
//!     timeout_ms: 4000
//!     ack: on_success               # on_success | auto | manual | none
//! ```
//!
//! Pub/Sub uses `subscription: "projects/<p>/subscriptions/<s>"` (or a short
//! `<s>` plus `project`, + optional `endpoint` for the emulator); Kafka uses
//! `brokers`, `topic`, `group`.  `source: timer` (`every`, `immediate`,
//! `payload`) emits one message per period; with `noetl subscribe` it is a
//! scheduler (see `source::timer`).
//!
//! ### Operations
//!
//! `poll` (default), `ack` / `nack` / `term` (dispose `ack_ids` from an
//! `ack: defer` poll), and two Pub/Sub-only operations:
//!
//! - `extend` (aliases `modify_ack_deadline`, `lease_extend`) — reset the
//!   lease on deferred `ack_ids` (or a single `ack_id`) to
//!   `ack_deadline_seconds` (`0..=600`) via `subscriptions:modifyAckDeadline`,
//!   so a long-running consumer keeps its messages instead of having them
//!   redelivered.
//! - `publish` — publish one message (`data` / `attributes` / `ordering_key`)
//!   or a batch (`messages`, max 1000) to `topic` via `topics:publish`.
//!   `subscription` is not needed.  `data` strings are sent as UTF-8; other
//!   JSON values as compact JSON; `data_encoding: base64` takes an
//!   already-encoded string (standard or URL-safe alphabet, padded or not),
//!   validates and decodes it, and re-encodes it as standard padded base64.
//!
//! ```yaml
//! - step: emit
//!   tool:
//!     kind: subscription
//!     source: pubsub
//!     operation: publish
//!     project: my-project
//!     topic: orders                 # or projects/my-project/topics/orders
//!     data: { order_id: 42 }
//!     attributes: { kind: order.created }
//!     ordering_key: customer-7
//!
//! - step: keep_lease
//!   tool:
//!     kind: subscription
//!     source: pubsub
//!     operation: extend
//!     subscription: projects/my-project/subscriptions/orders-worker
//!     ack_ids: "{{ drain.ack_ids }}"
//!     ack_deadline_seconds: 120
//! ```
//!
//! Full field and response reference: `docs/subscription-pubsub.md`.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::provenance::{
    ConfigProvenance, PUBLISH_CREDENTIAL_FIELD_ERROR, UNSUPPORTED_VERSION_ERROR,
};
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

use std::sync::Arc;

use super::source::{
    AckDisposition, PersistentConfig, PersistentSource, PollOptions, PollOutcome, SourceClient,
};

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// Playbook-facing configuration for the `subscription` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionConfig {
    /// Source backend: `nats` | `pubsub` | `kafka`.
    pub source: String,

    /// Operation: `poll` (bounded drain) — or `ack` / `nack` / `term` to
    /// dispose durable handles from a prior `ack: defer` poll.  Pub/Sub
    /// only: `extend` (aliases `modify_ack_deadline` / `lease_extend`) to
    /// lengthen the lease on those handles, and `publish`.
    #[serde(default = "default_operation")]
    pub operation: String,

    /// Credential alias for secret resolution (no default connection —
    /// `agents/rules/no-default-connection.md`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,

    // --- bounded-drain knobs (shared) ---
    /// Max messages to fetch in one drain. Default 100; capped at 1000.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch: Option<u32>,

    /// Max wait for the drain. Default 1000ms; capped at 5000ms.  For the
    /// Pub/Sub `publish` / `extend` operations this is the request deadline
    /// instead: default 30000 / 10000 ms (also for `0`), capped at 600000 ms.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,

    /// Ack policy for `poll`: `on_success` (default) | `auto` | `manual` |
    /// `defer` | `none`, or a bool (`true` → ack, `false` → manual). `defer`
    /// surfaces durable `ack_ids` for a later `ack`/`nack`/`term` operation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack: Option<serde_json::Value>,

    /// Durable ack handles to dispose (for the `ack` / `nack` / `term` /
    /// `extend` operations) — the `ack_ids` returned by a prior `defer` poll.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_ids: Option<Vec<String>>,

    /// A single durable ack handle; merged with `ack_ids` (for the `ack` /
    /// `nack` / `term` / `extend` operations).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_id: Option<String>,

    /// New lease, in seconds from now, for the `extend` operation
    /// (Pub/Sub `modifyAckDeadline`). Required for `extend`; `0..=600`
    /// (`0` releases the message for immediate redelivery).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_deadline_seconds: Option<i64>,

    /// Redelivery delay (ms) for the `nack` operation. Ignored otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nack_delay_ms: Option<u64>,

    // --- NATS ---
    /// NATS server URL (when not using a credential alias).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// NATS user (explicit auth).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// NATS password (explicit auth or secret alias).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// NATS token (explicit auth or secret alias).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// JetStream stream name (NATS).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<String>,
    /// JetStream durable pull-consumer name (NATS). Must already exist.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumer: Option<String>,

    // --- Pub/Sub ---
    /// Subscription resource: full `projects/<p>/subscriptions/<s>`, or a
    /// short `<s>` combined with `project`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscription: Option<String>,
    /// GCP project for short `subscription` / `topic` names (Pub/Sub).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// API base override (Pub/Sub emulator host).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// `publish` payload (Pub/Sub): a string is sent as its UTF-8 bytes, any
    /// other JSON value as compact JSON — see `data_encoding`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    /// How `data` becomes message bytes for `publish`: `utf8` (default; alias
    /// `text`) | `json` | `base64` (the string is already base64).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_encoding: Option<String>,
    /// `publish` message attributes (string → string map; non-string values
    /// are rejected).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attributes: Option<serde_json::Value>,
    /// `publish` ordering key (Pub/Sub `orderingKey`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ordering_key: Option<String>,
    /// `publish` batch: array of `{data, attributes, ordering_key,
    /// data_encoding}` (max 1000). Mutually exclusive with `data`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages: Option<serde_json::Value>,

    // --- Kafka ---
    /// Broker list — a comma-separated string or an array of `host:port`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub brokers: Option<serde_json::Value>,
    /// Kafka topic, or the Pub/Sub topic for `publish` (full
    /// `projects/<p>/topics/<t>` or a short name with `project`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    /// Kafka consumer group.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,

    // --- Timer ---
    /// Period: `500ms`, `30s`, `5m`, `1h`, or a number of seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub every: Option<serde_json::Value>,
    /// Fire once at start (default true).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub immediate: Option<bool>,
    /// Mapping merged into every tick message's data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

fn default_operation() -> String {
    "poll".to_string()
}

// ---------------------------------------------------------------------------
// Tool
// ---------------------------------------------------------------------------

/// The `subscription` tool.
pub struct SubscriptionTool {
    template_engine: TemplateEngine,
}

impl SubscriptionTool {
    /// Create a new subscription tool.
    pub fn new() -> Self {
        Self {
            template_engine: TemplateEngine::new(),
        }
    }

    /// Render and decode the config.  `provenance` is `None` on the legacy
    /// [`Tool::execute`] path (unchanged behavior) and `Some` only through the
    /// opt-in [`Tool::execute_with_provenance`] handshake, which additionally
    /// runs [`check_publish_provenance`].
    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: Option<&ConfigProvenance>,
    ) -> Result<SubscriptionConfig, ToolError> {
        let template_ctx = ctx.to_template_context();
        let rendered = match provenance {
            // Legacy path: byte-for-byte the v6.4.3 rendering.
            None => self
                .template_engine
                .render_value(&config.config, &template_ctx)?,
            // Handshake: a (possible) Pub/Sub publish is checked strictly on
            // its raw keys *before* anything is rendered, and its rendering
            // never echoes template text (`prepare_publish_config`).
            Some(p) => {
                check_provenance_version(p)?;
                let tctx = TemplateEngine::build_context(&template_ctx);
                match prepare_publish_config(
                    &self.template_engine,
                    &config.config,
                    config.auth.is_some(),
                    &[],
                    p,
                    &tctx,
                )? {
                    Some(rendered) => rendered,
                    // Not (statically) a publish: still never echo a
                    // template error under the handshake; a template-valued
                    // config may render into a publish (review round 4).
                    None => self
                        .template_engine
                        .render_value_with(&config.config, &tctx)
                        .map_err(redacted_template_error)?,
                }
            }
        };
        check_publish_keys(&rendered)?;
        if let Some(p) = provenance {
            check_publish_provenance(&rendered, config.auth.is_some(), p)?;
        }
        serde_json::from_value(rendered).map_err(|e| config_error(&e))
    }

    /// Build the source-client for the configured backend (instance method —
    /// delegates to the public [`build_source`] factory).
    fn build_source(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<Box<dyn SourceClient>, ToolError> {
        build_source(cfg, ctx)
    }
}

/// Every top-level key [`SubscriptionConfig`] reads.
const CONFIG_KEYS: &[&str] = &[
    "source",
    "operation",
    "auth",
    "batch",
    "timeout_ms",
    "ack",
    "ack_ids",
    "ack_id",
    "ack_deadline_seconds",
    "nack_delay_ms",
    "url",
    "user",
    "password",
    "token",
    "stream",
    "consumer",
    "subscription",
    "project",
    "endpoint",
    "data",
    "data_encoding",
    "attributes",
    "ordering_key",
    "messages",
    "brokers",
    "topic",
    "group",
    "every",
    "immediate",
    "payload",
];

/// Extra top-level keys a `publish` config may legitimately carry besides
/// [`CONFIG_KEYS`]: step-envelope keys the worker / server inject into the
/// tool config (`args`, `sink`, ...) and fields the worker merges in
/// verbatim from a credential (`auth_alias::apply_source_credential`
/// injects every credential data field, for example a service-account JSON,
/// or the NATS/Kafka prefixed names).  They are ignored by `publish` and are
/// never treated as misspellings, even when they look close to a publish
/// field.
const PUBLISH_EXTRA_KEYS: &[&str] = &[
    // Step envelope (worker / server injected).
    "args",
    "sink",
    "meta",
    "metadata",
    "path",
    "input",
    "output",
    "vars",
    "env",
    "set",
    "when",
    "next",
    "loop",
    "result",
    "step",
    "tool",
    "kind",
    "name",
    "description",
    "desc",
    "spec",
    "timeout",
    "retry",
    "credential",
    "credentials",
    // Google service-account / authorized-user / external-account JSON.
    "type",
    "project_id",
    "private_key",
    "private_key_id",
    "client_email",
    "client_id",
    "client_secret",
    "refresh_token",
    "access_token",
    "auth_uri",
    "token_uri",
    "auth_provider_x509_cert_url",
    "client_x509_cert_url",
    "universe_domain",
    "quota_project_id",
    "audience",
    "subject_token_type",
    "service_account_impersonation_url",
    "credential_source",
    "api_key",
    "bearer_token",
    "emulator_host",
    // NATS (`SOURCE_FIELD_MAP` names and friends).
    "nats_url",
    "nats_user",
    "nats_username",
    "nats_password",
    "nats_token",
    "nats_creds",
    "username",
    "creds",
    "nkey",
    "jwt",
    "seed",
    // Kafka.
    "bootstrap_servers",
    "kafka_brokers",
    "security_protocol",
    "sasl_mechanism",
    "sasl_username",
    "sasl_password",
    "ssl_ca",
    "ssl_cert",
    "ssl_key",
];

/// Normalized (lower case, no `_` / `-` / `.` / space) publish field names an
/// unknown key is compared against.
const PUBLISH_FIELD_FORMS: &[&str] = &[
    "data",
    "attributes",
    "orderingkey",
    "dataencoding",
    "messages",
    "message",
    "topic",
];

/// Lower-case `key` and drop separators, so `orderingKey`, `Ordering-Key`
/// and `ordering_key` share one form.
fn normalize_key(key: &str) -> String {
    key.chars()
        .filter(|c| !matches!(c, '_' | '-' | '.' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

/// Optimal-string-alignment (restricted Damerau-Levenshtein) distance:
/// insertions, deletions, substitutions and adjacent transpositions.
/// Uses three rolling rows (`O(len(b))` memory, no per-row allocation).
fn damerau_levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let m = b.len();
    let mut prev2: Vec<usize> = vec![0; m + 1];
    let mut prev: Vec<usize> = (0..=m).collect();
    let mut cur: Vec<usize> = vec![0; m + 1];
    for i in 1..=a.len() {
        cur[0] = i;
        for j in 1..=m {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut v = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                v = v.min(prev2[j - 2] + 1);
            }
            cur[j] = v;
        }
        std::mem::swap(&mut prev2, &mut prev);
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[m]
}

/// `abbr` is an abbreviation of `full`: same first character, at least 3
/// characters, shorter than `full` but covering about half of it
/// (`2 * len(abbr) + 1 >= len(full)`), and an in-order subsequence of `full`
/// (`msgs` / `messages`, `attrs` / `attributes`, `ordkey` / `orderingkey`;
/// not `org` / `orderingkey` or `date` / `dataencoding`).
fn is_abbreviation(abbr: &str, full: &str) -> bool {
    let (a_len, f_len) = (abbr.chars().count(), full.chars().count());
    if a_len < 3 || a_len >= f_len || 2 * a_len + 1 < f_len {
        return false;
    }
    if abbr.chars().next() != full.chars().next() {
        return false;
    }
    let mut rest = full.chars();
    abbr.chars().all(|c| rest.any(|f| f == c))
}

/// Whether normalized `k` is within typo distance of normalized field `f`.
///
/// * A field of at most 4 characters (`data`) matches a case / separator
///   variant, one insertion / deletion (`dta`) or one adjacent transposition
///   (`dtaa`), but not a same-length substitution (`date`).
/// * A field of at most 8 characters (`topic`, `message`, `messages`), or a
///   key of at most 4 characters, matches within distance 1 (so `topic_id`
///   and `message_id` are not misspellings).
/// * Longer fields match within distance 2.
///
/// The distance is only computed when the lengths differ by at most 2.
fn within_typo_distance(k: &str, f: &str) -> bool {
    let (k_len, f_len) = (k.chars().count(), f.chars().count());
    if k_len.abs_diff(f_len) > 2 {
        return false;
    }
    let d = damerau_levenshtein(k, f);
    if f_len <= 4 {
        if d == 0 {
            return true;
        }
        if d != 1 {
            return false;
        }
        if k_len != f_len {
            return true;
        }
        let (mut ks, mut fs): (Vec<char>, Vec<char>) = (k.chars().collect(), f.chars().collect());
        ks.sort_unstable();
        fs.sort_unstable();
        return ks == fs; // transposition, not substitution
    }
    let max = if f_len <= 8 || k_len <= 4 { 1 } else { 2 };
    d <= max
}

/// Whether an unknown key is a plausible misspelling of a publish field: its
/// normalized form is within typo distance of a publish field's normalized
/// form (see [`within_typo_distance`]; this includes a case / separator
/// variant such as `orderingKey`, distance 0), or is an abbreviation of one.
fn looks_like_publish_field(key: &str) -> bool {
    let k = normalize_key(key);
    PUBLISH_FIELD_FORMS
        .iter()
        .any(|f| within_typo_distance(&k, f) || is_abbreviation(&k, f))
}

/// Top-level keys rejected outright for a Pub/Sub publish: they look like an
/// intended payload (`payload`, `body`) or message envelope (`headers`) that
/// serde would otherwise drop silently, publishing a different message.
const PUBLISH_REJECTED_KEYS: &[&str] = &["payload", "body", "headers"];

/// For `source: pubsub, operation: publish`, reject a top-level key that is
/// a plausible misspelling of a publish field (for example `atributes`,
/// `ordring_key`, `orderingKey`, `data_encding` or `msgs`), which serde
/// would otherwise drop silently and so change the published message.
///
/// Any other unknown key is ignored, as for every other operation (the
/// worker injects step-envelope keys such as `args` and `sink`, and merges
/// in every credential field).  Keys in [`CONFIG_KEYS`] and
/// [`PUBLISH_EXTRA_KEYS`] are never rejected.  The error never echoes the
/// key, which could be a credential-bearing value.
fn check_publish_keys(rendered: &serde_json::Value) -> Result<(), ToolError> {
    let Some(map) = rendered.as_object() else {
        return Ok(());
    };
    if map.get("operation").and_then(|v| v.as_str()) != Some("publish")
        || map.get("source").and_then(|v| v.as_str()) != Some("pubsub")
    {
        return Ok(());
    }
    if map
        .keys()
        .any(|k| PUBLISH_REJECTED_KEYS.contains(&normalize_key(k).as_str()))
    {
        return Err(ToolError::Configuration(
            "subscription[pubsub] publish: top-level 'payload', 'body' and 'headers' are not \
             publish fields (put the message in 'data', 'attributes' or 'messages')"
                .into(),
        ));
    }
    if map.keys().any(|k| {
        !CONFIG_KEYS.contains(&k.as_str())
            && !PUBLISH_EXTRA_KEYS.contains(&k.as_str())
            && looks_like_publish_field(k)
    }) {
        return Err(ToolError::Configuration(
            "subscription[pubsub] publish: a top-level config key looks like a \
             misspelled publish field (the key is not echoed; check the step and its \
             credential); publish fields are topic, project, data, data_encoding, \
             attributes, ordering_key and messages"
                .into(),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Opt-in provenance-aware validation (noetl/tools#141, stage 1)
// ---------------------------------------------------------------------------

/// Top-level keys a `source: pubsub, operation: publish` config may carry
/// under the provenance handshake without any provenance claim: the fields
/// the publish path reads, plus the author-declared step envelope `sink`.
const PUBLISH_ALLOWED_KEYS: &[&str] = &[
    // Publish fields (`SubscriptionConfig`).
    "source",
    "operation",
    "auth",
    "timeout_ms",
    "project",
    "endpoint",
    "topic",
    "data",
    "data_encoding",
    "attributes",
    "ordering_key",
    "messages",
    // Author-declared step envelope.
    "sink",
];

/// Fixed error for an unclaimed key outside [`PUBLISH_ALLOWED_KEYS`].  Never
/// echoes the offending key or its value.
pub(crate) const PUBLISH_UNKNOWN_KEY_ERROR: &str =
    "subscription[pubsub] publish: the config has a top-level key that is not a publish \
     field (the key is not echoed); publish fields are source, operation, auth, timeout_ms, \
     project, endpoint, topic, data, data_encoding, attributes, ordering_key, messages and \
     sink";

/// Reject a provenance handshake version this crate does not understand
/// (fail closed: the caller asked for enforcement).
fn check_provenance_version(p: &ConfigProvenance) -> Result<(), ToolError> {
    if p.is_supported_version() {
        Ok(())
    } else {
        Err(ToolError::Configuration(format!(
            "subscription: {UNSUPPORTED_VERSION_ERROR}"
        )))
    }
}

/// Provenance-aware validation of a rendered `source: pubsub,
/// operation: publish` config — only reached through the opt-in
/// [`Tool::execute_with_provenance`] handshake.  Other operations / sources
/// are not checked (stage 1 scope).
///
/// The validated key set is the rendered `ToolConfig.config` keys plus
/// `auth` when `ToolConfig.auth` (`typed_auth`) carries an `AuthConfig`
/// block lifted out of the map, so both forms count as the one field `auth`.
///
/// 0. A `credential_injected` claim for `kind`, `source` or `operation` is
///    rejected for every source and operation (a credential cannot pick
///    them), matching the preflight
///    [`check_credential_claims`](crate::provenance::check_credential_claims).
///
/// The rest applies only to `source: pubsub, operation: publish`:
///
/// 1. **Every** `credential_injected` claim must name a key in
///    [`PUBSUB_INERT_CREDENTIAL_KEYS`](crate::provenance::PUBSUB_INERT_CREDENTIAL_KEYS), whether or not the key is still in
///    the map: a credential-supplied `retry`, `timeout`, `kind` or `auth`
///    block was already lifted into `ToolConfig` and is invisible here, but
///    its claim still rejects (whatever else is claimed).
///
/// Then for each key of the validated set:
///
/// 2. credential-injected (and therefore inert) → allowed;
/// 3. in [`PUBLISH_ALLOWED_KEYS`] → allowed;
/// 4. worker-inserted → allowed (a `worker_inserted` claim for an absent
///    key is ignored);
/// 5. otherwise rejected.
///
/// Errors are fixed strings: they never echo a key or a value.
fn check_publish_provenance(
    rendered: &serde_json::Value,
    typed_auth: bool,
    p: &ConfigProvenance,
) -> Result<(), ToolError> {
    check_provenance_version(p)?;
    // A credential may never pick the source / operation (or the tool), so
    // it cannot steer whether the check below applies.
    if p.credential_injected_keys()
        .any(|k| matches!(k, "kind" | "source" | "operation"))
    {
        return Err(ToolError::Configuration(
            PUBLISH_CREDENTIAL_FIELD_ERROR.into(),
        ));
    }
    let Some(map) = rendered.as_object() else {
        return Ok(());
    };
    if map.get("operation").and_then(|v| v.as_str()) != Some("publish")
        || map.get("source").and_then(|v| v.as_str()) != Some("pubsub")
    {
        return Ok(());
    }
    if p.has_non_inert_credential_claim() {
        return Err(ToolError::Configuration(
            PUBLISH_CREDENTIAL_FIELD_ERROR.into(),
        ));
    }
    let keys = map
        .keys()
        .map(String::as_str)
        .chain(typed_auth.then_some("auth"));
    for key in keys {
        // A credential-injected key is inert by step 1.
        if !p.is_credential_injected(key)
            && !PUBLISH_ALLOWED_KEYS.contains(&key)
            && !p.is_worker_inserted(key)
        {
            return Err(ToolError::Configuration(PUBLISH_UNKNOWN_KEY_ERROR.into()));
        }
    }
    Ok(())
}

/// Fixed error for **every** template failure under the opt-in provenance
/// handshake (`SubscriptionTool` and `TaskSequenceTool`, at every nesting
/// level), whatever the config's source, operation or shape.  MiniJinja's
/// message can quote the template source (an unknown filter name, an
/// expression), and a templated `kind`, `source`, pipeline container or whole
/// config can turn into a Pub/Sub publish only after rendering, so under the
/// handshake the detail is never passed through.  The legacy path keeps
/// MiniJinja's own error.
pub(crate) const PUBLISH_TEMPLATE_ERROR: &str =
    "a config value failed to render (the template and the error detail are not echoed \
     under the provenance handshake)";

/// Whether a **raw** (unrendered) subscription config is a Pub/Sub publish,
/// judged from its literal `source` / `operation` alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RawPublishScope {
    /// Both are the literals `pubsub` / `publish`.
    Publish,
    /// Missing (`operation` defaults to `poll`; `source` is required), not
    /// a string, or a literal other than `pubsub` / `publish`.
    Other,
    /// At least one is a template and neither is a literal other value: it
    /// may become a publish once rendered.
    Undecided,
}

pub(crate) fn raw_publish_scope(raw: &serde_json::Value) -> RawPublishScope {
    let Some(map) = raw.as_object() else {
        return RawPublishScope::Other;
    };
    let mut undecided = false;
    for (key, want) in [("source", "pubsub"), ("operation", "publish")] {
        match map.get(key).and_then(|v| v.as_str()) {
            Some(s) if TemplateEngine::is_template(s) => undecided = true,
            Some(s) if s == want => {}
            _ => return RawPublishScope::Other,
        }
    }
    if undecided {
        RawPublishScope::Undecided
    } else {
        RawPublishScope::Publish
    }
}

pub(crate) fn redacted_template_error(_: ToolError) -> ToolError {
    ToolError::Template(PUBLISH_TEMPLATE_ERROR.into())
}

/// The strict key / origin check on a raw publish map whose scope is known
/// to be Pub/Sub publish: the same checks the rendered map gets
/// ([`check_publish_keys`], then [`check_publish_provenance`]), on the raw
/// keys (rendering never changes keys).  `lifted` names keys the caller
/// lifts out of the map before the sub-tool sees it (a `task_sequence`
/// sub-spec's `retry`), which the rendered-map check never sees either.
fn check_raw_publish_keys(
    map: &serde_json::Map<String, serde_json::Value>,
    typed_auth: bool,
    lifted: &[&str],
    p: &ConfigProvenance,
) -> Result<(), ToolError> {
    let mut probe = map.clone();
    for key in lifted {
        probe.remove(*key);
    }
    probe.insert("source".into(), "pubsub".into());
    probe.insert("operation".into(), "publish".into());
    let probe = serde_json::Value::Object(probe);
    check_publish_keys(&probe)?;
    check_publish_provenance(&probe, typed_auth, p)
}

/// Opt-in handshake only: validate, then render, a raw config that is or
/// may become a Pub/Sub publish.
///
/// * Credential claims for `kind` / `source` / `operation` reject first.
/// * Scope: [`RawPublishScope::Other`] returns `Ok(None)` (the caller
///   renders as usual).  `Undecided` renders only `source` / `operation`
///   (a failure is the fixed [`PUBLISH_TEMPLATE_ERROR`]) and returns
///   `Ok(None)` unless they render to `pubsub` / `publish`.
/// * For a publish, the strict key / origin check runs on the raw keys
///   **before** any other value is rendered, so an unknown or disallowed
///   key is rejected by its fixed error and its value is never rendered.
/// * Then every value is rendered except credential-claimed keys: those are
///   inert credential material that publish never reads, so they are kept
///   verbatim and never evaluated as templates.  Any rendering failure is
///   the fixed [`PUBLISH_TEMPLATE_ERROR`] (no template text, no detail).
///
/// The rendered map is still checked again by the caller.
pub(crate) fn prepare_publish_config(
    engine: &TemplateEngine,
    raw: &serde_json::Value,
    typed_auth: bool,
    lifted: &[&str],
    p: &ConfigProvenance,
    tctx: &minijinja::Value,
) -> Result<Option<serde_json::Value>, ToolError> {
    check_provenance_version(p)?;
    if p.credential_injected_keys()
        .any(|k| matches!(k, "kind" | "source" | "operation"))
    {
        return Err(ToolError::Configuration(
            PUBLISH_CREDENTIAL_FIELD_ERROR.into(),
        ));
    }
    let Some(map) = raw.as_object() else {
        return Ok(None);
    };
    match raw_publish_scope(raw) {
        RawPublishScope::Other => return Ok(None),
        RawPublishScope::Publish => {}
        RawPublishScope::Undecided => {
            for (key, want) in [("source", "pubsub"), ("operation", "publish")] {
                let Some(v) = map.get(key) else {
                    return Ok(None);
                };
                let r = engine
                    .render_value_with(v, tctx)
                    .map_err(redacted_template_error)?;
                if r.as_str() != Some(want) {
                    return Ok(None);
                }
            }
        }
    }
    check_raw_publish_keys(map, typed_auth, lifted, p)?;
    let mut out = serde_json::Map::with_capacity(map.len());
    for (k, v) in map {
        let r = if p.is_credential_injected(k) {
            v.clone()
        } else {
            engine
                .render_value_with(v, tctx)
                .map_err(redacted_template_error)?
        };
        out.insert(k.clone(), r);
    }
    Ok(Some(serde_json::Value::Object(out)))
}

/// Opt-in handshake, `task_sequence` boundary: the strict raw key / origin
/// check for every pipeline entry that is literally a Pub/Sub publish,
/// recursing into nested `task_sequence` specs, each against
/// [`ConfigProvenance::for_task`]`(index, label)`, before anything in the
/// pipeline is rendered.  (Entries whose `source` / `operation` are
/// templated are checked by [`prepare_publish_config`] at dispatch, before
/// their remaining values are rendered.)
pub(crate) fn precheck_sequence_publish_keys(
    config: &serde_json::Value,
    p: &ConfigProvenance,
) -> Result<(), ToolError> {
    for_each_sequence_entry(config, p, &mut |kind, inner, child| match kind {
        Some("subscription") if raw_publish_scope(inner) == RawPublishScope::Publish => {
            check_raw_publish_keys(
                inner.as_object().expect("publish scope"),
                false,
                &["retry"],
                child,
            )
        }
        Some("task_sequence") => precheck_sequence_publish_keys(inner, child),
        _ => Ok(()),
    })
}

/// The map a `task_sequence` hands its sub-tool for entry `spec`, before
/// rendering: `spec` without `kind`, `set` and `spec`
/// (`TaskSequenceTool::build_task_config`).
pub(crate) fn sequence_entry_inner(spec: &serde_json::Value) -> serde_json::Value {
    match spec.as_object() {
        Some(m) => {
            let mut inner = m.clone();
            inner.remove("kind");
            inner.remove("set");
            inner.remove("spec");
            serde_json::Value::Object(inner)
        }
        None => spec.clone(),
    }
}

/// Visitor over `(kind, inner config, entry provenance)` of each pipeline entry.
type SequenceEntryVisitor<'a> =
    dyn FnMut(Option<&str>, &serde_json::Value, &ConfigProvenance) -> Result<(), ToolError> + 'a;

fn for_each_sequence_entry(
    config: &serde_json::Value,
    p: &ConfigProvenance,
    f: &mut SequenceEntryVisitor<'_>,
) -> Result<(), ToolError> {
    let entries = crate::provenance::task_sequence_entries(config);
    for (index, entry) in entries.into_iter().flatten().enumerate() {
        for (label, spec) in entry.as_object().into_iter().flatten() {
            let kind = spec.get("kind").and_then(|v| v.as_str());
            f(kind, &sequence_entry_inner(spec), &p.for_task(index, label))?;
        }
    }
    Ok(())
}

/// Map a config deserialization error to a redacted message.
///
/// serde's message text can include the rejected value (for example
/// `invalid type: string "<value>", expected i64`), and a templated value may
/// carry a credential or a full URL.  Only the error category and, when
/// known, the line / column are reported — never the serde message.
fn config_error(e: &serde_json::Error) -> ToolError {
    let category = match e.classify() {
        serde_json::error::Category::Io => "io",
        serde_json::error::Category::Syntax => "syntax",
        serde_json::error::Category::Data => "data",
        serde_json::error::Category::Eof => "eof",
    };
    let msg = if e.line() > 0 {
        format!(
            "Invalid subscription config ({} error at line {} column {})",
            category,
            e.line(),
            e.column()
        )
    } else {
        format!(
            "Invalid subscription config ({} error: a field has the wrong type or an unsupported value)",
            category
        )
    };
    ToolError::Configuration(msg)
}

/// Build a [`SourceClient`] for the configured backend.
///
/// Public so the **continuous subscription runtime** (RFC Mode B, Phase 2 —
/// `noetl/worker` run-mode) can construct the same source the bounded-drain
/// tool uses and call [`SourceClient::poll`] in a loop.  Connection fields
/// (`url` / `user` / `password` / `brokers` / `endpoint`) may be supplied
/// inline on `cfg` (the runtime resolves the credential up front and merges
/// the connection fields in, exactly as the worker's `apply_credential` does)
/// or via a credential alias resolved from `ctx`.
pub fn build_source(
    cfg: &SubscriptionConfig,
    ctx: &ExecutionContext,
) -> Result<Box<dyn SourceClient>, ToolError> {
    match cfg.source.as_str() {
        "nats" => {
            let conn = crate::tools::nats::resolve_nats_conn(
                cfg.auth.as_deref(),
                cfg.url.as_deref(),
                cfg.user.as_deref(),
                cfg.password.as_deref(),
                cfg.token.as_deref(),
                ctx,
            )?;
            let stream = cfg.stream.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[nats] requires 'stream'".into())
            })?;
            let consumer = cfg.consumer.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[nats] requires 'consumer'".into())
            })?;
            Ok(Box::new(super::source::nats::NatsSource::new(
                conn, stream, consumer,
            )))
        }

        "timer" => {
            let every = super::source::timer::parse_every(cfg.every.as_ref())?;
            Ok(Box::new(super::source::timer::TimerSource::new(
                every,
                cfg.immediate.unwrap_or(true),
                cfg.payload.clone(),
            )?))
        }

        #[cfg(feature = "pubsub")]
        "pubsub" => {
            let subscription = pubsub_ops::resolve_subscription(cfg)?;
            Ok(Box::new(super::source::pubsub::PubSubSource::new(
                subscription,
                cfg.endpoint.clone(),
                pubsub_ops::bearer(cfg, ctx),
            )?))
        }

        #[cfg(feature = "kafka")]
        "kafka" => {
            let brokers = parse_brokers(cfg)?;
            let topic = cfg.topic.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[kafka] requires 'topic'".into())
            })?;
            let group = cfg.group.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[kafka] requires 'group'".into())
            })?;
            Ok(Box::new(super::source::kafka::KafkaSource::new(
                brokers, topic, group,
            )))
        }

        _ => Err(ToolError::Configuration(format!(
            "Unknown or unavailable subscription source. Available: {}",
            available_sources()
        ))),
    }
}

/// Build a persistent (continuously pulling) source — noetl/tools#143.
///
/// Only `source: pubsub` is supported (REST long-pull; feature `pubsub`,
/// on by default).  Other sources, and builds without `pubsub`, return
/// [`ToolError::Configuration`].  Reads the same connection fields as
/// [`build_source`] (`subscription` / `project` / `endpoint` / `auth`);
/// poll-only fields (`batch` / `timeout_ms` / `ack`) are ignored here — they
/// are per-[`poll`](SourceClient::poll) options.  `persistent` is clamped
/// into its documented ranges ([`PersistentConfig::validated`]).
///
/// Construction does no I/O; the first pull happens in the driver task this
/// spawns, so it must be called inside a Tokio runtime (otherwise a
/// `Configuration` error, never a panic).  Call
/// [`PersistentSource::shutdown`] before dropping the handle; a dropped
/// handle releases its buffer in the background within 2 s.
///
/// Nothing changes for existing callers: [`build_source`], the
/// `subscription` tool and [`SubscriptionConfig`] are untouched.
pub fn build_persistent_source(
    cfg: &SubscriptionConfig,
    ctx: &ExecutionContext,
    persistent: PersistentConfig,
) -> Result<Arc<dyn PersistentSource>, ToolError> {
    #[cfg(not(feature = "pubsub"))]
    let _ = (ctx, &persistent);
    match cfg.source.as_str() {
        #[cfg(feature = "pubsub")]
        "pubsub" => {
            let subscription = pubsub_ops::resolve_subscription(cfg)?;
            let client = pubsub_ops::client(cfg, ctx)?;
            // The settle client's connect stage is sized from the (clamped)
            // settle_timeout the driver will use.
            let settle_timeout = persistent.clone().validated().0.settle_timeout;
            let transport =
                super::source::pubsub::RestLongPull::new(Arc::new(client), subscription)
                    .for_settle_timeout(settle_timeout);
            super::source::persistent::spawn(transport, persistent)
        }
        kind @ ("nats" | "timer" | "kafka") => Err(ToolError::Configuration(format!(
            "subscription[{}] does not support persistent mode (only pubsub does)",
            kind
        ))),
        _ => Err(ToolError::Configuration(format!(
            "Unknown or unavailable subscription source for persistent mode. Available: {}",
            if cfg!(feature = "pubsub") {
                "pubsub"
            } else {
                "none (this build has no pubsub feature)"
            }
        ))),
    }
}

/// List the source backends compiled into this build (feature-gated).
fn available_sources() -> &'static str {
    match (cfg!(feature = "pubsub"), cfg!(feature = "kafka")) {
        (true, true) => "nats, timer, pubsub, kafka",
        (true, false) => "nats, timer, pubsub",
        (false, true) => "nats, timer, kafka",
        (false, false) => "nats, timer",
    }
}

/// Parse the Kafka broker list (comma-separated string or array).
#[cfg(feature = "kafka")]
fn parse_brokers(cfg: &SubscriptionConfig) -> Result<Vec<String>, ToolError> {
    match cfg.brokers.as_ref() {
        Some(serde_json::Value::String(s)) => Ok(s
            .split(',')
            .map(|b| b.trim().to_string())
            .filter(|b| !b.is_empty())
            .collect()),
        Some(serde_json::Value::Array(arr)) => Ok(arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect()),
        _ => Err(ToolError::Configuration(
            "subscription[kafka] requires 'brokers' (string or array of host:port)".into(),
        )),
    }
}

impl Default for SubscriptionTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for SubscriptionTool {
    fn name(&self) -> &'static str {
        "subscription"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let cfg = self.parse_config(config, ctx, None)?;
        self.run(cfg, ctx).await
    }

    /// Opt-in provenance handshake (noetl/tools#141): for a Pub/Sub
    /// `publish`, only publish fields, `sink` and keys the caller proves it
    /// inserted are accepted, and a credential may inject only inert
    /// credential material (tolerated, never read by publish).  See
    /// `docs/subscription-pubsub.md`.
    async fn execute_with_provenance(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: &ConfigProvenance,
    ) -> Result<ToolResult, ToolError> {
        let cfg = self.parse_config(config, ctx, Some(provenance))?;
        self.run(cfg, ctx).await
    }
}

impl SubscriptionTool {
    /// Dispatch a parsed config to its operation.
    async fn run(
        &self,
        cfg: SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let execution_id = ctx.execution_id;

        match cfg.operation.as_str() {
            "poll" => self.execute_poll(&cfg, ctx, execution_id).await,
            // Out-of-band disposition of durable handles from a prior `defer`
            // poll — the back half of the deferred-ack capability.
            "ack" | "nack" | "nak" | "term" => self.execute_ack(&cfg, ctx, execution_id).await,
            // Pub/Sub-only: lease extension of deferred handles, and publish.
            "extend" | "modify_ack_deadline" | "lease_extend" => {
                require_pubsub(&cfg, "extend")?;
                self.execute_extend(&cfg, ctx, execution_id).await
            }
            "publish" => {
                require_pubsub(&cfg, "publish")?;
                self.execute_publish(&cfg, ctx, execution_id).await
            }
            _ => Err(ToolError::Configuration(
                "subscription: unsupported operation. \
                 Supported: poll, ack, nack, term, extend, publish"
                    .into(),
            )),
        }
    }
}

impl SubscriptionTool {
    /// Bounded-drain poll (the original Phase-1/2 behavior, now also the
    /// `defer` ack-after-processing path).
    async fn execute_poll(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let ack = super::source::AckMode::parse(cfg.ack.as_ref())?;
        // Validate the source first, so only the backend's static name (never
        // the raw, possibly templated `source` value) reaches the
        // timeout-truncation warning.
        let source = self.build_source(cfg, ctx)?;
        let source_name = source.source_name();
        let opts = PollOptions::for_kind(source_name, cfg.batch, cfg.timeout_ms, ack);

        // Observability triad (agents/rules/observability.md):
        // span `tool.dispatch.subscription`, the
        // `noetl_subscription_messages_fetched_total{source}` count in the
        // result, `execution_id` on every line.
        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = source_name,
            operation = "poll",
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        let outcome: PollOutcome = source.poll(&opts).await?;
        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::debug!(
            source = source_name,
            execution_id,
            count = outcome.count(),
            acked = outcome.acked,
            ack_mode = ack.as_str(),
            deferred = outcome.ack_ids.len(),
            duration_ms,
            "subscription poll complete"
        );

        let mut data = serde_json::json!({
            "status": "success",
            "source": source_name,
            "operation": "poll",
            "count": outcome.count(),
            "messages": outcome.messages,
            "acked": outcome.acked,
            "ack_mode": ack.as_str(),
            "ack_ids": outcome.ack_ids,
            // Per-source fetched-count, named for the observability metric the
            // worker exports (noetl_subscription_messages_fetched_total{source}).
            "metrics": {
                "noetl_subscription_messages_fetched_total": outcome.count(),
                "source": source_name,
            },
        });
        // A failed in-drain ack keeps the batch: `acked` is false, the
        // `ack_ids` are present and `ack_error` carries the redacted reason.
        if let Some(err) = &outcome.ack_error {
            data["ack_error"] = serde_json::json!(err);
        }

        Ok(ToolResult::success(data).with_duration(duration_ms))
    }

    /// Dispose durable ack handles from a prior `defer` poll: `ack` (done),
    /// `nack` (redeliver), or `term` (dead-letter).
    async fn execute_ack(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let disposition = AckDisposition::parse(&cfg.operation, cfg.nack_delay_ms)?;
        let ack_ids = collect_ack_ids(cfg);
        let source = self.build_source(cfg, ctx)?;
        let source_name = source.source_name();

        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = source_name,
            operation = disposition.as_str(),
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        let report = source.ack(&ack_ids, disposition).await?;
        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::debug!(
            source = source_name,
            execution_id,
            disposition = disposition.as_str(),
            requested = ack_ids.len(),
            disposed = report.disposed,
            errors = report.errors.len(),
            duration_ms,
            "subscription ack complete"
        );

        let data = serde_json::json!({
            "status": if report.is_clean() { "success" } else { "partial" },
            "source": source_name,
            "operation": disposition.as_str(),
            "requested": ack_ids.len(),
            "disposed": report.disposed,
            "errors": report.errors,
            "metrics": {
                "noetl_subscription_messages_disposed_total": report.disposed,
                "source": source_name,
            },
        });

        Ok(ToolResult::success(data).with_duration(duration_ms))
    }
}

/// Merge the single `ack_id` and the `ack_ids` list (blank entries dropped).
fn collect_ack_ids(cfg: &SubscriptionConfig) -> Vec<String> {
    cfg.ack_ids
        .iter()
        .flatten()
        .chain(cfg.ack_id.iter())
        .filter(|id| !id.trim().is_empty())
        .cloned()
        .collect()
}

/// Gate a Pub/Sub-only operation on the configured source.
fn require_pubsub(cfg: &SubscriptionConfig, operation: &str) -> Result<(), ToolError> {
    if cfg.source != "pubsub" {
        return Err(ToolError::Configuration(format!(
            "subscription: operation '{}' is only supported for source: pubsub",
            operation
        )));
    }
    if !cfg!(feature = "pubsub") {
        return Err(ToolError::Configuration(format!(
            "subscription: operation '{}' needs the 'pubsub' feature, which this build \
             was compiled without",
            operation
        )));
    }
    Ok(())
}

impl SubscriptionTool {
    /// `extend` (aliases `modify_ack_deadline`, `lease_extend`): reset the
    /// lease on deferred Pub/Sub ack handles via `modifyAckDeadline`.
    #[cfg(feature = "pubsub")]
    async fn execute_extend(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let req = pubsub_ops::ExtendRequest::from_config(cfg)?;
        let client = pubsub_ops::client(cfg, ctx)?;

        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = "pubsub",
            operation = "extend",
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        client
            .modify_ack_deadline(
                &req.subscription,
                &req.ack_ids,
                req.ack_deadline_seconds,
                Some(pubsub_ops::request_timeout(
                    cfg,
                    pubsub_ops::EXTEND_TIMEOUT_DEFAULT_MS,
                )),
            )
            .await?;
        let duration_ms = start.elapsed().as_millis() as u64;
        let n = req.ack_ids.len();

        tracing::debug!(
            source = "pubsub",
            execution_id,
            extended = n,
            ack_deadline_seconds = req.ack_deadline_seconds,
            duration_ms,
            "subscription extend complete"
        );

        let data = serde_json::json!({
            "status": "success",
            "source": "pubsub",
            "operation": "extend",
            "subscription": req.subscription,
            "requested": n,
            "extended": n,
            "ack_deadline_seconds": req.ack_deadline_seconds,
            "errors": Vec::<String>::new(),
            "metrics": {
                "noetl_subscription_messages_extended_total": n,
                "source": "pubsub",
            },
        });
        Ok(ToolResult::success(data).with_duration(duration_ms))
    }

    #[cfg(not(feature = "pubsub"))]
    async fn execute_extend(
        &self,
        _cfg: &SubscriptionConfig,
        _ctx: &ExecutionContext,
        _execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        unreachable!("require_pubsub rejects extend without the pubsub feature")
    }

    /// `publish`: send one message or a batch to a Pub/Sub topic.
    #[cfg(feature = "pubsub")]
    async fn execute_publish(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let req = pubsub_ops::PublishRequest::from_config(cfg)?;
        let client = pubsub_ops::client(cfg, ctx)?;

        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = "pubsub",
            operation = "publish",
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        let ids = client
            .publish(
                &req.topic,
                &req.messages,
                Some(pubsub_ops::request_timeout(
                    cfg,
                    pubsub_ops::PUBLISH_TIMEOUT_DEFAULT_MS,
                )),
            )
            .await?;
        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::debug!(
            source = "pubsub",
            execution_id,
            published = ids.len(),
            duration_ms,
            "subscription publish complete"
        );

        let data = serde_json::json!({
            "status": "success",
            "source": "pubsub",
            "operation": "publish",
            "topic": req.topic,
            "message_id": ids.first(),
            "message_ids": ids,
            "published_count": ids.len(),
            "metrics": {
                "noetl_subscription_messages_published_total": ids.len(),
                "source": "pubsub",
            },
        });
        Ok(ToolResult::success(data).with_duration(duration_ms))
    }

    #[cfg(not(feature = "pubsub"))]
    async fn execute_publish(
        &self,
        _cfg: &SubscriptionConfig,
        _ctx: &ExecutionContext,
        _execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        unreachable!("require_pubsub rejects publish without the pubsub feature")
    }
}

/// Pub/Sub-specific config resolution and validation for the `poll`,
/// `extend` and `publish` operations.  Pure (no I/O) apart from building
/// the client, so every rule is unit-testable.
#[cfg(feature = "pubsub")]
mod pubsub_ops {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use std::time::Duration;

    use super::SubscriptionConfig;
    use crate::context::ExecutionContext;
    use crate::error::ToolError;
    use crate::tools::source::pubsub::{
        check_publish_size, resolve_resource, PubSubClient, ACK_DEADLINE_MAX_SECS, ATTRIBUTES_MAX,
        ATTRIBUTE_KEY_MAX_BYTES, ATTRIBUTE_VALUE_MAX_BYTES, ORDERING_KEY_MAX_BYTES,
        PUBLISH_BATCH_MAX,
    };

    /// Keys accepted on one entry of the `messages` batch.
    const MESSAGE_KEYS: &[&str] = &["data", "attributes", "ordering_key", "data_encoding"];

    /// Bearer token carried in the credential alias (`token` /
    /// `access_token`), if any.  Never logged.
    pub(super) fn bearer(cfg: &SubscriptionConfig, ctx: &ExecutionContext) -> Option<String> {
        cfg.auth.as_deref().and_then(|alias| {
            ctx.get_secret(alias).and_then(|raw| {
                serde_json::from_str::<serde_json::Value>(raw)
                    .ok()
                    .and_then(|v| {
                        v.get("token")
                            .or_else(|| v.get("access_token"))
                            .and_then(|t| t.as_str())
                            .map(str::to_string)
                    })
            })
        })
    }

    /// The shared Pub/Sub client (endpoint / emulator / auth) for `cfg`.
    pub(super) fn client(
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<PubSubClient, ToolError> {
        PubSubClient::new(cfg.endpoint.clone(), bearer(cfg, ctx))
    }

    /// Default client deadline for `publish` (a large batch on a slow link
    /// needs room; the Google client libraries use 60 s).
    pub(super) const PUBLISH_TIMEOUT_DEFAULT_MS: u64 = 30_000;
    /// Default client deadline for `extend` (`modifyAckDeadline`).
    pub(super) const EXTEND_TIMEOUT_DEFAULT_MS: u64 = 10_000;
    /// Upper clamp on the `publish` / `extend` client deadline.
    pub(super) const REQUEST_TIMEOUT_MAX_MS: u64 = 600_000;

    /// Client deadline for one `publish` / `modifyAckDeadline` call.
    ///
    /// Unlike `poll` (where an empty wait is normal and the 5 s drain cap
    /// protects the worker slot), these are single request/response calls:
    /// `timeout_ms` is honored as is, unset or `0` means `default_ms`, and
    /// the value is clamped to [`REQUEST_TIMEOUT_MAX_MS`].  A `publish` that
    /// times out may still have been accepted by the server, so a retry can
    /// publish duplicates.
    pub(super) fn request_timeout(cfg: &SubscriptionConfig, default_ms: u64) -> Duration {
        let ms = match cfg.timeout_ms {
            None | Some(0) => default_ms,
            Some(ms) => ms.min(REQUEST_TIMEOUT_MAX_MS),
        };
        Duration::from_millis(ms)
    }

    /// Full subscription path from `subscription` (+ `project`).
    pub(super) fn resolve_subscription(cfg: &SubscriptionConfig) -> Result<String, ToolError> {
        let sub = cfg.subscription.as_deref().ok_or_else(|| {
            ToolError::Configuration(
                "subscription[pubsub] requires 'subscription' \
                 (projects/<p>/subscriptions/<s>, or a short name with 'project')"
                    .into(),
            )
        })?;
        resolve_resource("subscriptions", "subscription", sub, cfg.project.as_deref())
    }

    /// A validated `extend` call.
    #[derive(Debug)]
    pub(super) struct ExtendRequest {
        pub subscription: String,
        pub ack_ids: Vec<String>,
        pub ack_deadline_seconds: i64,
    }

    impl ExtendRequest {
        pub(super) fn from_config(cfg: &SubscriptionConfig) -> Result<Self, ToolError> {
            let ack_deadline_seconds = cfg.ack_deadline_seconds.ok_or_else(|| {
                ToolError::Configuration(format!(
                    "subscription[pubsub] extend requires 'ack_deadline_seconds' (0..={})",
                    ACK_DEADLINE_MAX_SECS
                ))
            })?;
            if !(0..=ACK_DEADLINE_MAX_SECS).contains(&ack_deadline_seconds) {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] 'ack_deadline_seconds' must be within 0..={}",
                    ACK_DEADLINE_MAX_SECS
                )));
            }
            let ack_ids = super::collect_ack_ids(cfg);
            if ack_ids.is_empty() {
                return Err(ToolError::Configuration(
                    "subscription[pubsub] extend requires 'ack_ids' (or 'ack_id') from a \
                     prior 'ack: defer' poll"
                        .into(),
                ));
            }
            Ok(Self {
                subscription: resolve_subscription(cfg)?,
                ack_ids,
                ack_deadline_seconds,
            })
        }
    }

    /// A validated `publish` call: the full topic path and the REST
    /// `PubsubMessage` objects (`data` already base64).
    #[derive(Debug)]
    pub(super) struct PublishRequest {
        pub topic: String,
        pub messages: Vec<serde_json::Value>,
    }

    impl PublishRequest {
        pub(super) fn from_config(cfg: &SubscriptionConfig) -> Result<Self, ToolError> {
            let topic = cfg.topic.as_deref().ok_or_else(|| {
                ToolError::Configuration(
                    "subscription[pubsub] publish requires 'topic' \
                     (projects/<p>/topics/<t>, or a short name with 'project')"
                        .into(),
                )
            })?;
            let topic = resolve_resource("topics", "topic", topic, cfg.project.as_deref())?;
            let default_encoding = cfg.data_encoding.as_deref();

            let messages = match &cfg.messages {
                Some(batch) => {
                    if cfg.data.is_some() {
                        return Err(ToolError::Configuration(
                            "subscription[pubsub] publish: 'data' and 'messages' are mutually \
                             exclusive"
                                .into(),
                        ));
                    }
                    if cfg.attributes.is_some() || cfg.ordering_key.is_some() {
                        return Err(ToolError::Configuration(
                            "subscription[pubsub] publish: with 'messages', set 'attributes' \
                             and 'ordering_key' on each message, not at the top level"
                                .into(),
                        ));
                    }
                    let arr = batch.as_array().ok_or_else(|| {
                        ToolError::Configuration(
                            "subscription[pubsub] publish: 'messages' must be an array".into(),
                        )
                    })?;
                    if arr.len() > PUBLISH_BATCH_MAX {
                        return Err(ToolError::Configuration(format!(
                            "subscription[pubsub] publish: 'messages' has {} entries; the \
                             Pub/Sub limit is {} per request",
                            arr.len(),
                            PUBLISH_BATCH_MAX
                        )));
                    }
                    arr.iter()
                        .enumerate()
                        .map(|(i, m)| batch_message(i, m, default_encoding))
                        .collect::<Result<Vec<_>, _>>()?
                }
                None => vec![encode_message(
                    "publish",
                    cfg.data.as_ref(),
                    default_encoding,
                    cfg.attributes.as_ref(),
                    cfg.ordering_key.as_deref(),
                )?],
            };
            if messages.is_empty() {
                return Err(ToolError::Configuration(
                    "subscription[pubsub] publish requires 'data', 'attributes' or a \
                     non-empty 'messages' array"
                        .into(),
                ));
            }
            // Pub/Sub requires one effective orderingKey per publish request.
            let first_key = messages[0].get("orderingKey");
            if let Some(i) = messages
                .iter()
                .position(|m| m.get("orderingKey") != first_key)
            {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] publish: messages[{}] has a different 'ordering_key' \
                     than messages[0]; all messages in one publish must share the same \
                     ordering_key (or all omit it)",
                    i
                )));
            }
            check_publish_size(&serde_json::json!({ "messages": messages }))?;
            Ok(Self { topic, messages })
        }
    }

    /// Validate and encode one `messages[i]` entry.
    fn batch_message(
        i: usize,
        m: &serde_json::Value,
        default_encoding: Option<&str>,
    ) -> Result<serde_json::Value, ToolError> {
        let label = format!("publish: messages[{}]", i);
        let obj = m.as_object().ok_or_else(|| {
            ToolError::Configuration(format!("subscription[pubsub] {} must be an object", label))
        })?;
        if obj.keys().any(|k| !MESSAGE_KEYS.contains(&k.as_str())) {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: unknown key (allowed: {})",
                label,
                MESSAGE_KEYS.join(", ")
            )));
        }
        let encoding = match obj.get("data_encoding") {
            None | Some(serde_json::Value::Null) => default_encoding,
            Some(serde_json::Value::String(s)) => Some(s.as_str()),
            Some(_) => {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: 'data_encoding' must be a string",
                    label
                )))
            }
        };
        let ordering_key = match obj.get("ordering_key") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => Some(s.as_str()),
            Some(_) => {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: 'ordering_key' must be a string",
                    label
                )))
            }
        };
        encode_message(
            &label,
            obj.get("data"),
            encoding,
            obj.get("attributes"),
            ordering_key,
        )
    }

    /// Build one REST `PubsubMessage`. Pub/Sub rejects a message with
    /// neither data nor attributes, so that is a configuration error here.
    fn encode_message(
        label: &str,
        data: Option<&serde_json::Value>,
        encoding: Option<&str>,
        attributes: Option<&serde_json::Value>,
        ordering_key: Option<&str>,
    ) -> Result<serde_json::Value, ToolError> {
        let mut msg = serde_json::Map::new();
        if let Some(data) = data.filter(|d| !d.is_null()) {
            let b64 = encode_data(label, data, encoding)?;
            if !b64.is_empty() {
                msg.insert("data".into(), serde_json::Value::String(b64));
            }
        }
        if let Some(attrs) = attributes.filter(|a| !a.is_null()) {
            let attrs = validate_attributes(label, attrs)?;
            if !attrs.is_empty() {
                msg.insert("attributes".into(), serde_json::Value::Object(attrs));
            }
        }
        if !msg.contains_key("data") && !msg.contains_key("attributes") {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: a message needs non-empty 'data' or 'attributes'",
                label
            )));
        }
        if let Some(key) = ordering_key.filter(|k| !k.is_empty()) {
            if key.len() > ORDERING_KEY_MAX_BYTES {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: 'ordering_key' is {} bytes; the Pub/Sub limit \
                     is {}",
                    label,
                    key.len(),
                    ORDERING_KEY_MAX_BYTES
                )));
            }
            msg.insert(
                "orderingKey".into(),
                serde_json::Value::String(key.to_string()),
            );
        }
        Ok(serde_json::Value::Object(msg))
    }

    /// Encode `data` to the base64 string Pub/Sub expects.
    fn encode_data(
        label: &str,
        data: &serde_json::Value,
        encoding: Option<&str>,
    ) -> Result<String, ToolError> {
        let encoding = encoding.unwrap_or("utf8").to_ascii_lowercase();
        match encoding.as_str() {
            "utf8" | "utf-8" | "text" => Ok(match data {
                serde_json::Value::String(s) => BASE64.encode(s.as_bytes()),
                other => BASE64.encode(other.to_string().as_bytes()),
            }),
            "json" => Ok(BASE64.encode(data.to_string().as_bytes())),
            "base64" => {
                let s = data.as_str().ok_or_else(|| {
                    ToolError::Configuration(format!(
                        "subscription[pubsub] {}: data_encoding 'base64' needs a string 'data'",
                        label
                    ))
                })?;
                // Accept standard or URL-safe base64, padded or not (as
                // ProtoJSON does); send canonical standard padded base64.
                use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
                let s = s.trim();
                let bytes = [&BASE64, &STANDARD_NO_PAD, &URL_SAFE, &URL_SAFE_NO_PAD]
                    .iter()
                    .find_map(|engine| engine.decode(s).ok())
                    .ok_or_else(|| {
                        ToolError::Configuration(format!(
                            "subscription[pubsub] {}: 'data' is not valid base64",
                            label
                        ))
                    })?;
                Ok(BASE64.encode(bytes))
            }
            _ => Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: unknown data_encoding (valid: utf8, text, json, \
                 base64)",
                label
            ))),
        }
    }

    /// `attributes` must be a string → string map; anything else is
    /// rejected rather than coerced.
    fn validate_attributes(
        label: &str,
        attrs: &serde_json::Value,
    ) -> Result<serde_json::Map<String, serde_json::Value>, ToolError> {
        let obj = attrs.as_object().ok_or_else(|| {
            ToolError::Configuration(format!(
                "subscription[pubsub] {}: 'attributes' must be a map of string to string",
                label
            ))
        })?;
        if obj.len() > ATTRIBUTES_MAX {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: {} attributes exceed the Pub/Sub limit of {}",
                label,
                obj.len(),
                ATTRIBUTES_MAX
            )));
        }
        for (n, (k, v)) in obj.iter().enumerate() {
            if k.len() > ATTRIBUTE_KEY_MAX_BYTES {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: an attribute key is {} bytes; the Pub/Sub limit \
                     is {}",
                    label,
                    k.len(),
                    ATTRIBUTE_KEY_MAX_BYTES
                )));
            }
            if let Some(sv) = v.as_str().filter(|sv| sv.len() > ATTRIBUTE_VALUE_MAX_BYTES) {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: an attribute value is {} bytes; the Pub/Sub \
                     limit is {}",
                    label,
                    sv.len(),
                    ATTRIBUTE_VALUE_MAX_BYTES
                )));
            }
            if k.is_empty() {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: attribute keys must not be empty",
                    label
                )));
            }
            if k.to_ascii_lowercase().starts_with("goog") {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: attribute #{} key uses the reserved 'goog' \
                     prefix (case-insensitive)",
                    label, n
                )));
            }
            if !v.is_string() {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: attribute #{} must be a string, got {}",
                    label,
                    n,
                    json_type(v)
                )));
            }
        }
        Ok(obj.clone())
    }

    fn json_type(v: &serde_json::Value) -> &'static str {
        match v {
            serde_json::Value::Null => "null",
            serde_json::Value::Bool(_) => "bool",
            serde_json::Value::Number(_) => "number",
            serde_json::Value::String(_) => "string",
            serde_json::Value::Array(_) => "array",
            serde_json::Value::Object(_) => "object",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_from(value: serde_json::Value) -> SubscriptionConfig {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn tool_name() {
        assert_eq!(SubscriptionTool::new().name(), "subscription");
    }

    #[test]
    fn config_defaults_operation_to_poll() {
        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "stream": "ORDERS",
            "consumer": "orders-drain",
        }));
        assert_eq!(cfg.operation, "poll");
        assert_eq!(cfg.source, "nats");
        assert!(cfg.batch.is_none());
    }

    #[test]
    fn config_parses_all_drain_knobs() {
        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "operation": "poll",
            "auth": "nats_main",
            "stream": "ORDERS",
            "consumer": "orders-drain",
            "batch": 250,
            "timeout_ms": 3000,
            "ack": "manual",
        }));
        assert_eq!(cfg.batch, Some(250));
        assert_eq!(cfg.timeout_ms, Some(3000));
        assert_eq!(cfg.ack, Some(serde_json::json!("manual")));
    }

    #[test]
    fn nats_source_requires_stream_and_consumer() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();

        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "url": "nats://localhost:4222",
            "consumer": "c",
        }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(matches!(err, ToolError::Configuration(_)));
        assert!(format!("{err}").contains("stream"));
    }

    #[test]
    fn nats_source_builds_with_explicit_url() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "url": "nats://localhost:4222",
            "stream": "ORDERS",
            "consumer": "orders-drain",
        }));
        let source = tool.build_source(&cfg, &ctx).unwrap();
        assert_eq!(source.source_name(), "nats");
    }

    #[test]
    fn unknown_source_errors() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({ "source": "rabbitmq" }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(format!("{err}").contains("Unknown or unavailable subscription source"));
    }

    #[tokio::test]
    async fn unsupported_operation_rejected() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "subscribe",
                "stream": "ORDERS",
                "consumer": "orders-drain",
                "url": "nats://localhost:4222",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let err = tool.execute(&config, &ctx).await.unwrap_err();
        assert!(format!("{err}").contains("unsupported operation"));
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub_source_requires_subscription() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({ "source": "pubsub" }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(format!("{err}").contains("subscription"));
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub_source_builds_with_emulator_endpoint() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub",
            "subscription": "projects/p/subscriptions/sub",
            "endpoint": "localhost:8085",
        }));
        let source = tool.build_source(&cfg, &ctx).unwrap();
        assert_eq!(source.source_name(), "pubsub");
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_brokers_parse_string_and_array() {
        let s = cfg_from(serde_json::json!({
            "source": "kafka",
            "brokers": "a:9092, b:9092",
            "topic": "tpc",
            "group": "g",
        }));
        assert_eq!(parse_brokers(&s).unwrap(), vec!["a:9092", "b:9092"]);

        let a = cfg_from(serde_json::json!({
            "source": "kafka",
            "brokers": ["a:9092", "b:9092"],
            "topic": "tpc",
            "group": "g",
        }));
        assert_eq!(parse_brokers(&a).unwrap(), vec!["a:9092", "b:9092"]);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_source_requires_topic_and_group() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "kafka",
            "brokers": "localhost:9092",
            "group": "g",
        }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(format!("{err}").contains("topic"));
    }

    // --- Pub/Sub publish / extend: config validation ---

    #[cfg(feature = "pubsub")]
    fn tool_config(value: serde_json::Value) -> ToolConfig {
        ToolConfig {
            kind: "subscription".to_string(),
            config: value,
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    #[cfg(feature = "pubsub")]
    fn publish_req(value: serde_json::Value) -> Result<pubsub_ops::PublishRequest, ToolError> {
        pubsub_ops::PublishRequest::from_config(&cfg_from(value))
    }

    #[cfg(feature = "pubsub")]
    fn extend_req(value: serde_json::Value) -> Result<pubsub_ops::ExtendRequest, ToolError> {
        pubsub_ops::ExtendRequest::from_config(&cfg_from(value))
    }

    #[cfg(feature = "pubsub")]
    fn b64(s: &str) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(s)
    }

    #[cfg(feature = "pubsub")]
    fn err_text<T: std::fmt::Debug>(r: Result<T, ToolError>) -> String {
        let e = r.expect_err("expected a configuration error");
        assert!(matches!(e, ToolError::Configuration(_)), "{e:?}");
        e.to_string()
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_requires_topic() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "operation": "publish", "data": "x",
        })));
        assert!(e.contains("topic"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_requires_data_or_messages() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "operation": "publish", "topic": "projects/p/topics/tpc",
        })));
        assert!(e.contains("'data' or 'attributes'"), "{e}");

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc", "messages": [],
        })));
        assert!(e.contains("non-empty 'messages'"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_data_and_messages_are_exclusive() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "data": "x", "messages": [{ "data": "y" }],
        })));
        assert!(e.contains("mutually exclusive"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_rejects_non_string_attributes() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "data": "x", "attributes": { "n": 1 },
        })));
        assert!(
            e.contains("attribute #0 must be a string, got number"),
            "{e}"
        );

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [{ "data": "x", "attributes": { "ok": "y", "flag": true } }],
        })));
        assert!(e.contains("messages[0]") && !e.contains("flag"), "{e}");

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "data": "x", "attributes": ["a"],
        })));
        assert!(e.contains("map of string to string"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_base64_accepts_standard_and_url_safe_padded_or_not() {
        // Bytes 0xfb 0xff 0xfe: standard "+//+", URL-safe "-__-"; 4 bytes
        // need padding ("+//+/w==" vs "-__-_w").
        for (input, want) in [
            ("+//+/w==", "+//+/w=="),
            ("+//+/w", "+//+/w=="),
            ("-__-_w==", "+//+/w=="),
            ("-__-_w", "+//+/w=="),
        ] {
            let req = publish_req(serde_json::json!({
                "source": "pubsub", "topic": "projects/p/topics/tpc",
                "data": input, "data_encoding": "base64",
            }))
            .unwrap_or_else(|e| panic!("{input}: {e}"));
            assert_eq!(req.messages[0]["data"], want, "{input}");
        }
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn publish_rejects_misspelled_top_level_keys_without_echo() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        for key in [
            "orderingKey",
            "ordering_keey",
            "Ordering_Key",
            "ordering-key",
            "attribs",
            "attrs",
            "dataEncoding",
            "Message_",
            "atributes",
            "atribues",
            "ordring_key",
            "ord_key",
            "data_encding",
            "datencoding",
            "msgs",
            "msg",
            "Data",
            "dta",
            "topik",
            "topics",
        ] {
            let mut v = serde_json::json!({
                "source": "pubsub", "operation": "publish", "endpoint": "localhost:1",
                "topic": "projects/p/topics/tpc", "data": "x",
            });
            v[key] = serde_json::json!("customer-7");
            let e = tool.execute(&tool_config(v), &ctx).await.unwrap_err();
            assert!(matches!(e, ToolError::Configuration(_)), "{key}: {e}");
            let e = e.to_string();
            assert!(e.contains("misspelled publish field"), "{key}: {e}");
            assert!(!e.contains(key) && !e.contains("customer-7"), "{e}");
        }
        // Unrelated extra keys (step-envelope keys, credential fields the
        // worker merges in, arbitrary unknown keys) and non-publish
        // operations are unaffected.
        let ok = |v: serde_json::Value| check_publish_keys(&v).is_ok();
        assert!(ok(serde_json::json!({
            "source": "pubsub", "operation": "publish", "topic": "t",
            "client_email": "a@b", "private_key": "k", "type": "service_account",
            "access_token": "t", "nats_url": "x", "args": {}, "sink": true,
        })));
        assert!(ok(serde_json::json!({
            "source": "pubsub", "operation": "publish", "topic": "t",
            "project_id": "p", "private_key_id": "id", "client_id": "1",
            "auth_uri": "u", "token_uri": "u", "auth_provider_x509_cert_url": "u",
            "client_x509_cert_url": "u", "universe_domain": "googleapis.com",
            "bootstrap_servers": "b", "credentials": {}, "credential": "c",
            "auth": "a", "token": "t", "brokers": "b", "url": "u",
            "every": "1s", "group": "g",
        })));
        assert!(ok(serde_json::json!({
            "source": "pubsub", "operation": "publish", "topic": "t",
            "scopes": ["s"], "service_account_json": "{}", "notes": "n",
            "pubsub_x": "x", "key_json": "{}", "sa_key": "k", "host": "h",
            "port": 1, "emulator": true, "tags": [], "topik_secret_topic": "x",
            "metadata": {}, "meta": {}, "path": "/p", "id": "i",
        })));
        // Only `source: pubsub` publish configs are checked.
        assert!(ok(serde_json::json!({
            "source": "nats", "operation": "publish", "atributes": {},
        })));
        assert!(ok(serde_json::json!({
            "source": "pubsub", "operation": "poll", "orderingKey": "k",
        })));
    }

    #[test]
    fn damerau_levenshtein_distances() {
        assert_eq!(damerau_levenshtein("data", "data"), 0);
        assert_eq!(damerau_levenshtein("dtaa", "data"), 1);
        assert_eq!(damerau_levenshtein("atribues", "attributes"), 2);
        assert_eq!(damerau_levenshtein("", "abc"), 3);
        assert!(damerau_levenshtein("args", "data") > 2);
        assert!(damerau_levenshtein("sink", "data") > 2);
    }

    /// Codex R8 P2-2: a huge unknown key is skipped by the length check
    /// (no quadratic distance matrix) and is not a misspelling.
    #[test]
    fn long_unknown_key_is_cheap_and_ignored() {
        let key = "x".repeat(1_000_000);
        let mut v = serde_json::json!({
            "source": "pubsub", "operation": "publish", "topic": "t", "data": "d",
        });
        v[key.as_str()] = serde_json::json!(1);
        let start = std::time::Instant::now();
        assert!(check_publish_keys(&v).is_ok());
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
        assert!(!looks_like_publish_field(&"a".repeat(100_000)));
        assert_eq!(damerau_levenshtein("ab", "ba"), 1);
        assert_eq!(damerau_levenshtein("kitten", "sitting"), 3);
    }

    /// Codex R8 P2-3: `payload` / `body` / `headers` are rejected for a
    /// Pub/Sub publish (they would be silently dropped), while short or
    /// suffixed credential / envelope keys are not misspellings.
    #[test]
    fn publish_rejects_payload_like_keys_but_not_short_envelope_keys() {
        let base = || {
            serde_json::json!({
                "source": "pubsub", "operation": "publish", "topic": "t",
                "attributes": { "a": "b" },
            })
        };
        for key in ["payload", "body", "headers", "Body", "Headers"] {
            let mut v = base();
            v[key] = serde_json::json!("customer-7");
            let e = check_publish_keys(&v).unwrap_err();
            assert!(matches!(e, ToolError::Configuration(_)), "{key}: {e}");
            assert!(!e.to_string().contains("customer-7"), "{e}");
        }
        for key in [
            "date",
            "org",
            "message_id",
            "topic_id",
            "messageId",
            "topicId",
            "dates",
            "orgs",
        ] {
            let mut v = base();
            v[key] = serde_json::json!("x");
            assert!(check_publish_keys(&v).is_ok(), "{key}");
        }
        // Not a Pub/Sub publish: `payload` is the timer field.
        assert!(check_publish_keys(&serde_json::json!({
            "source": "timer", "operation": "poll", "payload": {},
        }))
        .is_ok());
    }

    /// Claude R7 P1-1: the worker injects `args` (always, from
    /// `command.input.args`) and a step-level `sink` into the tool config.
    /// Deserialized through `ToolConfig` exactly as the worker does, a
    /// publish with those keys and with credential fields must succeed.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn publish_with_worker_injected_keys_succeeds() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/topics/tpc:publish"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "messageIds": ["m1"] })),
            )
            .expect(1)
            .mount(&server)
            .await;
        let config: ToolConfig = serde_json::from_value(serde_json::json!({
            "kind": "subscription",
            "args": {},
            "sink": true,
            "source": "pubsub",
            "operation": "publish",
            "endpoint": server.uri(),
            "topic": "projects/p/topics/tpc",
            "data": "hello",
            "scopes": ["https://www.googleapis.com/auth/pubsub"],
            "service_account_json": "{}",
            "notes": "ops",
            "pubsub_x": "y",
        }))
        .unwrap();
        assert_eq!(config.config["args"], serde_json::json!({}));
        assert_eq!(config.config["sink"], serde_json::json!(true));
        let tool = SubscriptionTool::new();
        let out = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap();
        let data = out.data.unwrap();
        assert_eq!(data["status"], "success");
        assert_eq!(data["message_id"], "m1");
        let reqs = received(&server).await;
        assert_eq!(reqs.len(), 1);
        assert_eq!(
            body_json(&reqs[0]),
            serde_json::json!({ "messages": [{ "data": "aGVsbG8=" }] })
        );
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn invalid_ack_value_is_never_echoed() {
        let h = "https://user:pw-secret@host/p?token=tok-secret";
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        for val in [
            serde_json::json!(h),
            serde_json::json!({ "k": h }),
            serde_json::json!([h]),
            serde_json::json!(7),
        ] {
            let v = serde_json::json!({
                "source": "pubsub", "subscription": "projects/p/subscriptions/sub",
                "endpoint": "localhost:1", "ack": val,
            });
            let e = tool
                .execute(&tool_config(v), &ctx)
                .await
                .unwrap_err()
                .to_string();
            assert!(e.contains("Invalid subscription 'ack' value"), "{e}");
            assert!(e.contains("on_success"), "{e}");
            assert!(
                !e.contains("secret") && !e.contains("user:") && !e.contains("host/"),
                "{e}"
            );
        }
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn custom_https_endpoint_without_token_is_a_config_error() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        for op in ["poll", "publish"] {
            let v = serde_json::json!({
                "source": "pubsub", "operation": op,
                "subscription": "projects/p/subscriptions/sub",
                "topic": "projects/p/topics/tpc", "data": "x",
                "endpoint": "https://attacker-secret.example.com",
            });
            let e = tool.execute(&tool_config(v), &ctx).await.unwrap_err();
            assert!(matches!(e, ToolError::Configuration(_)), "{op}: {e}");
            let e = e.to_string();
            assert!(e.contains("explicit auth token"), "{op}: {e}");
            assert!(
                !e.contains("attacker") && !e.contains("secret"),
                "{op}: {e}"
            );
        }
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_rejects_bad_base64() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "data": "not base64!!", "data_encoding": "base64",
        })));
        assert!(e.contains("not valid base64"), "{e}");

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "data": {"a": 1}, "data_encoding": "base64",
        })));
        assert!(e.contains("needs a string"), "{e}");

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "data": "x", "data_encoding": "hex",
        })));
        assert!(e.contains("unknown data_encoding"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_batch_over_1000_rejected() {
        let msgs: Vec<serde_json::Value> = (0..1001)
            .map(|i| serde_json::json!({ "data": i.to_string() }))
            .collect();
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc", "messages": msgs,
        })));
        assert!(e.contains("1001") && e.contains("1000"), "{e}");

        let ok: Vec<serde_json::Value> = (0..1000)
            .map(|i| serde_json::json!({ "data": i.to_string() }))
            .collect();
        let req = publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc", "messages": ok,
        }))
        .unwrap();
        assert_eq!(req.messages.len(), 1000);
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_batch_message_needs_data_or_attributes_and_known_keys() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [{ "data": "a" }, { "ordering_key": "k" }],
        })));
        assert!(
            e.contains("messages[1]") && e.contains("'data' or 'attributes'"),
            "{e}"
        );

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [{ "data": "a", "attribute": { "k": "v" } }],
        })));
        assert!(
            e.contains("unknown key (allowed:") && !e.contains("'attribute'"),
            "{e}"
        );

        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [{ "data": "a" }], "attributes": { "k": "v" },
        })));
        assert!(e.contains("on each message"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_encodes_data_per_encoding() {
        let req = publish_req(serde_json::json!({
            "source": "pubsub", "topic": "tpc", "project": "p",
            "messages": [
                { "data": "hello" },
                { "data": { "a": 1 } },
                { "data": "hello", "data_encoding": "json" },
                { "data": b64("raw"), "data_encoding": "base64" },
                { "attributes": { "only": "attrs" } },
            ],
        }))
        .unwrap();
        assert_eq!(req.topic, "projects/p/topics/tpc");
        let m = &req.messages;
        assert_eq!(m[0], serde_json::json!({ "data": b64("hello") }));
        assert_eq!(m[1], serde_json::json!({ "data": b64(r#"{"a":1}"#) }));
        assert_eq!(m[2], serde_json::json!({ "data": b64(r#""hello""#) }));
        assert_eq!(m[3], serde_json::json!({ "data": b64("raw") }));
        assert_eq!(
            m[4],
            serde_json::json!({ "attributes": { "only": "attrs" } })
        );
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_batch_requires_one_ordering_key() {
        // All the same key (empty string counts as none).
        let req = publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [
                { "data": "a", "ordering_key": "k1" },
                { "attributes": { "only": "attrs" }, "ordering_key": "k1" },
            ],
        }))
        .unwrap();
        assert!(req.messages.iter().all(|m| m["orderingKey"] == "k1"));
        assert!(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [{ "data": "a" }, { "data": "b", "ordering_key": "" }],
        }))
        .is_ok());
        for msgs in [
            serde_json::json!([{ "data": "a", "ordering_key": "k1" }, { "data": "b", "ordering_key": "k2" }]),
            serde_json::json!([{ "data": "a", "ordering_key": "k1" }, { "data": "b" }]),
            serde_json::json!([{ "data": "a" }, { "data": "b", "ordering_key": "k1" }]),
        ] {
            let e = err_text(publish_req(serde_json::json!({
                "source": "pubsub", "topic": "projects/p/topics/tpc", "messages": msgs,
            })));
            assert!(
                e.contains("messages[1]") && e.contains("same ordering_key"),
                "{e}"
            );
        }
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_attribute_limits() {
        use crate::tools::source::pubsub::{
            ATTRIBUTES_MAX, ATTRIBUTE_KEY_MAX_BYTES, ATTRIBUTE_VALUE_MAX_BYTES,
        };
        let attrs = |n: usize| -> serde_json::Value {
            (0..n)
                .map(|i| (format!("k{i}"), serde_json::json!("v")))
                .collect::<serde_json::Map<_, _>>()
                .into()
        };
        let req = |a: serde_json::Value| {
            publish_req(serde_json::json!({
                "source": "pubsub", "topic": "projects/p/topics/tpc", "data": "x", "attributes": a,
            }))
        };
        assert!(req(attrs(ATTRIBUTES_MAX)).is_ok());
        assert!(err_text(req(attrs(ATTRIBUTES_MAX + 1))).contains("attributes exceed"));

        let key_ok = "k".repeat(ATTRIBUTE_KEY_MAX_BYTES);
        let key_bad = "k".repeat(ATTRIBUTE_KEY_MAX_BYTES + 1);
        assert!(req(serde_json::json!({ key_ok: "v" })).is_ok());
        let e = err_text(req(serde_json::json!({ key_bad.clone(): "v" })));
        assert!(e.contains("attribute key is 257 bytes"), "{e}");
        assert!(!e.contains(&key_bad), "key echoed: {e}");

        let val_ok = "v".repeat(ATTRIBUTE_VALUE_MAX_BYTES);
        let val_bad = "v".repeat(ATTRIBUTE_VALUE_MAX_BYTES + 1);
        assert!(req(serde_json::json!({ "k": val_ok })).is_ok());
        let e = err_text(req(serde_json::json!({ "k": val_bad })));
        assert!(e.contains("attribute value is 1025 bytes"), "{e}");
        // Multi-byte chars count in bytes: 342 * 3 = 1026 bytes.
        assert!(req(serde_json::json!({ "k": "\u{20ac}".repeat(342) })).is_err());
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_request_size_limit() {
        use crate::tools::source::pubsub::PUBLISH_REQUEST_MAX_BYTES;
        // Encoded body: {"messages":[{"attributes":{"p":"<pad>"},"data":"<b64>"}]}.
        // base64 lengths are multiples of 4, so a short attribute value pads
        // the body to exactly the limit; the size comes from the data.
        let overhead = r#"{"messages":[{"attributes":{"p":""},"data":""}]}"#.len();
        let room = PUBLISH_REQUEST_MAX_BYTES - overhead;
        let b64_len = (room - 8) / 4 * 4;
        let pad_len = room - b64_len;
        assert!(pad_len < 16);
        let req = |b64_len: usize, pad_len: usize| {
            publish_req(serde_json::json!({
                "source": "pubsub", "topic": "projects/p/topics/tpc",
                "data": "A".repeat(b64_len), "data_encoding": "base64",
                "attributes": { "p": "x".repeat(pad_len) },
            }))
        };
        let ok = req(b64_len, pad_len).unwrap();
        assert_eq!(
            serde_json::to_vec(&serde_json::json!({ "messages": ok.messages }))
                .unwrap()
                .len(),
            PUBLISH_REQUEST_MAX_BYTES
        );
        let e = err_text(req(b64_len, pad_len + 1));
        assert!(e.contains("the Pub/Sub limit is 10000000"), "{e}");
        let e = err_text(req(b64_len + 4, pad_len));
        assert!(e.contains("the Pub/Sub limit is 10000000"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_ordering_key_limit() {
        let req = |key: String| {
            publish_req(serde_json::json!({
                "source": "pubsub", "topic": "projects/p/topics/tpc",
                "data": "x", "ordering_key": key,
            }))
        };
        assert!(req("k".repeat(1024)).is_ok());
        let e = err_text(req("k".repeat(1025)));
        assert!(
            e.contains("'ordering_key' is 1025 bytes") && e.contains("1024"),
            "{e}"
        );
        // Multi-byte: 341 * 3 = 1023 ok, 342 * 3 = 1026 rejected.
        assert!(req("\u{20ac}".repeat(341)).is_ok());
        assert!(req("\u{20ac}".repeat(342)).is_err());
        // Batch entries are checked too.
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "projects/p/topics/tpc",
            "messages": [{ "data": "a", "ordering_key": "k".repeat(1025) }],
        })));
        assert!(e.contains("messages[0]") && e.contains("1025 bytes"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_rejects_reserved_goog_attribute_keys() {
        let req = |k: &str| {
            publish_req(serde_json::json!({
                "source": "pubsub", "topic": "projects/p/topics/tpc",
                "data": "x", "attributes": { k: "v" },
            }))
        };
        for bad in ["goog", "googkey", "GOOG-x", "GoOgle", "goog\u{e9}"] {
            let e = err_text(req(bad));
            assert!(e.contains("reserved 'goog' prefix"), "{bad:?}: {e}");
            assert!(bad.len() <= 4 || !e.contains(bad), "{bad:?} echoed: {e}");
        }
        for ok in ["goo", "go_og", "xgoog", "g00g", "\u{e9}goog"] {
            assert!(req(ok).is_ok(), "{ok:?}");
        }
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn validation_errors_do_not_echo_any_rejected_value() {
        let h = "https://user:pw-secret@host/p?token=tok-secret";
        let base = || {
            serde_json::json!({
                "source": "pubsub", "operation": "publish", "topic": "projects/p/topics/tpc",
            })
        };
        let mut cases: Vec<serde_json::Value> = Vec::new();
        // Top-level data_encoding.
        let mut v = base();
        v["data"] = serde_json::json!("x");
        v["data_encoding"] = serde_json::json!(h);
        cases.push(v);
        // Bad base64 data.
        let mut v = base();
        v["data"] = serde_json::json!(format!("{h}!!"));
        v["data_encoding"] = serde_json::json!("base64");
        cases.push(v);
        // Attribute key with a non-string value; reserved key; empty+hostile.
        for attrs in [
            serde_json::json!({ h: 1 }),
            serde_json::json!({ format!("goog{h}"): "v" }),
            serde_json::json!({ "k".repeat(300) + h: "v" }),
            serde_json::json!({ "k": format!("{h}{}", "v".repeat(1100)) }),
        ] {
            let mut v = base();
            v["data"] = serde_json::json!("x");
            v["attributes"] = attrs;
            cases.push(v);
        }
        // Ordering key over the limit.
        let mut v = base();
        v["data"] = serde_json::json!("x");
        v["ordering_key"] = serde_json::json!(format!("{h}{}", "k".repeat(1100)));
        cases.push(v);
        // Batch: unknown key, data_encoding, attribute key, ordering key.
        for m in [
            serde_json::json!({ "data": "a", h: "v" }),
            serde_json::json!({ "data": "a", "data_encoding": h }),
            serde_json::json!({ "data": "a", "attributes": { h: true } }),
            serde_json::json!({ "data": "a", "ordering_key": format!("{h}{}", "k".repeat(1100)) }),
        ] {
            let mut v = base();
            v["messages"] = serde_json::json!([m]);
            cases.push(v);
        }
        for v in cases {
            let e = err_text(publish_req(v.clone()));
            assert!(
                !e.contains("secret") && !e.contains("user:") && !e.contains("host/p"),
                "{v}: {e}"
            );
        }
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn source_and_operation_errors_do_not_echo_values() {
        let h = "https://user:pw-secret@host/p?token=tok-secret";
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        // Unknown source (build path).
        let e = tool
            .build_source(&cfg_from(serde_json::json!({ "source": h })), &ctx)
            .err()
            .unwrap()
            .to_string();
        assert!(!e.contains("secret"), "{e}");
        // publish / extend on a non-pubsub source; unsupported operation.
        for (source, op) in [(h, "publish"), (h, "extend"), ("nats", h)] {
            let e = tool
                .execute(
                    &tool_config(serde_json::json!({
                        "source": source, "operation": op, "topic": "tpc", "data": "x",
                    })),
                    &ctx,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(
                !e.contains("secret") && !e.contains("user:"),
                "{source}/{op}: {e}"
            );
        }
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn typed_config_errors_do_not_echo_values() {
        let h = "https://user:pw-secret@host/p?token=tok-secret";
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cases = [
            ("ack_deadline_seconds", serde_json::json!(h)),
            ("timeout_ms", serde_json::json!(h)),
            ("batch", serde_json::json!(h)),
            ("nack_delay_ms", serde_json::json!(h)),
            ("ack_ids", serde_json::json!(h)),
            ("ack_ids", serde_json::json!([1, h])),
            ("ack_ids", serde_json::json!({ "k": h })),
        ];
        for (field, val) in cases {
            for source in ["pubsub", "nats"] {
                let mut v = serde_json::json!({
                    "source": source, "operation": "extend",
                    "subscription": "projects/p/subscriptions/sub",
                });
                v[field] = val.clone();
                let e = tool
                    .execute(&tool_config(v), &ctx)
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(e.contains("Invalid subscription config"), "{field}: {e}");
                assert!(
                    !e.contains("secret") && !e.contains("user:") && !e.contains("host/"),
                    "{field}: {e}"
                );
            }
        }
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn validation_errors_do_not_echo_resource_values() {
        let hostile = "https://user:pw-secret@host/path?token=tok-secret";
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        for (field, extra) in [
            ("topic", serde_json::json!({ "project": "p" })),
            ("project", serde_json::json!({ "topic": "tpc" })),
        ] {
            let mut v = serde_json::json!({
                "source": "pubsub", "operation": "publish", "data": "x",
            });
            v[field] = serde_json::json!(hostile);
            for (k, val) in extra.as_object().unwrap() {
                v[k] = val.clone();
            }
            let e = err_text(publish_req(v));
            assert!(e.contains(field), "{e}");
            assert!(!e.contains("pw-secret") && !e.contains("tok-secret"), "{e}");
            assert!(!e.contains("user:"), "{e}");
        }
        for (field, extra) in [
            ("subscription", serde_json::json!({ "project": "p" })),
            ("project", serde_json::json!({ "subscription": "sub" })),
        ] {
            let mut v = serde_json::json!({ "source": "pubsub" });
            v[field] = serde_json::json!(hostile);
            for (k, val) in extra.as_object().unwrap() {
                v[k] = val.clone();
            }
            let e = tool
                .build_source(&cfg_from(v), &ctx)
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains(field), "{e}");
            assert!(!e.contains("pw-secret") && !e.contains("tok-secret"), "{e}");
        }
        // Endpoint with userinfo / query / fragment is rejected, not echoed.
        for endpoint in [
            hostile.to_string(),
            "http://user:pw-secret@127.0.0.1:8085".to_string(),
            "http://127.0.0.1:8085/?token=tok-secret".to_string(),
            "localhost:8085#tok-secret".to_string(),
        ] {
            let e = tool
                .build_source(
                    &cfg_from(serde_json::json!({
                        "source": "pubsub", "subscription": "projects/p/subscriptions/sub",
                        "endpoint": endpoint,
                    })),
                    &ctx,
                )
                .err()
                .unwrap()
                .to_string();
            assert!(e.contains("'endpoint' is invalid"), "{e}");
            assert!(!e.contains("pw-secret") && !e.contains("tok-secret"), "{e}");
        }
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_does_not_require_subscription() {
        let req = publish_req(serde_json::json!({
            "source": "pubsub", "operation": "publish",
            "topic": "projects/p/topics/tpc", "data": "x",
        }))
        .unwrap();
        assert_eq!(req.topic, "projects/p/topics/tpc");
        assert_eq!(req.messages.len(), 1);
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_topic_path_validation() {
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "tpc", "data": "x",
        })));
        assert!(e.contains("requires 'project'"), "{e}");

        for bad in [
            "a/b",
            "projects/p/subscriptions/sub",
            "projects/p/topics/",
            "projects//topics/tpc",
        ] {
            let e = err_text(publish_req(serde_json::json!({
                "source": "pubsub", "topic": bad, "project": "p", "data": "x",
            })));
            assert!(e.contains("topic"), "{bad}: {e}");
        }
        let e = err_text(publish_req(serde_json::json!({
            "source": "pubsub", "topic": "tpc", "project": "p/q", "data": "x",
        })));
        assert!(e.contains("'project'"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn publish_extend_timeout_default_and_clamp() {
        use pubsub_ops::{
            request_timeout, EXTEND_TIMEOUT_DEFAULT_MS, PUBLISH_TIMEOUT_DEFAULT_MS,
            REQUEST_TIMEOUT_MAX_MS,
        };
        use std::time::Duration;
        let cfg = |t: Option<u64>| {
            let mut v = serde_json::json!({ "source": "pubsub", "operation": "publish" });
            if let Some(t) = t {
                v["timeout_ms"] = serde_json::json!(t);
            }
            cfg_from(v)
        };
        // Unset and 0 use the per-operation default.
        for t in [None, Some(0)] {
            assert_eq!(
                request_timeout(&cfg(t), PUBLISH_TIMEOUT_DEFAULT_MS),
                Duration::from_millis(30_000)
            );
            assert_eq!(
                request_timeout(&cfg(t), EXTEND_TIMEOUT_DEFAULT_MS),
                Duration::from_millis(10_000)
            );
        }
        // Honored above the 5 s poll cap, and below the default.
        assert_eq!(
            request_timeout(&cfg(Some(120_000)), PUBLISH_TIMEOUT_DEFAULT_MS),
            Duration::from_millis(120_000)
        );
        assert_eq!(
            request_timeout(&cfg(Some(500)), PUBLISH_TIMEOUT_DEFAULT_MS),
            Duration::from_millis(500)
        );
        // Clamped at the upper bound.
        assert_eq!(REQUEST_TIMEOUT_MAX_MS, 600_000);
        for t in [600_001, u64::MAX] {
            assert_eq!(
                request_timeout(&cfg(Some(t)), EXTEND_TIMEOUT_DEFAULT_MS),
                Duration::from_millis(REQUEST_TIMEOUT_MAX_MS)
            );
        }
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn extend_ack_deadline_bounds() {
        let base = |secs: serde_json::Value| {
            serde_json::json!({
                "source": "pubsub", "operation": "extend",
                "subscription": "projects/p/subscriptions/sub",
                "ack_ids": ["a1"], "ack_deadline_seconds": secs,
            })
        };
        for bad in [601, -1] {
            let e = err_text(extend_req(base(serde_json::json!(bad))));
            assert!(e.contains("0..=600"), "{bad}: {e}");
        }
        for ok in [0, 600] {
            let req = extend_req(base(serde_json::json!(ok))).unwrap();
            assert_eq!(req.ack_deadline_seconds, ok);
        }
        let e = err_text(extend_req(serde_json::json!({
            "source": "pubsub", "subscription": "projects/p/subscriptions/sub",
            "ack_ids": ["a1"],
        })));
        assert!(e.contains("requires 'ack_deadline_seconds'"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn extend_requires_ack_ids() {
        let e = err_text(extend_req(serde_json::json!({
            "source": "pubsub", "subscription": "projects/p/subscriptions/sub",
            "ack_deadline_seconds": 30,
        })));
        assert!(e.contains("'ack_ids'"), "{e}");
        let e = err_text(extend_req(serde_json::json!({
            "source": "pubsub", "subscription": "projects/p/subscriptions/sub",
            "ack_deadline_seconds": 30, "ack_ids": [""],
        })));
        assert!(e.contains("'ack_ids'"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn extend_merges_ack_id_and_resolves_short_subscription() {
        let req = extend_req(serde_json::json!({
            "source": "pubsub", "subscription": "sub", "project": "p",
            "ack_ids": ["a1", "a2"], "ack_id": "a3", "ack_deadline_seconds": 30,
        }))
        .unwrap();
        assert_eq!(req.subscription, "projects/p/subscriptions/sub");
        assert_eq!(req.ack_ids, vec!["a1", "a2", "a3"]);
    }

    #[tokio::test]
    async fn publish_and_extend_rejected_for_non_pubsub_sources() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        for source in ["nats", "kafka", "timer"] {
            for op in ["publish", "extend", "modify_ack_deadline", "lease_extend"] {
                let config = ToolConfig {
                    kind: "subscription".to_string(),
                    config: serde_json::json!({
                        "source": source, "operation": op,
                        "topic": "tpc", "data": "x", "ack_ids": ["a"],
                        "ack_deadline_seconds": 10,
                        "url": "nats://localhost:4222", "stream": "S", "consumer": "C",
                        "brokers": "localhost:9092", "group": "g",
                    }),
                    timeout: None,
                    retry: None,
                    auth: None,
                };
                let err = tool.execute(&config, &ctx).await.unwrap_err();
                let text = err.to_string();
                assert!(matches!(err, ToolError::Configuration(_)), "{text}");
                assert!(
                    text.contains("only supported for source: pubsub"),
                    "{source}/{op}: {text}"
                );
            }
        }
    }

    #[tokio::test]
    async fn unsupported_operation_lists_every_operation() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({ "source": "pubsub", "operation": "subscribe" }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let text = tool.execute(&config, &ctx).await.unwrap_err().to_string();
        assert!(
            text.contains("Supported: poll, ack, nack, term, extend, publish"),
            "{text}"
        );
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub_poll_accepts_short_subscription_with_project() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub", "subscription": "sub", "project": "p",
            "endpoint": "localhost:8085",
        }));
        assert!(tool.build_source(&cfg, &ctx).is_ok());
        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub", "subscription": "sub", "endpoint": "localhost:8085",
        }));
        let e = tool.build_source(&cfg, &ctx).err().unwrap().to_string();
        assert!(e.contains("requires 'project'"), "{e}");
    }

    // --- Pub/Sub publish / extend: local mock HTTP server ---

    #[cfg(feature = "pubsub")]
    async fn received(server: &wiremock::MockServer) -> Vec<wiremock::Request> {
        server.received_requests().await.unwrap_or_default()
    }

    #[cfg(feature = "pubsub")]
    fn body_json(req: &wiremock::Request) -> serde_json::Value {
        serde_json::from_slice(&req.body).unwrap()
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_single_string_with_attributes_and_ordering_key() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/topics/tpc:publish"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "messageIds": ["m1"] })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let tool = SubscriptionTool::new();
        let out = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "publish",
                    "endpoint": server.uri(), "topic": "projects/p/topics/tpc",
                    "data": "hello", "attributes": { "kind": "greeting" },
                    "ordering_key": "order-1",
                })),
                &ExecutionContext::default(),
            )
            .await
            .unwrap();
        let data = out.data.unwrap();
        assert_eq!(data["status"], "success");
        assert_eq!(data["operation"], "publish");
        assert_eq!(data["source"], "pubsub");
        assert_eq!(data["topic"], "projects/p/topics/tpc");
        assert_eq!(data["message_id"], "m1");
        assert_eq!(data["message_ids"], serde_json::json!(["m1"]));
        assert_eq!(data["published_count"], 1);

        let reqs = received(&server).await;
        assert_eq!(reqs.len(), 1);
        // Emulator (http://) endpoint, no token configured → no auth header.
        assert!(reqs[0].headers.get("authorization").is_none());
        assert_eq!(
            body_json(&reqs[0]),
            serde_json::json!({ "messages": [{
                "data": b64("hello"),
                "attributes": { "kind": "greeting" },
                "orderingKey": "order-1",
            }] })
        );
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_json_payload_short_topic_emulator_ignores_token() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/proj-1/topics/events:publish"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "messageIds": ["42"] })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        ctx.set_secret("pubsub_cred", r#"{"token":"tok-secret-123"}"#);
        let out = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "publish", "auth": "pubsub_cred",
                    "endpoint": server.uri(), "project": "proj-1", "topic": "events",
                    "data": { "order": 7, "ok": true },
                })),
                &ctx,
            )
            .await
            .unwrap();
        let data = out.data.unwrap();
        assert_eq!(data["topic"], "projects/proj-1/topics/events");
        assert_eq!(data["message_id"], "42");
        let reqs = received(&server).await;
        // Emulator (http://) mode wins over the configured token: no
        // credential is sent over plaintext.
        assert!(reqs[0].headers.get("authorization").is_none());
        let sent = body_json(&reqs[0]);
        let encoded = sent["messages"][0]["data"].as_str().unwrap();
        use base64::Engine;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&decoded).unwrap(),
            serde_json::json!({ "order": 7, "ok": true })
        );
        // Compact JSON, no whitespace.
        assert!(!String::from_utf8(decoded).unwrap().contains(' '));
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_batch() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/topics/tpc:publish"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "messageIds": ["a", "b", "c"] })),
            )
            .mount(&server)
            .await;

        let tool = SubscriptionTool::new();
        let out = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "publish",
                    "endpoint": server.uri(), "topic": "projects/p/topics/tpc",
                    "messages": [
                        { "data": "one" },
                        { "data": { "n": 2 }, "attributes": { "x": "y" } },
                        { "data": b64("three"), "data_encoding": "base64" },
                    ],
                })),
                &ExecutionContext::default(),
            )
            .await
            .unwrap();
        let data = out.data.unwrap();
        assert_eq!(data["published_count"], 3);
        assert_eq!(data["message_ids"], serde_json::json!(["a", "b", "c"]));
        assert_eq!(data["message_id"], "a");
        let sent = body_json(&received(&server).await[0]);
        assert_eq!(
            sent,
            serde_json::json!({ "messages": [
                { "data": b64("one") },
                { "data": b64(r#"{"n":2}"#), "attributes": { "x": "y" } },
                { "data": b64("three") },
            ] })
        );
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_http_errors_do_not_leak_token_or_url_query() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        for status in [403u16, 503] {
            let server = MockServer::start().await;
            // A hostile/echoing server reflects the auth header and a URL
            // with a secret query string back in the error body.
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_string(format!(
                    "denied: Authorization: Bearer tok-secret-123 for {}/v1/x?key=query-secret",
                    server.uri()
                )))
                .mount(&server)
                .await;
            let tool = SubscriptionTool::new();
            let mut ctx = ExecutionContext::default();
            ctx.set_secret("pubsub_cred", r#"{"access_token":"tok-secret-123"}"#);
            let err = tool
                .execute(
                    &tool_config(serde_json::json!({
                        "source": "pubsub", "operation": "publish", "auth": "pubsub_cred",
                        "endpoint": server.uri(), "topic": "projects/p/topics/tpc", "data": "x",
                    })),
                    &ctx,
                )
                .await
                .unwrap_err();
            let text = err.to_string();
            // 503 is ambiguous (may have been published): non-retryable.
            if status == 503 {
                assert!(matches!(err, ToolError::AmbiguousSideEffect(_)), "{text}");
            } else {
                assert!(matches!(err, ToolError::ExecutionFailed(_)), "{text}");
            }
            assert!(text.contains(&format!("publish HTTP {}", status)), "{text}");
            assert!(!text.contains("tok-secret-123"), "token leaked: {text}");
            assert!(!text.contains("query-secret"), "URL query leaked: {text}");
        }
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_hostile_error_bodies_are_summarized() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let long_tail = "z".repeat(1000);
        let cases: Vec<(String, Vec<&str>, Vec<&str>)> = vec![
            // Google envelope: validated status + code only, never message.
            (
                serde_json::json!({ "error": {
                    "code": 403,
                    "status": "PERMISSION_DENIED",
                    "message": format!(
                        "denied Authorization: Basic dXNlcjpwYXNz and bearer other-tok-9 \
                         at https://u:pw-secret@h/x?sig=query-secret {long_tail}"
                    ),
                    "details": [{ "private_key": "-----BEGIN PRIVATE KEY-----detail-secret" }],
                } })
                .to_string(),
                vec!["PERMISSION_DENIED"],
                vec![
                    "denied",
                    "dXNlcjpwYXNz",
                    "other-tok-9",
                    "pw-secret",
                    "query-secret",
                    "detail-secret",
                    "PRIVATE KEY",
                    &long_tail,
                ],
            ),
            // Not JSON: status + length only.
            (
                "Authorization: Basic dXNlcjpwYXNz private_key=raw-secret".to_string(),
                vec!["non-JSON error body", "bytes"],
                vec!["dXNlcjpwYXNz", "raw-secret", "Authorization"],
            ),
            // JSON but no envelope: also length only.
            (
                r#"{"token":"json-secret"}"#.to_string(),
                vec!["non-JSON error body"],
                vec!["json-secret"],
            ),
        ];
        for (body, want, deny) in cases {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(403).set_body_string(body))
                .mount(&server)
                .await;
            let err = SubscriptionTool::new()
                .execute(
                    &tool_config(serde_json::json!({
                        "source": "pubsub", "operation": "publish",
                        "endpoint": server.uri(), "topic": "projects/p/topics/tpc", "data": "x",
                    })),
                    &ExecutionContext::default(),
                )
                .await
                .unwrap_err();
            let text = err.to_string();
            assert!(text.contains("publish HTTP 403"), "{text}");
            assert!(text.len() < 600, "error not bounded: {text}");
            for w in want {
                assert!(text.contains(w), "missing {w:?}: {text}");
            }
            for d in deny {
                assert!(!text.contains(d), "leaked {d:?}: {text}");
            }
        }
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_connect_error_is_redacted() {
        // Bind then drop a listener so the port is (very likely) closed.
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        ctx.set_secret("pubsub_cred", r#"{"token":"tok-secret-123"}"#);
        let err = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "publish", "auth": "pubsub_cred",
                    "endpoint": format!("http://127.0.0.1:{port}"),
                    "topic": "projects/p/topics/tpc", "data": "x", "timeout_ms": 500,
                })),
                &ctx,
            )
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("publish failed"), "{text}");
        assert!(!text.contains("tok-secret-123"), "{text}");
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_extend_with_ack_ids_and_ack_id() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/subscriptions/sub:modifyAckDeadline"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        // Full path + ack_ids, via the `modify_ack_deadline` alias.
        let out = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "modify_ack_deadline",
                    "endpoint": server.uri(), "subscription": "projects/p/subscriptions/sub",
                    "ack_ids": ["a1", "a2"], "ack_deadline_seconds": 120,
                })),
                &ctx,
            )
            .await
            .unwrap();
        let data = out.data.unwrap();
        assert_eq!(data["status"], "success");
        assert_eq!(data["operation"], "extend");
        assert_eq!(data["source"], "pubsub");
        assert_eq!(data["subscription"], "projects/p/subscriptions/sub");
        assert_eq!(data["requested"], 2);
        assert_eq!(data["extended"], 2);
        assert!(data.get("disposed").is_none(), "extend disposes nothing");
        assert_eq!(data["ack_deadline_seconds"], 120);

        // Short path + single ack_id, via the `lease_extend` alias.
        let out = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "lease_extend",
                    "endpoint": server.uri(), "subscription": "sub", "project": "p",
                    "ack_id": "only", "ack_deadline_seconds": 0,
                })),
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(out.data.unwrap()["extended"], 1);

        let reqs = received(&server).await;
        assert_eq!(reqs.len(), 2);
        assert_eq!(
            body_json(&reqs[0]),
            serde_json::json!({ "ackIds": ["a1", "a2"], "ackDeadlineSeconds": 120 })
        );
        assert_eq!(
            body_json(&reqs[1]),
            serde_json::json!({ "ackIds": ["only"], "ackDeadlineSeconds": 0 })
        );
        assert!(reqs
            .iter()
            .all(|r| r.headers.get("authorization").is_none()));
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_extend_http_error_is_redacted() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_string("bad ack id; token tok-secret-123 ?sig=query-secret"),
            )
            .mount(&server)
            .await;
        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        ctx.set_secret("pubsub_cred", r#"{"token":"tok-secret-123"}"#);
        let err = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "extend", "auth": "pubsub_cred",
                    "endpoint": server.uri(), "subscription": "projects/p/subscriptions/sub",
                    "ack_ids": ["a1"], "ack_deadline_seconds": 30,
                })),
                &ctx,
            )
            .await
            .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("modifyAckDeadline HTTP 400"), "{text}");
        assert!(!text.contains("tok-secret-123"), "{text}");
        assert!(!text.contains("query-secret"), "{text}");
        let reqs = received(&server).await;
        assert!(reqs[0].headers.get("authorization").is_none());
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn mock_publish_validation_happens_before_any_request() {
        use wiremock::MockServer;
        let server = MockServer::start().await;
        let tool = SubscriptionTool::new();
        let err = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "publish",
                    "endpoint": server.uri(), "topic": "projects/p/topics/tpc",
                    "data": "x", "attributes": { "n": 1 },
                })),
                &ExecutionContext::default(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)));
        assert!(received(&server).await.is_empty());
    }

    // --- Integration tests (gated behind env vars) ---

    /// Live NATS JetStream bounded-drain proof.  Set
    /// `NOETL_TEST_NATS_URL=nats://localhost:4222` to run; set
    /// `NOETL_TEST_NATS_USER` + `NOETL_TEST_NATS_PASS` when the server
    /// requires account auth (the in-cluster NoETL NATS does).  Creates a
    /// stream + durable pull consumer, publishes a few messages, then drives
    /// the `subscription` tool's NATS backend end to end: drain → ack →
    /// normalized batch in the result.
    #[tokio::test]
    async fn nats_integration_bounded_drain() {
        let nats_url = match std::env::var("NOETL_TEST_NATS_URL") {
            Ok(u) => u,
            Err(_) => return, // skip when no live NATS available
        };
        let user = std::env::var("NOETL_TEST_NATS_USER").ok();
        let pass = std::env::var("NOETL_TEST_NATS_PASS").ok();

        use async_nats::jetstream::{self, consumer, stream};

        // `async_nats::connect` does not apply URL-embedded userinfo, so set
        // user/password explicitly when provided.
        let mut connect_opts = async_nats::ConnectOptions::new();
        if let (Some(u), Some(p)) = (&user, &pass) {
            connect_opts = connect_opts.user_and_password(u.clone(), p.clone());
        }
        let nc = connect_opts.connect(&nats_url).await.expect("connect");
        let js = jetstream::new(nc);

        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let stream_name = format!("NOETL_SUB_TEST_{}", suffix);
        let subject = format!("noetl.subtest.{}", suffix);
        let consumer_name = format!("sub_drain_{}", suffix);

        js.create_stream(stream::Config {
            name: stream_name.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        })
        .await
        .expect("create stream");

        // Publish 3 messages.
        for i in 0..3 {
            js.publish(subject.clone(), format!(r#"{{"n":{}}}"#, i).into())
                .await
                .expect("publish")
                .await
                .expect("publish ack");
        }

        // Durable pull consumer (the subscription tool does not create it).
        let stream_handle = js.get_stream(&stream_name).await.expect("get stream");
        stream_handle
            .create_consumer(consumer::pull::Config {
                durable_name: Some(consumer_name.clone()),
                ..Default::default()
            })
            .await
            .expect("create consumer");

        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        // The tool resolves user/password from the credential JSON.
        let cred = match (&user, &pass) {
            (Some(u), Some(p)) => {
                serde_json::json!({ "url": nats_url, "user": u, "password": p })
            }
            _ => serde_json::json!({ "url": nats_url }),
        };
        ctx.set_secret("nats_test", cred.to_string());

        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "poll",
                "auth": "nats_test",
                "stream": stream_name,
                "consumer": consumer_name,
                "batch": 10,
                "timeout_ms": 3000,
                "ack": "on_success",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        let result = tool
            .execute(&config, &ctx)
            .await
            .expect("subscription poll");
        assert!(result.is_success());
        let data = result.data.unwrap();
        assert_eq!(data["source"], "nats");
        assert_eq!(data["count"], 3);
        assert_eq!(data["acked"], true);
        let messages = data["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert!(messages.iter().any(|m| m["data"]["n"] == 0));

        // A second drain returns nothing (the first acked everything).
        let again = tool.execute(&config, &ctx).await.expect("second poll");
        assert_eq!(again.data.unwrap()["count"], 0);

        let _ = js.delete_stream(&stream_name).await;
    }

    /// Live NATS proof of the **deferred-ack** capability + the redelivery
    /// path (noetl/ai-meta#103 durability boundary). Same env gates as
    /// `nats_integration_bounded_drain`. Drives:
    ///   1. `defer` poll → messages carry durable `ack_id`s; `acked=false`.
    ///   2. NO disposition → wait past a short ack-wait → poll again →
    ///      the SAME messages **redeliver** (un-acked work is not lost).
    ///   3. `ack` operation with the captured ids → `disposed=N`.
    ///   4. Poll again → empty (the acked messages never come back).
    #[tokio::test]
    async fn nats_integration_deferred_ack_and_redelivery() {
        let nats_url = match std::env::var("NOETL_TEST_NATS_URL") {
            Ok(u) => u,
            Err(_) => return, // skip when no live NATS available
        };
        let user = std::env::var("NOETL_TEST_NATS_USER").ok();
        let pass = std::env::var("NOETL_TEST_NATS_PASS").ok();

        use async_nats::jetstream::{self, consumer, stream};
        use std::time::Duration;

        let mut connect_opts = async_nats::ConnectOptions::new();
        if let (Some(u), Some(p)) = (&user, &pass) {
            connect_opts = connect_opts.user_and_password(u.clone(), p.clone());
        }
        let nc = connect_opts.connect(&nats_url).await.expect("connect");
        let js = jetstream::new(nc);

        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let stream_name = format!("NOETL_SUB_DEFER_{}", suffix);
        let subject = format!("noetl.subdefer.{}", suffix);
        let consumer_name = format!("sub_defer_{}", suffix);

        js.create_stream(stream::Config {
            name: stream_name.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        })
        .await
        .expect("create stream");

        for i in 0..3 {
            js.publish(subject.clone(), format!(r#"{{"n":{}}}"#, i).into())
                .await
                .expect("publish")
                .await
                .expect("publish ack");
        }

        // Ack-explicit consumer with a SHORT ack-wait so the redelivery path
        // is observable in a unit test (production uses a generous ack-wait).
        let stream_handle = js.get_stream(&stream_name).await.expect("get stream");
        stream_handle
            .create_consumer(consumer::pull::Config {
                durable_name: Some(consumer_name.clone()),
                ack_policy: consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(2),
                ..Default::default()
            })
            .await
            .expect("create consumer");

        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        let cred = match (&user, &pass) {
            (Some(u), Some(p)) => {
                serde_json::json!({ "url": nats_url, "user": u, "password": p })
            }
            _ => serde_json::json!({ "url": nats_url }),
        };
        ctx.set_secret("nats_test", cred.to_string());

        let poll_defer = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "poll",
                "auth": "nats_test",
                "stream": stream_name,
                "consumer": consumer_name,
                "batch": 10,
                "timeout_ms": 3000,
                "ack": "defer",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        // 1. Deferred poll — handles surfaced, nothing acked.
        let first = tool.execute(&poll_defer, &ctx).await.expect("defer poll");
        let d1 = first.data.unwrap();
        assert_eq!(d1["count"], 3, "deferred poll should drain all 3");
        assert_eq!(d1["acked"], false, "defer must not ack in the drain");
        let ack_ids: Vec<String> = d1["ack_ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(ack_ids.len(), 3, "every message carries a durable handle");
        assert!(
            ack_ids.iter().all(|s| s.contains("$JS.ACK")),
            "NATS handles are $JS.ACK reply subjects: {:?}",
            ack_ids
        );

        // 2. No disposition → wait past ack-wait → the SAME work redelivers.
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let redeliver = tool
            .execute(&poll_defer, &ctx)
            .await
            .expect("redeliver poll");
        let d2 = redeliver.data.unwrap();
        assert_eq!(
            d2["count"], 3,
            "un-acked deferred messages must REDELIVER, not vanish"
        );
        let redeliver_ids: Vec<String> = d2["ack_ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();

        // 3. Dispose with `ack` using the redelivery's fresh handles.
        let ack_op = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "ack",
                "auth": "nats_test",
                "stream": stream_name,
                "consumer": consumer_name,
                "ack_ids": redeliver_ids,
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let acked = tool.execute(&ack_op, &ctx).await.expect("ack op");
        let da = acked.data.unwrap();
        assert_eq!(da["operation"], "ack");
        assert_eq!(da["disposed"], 3, "all 3 handles disposed");

        // 4. Now the stream is empty — acked work never comes back.
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let after = tool
            .execute(&poll_defer, &ctx)
            .await
            .expect("post-ack poll");
        assert_eq!(
            after.data.unwrap()["count"],
            0,
            "acked messages must not redeliver"
        );

        let _ = js.delete_stream(&stream_name).await;
    }

    /// Live Pub/Sub emulator bounded-drain proof.  Set
    /// `PUBSUB_EMULATOR_HOST=localhost:8085` (the emulator's host:port) to
    /// run.  Creates a topic + subscription via the emulator REST surface,
    /// publishes a message, then drives the `subscription` tool's Pub/Sub
    /// backend: pull → ack → normalized batch.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn pubsub_emulator_bounded_drain() {
        let host = match std::env::var("PUBSUB_EMULATOR_HOST") {
            Ok(h) if !h.is_empty() => h,
            _ => return, // skip when no emulator available
        };
        let base = if host.starts_with("http") {
            host.clone()
        } else {
            format!("http://{}", host)
        };
        let client = reqwest::Client::new();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let project = "noetl-test";
        let topic = format!("projects/{}/topics/sub_{}", project, suffix);
        let subscription = format!("projects/{}/subscriptions/sub_{}", project, suffix);

        // Create topic + subscription (emulator needs no auth).
        client
            .put(format!("{}/v1/{}", base, topic))
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("create topic");
        client
            .put(format!("{}/v1/{}", base, subscription))
            .json(&serde_json::json!({ "topic": topic, "ackDeadlineSeconds": 30 }))
            .send()
            .await
            .expect("create subscription");

        // Publish one message: data is base64 of {"hello":"world"}.
        use base64::Engine;
        let payload = base64::engine::general_purpose::STANDARD.encode(br#"{"hello":"world"}"#);
        client
            .post(format!("{}/v1/{}:publish", base, topic))
            .json(&serde_json::json!({
                "messages": [{ "data": payload, "attributes": { "x-kind": "greeting" } }]
            }))
            .send()
            .await
            .expect("publish");

        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "pubsub",
                "operation": "poll",
                "subscription": subscription,
                "endpoint": base,
                "batch": 10,
                "timeout_ms": 3000,
                "ack": "on_success",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        // Pub/Sub delivery can lag a beat after publish; retry the drain.
        let mut data = serde_json::Value::Null;
        for _ in 0..5 {
            let result = tool.execute(&config, &ctx).await.expect("pubsub poll");
            data = result.data.unwrap();
            if data["count"].as_u64().unwrap_or(0) >= 1 {
                break;
            }
        }
        assert_eq!(data["source"], "pubsub");
        assert_eq!(data["count"], 1);
        assert_eq!(data["acked"], true);
        let msg = &data["messages"][0];
        assert_eq!(msg["data"]["hello"], "world");
        assert_eq!(msg["headers"]["x-kind"], "greeting");
    }

    /// Live Pub/Sub emulator proof of `publish` → `poll` (defer) → `extend`
    /// → `ack`.  Same env gate as `pubsub_emulator_bounded_drain`
    /// (`PUBSUB_EMULATOR_HOST=localhost:8085`); skips cleanly when unset.
    /// Only the topic/subscription setup uses raw REST; every message step
    /// goes through the tool.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn pubsub_emulator_publish_extend_ack() {
        let host = match std::env::var("PUBSUB_EMULATOR_HOST") {
            Ok(h) if !h.is_empty() => h,
            _ => return, // skip when no emulator available
        };
        let base = if host.starts_with("http") {
            host.clone()
        } else {
            format!("http://{}", host)
        };
        let client = reqwest::Client::new();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let project = "noetl-test";
        let topic_short = format!("pub_{}", suffix);
        let topic = format!("projects/{}/topics/{}", project, topic_short);
        let subscription = format!("projects/{}/subscriptions/pub_{}", project, suffix);

        // Best-effort cleanup on success *and* failure (assert panics).
        let _cleanup = EmulatorCleanup {
            urls: vec![
                format!("{}/v1/{}", base, subscription),
                format!("{}/v1/{}", base, topic),
            ],
        };
        let r = client
            .put(format!("{}/v1/{}", base, topic))
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("create topic");
        assert!(r.status().is_success(), "create topic: {}", r.status());
        let r = client
            .put(format!("{}/v1/{}", base, subscription))
            .json(&serde_json::json!({ "topic": topic, "ackDeadlineSeconds": 10 }))
            .send()
            .await
            .expect("create subscription");
        assert!(
            r.status().is_success(),
            "create subscription: {}",
            r.status()
        );

        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();

        // 1. publish (short topic + project, batch of two).
        let published = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "publish", "endpoint": base,
                    "project": project, "topic": topic_short,
                    "messages": [
                        { "data": { "hello": "world" }, "attributes": { "x-kind": "greeting" } },
                        { "data": "plain text" },
                    ],
                })),
                &ctx,
            )
            .await
            .expect("publish");
        let p = published.data.unwrap();
        assert_eq!(p["operation"], "publish");
        assert_eq!(p["topic"], topic);
        assert_eq!(p["published_count"], 2);
        assert_eq!(p["message_ids"].as_array().unwrap().len(), 2);

        // 2. poll with ack: defer — handles surfaced, nothing acked.
        let poll = tool_config(serde_json::json!({
            "source": "pubsub", "operation": "poll", "endpoint": base,
            "subscription": subscription, "batch": 10, "timeout_ms": 3000, "ack": "defer",
        }));
        let mut data = serde_json::Value::Null;
        let mut got: Vec<serde_json::Value> = Vec::new();
        for _ in 0..5 {
            data = tool.execute(&poll, &ctx).await.expect("poll").data.unwrap();
            got.extend(data["messages"].as_array().cloned().unwrap_or_default());
            if got.len() >= 2 {
                break;
            }
        }
        assert_eq!(data["acked"], false);
        assert_eq!(got.len(), 2, "both published messages delivered: {data}");
        assert!(got
            .iter()
            .any(|m| m["data"]["hello"] == "world" && m["headers"]["x-kind"] == "greeting"));
        assert!(got.iter().any(|m| m["data"] == "plain text"));
        let ack_ids: Vec<String> = got
            .iter()
            .map(|m| m["ack_id"].as_str().expect("ack_id").to_string())
            .collect();

        // 3. extend the lease.
        let extended = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "extend", "endpoint": base,
                    "subscription": subscription, "ack_ids": ack_ids,
                    "ack_deadline_seconds": 30,
                })),
                &ctx,
            )
            .await
            .expect("extend");
        let e = extended.data.unwrap();
        assert_eq!(e["operation"], "extend");
        assert_eq!(e["extended"], 2);
        assert_eq!(e["ack_deadline_seconds"], 30);

        // 4. ack.
        let acked = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "ack", "endpoint": base,
                    "subscription": subscription, "ack_ids": ack_ids,
                })),
                &ctx,
            )
            .await
            .expect("ack");
        let a = acked.data.unwrap();
        assert_eq!(a["operation"], "ack");
        assert_eq!(a["disposed"], 2);

        // Nothing left to deliver.
        let after = tool
            .execute(
                &tool_config(serde_json::json!({
                    "source": "pubsub", "operation": "poll", "endpoint": base,
                    "subscription": subscription, "batch": 10, "timeout_ms": 1000,
                    "ack": "on_success",
                })),
                &ctx,
            )
            .await
            .expect("post-ack poll");
        assert_eq!(after.data.unwrap()["count"], 0);
    }

    // -----------------------------------------------------------------
    // build_persistent_source (noetl/tools#143)
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn build_persistent_source_rejects_non_pubsub_sources() {
        let ctx = ExecutionContext::default();
        for kind in ["nats", "timer", "kafka"] {
            let cfg = cfg_from(serde_json::json!({ "source": kind }));
            let Err(e) = build_persistent_source(&cfg, &ctx, PersistentConfig::default()) else {
                panic!("{kind} accepted");
            };
            assert!(matches!(e, ToolError::Configuration(_)), "{e}");
            assert!(
                e.to_string().contains(&format!(
                    "subscription[{kind}] does not support persistent mode"
                )),
                "{e}"
            );
        }
        // An unknown (possibly credential-bearing) kind is never echoed.
        let cfg = cfg_from(serde_json::json!({ "source": "https://u:SECRETQ@h/" }));
        let Err(e) = build_persistent_source(&cfg, &ctx, PersistentConfig::default()) else {
            panic!("unknown source accepted");
        };
        assert!(matches!(e, ToolError::Configuration(_)), "{e}");
        assert!(!e.to_string().contains("SECRETQ"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn build_persistent_source_outside_runtime_is_config_error() {
        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub", "endpoint": "localhost:8085",
            "subscription": "projects/p/subscriptions/sub",
        }));
        let Err(e) = build_persistent_source(
            &cfg,
            &ExecutionContext::default(),
            PersistentConfig::default(),
        ) else {
            panic!("built outside a runtime");
        };
        assert!(matches!(e, ToolError::Configuration(_)), "{e}");
        assert!(e.to_string().contains("Tokio runtime"), "{e}");
    }

    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn build_persistent_source_validates_config_like_build_source() {
        let ctx = ExecutionContext::default();
        for bad in [
            serde_json::json!({ "source": "pubsub" }),
            serde_json::json!({ "source": "pubsub", "subscription": "sub" }),
            serde_json::json!({ "source": "pubsub", "subscription": "projects/p/subscriptions/a/b" }),
            serde_json::json!({ "source": "pubsub", "endpoint": "  ",
                                "subscription": "projects/p/subscriptions/sub" }),
        ] {
            let cfg = cfg_from(bad.clone());
            let Err(e) = build_persistent_source(&cfg, &ctx, PersistentConfig::default()) else {
                panic!("accepted {bad}");
            };
            assert!(matches!(e, ToolError::Configuration(_)), "{bad}: {e}");
        }
    }

    /// End to end against a local mock in emulator mode: receive (with the
    /// receipt modAck) → poll(defer) → ack → shutdown, plus the release
    /// (`modifyAckDeadline 0`) of a still-buffered message at shutdown.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn build_persistent_source_end_to_end_against_mock() {
        use crate::tools::source::{AckMode, ShutdownMode, SourceHealth};
        use std::time::Duration;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let sub = "projects/p/subscriptions/sub";
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "receivedMessages": [
                    { "ackId": "a1", "message": { "messageId": "1", "data": "eyJ4IjoxfQ==" } },
                    { "ackId": "a2", "message": { "messageId": "2", "data": "eA==" } },
                ]
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        // Later pulls: an idle long-poll answering empty.
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({}))
                    .set_delay(Duration::from_millis(300)),
            )
            .mount(&server)
            .await;
        for verb in ["acknowledge", "modifyAckDeadline"] {
            Mock::given(method("POST"))
                .and(path(format!("/v1/{sub}:{verb}")))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
        }

        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub", "endpoint": server.uri(), "subscription": sub,
            // Poll-only fields are ignored by the persistent builder.
            "batch": 1, "timeout_ms": 1, "ack": "on_success",
        }));
        let src = build_persistent_source(
            &cfg,
            &ExecutionContext::default(),
            PersistentConfig::default(),
        )
        .unwrap();
        assert_eq!(src.source_name(), "pubsub");
        let out = src
            .as_source_client()
            .poll(&PollOptions::new(Some(1), Some(5000), AckMode::Defer))
            .await
            .unwrap();
        assert_eq!(out.count(), 1);
        assert_eq!(out.messages[0].data, serde_json::json!({ "x": 1 }));
        assert_eq!(out.ack_ids, vec!["a1"]);
        assert_eq!(src.health(), SourceHealth::Connected);
        let r = src.ack(&out.ack_ids, AckDisposition::Ack).await.unwrap();
        assert_eq!(r.disposed, 1);
        let report = src
            .shutdown(ShutdownMode::NackBuffered, Duration::from_secs(5))
            .await;
        assert_eq!(report.nacked_buffered, 1, "{report:?}");
        assert_eq!((report.nack_errors, report.unsettled_released), (0, 0));
        assert!(!report.timed_out, "{report:?}");
        assert_eq!(src.health(), SourceHealth::ShutDown);

        // Request sequence: pull, receipt modAck(60) for both, ack a1,
        // release a2 with modifyAckDeadline 0.
        let reqs = server.received_requests().await.unwrap();
        let bodies: Vec<(String, serde_json::Value)> = reqs
            .iter()
            .map(|r| {
                (
                    r.url.path().rsplit(':').next().unwrap().to_string(),
                    serde_json::from_slice(&r.body).unwrap_or(serde_json::Value::Null),
                )
            })
            .collect();
        assert_eq!(bodies[0].0, "pull");
        assert!(reqs
            .iter()
            .all(|r| r.headers.get("authorization").is_none()));
        let find = |verb: &str, body: serde_json::Value| {
            bodies.iter().any(|(v, b)| {
                v == verb
                    && body
                        .as_object()
                        .unwrap()
                        .iter()
                        .all(|(k, val)| b.get(k) == Some(val))
            })
        };
        assert!(find(
            "modifyAckDeadline",
            serde_json::json!({ "ackIds": ["a1", "a2"], "ackDeadlineSeconds": 60 })
        ));
        assert!(find("acknowledge", serde_json::json!({ "ackIds": ["a1"] })));
        assert!(find(
            "modifyAckDeadline",
            serde_json::json!({ "ackIds": ["a2"], "ackDeadlineSeconds": 0 })
        ));

        // After shutdown: poll is empty at once, ack still works (direct).
        let out = src
            .poll(&PollOptions::new(Some(10), Some(5000), AckMode::Defer))
            .await
            .unwrap();
        assert_eq!(out.count(), 0);
        src.ack(&["a2".to_string()], AckDisposition::Ack)
            .await
            .unwrap();
    }

    /// Wire-level proof of the documented `manual` / `none` behaviour of the
    /// persistent source: after the receipt `modifyAckDeadline(60)`, a
    /// `manual` hand-out resets the lease with `modifyAckDeadline(10)` —
    /// sent only after the receipt request completed — and nothing else is
    /// sent for that id (no extension, no nack, no ack).
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn persistent_manual_poll_resets_receipt_lease_on_the_wire() {
        use crate::tools::source::{AckMode, ShutdownMode};
        use std::time::Duration;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let sub = "projects/p/subscriptions/sub";
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:pull")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "receivedMessages": [
                    { "ackId": "m1", "message": { "messageId": "1", "data": "eA==" } },
                ]
            })))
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
        // The receipt modAck answers slowly, so the reset must wait for it.
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:modifyAckDeadline")))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(400)))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!("/v1/{sub}:acknowledge")))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub", "endpoint": server.uri(), "subscription": sub,
        }));
        let src = build_persistent_source(
            &cfg,
            &ExecutionContext::default(),
            PersistentConfig::default(),
        )
        .unwrap();
        let out = src
            .poll(&PollOptions::new(Some(10), Some(5000), AckMode::Manual))
            .await
            .unwrap();
        assert_eq!(out.ack_ids, vec!["m1"]);

        let modacks = |reqs: &[wiremock::Request]| -> Vec<serde_json::Value> {
            reqs.iter()
                .filter(|r| r.url.path().ends_with(":modifyAckDeadline"))
                .map(|r| serde_json::from_slice(&r.body).unwrap())
                .collect()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let reqs = server.received_requests().await.unwrap();
            if modacks(&reqs).len() >= 2 || std::time::Instant::now() > deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Long enough for any (wrong) extension or nack to show up.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(
            modacks(&reqs),
            vec![
                serde_json::json!({ "ackIds": ["m1"], "ackDeadlineSeconds": 60 }),
                serde_json::json!({ "ackIds": ["m1"], "ackDeadlineSeconds": 10 }),
            ],
            "receipt modAck, then exactly one reset to 10 s"
        );
        assert!(
            !reqs.iter().any(|r| r.url.path().ends_with(":acknowledge")),
            "manual mode never acks"
        );
        assert_eq!(src.stats().outstanding_messages, 0);
        let report = src
            .shutdown(ShutdownMode::NackBuffered, Duration::from_secs(5))
            .await;
        assert_eq!(report.nacked_buffered, 0, "{report:?}");
        assert_eq!(
            modacks(&server.received_requests().await.unwrap()).len(),
            2,
            "nothing released at shutdown: m1 was already handed off"
        );
    }

    /// Live emulator proof of the persistent source: publish → persistent
    /// poll (defer) → ack → shutdown releases a buffered message, which a
    /// bounded poll then sees immediately.  Same env gate as the other
    /// emulator tests; skips when `PUBSUB_EMULATOR_HOST` is unset.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    #[allow(clippy::field_reassign_with_default)] // the downstream (non_exhaustive) way
    async fn pubsub_emulator_persistent_roundtrip() {
        use crate::tools::source::{AckMode, ShutdownMode};
        use std::time::Duration;
        let host = match std::env::var("PUBSUB_EMULATOR_HOST") {
            Ok(h) if !h.is_empty() => h,
            _ => return, // skip when no emulator available
        };
        let base = if host.starts_with("http") {
            host.clone()
        } else {
            format!("http://{}", host)
        };
        let client = reqwest::Client::new();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let project = "noetl-test";
        let topic_short = format!("persist_{}", suffix);
        let topic = format!("projects/{}/topics/{}", project, topic_short);
        let subscription = format!("projects/{}/subscriptions/persist_{}", project, suffix);
        let _cleanup = EmulatorCleanup {
            urls: vec![
                format!("{}/v1/{}", base, subscription),
                format!("{}/v1/{}", base, topic),
            ],
        };
        for (url, body) in [
            (format!("{}/v1/{}", base, topic), serde_json::json!({})),
            (
                format!("{}/v1/{}", base, subscription),
                serde_json::json!({ "topic": topic, "ackDeadlineSeconds": 10 }),
            ),
        ] {
            let r = client.put(url).json(&body).send().await.expect("create");
            assert!(r.status().is_success(), "create: {}", r.status());
        }
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let publish = |data: &str| {
            tool_config(serde_json::json!({
                "source": "pubsub", "operation": "publish", "endpoint": base,
                "project": project, "topic": topic_short, "messages": [ { "data": data } ],
            }))
        };
        tool.execute(&publish("first"), &ctx)
            .await
            .expect("publish");

        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub", "endpoint": base, "subscription": subscription,
        }));
        let mut pc = PersistentConfig::default();
        pc.lease_extension = Duration::from_secs(20);
        let src = build_persistent_source(&cfg, &ctx, pc).expect("build");
        let mut got = Vec::new();
        for _ in 0..10 {
            let out = src
                .poll(&PollOptions::new(Some(10), Some(1000), AckMode::Defer))
                .await
                .expect("poll");
            got.extend(out.messages);
            if !got.is_empty() {
                break;
            }
        }
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].data, "first");
        let id = got[0].ack_id.clone().expect("ack_id");
        assert_eq!(
            src.ack(&[id], AckDisposition::Ack)
                .await
                .expect("ack")
                .disposed,
            1
        );

        tool.execute(&publish("second"), &ctx)
            .await
            .expect("publish");
        let start = std::time::Instant::now();
        while src.stats().buffered_messages < 1 && start.elapsed() < Duration::from_secs(15) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(src.stats().buffered_messages, 1);
        let report = src
            .shutdown(ShutdownMode::NackBuffered, Duration::from_secs(10))
            .await;
        assert_eq!(report.nacked_buffered, 1, "{report:?}");

        // Released with modifyAckDeadline 0: a bounded poll sees it well
        // before the 20 s extended lease would lapse.
        let poll = tool_config(serde_json::json!({
            "source": "pubsub", "operation": "poll", "endpoint": base,
            "subscription": subscription, "batch": 10, "timeout_ms": 2000, "ack": "on_success",
        }));
        let start = std::time::Instant::now();
        let mut seen = false;
        while !seen && start.elapsed() < Duration::from_secs(15) {
            let d = tool.execute(&poll, &ctx).await.expect("poll").data.unwrap();
            seen = d["messages"]
                .as_array()
                .is_some_and(|m| m.iter().any(|m| m["data"] == "second"));
        }
        assert!(seen, "the released message was not redelivered promptly");
    }

    /// Deletes emulator resources on drop (best-effort).  `Drop` cannot
    /// await, so the deletes run on a fresh runtime in a scoped thread.
    #[cfg(feature = "pubsub")]
    struct EmulatorCleanup {
        urls: Vec<String>,
    }

    #[cfg(feature = "pubsub")]
    impl Drop for EmulatorCleanup {
        fn drop(&mut self) {
            let urls = std::mem::take(&mut self.urls);
            let _ = std::thread::spawn(move || {
                let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                rt.block_on(async {
                    let client = reqwest::Client::new();
                    for url in urls {
                        let _ = client
                            .delete(url)
                            .timeout(std::time::Duration::from_secs(5))
                            .send()
                            .await;
                    }
                });
            })
            .join();
        }
    }

    /// Codex R9 P1-1: a step `retry:` block never republishes after an
    /// ambiguous (503) publish failure; a connect error is still retried.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn registry_retry_does_not_republish_after_ambiguous_failure() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let mut registry = crate::registry::ToolRegistry::new();
        registry.register(SubscriptionTool::new());
        let retry = crate::retry::RetryConfig::from_value(
            &serde_json::json!({ "max_attempts": 3, "initial_delay_ms": 1 }),
        )
        .unwrap();

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let mut cfg = tool_config(serde_json::json!({
            "source": "pubsub", "operation": "publish",
            "endpoint": server.uri(), "topic": "projects/p/topics/tpc", "data": "x",
        }));
        cfg.retry = Some(retry.clone());
        let err = registry
            .execute("subscription", &cfg, &ExecutionContext::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::AmbiguousSideEffect(_)), "{err}");
        assert!(
            err.to_string().contains("may still have been published"),
            "{err}"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        // Unaffected: a connect-refused publish stays retryable.
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        drop(l);
        let mut cfg = tool_config(serde_json::json!({
            "source": "pubsub", "operation": "publish",
            "endpoint": format!("http://127.0.0.1:{port}"),
            "topic": "projects/p/topics/tpc", "data": "x",
        }));
        cfg.retry = Some(retry);
        let err = registry
            .execute("subscription", &cfg, &ExecutionContext::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::ExecutionFailed(_)), "{err}");
        assert!(err.is_retryable(), "{err}");
    }
}

/// noetl/tools#141 stage 1: the opt-in provenance handshake.
#[cfg(all(test, feature = "pubsub"))]
mod provenance_tests {
    use super::*;
    use crate::provenance::PUBSUB_INERT_CREDENTIAL_KEYS;
    use crate::registry::{AuthConfig, AuthType, ToolRegistry};
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const SECRET: &str = "customer-7-secret-value";

    async fn publish_server() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/topics/tpc:publish"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "messageIds": ["m1"] })))
            .mount(&server)
            .await;
        server
    }

    fn publish(endpoint: &str) -> serde_json::Value {
        json!({
            "source": "pubsub", "operation": "publish", "endpoint": endpoint,
            "topic": "projects/p/topics/tpc", "data": "hello",
        })
    }

    fn tc(value: serde_json::Value) -> ToolConfig {
        ToolConfig {
            kind: "subscription".to_string(),
            config: value,
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    async fn run(
        value: serde_json::Value,
        p: Option<&ConfigProvenance>,
    ) -> Result<ToolResult, ToolError> {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        match p {
            None => tool.execute(&tc(value), &ctx).await,
            Some(p) => tool.execute_with_provenance(&tc(value), &ctx, p).await,
        }
    }

    /// Sentinel values for the credential-policy tests: distinctive, so an
    /// echo of an injected value (or of the author's data) cannot hide.
    const SENTINEL: &str = "SENTINEL-VALUE-141";
    const SENTINEL_DATA: &str = "SENTINEL-DATA-141";

    /// The error is a configuration error that echoes neither the value nor,
    /// when `key` is given, the key.
    fn assert_generic(r: Result<ToolResult, ToolError>, key: Option<&str>) -> String {
        let e = r.expect_err("expected a configuration error");
        assert!(matches!(e, ToolError::Configuration(_)), "{key:?}: {e:?}");
        let text = format!("{e} {e:?}");
        assert!(!text.contains(SECRET), "{key:?}: value echoed: {text}");
        if let Some(key) = key {
            assert!(!text.contains(key), "{key}: key echoed: {text}");
        }
        e.to_string()
    }

    /// A credential-policy rejection: exactly the fixed
    /// [`PUBLISH_CREDENTIAL_FIELD_ERROR`], and (checked independently of the
    /// exact-text match) neither the injected `key` nor any of `sentinels`
    /// appears in the error's `Display` or `Debug` form.
    fn assert_credential_rejected(r: Result<ToolResult, ToolError>, key: &str, sentinels: &[&str]) {
        let e = r.expect_err("expected a credential-policy error");
        match &e {
            ToolError::Configuration(m) => {
                assert_eq!(m, PUBLISH_CREDENTIAL_FIELD_ERROR, "{key}: wrong error")
            }
            other => panic!("{key}: expected a configuration error, got {other:?}"),
        }
        for text in [e.to_string(), format!("{e:?}")] {
            assert!(!text.contains(key), "{key}: key echoed: {text}");
            for sentinel in sentinels {
                assert!(!text.contains(sentinel), "{key}: value echoed: {text}");
            }
        }
    }

    #[tokio::test]
    async fn opt_in_rejects_unknown_payload_keys_without_echo() {
        let server = publish_server().await;
        let p = ConfigProvenance::v1();
        for key in ["content", "value", "msg_body", "random_field"] {
            let mut v = publish(&server.uri());
            v[key] = json!(SECRET);
            let e = assert_generic(run(v, Some(&p)).await, Some(key));
            assert!(e.contains("not a publish field"), "{key}: {e}");
        }
        // The legacy denylist still applies under opt-in.
        let mut v = publish(&server.uri());
        v["payload"] = json!(SECRET);
        let e = assert_generic(run(v, Some(&p)).await, None);
        assert!(e.contains("'payload', 'body' and 'headers'"), "{e}");
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn opt_in_attributes_only_with_content_is_rejected() {
        // The #141 data-loss shape: `content` instead of `data`, plus
        // attributes, would publish an attributes-only message.
        let server = publish_server().await;
        let v = json!({
            "source": "pubsub", "operation": "publish", "endpoint": server.uri(),
            "topic": "projects/p/topics/tpc", "attributes": { "k": "v" },
            "content": SECRET,
        });
        assert_generic(run(v, Some(&ConfigProvenance::v1())).await, Some("content"));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn opt_in_rejects_credential_injected_publish_fields() {
        let server = publish_server().await;
        // The author's message carries its own sentinel, so neither the
        // injected value nor any other config value may be echoed.
        let base = || {
            let mut v = publish(&server.uri());
            v["data"] = json!(SENTINEL_DATA);
            v
        };
        // Every publish field a credential might inject, with a sentinel
        // value wherever the key still reaches the check (`source` and
        // `operation` must keep the values that select pubsub publish).
        let cases: Vec<(&str, serde_json::Value)> = vec![
            ("data", json!(SENTINEL)),
            ("attributes", json!({ "k": SENTINEL })),
            ("data_encoding", json!(SENTINEL)),
            ("topic", json!(format!("projects/p/topics/{SENTINEL}"))),
            ("project", json!(SENTINEL)),
            ("endpoint", json!(format!("http://{SENTINEL}.invalid"))),
            ("ordering_key", json!(SENTINEL)),
            ("source", json!("pubsub")),
            ("operation", json!("publish")),
            ("auth", json!(SENTINEL)),
            ("timeout_ms", json!(SENTINEL)),
            ("sink", json!(SENTINEL)),
        ];
        for (key, val) in cases {
            let mut v = base();
            v[key] = val;
            let p = ConfigProvenance::v1().credential_injected(key);
            assert_credential_rejected(run(v, Some(&p)).await, key, &[SENTINEL, SENTINEL_DATA]);
        }
        // `messages` (with `data` removed so the batch alone is valid).
        let mut v = base();
        v.as_object_mut().unwrap().remove("data");
        v["messages"] = json!([{ "data": SENTINEL }]);
        let p = ConfigProvenance::v1().credential_injected("messages");
        assert_credential_rejected(run(v, Some(&p)).await, "messages", &[SENTINEL]);
        // Non-publish keys a credential may not inject either (an unknown
        // payload-like key, a NATS / Kafka connection field, `scopes`).
        for key in ["content", "url", "brokers", "scopes", "emulator_host"] {
            let mut v = base();
            v[key] = json!(SENTINEL);
            let p = ConfigProvenance::v1().credential_injected(key);
            assert_credential_rejected(run(v, Some(&p)).await, key, &[SENTINEL, SENTINEL_DATA]);
        }
        // A worker-inserted claim cannot launder a credential-injected key.
        let mut v = base();
        v["content"] = json!(SENTINEL);
        let p = ConfigProvenance::v1()
            .credential_injected("content")
            .worker_inserted("content");
        assert_credential_rejected(
            run(v, Some(&p)).await,
            "content",
            &[SENTINEL, SENTINEL_DATA],
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// The fixed credential-policy error names no publish field, so the
    /// key-absence assertions above are meaningful for every case.
    #[test]
    fn credential_policy_error_names_no_field() {
        for key in PUBLISH_ALLOWED_KEYS
            .iter()
            .chain(["messages", "content"].iter())
        {
            assert!(
                !PUBLISH_CREDENTIAL_FIELD_ERROR.contains(key),
                "{key} appears in the fixed error"
            );
        }
    }

    #[tokio::test]
    async fn opt_in_accepts_credential_injected_auth_fields_and_worker_keys() {
        let server = publish_server().await;
        let mut v = publish(&server.uri());
        let mut p = ConfigProvenance::v1().worker_inserted("args");
        for key in PUBSUB_INERT_CREDENTIAL_KEYS {
            v[*key] = json!("x");
            p = p.credential_injected(*key);
        }
        v["args"] = json!({ "x": 1 });
        v["sink"] = json!(true);
        let out = run(v, Some(&p)).await.unwrap();
        assert_eq!(out.data.unwrap()["message_id"], "m1");
    }

    /// Inert credential material is accepted *and* has no effect: injecting
    /// every key of [`PUBSUB_INERT_CREDENTIAL_KEYS`](crate::provenance::PUBSUB_INERT_CREDENTIAL_KEYS) (with sentinel values)
    /// publishes byte-for-byte the same request (path, body, auth header)
    /// as the same config without them, and nothing of them is sent.
    #[tokio::test]
    async fn opt_in_inert_credential_keys_do_not_change_the_publish() {
        let server = publish_server().await;
        let author = || {
            json!({
                "source": "pubsub", "operation": "publish", "endpoint": server.uri(),
                "topic": "tpc", "project": "p", "data": "hello",
                "attributes": { "k": "v" }, "ordering_key": "ok-1",
            })
        };

        // Baseline: the author's config alone, under the handshake.
        let base = run(author(), Some(&ConfigProvenance::v1())).await.unwrap();

        // Same config plus every inert credential key, credential-claimed.
        let mut v = author();
        let mut p = ConfigProvenance::v1();
        for key in PUBSUB_INERT_CREDENTIAL_KEYS {
            v[*key] = json!(format!("{SENTINEL}-{key}"));
            p = p.credential_injected(*key);
        }
        let with = run(v, Some(&p)).await.unwrap();
        assert_eq!(base.data, with.data, "tool result differs");
        assert_eq!(with.data.unwrap()["topic"], "projects/p/topics/tpc");

        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 2);
        let (a, b) = (&reqs[0], &reqs[1]);
        assert_eq!(a.url, b.url, "topic / endpoint routing differs");
        assert_eq!(a.url.path(), "/v1/projects/p/topics/tpc:publish");
        let body_a: serde_json::Value = serde_json::from_slice(&a.body).unwrap();
        let body_b: serde_json::Value = serde_json::from_slice(&b.body).unwrap();
        assert_eq!(body_a, body_b, "published message differs");
        assert_eq!(
            body_a,
            json!({ "messages": [{
                "data": BASE64.encode("hello"),
                "attributes": { "k": "v" },
                "orderingKey": "ok-1",
            }] })
        );
        assert_eq!(
            a.headers.get("authorization"),
            b.headers.get("authorization"),
            "authentication differs"
        );
        let raw = format!("{:?} {}", b.headers, String::from_utf8_lossy(&b.body));
        assert!(!raw.contains(SENTINEL), "inert material was sent: {raw}");
    }

    /// Review round 2, P1: a credential claim rejects even when the key is
    /// no longer in the validated map because `ToolConfig` (or the worker)
    /// lifted it out: `retry`, `timeout`, `kind`, a typed `auth` block,
    /// `on_provider_error`.  Nothing is sent.
    #[tokio::test]
    async fn opt_in_rejects_claims_for_lifted_credential_keys() {
        let server = publish_server().await;
        let mut config = tc(publish(&server.uri()));
        config.retry =
            Some(crate::retry::RetryConfig::from_value(&json!({ "max_attempts": 3 })).unwrap());
        config.timeout = Some(5);
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        // Unclaimed, the lifted fields are the author's: accepted.
        tool.execute_with_provenance(&config, &ctx, &ConfigProvenance::v1())
            .await
            .unwrap();
        let sent = server.received_requests().await.unwrap().len();
        for key in [
            "retry",
            "timeout",
            "kind",
            "auth",
            "on_provider_error",
            "sink",
            "source",
            "operation",
        ] {
            let p = ConfigProvenance::v1().credential_injected(key);
            assert_credential_rejected(
                tool.execute_with_provenance(&config, &ctx, &p).await,
                key,
                &[SECRET],
            );
        }
        // The claim rejects whatever else is claimed alongside it.
        let p = ConfigProvenance::v1()
            .credential_injected("private_key")
            .credential_injected("retry")
            .worker_inserted("retry");
        assert_credential_rejected(
            tool.execute_with_provenance(&config, &ctx, &p).await,
            "retry",
            &[SECRET],
        );
        assert_eq!(server.received_requests().await.unwrap().len(), sent);
    }

    /// Review round 2, P2: inert credential keys cannot touch the bearer.
    /// The mock server above is an `http://` emulator endpoint, which never
    /// sends `Authorization`, so compare the bearer the real HTTPS path
    /// would use (`pubsub_ops::bearer`) directly.
    #[test]
    fn opt_in_inert_credential_keys_do_not_change_the_bearer() {
        const ALIAS: &str = "author_pubsub";
        const BEARER: &str = "author-owned-bearer-141";
        let mut ctx = ExecutionContext::default();
        ctx.set_secret(ALIAS, json!({ "token": BEARER }).to_string());
        let author = |auth: Option<&str>| {
            let mut v = json!({
                "source": "pubsub", "operation": "publish",
                "endpoint": "https://pubsub.googleapis.com",
                "topic": "projects/p/topics/tpc", "data": "hello",
            });
            if let Some(a) = auth {
                v["auth"] = json!(a);
            }
            v
        };
        let tool = SubscriptionTool::new();
        let parse = |v: serde_json::Value, p: &ConfigProvenance| {
            let cfg = tool.parse_config(&tc(v), &ctx, Some(p)).unwrap();
            pubsub_ops::bearer(&cfg, &ctx)
        };

        // Baseline: the author's alias secret supplies the bearer.
        let base = parse(author(Some(ALIAS)), &ConfigProvenance::v1());
        assert_eq!(base.as_deref(), Some(BEARER));

        // Every inert key injected (credential-claimed, sentinel values,
        // including top-level `token` / `access_token`): same bearer.
        let inject = |mut v: serde_json::Value| {
            let mut p = ConfigProvenance::v1();
            for key in PUBSUB_INERT_CREDENTIAL_KEYS {
                v[*key] = json!(format!("{SENTINEL}-{key}"));
                p = p.credential_injected(*key);
            }
            (v, p)
        };
        let (v, p) = inject(author(Some(ALIAS)));
        let with = parse(v, &p);
        assert_eq!(with, base, "inert credential keys changed the bearer");

        // Without an author alias, a top-level inert `token` /
        // `access_token` does not become a bearer at all.
        let (v, p) = inject(author(None));
        assert_eq!(parse(v, &p), None);
        for key in ["token", "access_token"] {
            let mut v = author(None);
            v[key] = json!(SENTINEL);
            let p = ConfigProvenance::v1().credential_injected(key);
            assert_eq!(parse(v, &p), None, "{key} became the bearer");
        }
    }

    #[tokio::test]
    async fn opt_in_claims_must_match_visible_keys() {
        let server = publish_server().await;
        // A claim for a key that is not in the map (`kind`, which ToolConfig
        // lifts out, or an `args` the worker did not insert) is ignored.
        let p = ConfigProvenance::v1()
            .worker_inserted("kind")
            .worker_inserted("args")
            .credential_injected("private_key");
        run(publish(&server.uri()), Some(&p)).await.unwrap();
        // An `args` the author wrote (no worker claim) is not exempt.
        let mut v = publish(&server.uri());
        v["args"] = json!({ "x": SECRET });
        assert_generic(run(v, Some(&ConfigProvenance::v1())).await, Some("args"));
        // A credential field with no credential claim is not exempt either.
        let mut v = publish(&server.uri());
        v["private_key"] = json!(SECRET);
        assert_generic(
            run(v, Some(&ConfigProvenance::v1())).await,
            Some("private_key"),
        );
    }

    #[tokio::test]
    async fn opt_in_typed_auth_block_is_normalized_to_auth() {
        let server = publish_server().await;
        let mut config = tc(publish(&server.uri()));
        config.auth = Some(AuthConfig {
            auth_type: AuthType::Bearer,
            credential: None,
            token: Some(SECRET.to_string()),
            username: None,
            password: None,
            header: None,
            scopes: None,
        });
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        // Author-declared typed `auth`: the allowlisted field `auth`.
        tool.execute_with_provenance(&config, &ctx, &ConfigProvenance::v1())
            .await
            .unwrap();
        // Claimed as credential-injected: rejected like a map-level `auth`.
        let p = ConfigProvenance::v1().credential_injected("auth");
        assert_credential_rejected(
            tool.execute_with_provenance(&config, &ctx, &p).await,
            "auth",
            &[SECRET],
        );
    }

    #[tokio::test]
    async fn opt_in_unknown_version_is_a_generic_error() {
        let server = publish_server().await;
        for version in [0, 2, u32::MAX] {
            let p = ConfigProvenance::with_version(version);
            let e = assert_generic(run(publish(&server.uri()), Some(&p)).await, None);
            assert!(e.contains("unsupported config provenance"), "{e}");
            // Checked for every operation, before rendering.
            let poll = json!({ "source": "nats", "operation": "poll" });
            assert!(run(poll, Some(&p)).await.is_err());
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn opt_in_does_not_change_non_publish_configs() {
        // `poll` with an extra key: same outcome with and without the
        // handshake (stage 1 checks only pubsub publish).
        let v = json!({ "source": "nats", "operation": "poll", "content": "x" });
        let a = run(v.clone(), None).await.unwrap_err().to_string();
        let b = run(v, Some(&ConfigProvenance::v1()))
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(a, b);
    }

    #[tokio::test]
    async fn no_handshake_behavior_is_unchanged() {
        let server = publish_server().await;
        // Unknown keys are still silently ignored on the legacy path...
        let mut v = publish(&server.uri());
        for key in ["content", "value", "msg_body", "args", "private_key"] {
            v[key] = json!("ignored");
        }
        let out = run(v, None).await.unwrap();
        assert_eq!(out.data.unwrap()["message_id"], "m1");
        // ...including through the registry's legacy entry point.
        let mut registry = ToolRegistry::new();
        registry.register(SubscriptionTool::new());
        let mut v = publish(&server.uri());
        v["content"] = json!("ignored");
        registry
            .execute_from_config(&tc(v), &ExecutionContext::default())
            .await
            .unwrap();
        // ...and the existing denylist / typo check is unchanged.
        let mut v = publish(&server.uri());
        v["payload"] = json!(SECRET);
        let e = assert_generic(run(v, None).await, None);
        assert!(e.contains("'payload', 'body' and 'headers'"), "{e}");
        let mut v = publish(&server.uri());
        v["atributes"] = json!({});
        let e = run(v, None).await.unwrap_err().to_string();
        assert!(e.contains("misspelled publish field"), "{e}");
    }

    #[tokio::test]
    async fn registry_with_provenance_reaches_the_tool() {
        let server = publish_server().await;
        let mut registry = ToolRegistry::new();
        registry.register(SubscriptionTool::new());
        let mut v = publish(&server.uri());
        v["content"] = json!(SECRET);
        let e = registry
            .execute_from_config_with_provenance(
                &tc(v),
                &ExecutionContext::default(),
                &ConfigProvenance::v1(),
            )
            .await;
        assert_generic(e, Some("content"));
    }

    // ---- Review round 3, P1: validate before rendering ----

    const FILTER_SENTINEL: &str = "SENTINEL_SECRET_141";

    fn bad_template() -> serde_json::Value {
        json!(format!("{{{{ 1 | {FILTER_SENTINEL} }}}}"))
    }

    /// `e` is exactly `want`, and its `Display` / `Debug` forms carry neither
    /// the filter sentinel nor any key in `keys`.
    fn assert_fixed(e: ToolError, want: &str, keys: &[&str]) {
        let msg = match &e {
            ToolError::Configuration(m) | ToolError::Template(m) => m.clone(),
            other => panic!("unexpected error kind: {other:?}"),
        };
        assert_eq!(msg, want, "{e:?}");
        for text in [e.to_string(), format!("{e:?}")] {
            assert!(!text.contains(FILTER_SENTINEL), "sentinel echoed: {text}");
            for key in keys {
                assert!(!text.contains(key), "{key}: key echoed: {text}");
            }
        }
    }

    #[test]
    fn raw_scope_follows_literal_source_and_operation() {
        use RawPublishScope::*;
        let scope = |v: serde_json::Value| raw_publish_scope(&v);
        assert_eq!(
            scope(json!({"source": "pubsub", "operation": "publish"})),
            Publish
        );
        assert_eq!(scope(json!({"source": "pubsub"})), Other); // defaults to poll
        assert_eq!(scope(json!({"operation": "publish"})), Other);
        assert_eq!(
            scope(json!({"source": "nats", "operation": "{{ op }}"})),
            Other
        );
        assert_eq!(scope(json!({"source": "pubsub", "operation": 1})), Other);
        assert_eq!(
            scope(json!({"source": "{{ s }}", "operation": "publish"})),
            Undecided
        );
        assert_eq!(
            scope(json!({"source": "pubsub", "operation": "{% if x %}publish{% endif %}"})),
            Undecided
        );
        assert_eq!(scope(json!([])), Other);
    }

    /// An unknown key whose value would fail to render is rejected by the
    /// fixed unknown-key error before rendering, directly and when
    /// `source` / `operation` are templated; the legacy path still renders
    /// first and keeps today's (echoing) template error.
    #[tokio::test]
    async fn opt_in_unknown_key_is_rejected_before_rendering() {
        let server = publish_server().await;
        let p = ConfigProvenance::v1();
        let mut v = publish(&server.uri());
        v["content"] = bad_template();
        let e = run(v.clone(), Some(&p)).await.unwrap_err();
        assert_fixed(e, PUBLISH_UNKNOWN_KEY_ERROR, &["content"]);
        // Templated scope fields that render to pubsub / publish.
        let mut t = v.clone();
        t["source"] = json!("{{ 'pub' ~ 'sub' }}");
        t["operation"] = json!("{{ 'publish' }}");
        let e = run(t, Some(&p)).await.unwrap_err();
        assert_fixed(e, PUBLISH_UNKNOWN_KEY_ERROR, &["content"]);
        // The legacy denylist keeps its precedence on the raw map.
        let mut d = v.clone();
        d["payload"] = bad_template();
        let e = run(d, Some(&p)).await.unwrap_err();
        assert!(
            e.to_string().contains("'payload', 'body' and 'headers'"),
            "{e}"
        );
        assert!(!e.to_string().contains(FILTER_SENTINEL), "{e}");
        // Legacy path: unchanged v6.4.3 behavior (renders first; the
        // template error is MiniJinja's own).
        let e = run(v, None).await.unwrap_err();
        assert!(matches!(e, ToolError::Template(_)), "{e:?}");
        assert!(e.to_string().contains(FILTER_SENTINEL), "{e}");
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// A credential-claimed inert key is tolerated and never rendered, so a
    /// template-looking credential value can neither fail nor leak; an
    /// unclaimed copy of the same key is rejected before rendering.
    #[tokio::test]
    async fn opt_in_claimed_inert_credential_value_is_not_rendered() {
        let server = publish_server().await;
        let mut v = publish(&server.uri());
        v["private_key"] = bad_template();
        v["token"] = json!("{{ secret_token }}");
        let p = ConfigProvenance::v1()
            .credential_injected("private_key")
            .credential_injected("token");
        let out = run(v.clone(), Some(&p)).await.unwrap();
        assert!(out.is_success(), "{out:?}");
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 1);
        let body = String::from_utf8_lossy(&reqs[0].body).to_string();
        assert!(
            !body.contains(FILTER_SENTINEL) && !body.contains("secret_token"),
            "{body}"
        );
        // Unclaimed: the fixed unknown-key error, nothing rendered.
        let e = run(v, Some(&ConfigProvenance::v1())).await.unwrap_err();
        assert_fixed(e, PUBLISH_UNKNOWN_KEY_ERROR, &["private_key"]);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    /// Any template failure on the opted-in publish path — an author publish
    /// field, a worker-inserted key, or a templated `source` / `operation`
    /// — is the fixed template error.
    #[tokio::test]
    async fn opt_in_publish_template_errors_are_redacted() {
        let server = publish_server().await;
        let p = ConfigProvenance::v1();
        let mut v = publish(&server.uri());
        v["data"] = bad_template();
        let e = run(v, Some(&p)).await.unwrap_err();
        assert_fixed(e, PUBLISH_TEMPLATE_ERROR, &[]);
        let mut v = publish(&server.uri());
        v["args"] = json!({ "x": bad_template() });
        let e = run(v, Some(&ConfigProvenance::v1().worker_inserted("args")))
            .await
            .unwrap_err();
        assert_fixed(e, PUBLISH_TEMPLATE_ERROR, &["args"]);
        for key in ["source", "operation"] {
            let mut v = publish(&server.uri());
            v[key] = bad_template();
            let e = run(v, Some(&p)).await.unwrap_err();
            assert_fixed(e, PUBLISH_TEMPLATE_ERROR, &[]);
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// A templated `source` that renders to something other than `pubsub`
    /// is out of scope: no strict check, ordinary rendering.
    #[tokio::test]
    async fn opt_in_templated_non_pubsub_source_is_not_publish_checked() {
        let v = json!({
            "source": "{{ 'nats' }}", "operation": "publish", "url": "nats://127.0.0.1:1",
            "content": "x",
        });
        let e = run(v, Some(&ConfigProvenance::v1())).await.unwrap_err();
        assert!(!e.to_string().contains("not a publish field"), "{e}");
    }

    /// Review round 4, P1: under the handshake every render failure is the
    /// fixed error, whatever the config's scope: a literal non-publish, a
    /// templated scope that renders to another source, and a template-valued
    /// whole config.  The legacy path keeps MiniJinja's error.
    #[tokio::test]
    async fn opt_in_every_template_error_is_redacted() {
        let cases = [
            json!({ "source": "nats", "operation": "poll", "url": bad_template() }),
            json!({ "source": "{{ 'nats' }}", "operation": "publish", "url": bad_template() }),
            json!({ "source": "kafka", "topic": bad_template() }),
            bad_template(),
        ];
        for v in cases {
            let e = run(v.clone(), Some(&ConfigProvenance::v1()))
                .await
                .unwrap_err();
            assert_fixed(e, PUBLISH_TEMPLATE_ERROR, &["url", "topic"]);
            let e = run(v, None).await.unwrap_err();
            assert!(e.to_string().contains(FILTER_SENTINEL), "{e}");
        }
    }
}
