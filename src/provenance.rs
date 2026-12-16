//! Worker-supplied config provenance — the opt-in handshake for stricter,
//! provenance-aware config validation
//! ([noetl/tools#141](https://github.com/noetl/tools/issues/141), stage 1).
//!
//! A [`ConfigProvenance`] records which top-level keys of a tool's
//! `ToolConfig.config` map the **caller** (the worker) inserted itself, as
//! opposed to keys the playbook author wrote:
//!
//! * [`worker_inserted`](ConfigProvenance::worker_inserted) — envelope keys
//!   the worker adds (`kind`, a defaulted `args`, ...).
//! * [`credential_injected`](ConfigProvenance::credential_injected) — keys the
//!   worker merged in from a resolved credential's data map.
//!
//! It travels **out of band**: it is passed next to the config through
//! [`Tool::execute_with_provenance`](crate::registry::Tool::execute_with_provenance)
//! / [`ToolRegistry::execute_with_provenance`](crate::registry::ToolRegistry::execute_with_provenance),
//! never inside the config map, and it implements neither `Serialize` nor
//! `Deserialize`, so a playbook, a server payload or a credential cannot forge
//! one.  Callers that keep using `Tool::execute` / `ToolRegistry::execute`
//! get exactly the legacy behavior.
//!
//! The worker also runs [`check_credential_claims`] on the raw config map
//! right after its credential merge, before anything else reads that map
//! (see that function).
//!
//! Currently only the `subscription` tool (`source: pubsub`,
//! `operation: publish`) enforces anything with it, and `task_sequence`
//! forwards per-sub-task provenance (see [`ConfigProvenance::task`]).  Full
//! contract: `docs/subscription-pubsub.md`, "Provenance-aware validation".

use std::collections::BTreeSet;

use crate::error::ToolError;

/// Provenance of the keys in one tool config map (see the module docs).
///
/// Built with [`ConfigProvenance::v1`] and the builder methods:
///
/// ```
/// use noetl_tools::provenance::ConfigProvenance;
///
/// let p = ConfigProvenance::v1()
///     .worker_inserted("args")
///     .credential_injected("private_key")
///     .task(0, "emit", ConfigProvenance::v1().credential_injected("token"));
/// assert!(p.is_worker_inserted("args"));
/// assert!(p.for_task(0, "emit").is_credential_injected("token"));
/// assert!(!p.for_task(1, "emit").is_credential_injected("token"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigProvenance {
    version: u32,
    worker_inserted: BTreeSet<String>,
    credential_injected: BTreeSet<String>,
    tasks: Vec<TaskProvenance>,
}

/// Provenance for one `task_sequence` pipeline entry, keyed by its position
/// and label.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskProvenance {
    index: usize,
    label: String,
    provenance: ConfigProvenance,
}

impl ConfigProvenance {
    /// The handshake version this crate understands.
    pub const CURRENT_VERSION: u32 = 1;

    /// An empty version-1 provenance: the caller opts in and claims no keys.
    pub fn v1() -> Self {
        Self::with_version(1)
    }

    /// An empty provenance with an explicit handshake `version`.  A tool that
    /// enforces provenance rejects a version other than
    /// [`CURRENT_VERSION`](Self::CURRENT_VERSION) with a configuration error
    /// (fail closed; it does not fall back to the legacy behavior).
    pub fn with_version(version: u32) -> Self {
        Self {
            version,
            worker_inserted: BTreeSet::new(),
            credential_injected: BTreeSet::new(),
            tasks: Vec::new(),
        }
    }

    /// The handshake version.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Whether this crate supports [`version`](Self::version).
    pub fn is_supported_version(&self) -> bool {
        self.version == Self::CURRENT_VERSION
    }

    /// Claim that the worker itself inserted top-level `key` (not the author,
    /// not a credential).  Only record keys actually inserted.
    pub fn worker_inserted(mut self, key: impl Into<String>) -> Self {
        self.worker_inserted.insert(key.into());
        self
    }

    /// Claim that top-level `key` was merged in from a resolved credential.
    /// Record only keys the merge actually added (it never overwrites).
    pub fn credential_injected(mut self, key: impl Into<String>) -> Self {
        self.credential_injected.insert(key.into());
        self
    }

    /// Attach the provenance of `task_sequence` pipeline entry `index` whose
    /// label is `label`.  A later entry for the same `(index, label)` wins.
    ///
    /// The child's own version is not authoritative: [`for_task`](Self::for_task)
    /// hands it out with this (the parent's) version, recursively, so a child
    /// can never downgrade an unsupported root handshake to a supported one.
    pub fn task(mut self, index: usize, label: impl Into<String>, provenance: Self) -> Self {
        let label = label.into();
        self.tasks
            .retain(|t| !(t.index == index && t.label == label));
        self.tasks.push(TaskProvenance {
            index,
            label,
            provenance,
        });
        self
    }

    /// Whether `key` carries a worker-inserted claim.
    pub fn is_worker_inserted(&self, key: &str) -> bool {
        self.worker_inserted.contains(key)
    }

    /// Whether `key` carries a credential-injected claim.
    pub fn is_credential_injected(&self, key: &str) -> bool {
        self.credential_injected.contains(key)
    }

    /// The provenance for `task_sequence` entry `index` labeled `label`.
    /// Both must match; otherwise an empty provenance with this version is
    /// returned (the sub-task stays opted in and claims no keys).
    ///
    /// The returned child always carries **this** provenance's version, and
    /// so do its own nested task entries: the root handshake version is
    /// authoritative, so a child recorded with a different version cannot
    /// turn an unsupported root version into a supported one (or the
    /// reverse).
    pub fn for_task(&self, index: usize, label: &str) -> Self {
        self.tasks
            .iter()
            .find(|t| t.index == index && t.label == label)
            .map(|t| t.provenance.clone().into_version(self.version))
            .unwrap_or_else(|| Self::with_version(self.version))
    }

    /// `self` with `version` set on it and, recursively, on every task entry.
    fn into_version(mut self, version: u32) -> Self {
        self.version = version;
        self.tasks = self
            .tasks
            .into_iter()
            .map(|mut t| {
                t.provenance = t.provenance.into_version(version);
                t
            })
            .collect();
        self
    }

    /// Every key carrying a credential-injected claim (present in the map or
    /// not).
    pub(crate) fn credential_injected_keys(&self) -> impl Iterator<Item = &str> {
        self.credential_injected.iter().map(String::as_str)
    }

    /// Whether any credential-injected claim names a key outside
    /// [`PUBSUB_INERT_CREDENTIAL_KEYS`].
    pub(crate) fn has_non_inert_credential_claim(&self) -> bool {
        self.credential_injected_keys()
            .any(|k| !PUBSUB_INERT_CREDENTIAL_KEYS.contains(&k))
    }
}

// ---------------------------------------------------------------------------
// Credential policy shared by the subscription validator and the preflight
// ---------------------------------------------------------------------------

/// Inert credential auth material: the only top-level keys a credential may
/// inject into a Pub/Sub publish config under the provenance handshake.
///
/// The worker flattens a `pubsub`-typed credential's data fields verbatim
/// into the tool config (`auth_alias::apply_source_credential`, after
/// stripping the `auth` alias).  These keys are **tolerated, not consumed**:
/// they are accepted so that existing flattened Pub/Sub credentials keep
/// working once the worker opts in to the handshake, but the publish path
/// never reads them.  Publish authenticates only through the bearer
/// `token` / `access_token` of the context secret named by `auth`
/// (`pubsub_ops::bearer`) or through ambient ADC (`crate::auth::GcpAuth`,
/// `gcp_auth::provider()`), never through these config keys.
///
/// The set is exactly:
/// - the bearer shapes `token` / `access_token` (`pubsub_ops::bearer`'s
///   field names; top-level `token` is the NATS field of `SubscriptionConfig`,
///   read only by the `nats` branch of `build_source`, which `publish` never
///   calls);
/// - the `service_account_json` carrier;
/// - the fields of the two Google credential-file formats this crate's
///   `gcp_auth` parses, as Google / gcloud write them: `service_account`
///   (`type`, `project_id`, `private_key_id`, `private_key`, `client_email`,
///   `client_id`, `auth_uri`, `token_uri`, `auth_provider_x509_cert_url`,
///   `client_x509_cert_url`, `universe_domain`) and `authorized_user`
///   (`client_secret`, `refresh_token`, `quota_project_id`, `account`).
///
/// None of them is a routing, payload or control field: `publish` reads only
/// `topic`, `project`, `endpoint`, `data`, `data_encoding`, `attributes`,
/// `ordering_key`, `messages`, `auth` and `timeout_ms` (`project_id` is not
/// `project`), and none is a `ToolConfig` envelope field (`kind`, `timeout`,
/// `retry`, `auth`) or a worker control key (`sink`, `on_provider_error`).
/// A future stage that wires a real credential-to-auth handoff must
/// re-derive this set from what that handoff consumes.
pub(crate) const PUBSUB_INERT_CREDENTIAL_KEYS: &[&str] = &[
    // Bearer shapes.
    "token",
    "access_token",
    // Service-account JSON carrier.
    "service_account_json",
    // Google `service_account` key file.
    "type",
    "project_id",
    "private_key_id",
    "private_key",
    "client_email",
    "client_id",
    "auth_uri",
    "token_uri",
    "auth_provider_x509_cert_url",
    "client_x509_cert_url",
    "universe_domain",
    // Google `authorized_user` file (gcloud ADC).
    "client_secret",
    "refresh_token",
    "quota_project_id",
    "account",
];

/// Fixed error for a credential-injected key outside
/// [`PUBSUB_INERT_CREDENTIAL_KEYS`].  Names no publish field, so it can never
/// echo the offending key (or its value).
pub(crate) const PUBLISH_CREDENTIAL_FIELD_ERROR: &str =
    "subscription[pubsub] publish: a credential supplied a field that credentials may not \
     set (only inert credential material is tolerated; the key is not echoed; check the \
     step's credential)";

/// Fixed error for a provenance whose handshake version is unsupported.
pub(crate) const UNSUPPORTED_VERSION_ERROR: &str =
    "unsupported config provenance handshake version";

/// Credential-policy **preflight** on the raw, just-merged config map.
///
/// The worker calls this immediately after it merges a resolved credential
/// into the step's tool config, and **before** it reads anything else out of
/// that map: provider-policy extraction (`on_provider_error`), `ToolConfig`
/// deserialization (which lifts `kind`, `timeout`, `retry` and an `auth`
/// block out of the map, and can fail on a malformed `retry`), sink
/// inspection, or retry dispatch.  `raw` is the map exactly as the merge
/// left it (templates unrendered); `provenance` is the same value the worker
/// later passes to
/// [`ToolRegistry::execute_from_config_with_provenance`](crate::registry::ToolRegistry::execute_from_config_with_provenance).
///
/// It rejects, with one fixed generic [`ToolError::Configuration`] that
/// never names a key or echoes a value:
///
/// * an unsupported handshake [`version`](ConfigProvenance::version);
/// * for a config that is, or may be, a Pub/Sub `publish`
///   (`kind: subscription`, unless `source` or `operation` is a literal
///   other than `pubsub` / `publish`), **every** `credential_injected`
///   claim for a key outside the inert credential material set, whether or
///   not that key is still in the map.  A credential claim for `kind`,
///   `source` or `operation` is always rejected, so a credential cannot
///   steer this applicability test;
/// * for `kind: task_sequence`, the same check per pipeline entry
///   `{label: spec}` at position `index` (in `tool_config`, else `tasks`)
///   against [`for_task(index, label)`](ConfigProvenance::for_task),
///   recursing into nested `task_sequence` specs.  Claims on the
///   `task_sequence` envelope itself are judged by the same rule.
///
/// Every other config is accepted unchanged (stage 1 enforces only Pub/Sub
/// publish).  Passing this preflight does not replace the tool-side
/// validation, which still runs on the rendered map at dispatch.
pub fn check_credential_claims(
    raw: &serde_json::Value,
    provenance: &ConfigProvenance,
) -> Result<(), ToolError> {
    check_version(provenance)?;
    let kind = raw
        .as_object()
        .and_then(|m| m.get("kind"))
        .and_then(|v| v.as_str());
    check_claims(raw, kind, provenance)
}

/// [`check_credential_claims`] for a `task_sequence` `ToolConfig.config`,
/// whose `kind` has already been lifted out of the map.
pub(crate) fn check_task_sequence_claims(
    config: &serde_json::Value,
    provenance: &ConfigProvenance,
) -> Result<(), ToolError> {
    check_version(provenance)?;
    check_claims(config, Some("task_sequence"), provenance)
}

fn check_version(p: &ConfigProvenance) -> Result<(), ToolError> {
    if p.is_supported_version() {
        Ok(())
    } else {
        Err(ToolError::Configuration(UNSUPPORTED_VERSION_ERROR.into()))
    }
}

/// The pipeline entries of a `task_sequence` config, in every shape
/// `TaskSequenceTool::parse_tasks` accepts: a bare array, or an object with
/// `tool_config` (preferred) or `tasks`.
pub(crate) fn task_sequence_entries(config: &serde_json::Value) -> Option<&Vec<serde_json::Value>> {
    match config {
        serde_json::Value::Array(a) => Some(a),
        serde_json::Value::Object(m) => m
            .get("tool_config")
            .or_else(|| m.get("tasks"))
            .and_then(|v| v.as_array()),
        _ => None,
    }
}

fn credential_error() -> ToolError {
    ToolError::Configuration(PUBLISH_CREDENTIAL_FIELD_ERROR.into())
}

fn check_claims(
    value: &serde_json::Value,
    kind: Option<&str>,
    p: &ConfigProvenance,
) -> Result<(), ToolError> {
    // A credential may never supply `kind`: reject that claim before `kind`
    // selects the policy branch below, at the root and at every recursive
    // child, so a credential-filled `kind` (any value) cannot steer it.
    if p.is_credential_injected("kind") {
        return Err(credential_error());
    }
    let map = value.as_object();
    match kind {
        Some("task_sequence") => {
            if p.has_non_inert_credential_claim() {
                return Err(credential_error());
            }
            let entries = task_sequence_entries(value);
            for (index, entry) in entries.into_iter().flatten().enumerate() {
                for (label, spec) in entry.as_object().into_iter().flatten() {
                    let child = p.for_task(index, label);
                    let child_kind = spec.get("kind").and_then(|v| v.as_str());
                    check_claims(spec, child_kind, &child)?;
                }
            }
            Ok(())
        }
        Some("subscription") => {
            if p.credential_injected_keys()
                .any(|k| matches!(k, "source" | "operation"))
            {
                return Err(credential_error());
            }
            let literal_other = |key: &str, want: &str| {
                map.and_then(|m| m.get(key))
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| s != want && !s.contains("{{") && !s.contains("{%"))
            };
            if literal_other("source", "pubsub") || literal_other("operation", "publish") {
                return Ok(());
            }
            if p.has_non_inert_credential_claim() {
                return Err(credential_error());
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_and_lookup() {
        let p = ConfigProvenance::v1()
            .worker_inserted("args")
            .credential_injected("token");
        assert_eq!(p.version(), 1);
        assert!(p.is_supported_version());
        assert!(p.is_worker_inserted("args"));
        assert!(!p.is_worker_inserted("token"));
        assert!(p.is_credential_injected("token"));
        assert!(!ConfigProvenance::with_version(2).is_supported_version());
    }

    #[test]
    fn for_task_matches_index_and_label() {
        let child = ConfigProvenance::v1().credential_injected("private_key");
        let p = ConfigProvenance::v1().task(1, "emit", child.clone());
        assert_eq!(p.for_task(1, "emit"), child);
        // Wrong label or wrong index: empty, same version.
        assert_eq!(p.for_task(1, "other"), ConfigProvenance::v1());
        assert_eq!(p.for_task(0, "emit"), ConfigProvenance::v1());
        let p7 = ConfigProvenance::with_version(7).task(0, "a", ConfigProvenance::v1());
        assert_eq!(p7.for_task(3, "a").version(), 7);
        // Replacing an entry.
        let p = p.task(1, "emit", ConfigProvenance::v1());
        assert_eq!(p.for_task(1, "emit"), ConfigProvenance::v1());
    }

    #[test]
    fn for_task_root_version_is_authoritative() {
        // A supported child cannot downgrade an unsupported root ...
        let p = ConfigProvenance::with_version(2).task(
            0,
            "emit",
            ConfigProvenance::v1().credential_injected("private_key"),
        );
        let child = p.for_task(0, "emit");
        assert_eq!(child.version(), 2);
        assert!(!child.is_supported_version());
        assert!(child.is_credential_injected("private_key"));
        // ... nor can an unsupported child change a supported root.
        let p = ConfigProvenance::v1().task(0, "emit", ConfigProvenance::with_version(9));
        assert_eq!(p.for_task(0, "emit").version(), 1);
        // Recursively, through nested task_sequence entries.
        let p = ConfigProvenance::with_version(2).task(
            0,
            "outer",
            ConfigProvenance::v1().task(
                1,
                "inner",
                ConfigProvenance::v1().task(0, "leaf", ConfigProvenance::v1()),
            ),
        );
        let inner = p.for_task(0, "outer").for_task(1, "inner");
        assert_eq!(inner.version(), 2);
        assert_eq!(inner.for_task(0, "leaf").version(), 2);
        assert_eq!(inner.for_task(5, "missing").version(), 2);
    }

    // ---- check_credential_claims (the worker's raw-map preflight) ----

    const SENTINEL: &str = "SENTINEL-VALUE-141";

    fn assert_credential_rejected(r: Result<(), ToolError>, key: &str) {
        let e = r.expect_err("expected the credential-policy error");
        match &e {
            ToolError::Configuration(m) => {
                assert_eq!(m, PUBLISH_CREDENTIAL_FIELD_ERROR, "{key}: wrong error")
            }
            other => panic!("{key}: expected a configuration error, got {other:?}"),
        }
        for text in [e.to_string(), format!("{e:?}")] {
            assert!(!text.contains(key), "{key}: key echoed: {text}");
            assert!(!text.contains(SENTINEL), "{key}: value echoed: {text}");
        }
    }

    /// The raw map as the worker holds it right after the credential merge
    /// (`kind` already inserted, templates unrendered).
    fn raw_publish(extra: serde_json::Value) -> serde_json::Value {
        let mut v = serde_json::json!({
            "kind": "subscription", "source": "pubsub", "operation": "publish",
            "topic": "projects/p/topics/tpc", "data": "hello",
        });
        for (k, val) in extra.as_object().unwrap() {
            v[k] = val.clone();
        }
        v
    }

    /// Fields that `ToolConfig` deserialization or the worker lifts / reads
    /// out of the map before the tool's own validation could see them.
    fn lifted_cases() -> Vec<(&'static str, serde_json::Value)> {
        vec![
            (
                "retry",
                serde_json::json!({ "max_attempts": 5, "note": SENTINEL }),
            ),
            // Malformed: would fail `ToolConfig` deserialization (echoing
            // retry parsing detail) if the preflight did not run first.
            ("retry", serde_json::json!(SENTINEL)),
            ("retry", serde_json::json!({ "max_attempts": SENTINEL })),
            ("timeout", serde_json::json!(SENTINEL)),
            ("timeout", serde_json::json!(5)),
            ("sink", serde_json::json!(true)),
            ("on_provider_error", serde_json::json!(SENTINEL)),
            (
                "auth",
                serde_json::json!({ "type": "bearer", "token": SENTINEL }),
            ),
            (
                "endpoint",
                serde_json::json!(format!("http://{SENTINEL}.invalid")),
            ),
        ]
    }

    #[test]
    fn preflight_rejects_credential_supplied_lifted_fields() {
        for (key, val) in lifted_cases() {
            let raw = raw_publish(serde_json::json!({ key: val }));
            let p = ConfigProvenance::v1().credential_injected(key);
            assert_credential_rejected(check_credential_claims(&raw, &p), key);
        }
        // The malformed retry really would fail (and leak detail) at
        // `ToolConfig` deserialization, which the preflight precedes.
        let raw = raw_publish(serde_json::json!({ "retry": { "max_attempts": SENTINEL } }));
        assert!(serde_json::from_value::<crate::registry::ToolConfig>(raw).is_err());
        // A claim for a key no longer (or never) in the map still rejects.
        for key in ["retry", "timeout", "kind", "source", "operation", "sink"] {
            let p = ConfigProvenance::v1().credential_injected(key);
            assert_credential_rejected(
                check_credential_claims(&raw_publish(serde_json::json!({})), &p),
                key,
            );
        }
    }

    #[test]
    fn preflight_accepts_inert_material_and_out_of_scope_configs() {
        let mut extra = serde_json::Map::new();
        let mut p = ConfigProvenance::v1().worker_inserted("args");
        for key in PUBSUB_INERT_CREDENTIAL_KEYS {
            extra.insert((*key).to_string(), serde_json::json!("x"));
            p = p.credential_injected(*key);
        }
        let raw = raw_publish(serde_json::Value::Object(extra));
        check_credential_claims(&raw, &p).unwrap();
        // Not a Pub/Sub publish (literal source / operation, or another
        // kind): stage 1 does not enforce, so NATS / HTTP credentials pass.
        let nats = serde_json::json!({
            "kind": "subscription", "source": "nats", "operation": "poll", "url": "nats://x",
        });
        let p = ConfigProvenance::v1().credential_injected("url");
        check_credential_claims(&nats, &p).unwrap();
        let poll = raw_publish(serde_json::json!({ "operation": "poll" }));
        check_credential_claims(&poll, &p).unwrap();
        let http = serde_json::json!({ "kind": "http", "url": "https://x" });
        check_credential_claims(&http, &p).unwrap();
        // A templated source / operation may render to pubsub publish:
        // enforced (fail closed).
        let templated = raw_publish(serde_json::json!({ "source": "{{ workload.src }}" }));
        assert_credential_rejected(check_credential_claims(&templated, &p), "url");
        // A credential cannot pick the source to dodge the check.
        let p = ConfigProvenance::v1().credential_injected("source");
        assert_credential_rejected(check_credential_claims(&nats, &p), "source");
    }

    /// Review round 3, P2: a credential claim on `kind` rejects before `kind`
    /// picks the policy branch, whatever value the credential filled in, at
    /// the root and at every nested child, for every sequence shape.
    #[test]
    fn preflight_rejects_credential_claimed_kind_for_any_kind() {
        let p = ConfigProvenance::v1().credential_injected("kind");
        for raw in [
            serde_json::json!({ "kind": "http", "url": "https://x" }),
            serde_json::json!({ "kind": "postgres", "query": "select 1" }),
            serde_json::json!({ "kind": "subscription", "source": "nats", "url": "nats://x" }),
            serde_json::json!({ "kind": 7 }),
            serde_json::json!({ "url": "https://x" }),
        ] {
            assert_credential_rejected(check_credential_claims(&raw, &p), "kind");
        }
        // Nested: a task_sequence child whose `kind` came from credential data.
        let child_kind = || ConfigProvenance::v1().credential_injected("kind");
        for field in ["tool_config", "tasks"] {
            let raw = sequence(
                field,
                serde_json::json!([
                    { "ok": { "kind": "python", "code": "x" } },
                    { "fetch": { "kind": "http", "url": "https://x" } },
                ]),
            );
            let p = ConfigProvenance::v1().task(1, "fetch", child_kind());
            assert_credential_rejected(check_credential_claims(&raw, &p), "kind");
            // The same pipeline without the claim passes.
            check_credential_claims(&raw, &ConfigProvenance::v1()).unwrap();
            // Two levels deep.
            let raw = sequence(
                field,
                serde_json::json!([{ "outer": {
                    "kind": "task_sequence",
                    field: [{ "fetch": { "kind": "http", "url": "https://x" } }],
                } }]),
            );
            let p = ConfigProvenance::v1().task(
                0,
                "outer",
                ConfigProvenance::v1().task(0, "fetch", child_kind()),
            );
            assert_credential_rejected(check_credential_claims(&raw, &p), "kind");
            let p = ConfigProvenance::v1().task(0, "outer", child_kind());
            assert_credential_rejected(check_credential_claims(&raw, &p), "kind");
        }
        // The bare-array sequence shape (`ToolConfig.config` after `kind` is
        // lifted) is walked too.
        let bare = serde_json::json!([{ "fetch": { "kind": "http", "url": "https://x" } }]);
        let p = ConfigProvenance::v1().task(0, "fetch", child_kind());
        assert_credential_rejected(check_task_sequence_claims(&bare, &p), "kind");
        let bare = serde_json::json!([{ "emit": {
            "kind": "subscription", "source": "pubsub", "operation": "publish", "content": "x",
        } }]);
        let p = ConfigProvenance::v1().task(
            0,
            "emit",
            ConfigProvenance::v1().credential_injected("content"),
        );
        assert_credential_rejected(check_task_sequence_claims(&bare, &p), "content");
    }

    #[test]
    fn preflight_unsupported_version_is_generic() {
        for v in [0, 2, u32::MAX] {
            let p = ConfigProvenance::with_version(v);
            let e = check_credential_claims(&raw_publish(serde_json::json!({})), &p).unwrap_err();
            assert!(
                matches!(&e, ToolError::Configuration(m) if m == UNSUPPORTED_VERSION_ERROR),
                "{e:?}"
            );
        }
    }

    fn sequence(field: &str, entries: serde_json::Value) -> serde_json::Value {
        serde_json::json!({ "kind": "task_sequence", field: entries })
    }

    #[test]
    fn preflight_checks_task_sequence_sub_specs() {
        for field in ["tool_config", "tasks"] {
            for (key, val) in lifted_cases() {
                let raw = sequence(
                    field,
                    serde_json::json!([
                        { "first": { "kind": "postgres", "query": "select 1" } },
                        { "emit": raw_publish(serde_json::json!({ key: val })) },
                    ]),
                );
                let p = ConfigProvenance::v1().task(
                    1,
                    "emit",
                    ConfigProvenance::v1().credential_injected(key),
                );
                assert_credential_rejected(check_credential_claims(&raw, &p), key);
                // The task_sequence boundary runs the same preflight on its
                // `ToolConfig.config` (kind lifted).
                let mut config = raw.clone();
                config.as_object_mut().unwrap().remove("kind");
                assert_credential_rejected(check_task_sequence_claims(&config, &p), key);
                // The same claim on a non-publish entry is out of scope.
                let p = ConfigProvenance::v1().task(
                    0,
                    "first",
                    ConfigProvenance::v1().credential_injected(key),
                );
                check_credential_claims(&raw, &p).unwrap();
            }
            // Inert material on the publish entry passes.
            let raw = sequence(
                field,
                serde_json::json!([{ "emit": raw_publish(serde_json::json!({ "private_key": "x" })) }]),
            );
            let p = ConfigProvenance::v1().task(
                0,
                "emit",
                ConfigProvenance::v1().credential_injected("private_key"),
            );
            check_credential_claims(&raw, &p).unwrap();
        }
        // Nested task_sequence: the claim reaches the inner publish entry.
        let raw = sequence(
            "tool_config",
            serde_json::json!([{ "outer": sequence(
                "tool_config",
                serde_json::json!([{ "emit": raw_publish(serde_json::json!({ "retry": SENTINEL })) }]),
            ) }]),
        );
        let p = ConfigProvenance::v1().task(
            0,
            "outer",
            ConfigProvenance::v1().task(
                0,
                "emit",
                ConfigProvenance::v1().credential_injected("retry"),
            ),
        );
        assert_credential_rejected(check_credential_claims(&raw, &p), "retry");
        // A credential claim on the envelope itself is judged the same way.
        let p = ConfigProvenance::v1().credential_injected("retry");
        assert_credential_rejected(check_credential_claims(&raw, &p), "retry");
        // Mixed versions: the root's unsupported version wins.
        let p = ConfigProvenance::with_version(2).task(0, "outer", ConfigProvenance::v1());
        assert!(check_credential_claims(&raw, &p).is_err());
    }
}
