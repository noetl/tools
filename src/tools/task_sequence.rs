//! Task sequence tool — runs a list of sub-tasks in order through
//! the registry, using forward-only data propagation via explicit
//! `input:` / `set:` bindings per the NoETL DSL convention.
//!
//! Wire format from noetl-server (`ToolDefinition::Pipeline` after
//! the `noetl/ai-meta#57` fix): the `config` payload is a JSON
//! array of single-key objects, where the key is the task label
//! and the value is a `ToolSpec`-shaped map carrying the task's
//! tool kind + its tool-specific config fields:
//!
//! ```json
//! [
//!   {"transform": {"kind": "python", "code": "...", "input": {...}}},
//!   {"save":      {"kind": "postgres", "query": "INSERT ..."}}
//! ]
//! ```
//!
//! Data flow between tool items follows the DSL's established
//! forward-only convention (noetl_dsl_assignment_and_reference_spec
//! §7, noetl_dsl_refactoring_spec §4.2):
//!
//! - **`set:`** on a tool item evaluates expressions against the
//!   tool's `output` after execution, then merges the resolved
//!   key-value pairs into a running context shared across items.
//! - **`input:`** on a tool item resolves its values from the
//!   running context, then injects them as local template
//!   variables for the tool's own templates (`command:`, `query:`,
//!   `code:`, etc.).  The resolved `input:` also passes through
//!   to tools that read it natively (e.g. python's `input_data`).
//! - **`output`** is available inside `set:` expressions as the
//!   executed tool's result data (`{{ output.field }}`).
//!
//! The aggregated result data is a JSON object keyed by task
//! label.  Status is `Success` if every sub-task succeeded,
//! `Error` on the first sub-task failure (the rest are skipped
//! so the orchestrator's failure-termination logic — noetl/server
//! #63 — emits `playbook.failed` cleanly).
//!
//! Tracks noetl/tools#15, noetl/ai-meta#77.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::provenance::ConfigProvenance;
use crate::registry::{masked_pipeline, Tool, ToolConfig, OBJECT_STORE_KIND};
use crate::result::{ToolResult, ToolStatus};
use crate::template::TemplateEngine;

mod render;

use render::{Carry, LateKind, Pass, SEQUENCE_KIND};

/// Task sequence configuration.  `Debug` masks what [`ToolConfig`]'s does.
#[derive(Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct TaskSequenceConfig {
    /// Pipeline tasks.  Accepts the bare-array wire shape the
    /// server emits as `config: [{label: spec}, ...]`; the custom
    /// `From<serde_json::Value>` path below also handles a nested
    /// `{tasks: [...]}` form should a future producer wrap it.
    #[serde(default)]
    pub tasks: Vec<HashMap<String, serde_json::Value>>,
}

impl std::fmt::Debug for TaskSequenceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let tasks = masked_pipeline(&serde_json::json!(self.tasks));
        f.debug_struct("TaskSequenceConfig")
            .field("tasks", &tasks)
            .finish()
    }
}

/// Task sequence tool implementation.
pub struct TaskSequenceTool {
    template_engine: TemplateEngine,
    /// What an enclosing sequence that dispatches this one hands it besides
    /// its config.  See [`render`].
    carry: Option<Carry>,
}

impl TaskSequenceTool {
    /// Create a new task sequence tool.
    pub fn new() -> Self {
        Self {
            template_engine: TemplateEngine::new(),
            carry: None,
        }
    }

    /// Parse the task list from the incoming config.  Three
    /// acceptable shapes:
    ///
    /// 1. **Bare array** — `[{label: spec}, ...]`.  Pre-worker-
    ///    envelope shape; useful for unit tests and any caller
    ///    that hands a raw task list to the tool.
    /// 2. **Object with `tasks` field** — `{"tasks": [...]}`.
    ///    Future-proof wrap shape; no current emitter uses it but
    ///    the parser accepts it so producers can adopt without a
    ///    coordinated change.
    /// 3. **Worker envelope** — `{"args": ..., "tool_config":
    ///    [...], "render_context": ...}`.  The actual shape the
    ///    Rust worker's command-dispatch path produces: the
    ///    rendered tool config gets wrapped in `args` +
    ///    `tool_config` + `render_context` before being handed to
    ///    the registry.  Most other tools (PythonTool, etc.)
    ///    deserialize from this envelope via serde-default-skip
    ///    on the unknown fields; task_sequence needs the actual
    ///    list, which lives under `tool_config`.
    fn parse_tasks(
        &self,
        config: &ToolConfig,
    ) -> Result<Vec<HashMap<String, serde_json::Value>>, ToolError> {
        match &config.config {
            serde_json::Value::Array(_) => {
                let tasks: Vec<HashMap<String, serde_json::Value>> =
                    serde_json::from_value(config.config.clone()).map_err(|e| {
                        ToolError::Configuration(format!(
                            "task_sequence: bare-array config did not decode as Vec<HashMap<String, Value>>: {e}"
                        ))
                    })?;
                Ok(tasks)
            }
            serde_json::Value::Object(map) => {
                // Prefer `tool_config` (worker envelope shape) over
                // `tasks` (forward-compat wrap shape) so callers can
                // mix and match without ambiguity in this parser.
                let array_value = map
                    .get("tool_config")
                    .or_else(|| map.get("tasks"))
                    .ok_or_else(|| {
                        ToolError::Configuration(
                            "task_sequence config must be an array, or an object containing a `tool_config` field (worker envelope) or a `tasks` field".to_string(),
                        )
                    })?;
                let tasks: Vec<HashMap<String, serde_json::Value>> =
                    serde_json::from_value(array_value.clone()).map_err(|e| {
                        ToolError::Configuration(format!(
                            "task_sequence: pipeline field did not decode as Vec<HashMap<String, Value>>: {e}"
                        ))
                    })?;
                Ok(tasks)
            }
            other => Err(ToolError::Configuration(format!(
                "task_sequence: config must be array or object, got {}",
                other
            ))),
        }
    }

    /// Convert a single labeled task entry into a `ToolConfig` the
    /// registry can dispatch.  The label is dropped; the embedded
    /// `kind` field on the spec becomes the registry lookup key.
    fn build_task_config(label: &str, spec: &serde_json::Value) -> Result<ToolConfig, ToolError> {
        let spec_obj = spec.as_object().ok_or_else(|| {
            ToolError::Configuration(format!(
                "task_sequence: task '{label}' spec must be a JSON object, got {spec}"
            ))
        })?;

        let kind = spec_obj
            .get("kind")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                ToolError::Configuration(format!(
                    "task_sequence: task '{label}' missing required 'kind' field"
                ))
            })?
            .to_string();

        // Strip `kind` (registry lookup key), `set` (forward-
        // propagation directive), and `spec` (policy rules — handled
        // by task_sequence, not by the sub-tool) from the inner
        // config.  Everything else (code, query, input, auth, ...)
        // passes through verbatim — the sub-tool decodes from its
        // ToolConfig.config payload exactly as it would for a
        // top-level step.
        let mut inner = spec_obj.clone();
        inner.remove("kind");
        inner.remove("set");
        inner.remove("spec");

        Ok(ToolConfig {
            kind,
            config: serde_json::Value::Object(inner),
            timeout: None,
            // `retry:` stays in `config` here and is lifted into
            // `ToolConfig::retry` by `take_retry` after rendering.
            retry: None,
            auth: None,
        })
    }
}

/// A task's `auth:` block, lifted out of its (rendered) config into
/// `ToolConfig::auth`, which is where tools read it (e.g. `http` with
/// `type: gcp_adc`). A top-level step gets this from `ToolConfig`'s own
/// deserialisation; a pipeline task is built by hand, so without this its
/// `auth:` stayed inside `config` and the request went out unauthenticated.
/// An `auth` that isn't an `AuthConfig` (a credential alias string) is left
/// in place for the tool to interpret, as before.
fn take_auth(config: &mut serde_json::Value) -> Option<crate::registry::AuthConfig> {
    let obj = config.as_object_mut()?;
    let auth =
        serde_json::from_value::<crate::registry::AuthConfig>(obj.get("auth")?.clone()).ok()?;
    obj.remove("auth");
    Some(auth)
}

/// A task's `retry:` block, lifted out of its (rendered) config into
/// `ToolConfig::retry`, which is where `ToolRegistry::execute` reads it
/// (product-fix plan #8). A top-level step gets this from `ToolConfig`'s own
/// deserialisation; a pipeline task is built by hand, so without this its
/// `retry:` stayed inside `config` and was silently ignored. It is parsed with
/// the same strict [`crate::retry::RetryConfig::from_value`], so an unknown key
/// or a non-mapping value fails the pipeline with a `Configuration` error
/// naming the task. Lifted after rendering, so templated values (for example
/// `max_attempts: "{{ workload.attempts }}"`) work.
fn take_retry(
    label: &str,
    config: &mut serde_json::Value,
) -> Result<Option<crate::retry::RetryConfig>, ToolError> {
    let Some(raw) = config.as_object_mut().and_then(|obj| obj.remove("retry")) else {
        return Ok(None);
    };
    crate::retry::RetryConfig::from_value(&raw)
        .map(Some)
        .map_err(|e| {
            let msg = match e {
                ToolError::Configuration(m) => m,
                other => other.to_string(),
            };
            ToolError::Configuration(format!("task_sequence: task '{label}': {msg}"))
        })
}

/// The handshake's checks on the specs of a pipeline: the credential-claim
/// preflight (per `for_task(index, label)`), and the strict raw key / origin
/// check of every entry that is literally a Pub/Sub publish (recursively).
fn check_pipeline(config: &serde_json::Value, p: &ConfigProvenance) -> Result<(), ToolError> {
    crate::provenance::check_task_sequence_claims(config, p)?;
    super::subscription::precheck_sequence_publish_keys(config, p)
}

impl Default for TaskSequenceTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for TaskSequenceTool {
    fn name(&self) -> &'static str {
        "task_sequence"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        self.run(config, ctx, None).await
    }

    /// Opt-in provenance handshake (noetl/tools#141): every sub-task is
    /// dispatched through [`Tool::execute_with_provenance`] with the
    /// provenance for its own pipeline entry,
    /// [`ConfigProvenance::for_task`]`(index, label)` — an empty provenance of
    /// the same version when the caller recorded none for that entry.
    async fn execute_with_provenance(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: &ConfigProvenance,
    ) -> Result<ToolResult, ToolError> {
        self.run(config, ctx, Some(provenance)).await
    }
}

impl TaskSequenceTool {
    /// The pipeline body.  `provenance` is `None` on the legacy
    /// [`Tool::execute`] path.
    async fn run(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: Option<&ConfigProvenance>,
    ) -> Result<ToolResult, ToolError> {
        // Opt-in handshake (noetl/tools#141): fail closed on an unsupported
        // version, and run the credential-claim preflight on every raw
        // sub-spec (per `for_task(index, label)`) before anything is lifted
        // out of it (`retry`, `auth`) or dispatched.  Fixed generic errors.
        if let Some(p) = provenance {
            check_pipeline(&config.config, p)?;
        }
        let decided = Carry::new();
        let carry = self.carry.as_ref();
        let start = std::time::Instant::now();

        let tasks = self.parse_tasks(config)?;

        // Fresh registry instance for sub-task dispatch.  See module
        // docs — the back-reference avoidance keeps task_sequence
        // standalone, at the cost of one registry build per execute.
        // Acceptable in practice (~µs); a OnceLock-backed singleton
        // is a follow-up if real-world usage shows hot pipelines.
        let mut registry = crate::tools::create_default_registry();

        let mut labeled_results: HashMap<String, serde_json::Value> = HashMap::new();
        let mut last_stdout = String::new();
        let mut last_stderr = String::new();
        let mut total_exit_code: i32 = 0;

        // Running context that accumulates `set:` values across
        // tool items — the forward-only propagation surface.
        let mut running_ctx = ctx.clone();
        // ⚠ noetl/travel#185: a sub-task is NOT the command — the sequence is.
        // `command_id` is what lets a tool hand its command to the server to be
        // finished later by a callback (`kind: playbook` + `return_result` asks
        // the server to park under NOETL_PLAYBOOK_AWAIT_PARK, keyed on it). A
        // sequence cannot be resumed by a callback: it builds its result with
        // `pending_callback: None` and moves on, so a parked sub-task's result
        // became the `{"status":"parked"}` placeholder and the child's real
        // result was lost. Without `command_id` every sub-task awaits inline
        // (it holds the slot, as before #559), its failure comes back as an
        // `Err` the policy rules below can match, and the result is the child's.
        // `command_id` has no other reader in this crate.
        running_ctx.command_id = None;

        // Track context mutations from policy-rule `set:` so the
        // server can propagate them to subsequent steps.  Worker-side
        // task_sequence only sees one step's pipeline; cross-step
        // propagation requires the server to apply these mutations
        // to the execution state.  Keyed by the `set:` key exactly
        // as written in the playbook (e.g. `ctx.counter`).
        let mut context_updates: HashMap<String, serde_json::Value> = HashMap::new();

        // Build a label → index map so a `do: jump, to: <label>`
        // policy action can re-enter the pipeline at the named
        // sub-task.  The wire shape is an ordered list of single-key
        // `{label: spec}` entries, so positional index doubles as the
        // jump address.  Last definition wins on a duplicate label.
        let label_to_idx: HashMap<String, usize> = tasks
            .iter()
            .enumerate()
            .filter_map(|(i, entry)| entry.keys().next().map(|k| (k.clone(), i)))
            .collect();

        // Bound total sub-task executions so a `do: jump` loop whose
        // `do: break` condition is never reached can't spin forever
        // (noetl/ai-meta#125 acceptance: guard against infinite jump
        // loops).  Generous default; override via
        // NOETL_TASK_SEQUENCE_MAX_ITERATIONS for pathological drains.
        let max_iterations: u64 = std::env::var("NOETL_TASK_SEQUENCE_MAX_ITERATIONS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(1_000_000);

        // Per-label retry counter (noetl/ai-meta#125 `do: retry`).
        let mut retry_counts: HashMap<String, u32> = HashMap::new();
        let mut current_idx: usize = 0;
        let mut iterations: u64 = 0;

        tracing::debug!(task_count = tasks.len(), "task_sequence: starting pipeline");

        while current_idx < tasks.len() {
            iterations += 1;
            if iterations > max_iterations {
                let duration_ms = start.elapsed().as_millis() as u64;
                tracing::error!(
                    max_iterations,
                    "task_sequence: exceeded max iterations (possible infinite jump loop)"
                );
                return Ok(ToolResult {
                    status: ToolStatus::Error,
                    data: Some(serde_json::json!({
                        "labeled_results": labeled_results,
                        "error": "max_iterations_exceeded",
                    })),
                    error: Some(format!(
                        "task_sequence exceeded max iterations ({max_iterations}); possible infinite `do: jump` loop without a reachable `do: break`"
                    )),
                    stdout: Some(last_stdout),
                    stderr: Some(last_stderr),
                    exit_code: Some(1),
                    duration_ms: Some(duration_ms),
                    pending_callback: None,
                    child_execution_id: None,
                });
            }

            let idx = current_idx;
            let task_entry = &tasks[current_idx];
            if task_entry.len() != 1 {
                return Err(ToolError::Configuration(format!(
                    "task_sequence: task[{idx}] must have exactly one labeled entry (got {})",
                    task_entry.len()
                )));
            }
            // Clone label + spec: a sub-task may be re-executed by a
            // `do: jump` / `do: retry`, so the task list is borrowed,
            // not consumed.
            let (label, mut spec) = {
                let (l, s) = task_entry.iter().next().unwrap();
                (l.clone(), s.clone())
            };

            // `spec` is rendered by every enclosing sequence.  A task that is
            // `object_store`, now that `input:` and the `set:` of earlier
            // tasks are known, uses its unrendered form instead.  So does a
            // nested pipeline with such a task, if only now its `kind` names
            // a sequence.  Every other task runs from `spec`, whose `kind`
            // the enclosing sequences resolved.
            let carried = carry.and_then(|c| c.get(&(idx, label.clone())));
            let mut children = carry.map(|_| carried.map_or(&decided, |c| &c.children));
            let raw = match carry {
                Some(_) => carried.and_then(|c| c.raw.as_ref()),
                None => Some(&spec).filter(|spec| render::may_be_object_store(spec)),
            };
            let late = raw.map_or(LateKind::Other, |raw| {
                render::late_kind(&self.template_engine, raw, &running_ctx)
            });
            let object_store = late == LateKind::ObjectStore;
            // Nothing about it may be echoed: it might have been one.
            let unknown_kind = late == LateKind::Unknown;
            let late_name = match late {
                LateKind::ObjectStore => Some(OBJECT_STORE_KIND),
                LateKind::Sequence
                    if carry.is_some()
                        && render::literal_kind(&spec) != Some(SEQUENCE_KIND)
                        && raw.is_some_and(|raw| {
                            render::leads_to_object_store(&self.template_engine, raw, &running_ctx)
                        }) =>
                {
                    Some(SEQUENCE_KIND)
                }
                _ => None,
            };
            if let (Some(name), Some(raw)) = (late_name, raw) {
                let mut named = raw.clone();
                named["kind"] = name.into();
                if let Some(p) = provenance {
                    check_pipeline(&render::alone(idx, &label, &named), p)?;
                }
                spec = named;
                children = None;
            } else {
                // The render raised every failure of a task that is not an
                // `object_store` one, before this pipeline started.  Should
                // one get here all the same, the task must not run.
                let failure = carried.and_then(|c| c.error.as_ref()).or_else(|| {
                    // Not a pipeline: its "entries" are plain data.
                    (render::literal_kind(&spec) != Some(SEQUENCE_KIND))
                        .then(|| render::first_failure(children?))?
                });
                if let Some(failure) = failure {
                    return Err(failure.without_detail().into());
                }
            }

            let spec_obj = spec.as_object().ok_or_else(|| {
                ToolError::Configuration(format!(
                    "task_sequence: task '{label}' spec must be a JSON object"
                ))
            })?;

            // Extract `set:` directive — not a tool config field;
            // evaluated post-execution for forward propagation.
            let set_block = spec_obj.get("set").cloned();

            // Extract `spec.policy.rules` — DSL policy rules whose
            // `then.set` directives are evaluated post-execution,
            // mirroring the Python server's per-tool policy handling.
            let policy_rules = spec_obj
                .get("spec")
                .and_then(|s| s.get("policy"))
                .and_then(|p| p.get("rules"))
                .and_then(|r| r.as_array())
                .cloned();

            // Build per-tool context from the running context
            // (includes vars from prior items' `set:` blocks).
            let mut task_ctx = running_ctx.clone();

            // Resolve `input:` values against the running context,
            // then inject the resolved key-value pairs as local
            // template vars so the tool's own templates (command,
            // query, code) can reference them by name.  The server
            // emits `input` (renamed from ToolSpec's `args` field);
            // fall back to `args` for robustness if `input` is
            // absent.
            // Opt-in handshake (noetl/tools#141): no template failure under
            // the handshake may echo template text, whatever the entry's
            // shape (a templated `kind`, `source`, pipeline container or
            // value can turn into a Pub/Sub publish only once rendered), so
            // every failure becomes the fixed `PUBLISH_TEMPLATE_ERROR`.  The
            // legacy path keeps today's errors.
            // An `object_store` entry never echoes its templates either, nor
            // does one whose `kind` does not resolve.
            let redact_error = |e: ToolError| match provenance {
                _ if object_store => render::object_store_template_error(e),
                Some(_) => super::subscription::redacted_template_error(e),
                None if unknown_kind => render::unknown_kind_error(),
                None => e,
            };
            let redact = |r: Result<serde_json::Value, ToolError>| r.map_err(redact_error);

            let input_val = spec_obj.get("input").or_else(|| spec_obj.get("args"));
            if let Some(input_obj) = input_val.and_then(|v| v.as_object()) {
                // Build the proxied context once (pre-injection
                // snapshot) and reuse it across every `input:` value —
                // each input renders against the same frozen context,
                // matching the prior per-call `to_template_context()`
                // snapshot semantics without the repeated deep-clone
                // (noetl/ai-meta#127).
                let input_ctx = TemplateEngine::build_context_with_overlay(
                    &task_ctx.variables,
                    task_ctx.template_metadata(),
                );
                for (key, val) in input_obj {
                    let rendered = redact(self.template_engine.render_value_with(val, &input_ctx))?;
                    task_ctx.variables.insert(key.clone(), rendered);
                }
            }

            let raw_task_config = Self::build_task_config(&label, &spec)?;

            // Render templates in the task config against the
            // augmented context (running vars + resolved input).  Build
            // the proxied context once and reuse it across the config
            // tree's templated fields (noetl/ai-meta#127).
            let task_ctx_value = TemplateEngine::build_context_with_overlay(
                &task_ctx.variables,
                task_ctx.template_metadata(),
            );
            // Under the handshake a (possible) Pub/Sub publish sub-spec is
            // validated on its raw keys before its values are rendered, and
            // its credential-claimed inert keys are never rendered
            // (`prepare_publish_config`, per `for_task(idx, label)`).  A
            // nested sequence is rendered here with every key that a
            // descendant entry's provenance claims as credential-injected
            // left verbatim, so the inner sequence (and finally the
            // sub-tool) handles it exactly as it would a direct entry.
            let child = provenance.map(|p| p.for_task(idx, &label));
            let mut rendered = match &child {
                // `object_store` renders its own config, exactly once; only
                // `retry`, which is lifted out below, is rendered here.
                _ if object_store => {
                    let mut raw = raw_task_config.config;
                    if let Some(retry) = raw.get_mut("retry") {
                        *retry = redact(
                            self.template_engine
                                .render_value_with(retry, &task_ctx_value),
                        )?;
                    }
                    raw
                }
                child if raw_task_config.kind == SEQUENCE_KIND => {
                    let unclaimed = ConfigProvenance::v1();
                    let (rendered, carry) =
                        Pass::new(&self.template_engine, &task_ctx, provenance.is_some())
                            .sequence(
                                &raw_task_config.config,
                                children,
                                child.as_ref().unwrap_or(&unclaimed),
                            )?;
                    registry.register(TaskSequenceTool {
                        carry: Some(carry),
                        ..Self::new()
                    });
                    rendered
                }
                None => redact(
                    self.template_engine
                        .render_value_with(&raw_task_config.config, &task_ctx_value),
                )?,
                Some(child) => {
                    let prepared = match raw_task_config.kind.as_str() {
                        "subscription" => super::subscription::prepare_publish_config(
                            &self.template_engine,
                            &raw_task_config.config,
                            false,
                            &["retry"],
                            child,
                            &task_ctx_value,
                        )?,
                        _ => None,
                    };
                    match prepared {
                        Some(rendered) => rendered,
                        None => redact(
                            self.template_engine
                                .render_value_with(&raw_task_config.config, &task_ctx_value),
                        )?,
                    }
                }
            };
            // `object_store` reads `auth` from its config.
            let auth = match object_store {
                true => None,
                false => raw_task_config.auth.or_else(|| take_auth(&mut rendered)),
            };
            let retry = take_retry(&label, &mut rendered)?;
            let task_config = ToolConfig {
                kind: raw_task_config.kind,
                config: rendered,
                timeout: raw_task_config.timeout,
                retry,
                auth,
            };

            // noetl/server#434 — a Rust `Err` must reach the policy engine.
            //
            // ⚠ This used to be `.await?`, which propagated a transport-style
            // failure straight out of the sequence BEFORE the rule loop below
            // ran. So `then: { do: retry }` and `then: { do: fail }` could never
            // fire on a tool that fails that way — and `postgres` fails ONLY
            // that way (0 occurrences of `ToolStatus::Error` in `postgres.rs`).
            // That is why the issue's retry probe failed on attempt 1 with the
            // attempt counter still reading 1: the rule was never consulted.
            //
            // The failure is turned into a `ToolResult` so the rules can match
            // on it. `transport_error` remembers that it arrived as an `Err`,
            // because the UNHANDLED outcome must stay byte-identical — see the
            // `ControlAction::Fail` arm.
            let mut transport_error: Option<crate::error::ToolError> = None;
            let dispatched = match provenance {
                // The enclosing sequences resolved this `kind` with variables
                // that no longer hold here; it was never an `object_store`
                // task, so it does not run as one.
                _ if task_config.kind == OBJECT_STORE_KIND && !object_store => {
                    Err(ToolError::NotFound(task_config.kind.clone()))
                }
                // The registry would echo the template.
                _ if unknown_kind && TemplateEngine::is_template(&task_config.kind) => {
                    Err(redact_error(render::unknown_kind_error()))
                }
                None => registry.execute_from_config(&task_config, &task_ctx).await,
                Some(p) => {
                    registry
                        .execute_from_config_with_provenance(
                            &task_config,
                            &task_ctx,
                            &p.for_task(idx, &label),
                        )
                        .await
                        // Review round 5, P2: most sub-tools render their
                        // (already sequence-rendered) config a second time, so
                        // a value that survives this sequence's render can
                        // still fail in the sub-tool and carry MiniJinja's
                        // detail (template text included). Under the
                        // handshake that error is redacted to the fixed
                        // `PUBLISH_TEMPLATE_ERROR` before it is stored in the
                        // ToolResult or returned; the category stays
                        // `ToolError::Template`. Other errors are unchanged.
                        .map_err(|e| match e {
                            e @ crate::error::ToolError::Template(_) => {
                                super::subscription::redacted_template_error(e)
                            }
                            other => other,
                        })
                }
            };
            let task_result = match dispatched {
                Ok(r) => r,
                Err(e) => {
                    let message = format!("{e:#}");
                    transport_error = Some(e);
                    crate::result::ToolResult {
                        status: crate::result::ToolStatus::Error,
                        data: None,
                        error: Some(message),
                        stdout: None,
                        stderr: None,
                        exit_code: Some(1),
                        duration_ms: None,
                        pending_callback: None,
                        child_execution_id: None,
                    }
                }
            };

            // Carry forward stdout / stderr / exit code from each
            // sub-task — the pipeline's final ToolResult collects
            // the last task's I/O streams so logs / debugging see
            // the tail of the pipeline.  Aggregated structured data
            // lives under `labeled_results`.
            if let Some(stdout) = task_result.stdout.as_ref() {
                last_stdout = stdout.clone();
            }
            if let Some(stderr) = task_result.stderr.as_ref() {
                last_stderr = stderr.clone();
            }
            total_exit_code = task_result.exit_code.unwrap_or(0);

            let result_data = task_result.data.clone().unwrap_or(serde_json::Value::Null);
            labeled_results.insert(label.clone(), result_data.clone());

            // noetl/ai-meta#87: expose this sub-tool's result under its
            // label in the running context so a LATER sibling sub-tool
            // in the same multi-tool step can reference it via
            // `{{ <label>.<field> }}`.  Before this, only
            // `set:`-propagated values and the immediately-preceding
            // `output` were visible; a direct sibling reference rendered
            // empty — e.g. `{{ generate_large.metadata.record_count }}`
            // collapsed to `VALUES ('large_payload_test', , ...)` and
            // DuckDB raised `syntax error at or near ","`.  The bug was
            // masked wherever the reference sat in a quoted position (an
            // empty render is a valid `''`).
            //
            // Mirror the server's `build_context` shape (state.rs): when
            // the result is an object without its own `data` key, add a
            // synthetic `data` self-reference so both `{{ label.field }}`
            // and `{{ label.data.field }}` resolve — matching how a
            // single-tool step's result is exposed to next.arcs /
            // step.when downstream.  The result is also visible to a
            // later python sub-tool via the stdin `variables` map.
            let sibling_value = match &result_data {
                serde_json::Value::Object(map) if !map.contains_key("data") => {
                    let mut m = map.clone();
                    m.insert("data".to_string(), result_data.clone());
                    serde_json::Value::Object(m)
                }
                _ => result_data.clone(),
            };
            running_ctx.variables.insert(label.clone(), sibling_value);

            // Forward propagation: evaluate `set:` expressions
            // against the running context augmented with `output`
            // (this tool's result data), then merge the resolved
            // values into the running context for subsequent items.
            if let Some(set_val) = set_block {
                if let Some(set_obj) = set_val.as_object() {
                    // Build the proxied eval context once — base
                    // (running vars + resolved input) overlaid with
                    // `output` (this tool's raw result) — and reuse it
                    // across every `set:` expression, instead of cloning
                    // the whole ExecutionContext + a `to_template_context`
                    // deep-clone per block (noetl/ai-meta#127).
                    let set_eval_ctx = TemplateEngine::build_context_with_overlay(
                        &task_ctx.variables,
                        task_ctx
                            .template_metadata()
                            .into_iter()
                            .chain(std::iter::once(("output", result_data.clone()))),
                    );
                    for (key, expr) in set_obj {
                        let rendered =
                            redact(self.template_engine.render_value_with(expr, &set_eval_ctx))?;
                        set_nested_var(&mut running_ctx.variables, key, rendered);
                    }
                }
            }

            // Policy-rule evaluation: `spec.policy.rules` on a
            // tool item allows conditional `set:` and `do: fail`
            // based on the tool output.  The `output` context wraps
            // the raw result in a `{status, data}` envelope so
            // templates like `{{ output.data.counter }}` resolve
            // correctly (matches the Python server's convention).
            // The control action chosen by the first matching policy
            // rule.  `None` means no rule matched — the default action
            // is then derived from the sub-task outcome (error → fail,
            // success → continue), matching the Python reference.
            let mut matched_action: Option<ControlAction> = None;

            // Running attempt number for this sub-task (1-based), used
            // for `do: retry` accounting and exposed to policy
            // templates as `_attempt` (Python parity).
            let attempt = retry_counts.get(&label).copied().unwrap_or(0) + 1;

            if let Some(ref rules) = policy_rules {
                // Build the output envelope for policy evaluation
                let output_envelope = serde_json::json!({
                    "status": if task_result.status == ToolStatus::Success { "success" } else { "error" },
                    "data": result_data.clone(),
                    "error": {
                        "retryable": false
                    }
                });
                // Build the proxied policy-eval context once — base
                // (running vars + resolved input) overlaid with the
                // `output` envelope + `_attempt` — and reuse it across
                // every rule's `when:` / `set:` render, instead of a
                // per-step ExecutionContext clone + `to_template_context`
                // deep-clone (noetl/ai-meta#127).
                let policy_template_ctx = TemplateEngine::build_context_with_overlay(
                    &task_ctx.variables,
                    task_ctx.template_metadata().into_iter().chain([
                        ("output", output_envelope),
                        ("_attempt", serde_json::json!(attempt)),
                    ]),
                );

                for rule in rules {
                    let rule_obj = match rule.as_object() {
                        Some(o) => o,
                        None => continue,
                    };

                    // Determine if the rule matches and get the `then:` block.
                    let (matched, then_block) = if let Some(when_val) = rule_obj.get("when") {
                        // Conditional rule — render `when:` expression.
                        // YAML `when: true` / `when: false` arrives as
                        // a JSON boolean, not a string — handle it
                        // directly before falling through to template
                        // rendering for string expressions.
                        if let Some(b) = when_val.as_bool() {
                            (b, rule_obj.get("then"))
                        } else {
                            let condition_str = when_val.as_str().unwrap_or("");
                            let rendered = self
                                .template_engine
                                .render_with(condition_str, &policy_template_ctx)
                                .unwrap_or_default();
                            let is_truthy = !rendered.is_empty()
                                && rendered != "false"
                                && rendered != "False"
                                && rendered != "0"
                                && rendered != "none"
                                && rendered != "None"
                                && rendered != "null";
                            (is_truthy, rule_obj.get("then"))
                        }
                    } else if let Some(else_val) = rule_obj.get("else") {
                        // `else:` catch-all — always matches;
                        // `then:` is nested under the `else` key.
                        let then_val = else_val.as_object().and_then(|o| o.get("then"));
                        (true, then_val)
                    } else {
                        (false, None)
                    };

                    if !matched {
                        continue;
                    }

                    if let Some(then_val) = then_block {
                        let then_obj = then_val.as_object();

                        // Apply `set:` mutations from the matching rule
                        if let Some(set_val) = then_obj.and_then(|o| o.get("set")) {
                            if let Some(set_obj) = set_val.as_object() {
                                for (key, expr) in set_obj {
                                    let rendered = redact(
                                        self.template_engine
                                            .render_value_with(expr, &policy_template_ctx),
                                    )?;
                                    set_nested_var(
                                        &mut running_ctx.variables,
                                        key,
                                        rendered.clone(),
                                    );
                                    // Record the mutation for cross-step
                                    // propagation via `_context_updates`
                                    // in the result payload.
                                    context_updates.insert(key.clone(), rendered);
                                }
                            }
                        }

                        // Capture the `do:` control action for the
                        // first matching rule.  Dispatch happens after
                        // the rule loop so `set:` mutations above are
                        // applied first (Python applies set, then the
                        // action).  Recognised verbs: continue / fail /
                        // break / jump / retry; an unrecognised verb
                        // falls back to `continue`.
                        if let Some(then_map) = then_obj {
                            matched_action = Some(parse_control_action(then_map));
                        }
                    }
                    break; // First matching rule wins
                }
            }

            // Resolve the effective control action: an explicit
            // matched rule wins; otherwise default by outcome
            // (error → fail, success → continue) — Python parity.
            let task_errored = task_result.status == ToolStatus::Error;
            let action = matched_action.unwrap_or(if task_errored {
                ControlAction::Fail
            } else {
                ControlAction::Continue
            });

            match action {
                ControlAction::Continue => {
                    current_idx += 1;
                }

                ControlAction::Break => {
                    // Clean stop (e.g. drain loop's `claim` returned 0
                    // rows).  Success with the accumulated results.
                    let duration_ms = start.elapsed().as_millis() as u64;
                    tracing::debug!(task = %label, "task_sequence: break");
                    return Ok(build_pipeline_result(
                        ToolStatus::Success,
                        labeled_results,
                        context_updates,
                        None,
                        last_stdout,
                        last_stderr,
                        total_exit_code,
                        duration_ms,
                    ));
                }

                ControlAction::Jump { to } => {
                    let target = to
                        .as_deref()
                        .and_then(|t| resolve_jump_target(t, idx, &label_to_idx));
                    match target {
                        Some(t) => {
                            tracing::debug!(from = %label, to = ?to, "task_sequence: jump");
                            current_idx = t;
                        }
                        None => {
                            let duration_ms = start.elapsed().as_millis() as u64;
                            return Ok(ToolResult {
                                status: ToolStatus::Error,
                                data: Some(serde_json::json!({
                                    "labeled_results": labeled_results,
                                    "failed_task": idx,
                                })),
                                error: Some(format!(
                                    "task_sequence: jump target {to:?} from task[{idx}] '{label}' not found"
                                )),
                                stdout: Some(last_stdout),
                                stderr: Some(last_stderr),
                                exit_code: Some(1),
                                duration_ms: Some(duration_ms),
                                pending_callback: None,
                                child_execution_id: None,
                            });
                        }
                    }
                }

                ControlAction::Retry {
                    attempts,
                    backoff,
                    delay,
                } => {
                    let count = retry_counts.entry(label.clone()).or_insert(0);
                    *count += 1;
                    if *count >= attempts {
                        tracing::error!(
                            task = %label,
                            attempts,
                            "task_sequence: retry exhausted"
                        );
                        // Same preservation as the `Fail` arm: a transport
                        // failure that survives its retries must still fail the
                        // execution the way it always has.
                        if let Some(e) = transport_error {
                            return Err(e);
                        }
                        let duration_ms = start.elapsed().as_millis() as u64;
                        return Ok(ToolResult {
                            status: ToolStatus::Error,
                            data: Some(serde_json::json!({
                                "labeled_results": labeled_results,
                                "failed_task": idx,
                            })),
                            error: task_result.error.clone().or_else(|| {
                                Some(format!(
                                    "task_sequence task[{idx}] '{label}' exceeded retry attempts ({attempts})"
                                ))
                            }),
                            stdout: Some(last_stdout),
                            stderr: Some(last_stderr),
                            exit_code: Some(total_exit_code),
                            duration_ms: Some(duration_ms),
                            pending_callback: None,
                            child_execution_id: None,
                        });
                    }
                    let delay_secs = calc_retry_delay(&backoff, delay, *count);
                    if delay_secs > 0.0 {
                        tracing::debug!(
                            task = %label,
                            delay_secs,
                            backoff = %backoff,
                            "task_sequence: retry backoff"
                        );
                        tokio::time::sleep(std::time::Duration::from_secs_f64(delay_secs)).await;
                    }
                    tracing::debug!(
                        task = %label,
                        attempt = *count + 1,
                        attempts,
                        "task_sequence: retrying"
                    );
                    // current_idx unchanged → re-execute this sub-task.
                }

                ControlAction::Fail => {
                    // ⚠ Behaviour preservation (noetl/server#434). A failure that
                    // arrived as a Rust `Err` used to propagate out of this
                    // function untouched, and the worker turns an `Err` into
                    // `command.failed` — which is what actually FAILS the
                    // execution. Returning `Ok(ToolResult{status: Error})` here
                    // instead would land it in `command.completed`, and with
                    // `NOETL_EXECUTION_FAIL_ON_STEP_ERROR` off (its default) the
                    // DAG would advance past it. That would SILENCE a currently
                    // failing path — the opposite of this issue.
                    //
                    // So the rules gain the ability to fire, and the unhandled
                    // outcome stays exactly what it was.
                    if let Some(e) = transport_error {
                        return Err(e);
                    }
                    let duration_ms = start.elapsed().as_millis() as u64;
                    return Ok(ToolResult {
                        status: ToolStatus::Error,
                        data: Some(serde_json::json!({
                            "labeled_results": labeled_results,
                            "failed_task": idx,
                        })),
                        error: task_result.error.clone().or_else(|| {
                            Some(format!(
                                "policy rule triggered fail for task[{idx}] '{label}'"
                            ))
                        }),
                        stdout: Some(last_stdout),
                        stderr: Some(last_stderr),
                        exit_code: Some(if task_errored { total_exit_code } else { 1 }),
                        duration_ms: Some(duration_ms),
                        pending_callback: None,
                        child_execution_id: None,
                    });
                }
            }

            // Sub-task failure with no policy rule to handle it is
            // covered above: the default action for an errored task is
            // `Fail`, which returns from the `match` arm.  Reaching
            // here means the action was Continue / Jump / Retry, so we
            // loop with the (already-updated) `current_idx`.
        }

        // Pipeline drained normally (ran off the end of the task list).
        let duration_ms = start.elapsed().as_millis() as u64;
        Ok(build_pipeline_result(
            ToolStatus::Success,
            labeled_results,
            context_updates,
            None,
            last_stdout,
            last_stderr,
            total_exit_code,
            duration_ms,
        ))
    }
}

/// Control-flow verb produced by a matching `spec.policy.rules`
/// `then.do` directive (noetl/ai-meta#125).  Mirrors the Python
/// `task_sequence_executor` `ControlAction`.
#[derive(Debug, Clone)]
enum ControlAction {
    /// Advance to the next sub-task.
    Continue,
    /// Re-run the current sub-task up to `attempts` times, sleeping
    /// `calc_retry_delay(backoff, delay, attempt)` seconds between.
    Retry {
        attempts: u32,
        backoff: String,
        delay: f64,
    },
    /// Re-enter the pipeline at the sub-task named by `to` (or the
    /// previous sub-task for the special `previous`/`prev` targets).
    Jump { to: Option<String> },
    /// Stop the pipeline cleanly and report success.
    Break,
    /// Stop the pipeline and report failure.
    Fail,
}

/// Parse a policy rule's `then` block into a [`ControlAction`].
/// Defaults mirror the Python reference: `attempts` 3, `backoff`
/// "none", `delay` 1.0.  An unrecognised `do:` verb (or a missing
/// one) falls back to `Continue` so a malformed rule never wedges
/// the pipeline.
fn parse_control_action(then_obj: &serde_json::Map<String, serde_json::Value>) -> ControlAction {
    let do_str = then_obj
        .get("do")
        .and_then(|v| v.as_str())
        .unwrap_or("continue");
    match do_str {
        "break" => ControlAction::Break,
        "fail" => ControlAction::Fail,
        "jump" => ControlAction::Jump {
            to: then_obj
                .get("to")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
        },
        "retry" => {
            let attempts = then_obj
                .get("attempts")
                .and_then(json_to_u32)
                .unwrap_or(3)
                .max(1);
            let backoff = then_obj
                .get("backoff")
                .and_then(|v| v.as_str())
                .unwrap_or("none")
                .to_string();
            let delay = then_obj.get("delay").and_then(json_to_f64).unwrap_or(1.0);
            ControlAction::Retry {
                attempts,
                backoff,
                delay,
            }
        }
        // "continue" and anything unrecognised.
        _ => ControlAction::Continue,
    }
}

/// Coerce a JSON number/string into u32 (YAML scalars can arrive
/// either way after templating).
fn json_to_u32(v: &serde_json::Value) -> Option<u32> {
    v.as_u64()
        .map(|n| n as u32)
        .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
}

/// Coerce a JSON number/string into f64.
fn json_to_f64(v: &serde_json::Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
}

/// Retry backoff (seconds) for a given attempt, matching the Python
/// `_calculate_delay`: `none` → 0, `linear` → delay·attempt,
/// `exponential` → delay·2^(attempt-1), otherwise → delay.
fn calc_retry_delay(backoff: &str, delay: f64, attempt: u32) -> f64 {
    match backoff {
        "none" => 0.0,
        "linear" => delay * attempt as f64,
        "exponential" => delay * 2f64.powi((attempt as i32) - 1),
        _ => delay,
    }
}

/// Resolve a `do: jump` target label to a task index.  Supports the
/// special `previous` / `prev` / `_previous` / `@previous` targets
/// (jump one sub-task back); returns `None` if the label is unknown
/// or `previous` is requested from the first sub-task.
fn resolve_jump_target(
    to: &str,
    current_idx: usize,
    label_to_idx: &HashMap<String, usize>,
) -> Option<usize> {
    let trimmed = to.trim();
    if matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "previous" | "prev" | "_previous" | "@previous"
    ) {
        return if current_idx == 0 {
            None
        } else {
            Some(current_idx - 1)
        };
    }
    label_to_idx.get(trimmed).copied()
}

/// Build the aggregated pipeline [`ToolResult`].  Merges
/// `_context_updates` into the data payload only when policy rules
/// produced mutations, so existing consumers are unaffected when the
/// key is absent.
#[allow(clippy::too_many_arguments)]
fn build_pipeline_result(
    status: ToolStatus,
    labeled_results: HashMap<String, serde_json::Value>,
    context_updates: HashMap<String, serde_json::Value>,
    error: Option<String>,
    stdout: String,
    stderr: String,
    exit_code: i32,
    duration_ms: u64,
) -> ToolResult {
    let mut result_map: serde_json::Map<String, serde_json::Value> =
        labeled_results.into_iter().collect();
    if !context_updates.is_empty() {
        result_map.insert(
            "_context_updates".to_string(),
            serde_json::to_value(&context_updates).unwrap_or(serde_json::Value::Null),
        );
    }

    ToolResult {
        status,
        data: Some(serde_json::Value::Object(result_map)),
        error,
        stdout: Some(stdout),
        stderr: Some(stderr),
        exit_code: Some(exit_code),
        duration_ms: Some(duration_ms),
        pending_callback: None,
        child_execution_id: None,
    }
}

/// Insert a value into a context map, supporting dotted keys.
///
/// `"foo"` inserts a flat key.  `"a.b.c"` builds nested objects:
/// `ctx["a"]["b"]["c"] = value`.  This mirrors the DSL's scoped
/// variable convention (`iter.page`, `ctx.stats_ref`, `step.x`)
/// where the dot is a namespace separator.
fn set_nested_var(
    ctx: &mut HashMap<String, serde_json::Value>,
    key: &str,
    value: serde_json::Value,
) {
    let parts: Vec<&str> = key.split('.').collect();
    if parts.len() == 1 {
        ctx.insert(key.to_string(), value);
        return;
    }
    // Build nested: "a.b.c" → ctx["a"]["b"]["c"] = value
    let root = parts[0].to_string();
    let entry = ctx.entry(root).or_insert_with(|| serde_json::json!({}));
    let mut current = entry;
    for part in &parts[1..parts.len() - 1] {
        if !current.is_object() {
            *current = serde_json::json!({});
        }
        current = current
            .as_object_mut()
            .unwrap()
            .entry(part.to_string())
            .or_insert_with(|| serde_json::json!({}));
    }
    if let Some(obj) = current.as_object_mut() {
        obj.insert(parts.last().unwrap().to_string(), value);
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn sequence_config_debug_masks_object_store_tasks() {
        let config: TaskSequenceConfig = serde_json::from_value(serde_json::json!({"tasks": [
            {"a": {"kind": "object_store", "bucket": "b1", "content": "S3NTINEL"}},
            {"b": "{{ {'kind': 'object_store', 'auth': 'S3NTINEL'} }}"},
        ]}))
        .unwrap();
        let text = format!("{config:?} {config:#?}");
        assert!(!text.contains("S3NTINEL"), "{text}");
        assert!(text.contains("b1"), "{text}");
    }

    #[test]
    fn pipeline_task_keeps_its_auth_block() {
        let mut cfg = serde_json::json!({
            "method": "POST",
            "url": "https://example.com",
            "auth": { "type": "gcp_adc", "scopes": ["https://www.googleapis.com/auth/cloud-platform"] }
        });
        let auth = take_auth(&mut cfg).expect("auth lifted out of the task config");
        assert!(matches!(auth.auth_type, crate::registry::AuthType::GcpAdc));
        assert!(cfg.get("auth").is_none());
        assert_eq!(cfg["url"], "https://example.com");

        // A credential alias string is left for the tool, as before.
        let mut cfg = serde_json::json!({ "url": "https://example.com", "auth": "pg_k8s" });
        assert!(take_auth(&mut cfg).is_none());
        assert_eq!(cfg["auth"], "pg_k8s");
        // No auth: nothing changes.
        let mut cfg = serde_json::json!({ "url": "https://example.com" });
        assert!(take_auth(&mut cfg).is_none());
    }

    use super::*;

    #[test]
    fn test_parse_tasks_bare_array_shape() {
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {"transform": {"kind": "python", "code": "result={}"}},
                {"save": {"kind": "python", "code": "result={}"}},
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let tasks = tool.parse_tasks(&config).expect("bare array parses");
        assert_eq!(tasks.len(), 2);
        assert!(tasks[0].contains_key("transform"));
        assert!(tasks[1].contains_key("save"));
    }

    #[test]
    fn test_parse_tasks_worker_envelope_shape() {
        // The Rust worker's command-dispatch path wraps the
        // rendered tool config in `{args, tool_config,
        // render_context}` before handing it to the registry.
        // task_sequence must walk into `tool_config` to find the
        // actual task list — without this, every flat-pipeline
        // playbook fixture (start_with_action, end_with_action,
        // iterator_save_test, http_test, postgres_test, ...)
        // failed with "config must be array or object with
        // 'tasks' field" in local kind.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!({
                "args": {},
                "tool_config": [
                    {"init_action": {"kind": "python", "code": "result={}"}},
                    {"finish":      {"kind": "python", "code": "result={}"}},
                ],
                "render_context": {"workload": {"test_value": "hello"}}
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let tasks = tool.parse_tasks(&config).expect("worker envelope parses");
        assert_eq!(tasks.len(), 2);
        assert!(tasks[0].contains_key("init_action"));
        assert!(tasks[1].contains_key("finish"));
    }

    // Dispatches a real `duckdb` step, so it needs the DuckDB engine compiled
    // in — gated behind the `duckdb-integration` feature (noetl/ai-meta#185).
    #[cfg(feature = "duckdb-integration")]
    #[tokio::test]
    async fn test_task_sequence_duckdb_multi_statement() {
        // Regression (noetl/ai-meta#54): duckdb_test.yaml wraps a duckdb
        // tool in a single-item `tool:` list, so it dispatches through
        // task_sequence. A multi-statement query (CREATE; INSERT; SELECT)
        // must run end-to-end via the sub-task registry dispatch, the same
        // way it does for a direct single-tool duckdb step.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {"run_query": {
                    "kind": "duckdb",
                    "database": ":memory:",
                    "query": "CREATE TABLE u (id INTEGER, name VARCHAR);\nINSERT INTO u VALUES (1, 'Alice'), (2, 'Bob');\nSELECT name FROM u ORDER BY id;"
                }},
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool
            .execute(&config, &ctx)
            .await
            .expect("task_sequence duckdb sub-task runs");
        assert!(
            result.is_success(),
            "expected success, got: {:?}",
            result.error
        );
    }

    /// noetl/travel#185 — a `kind: playbook` sub-task inside a tool list must
    /// not park, even with NOETL_PLAYBOOK_AWAIT_PARK on and a command id on the
    /// sequence's context. The control arm shows the same call DOES park when it
    /// is the step's own tool, so the test can tell the two apart. The third arm
    /// is profile.yaml's pattern: a failed child plus `do: continue` completes
    /// the sequence. One test, serially, because the arms share a process env var.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_playbook_sub_task_awaits_inline_and_never_parks() {
        use crate::tools::playbook::PlaybookTool;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        async fn server(execute_status: u16) -> MockServer {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/execute"))
                .respond_with(
                    ResponseTemplate::new(execute_status)
                        .set_body_json(serde_json::json!({"execution_id": "99", "parked": true})),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET")).and(path("/api/executions/99/status"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"execution_id": 99, "status": "COMPLETED", "is_cancelled": false})))
                .mount(&server).await;
            Mock::given(method("GET"))
                .and(path("/api/executions/99"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"events": [
                        {"event_type": "call.done", "node_name": "end",
                         "result": {"status": "COMPLETED", "context": {"items": [1, 2]}}}
                    ]}),
                ))
                .mount(&server)
                .await;
            server
        }
        let call = serde_json::json!({
            "kind": "playbook", "path": "bench/child", "return_result": true,
            "result_step": "end", "poll_interval": 1, "timeout": 30,
            "spec": {"policy": {"rules": [
                {"when": "{{ output.status == 'error' }}", "then": {"do": "continue"}}
            ]}}
        });
        let ctx_for = |server: &MockServer| {
            let mut ctx = ExecutionContext::new(1, "suggest_pois", server.uri());
            ctx.command_id = Some("1:suggest_pois:2".into());
            ctx
        };
        let sent_park = |reqs: &[wiremock::Request]| {
            reqs.iter()
                .filter(|r| r.url.path() == "/api/execute")
                .any(|r| {
                    serde_json::from_slice::<serde_json::Value>(&r.body)
                        .ok()
                        .map(|b| b.get("await_park").is_some())
                        .unwrap_or(false)
                })
        };
        std::env::set_var("NOETL_PLAYBOOK_AWAIT_PARK", "true");

        // Control: the same call as the step's own tool parks.
        let s = server(200).await;
        let direct = ToolConfig {
            kind: "playbook".into(),
            config: call.clone(),
            timeout: None,
            retry: None,
            auth: None,
        };
        let out = PlaybookTool::new()
            .execute(&direct, &ctx_for(&s))
            .await
            .expect("direct call");
        assert!(
            sent_park(&s.received_requests().await.unwrap()),
            "control: a top-level call asks to park"
        );
        assert_eq!(
            out.data.as_ref().and_then(|d| d.get("status")),
            Some(&serde_json::json!("parked"))
        );

        // Inside a list: no park request, and the child's real result comes back.
        let s = server(200).await;
        let seq = ToolConfig {
            kind: "task_sequence".into(),
            config: serde_json::json!([{"places": call.clone()}]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let out = TaskSequenceTool::new()
            .execute(&seq, &ctx_for(&s))
            .await
            .expect("sequence");
        assert!(
            !sent_park(&s.received_requests().await.unwrap()),
            "a sub-task must not ask to park"
        );
        assert!(out.is_success(), "got {:?}", out.error);
        let places = out
            .data
            .as_ref()
            .and_then(|d| d.get("places"))
            .cloned()
            .unwrap_or_default();
        assert_ne!(
            places.get("status"),
            Some(&serde_json::json!("parked")),
            "placeholder leaked: {places}"
        );
        assert_eq!(
            places.get("items"),
            Some(&serde_json::json!([1, 2])),
            "child payload: {places}"
        );

        // profile.yaml's pattern: the child cannot start (HTTP 500) and the rule continues.
        let s = server(500).await;
        let out = TaskSequenceTool::new()
            .execute(&seq, &ctx_for(&s))
            .await
            .expect("sequence");
        std::env::remove_var("NOETL_PLAYBOOK_AWAIT_PARK");
        assert!(
            out.is_success(),
            "do: continue must absorb a failed child, got {:?}",
            out.error
        );
        assert_eq!(
            out.data.as_ref().and_then(|d| d.get("places")),
            Some(&serde_json::Value::Null)
        );
    }

    #[test]
    fn test_parse_tasks_nested_object_shape() {
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!({
                "tasks": [
                    {"a": {"kind": "python", "code": "result={}"}},
                ]
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let tasks = tool.parse_tasks(&config).expect("nested object parses");
        assert_eq!(tasks.len(), 1);
    }

    #[test]
    fn test_parse_tasks_rejects_non_array_non_object() {
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!("not a pipeline"),
            timeout: None,
            retry: None,
            auth: None,
        };
        assert!(tool.parse_tasks(&config).is_err());
    }

    #[test]
    fn test_build_task_config_extracts_kind_and_strips_set() {
        let spec = serde_json::json!({
            "kind": "python",
            "code": "result = {'x': 1}",
            "input": {"y": 2},
            "set": {"val": "{{ output.x }}"}
        });
        let cfg = TaskSequenceTool::build_task_config("compute", &spec)
            .expect("build_task_config succeeds");
        assert_eq!(cfg.kind, "python");
        // `kind` and `set` are stripped from inner config so the
        // sub-tool's deserializer doesn't see them.
        assert!(cfg.config.get("kind").is_none(), "kind must be stripped");
        assert!(cfg.config.get("set").is_none(), "set must be stripped");
        assert!(cfg.config.get("code").is_some(), "code preserved");
        assert!(cfg.config.get("input").is_some(), "input preserved");
    }

    #[test]
    fn test_set_nested_var_flat_key() {
        let mut ctx = HashMap::new();
        set_nested_var(&mut ctx, "name", serde_json::json!("hello"));
        assert_eq!(ctx.get("name"), Some(&serde_json::json!("hello")));
    }

    #[test]
    fn test_set_nested_var_dotted_key() {
        let mut ctx = HashMap::new();
        set_nested_var(&mut ctx, "data.id", serde_json::json!(42));
        set_nested_var(&mut ctx, "data.name", serde_json::json!("test"));
        let data = ctx.get("data").expect("data key exists");
        assert_eq!(data.get("id"), Some(&serde_json::json!(42)));
        assert_eq!(data.get("name"), Some(&serde_json::json!("test")));
    }

    #[test]
    fn test_set_nested_var_deep_dotted_key() {
        let mut ctx = HashMap::new();
        set_nested_var(&mut ctx, "a.b.c", serde_json::json!(true));
        let a = ctx.get("a").unwrap();
        let b = a.get("b").unwrap();
        assert_eq!(b.get("c"), Some(&serde_json::json!(true)));
    }

    #[test]
    fn test_build_task_config_errors_on_missing_kind() {
        let spec = serde_json::json!({"code": "result = {}"});
        let err =
            TaskSequenceTool::build_task_config("anon", &spec).expect_err("missing kind rejected");
        assert!(format!("{:?}", err).contains("missing required 'kind'"));
    }

    #[tokio::test]
    async fn test_task_sequence_forward_propagation_via_set_and_input() {
        // Two python tasks: first produces `{'value': 10}` and
        // publishes it via `set:`.  Second reads it via `input:`
        // from the running context — forward-only, no `_prev`.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "compute": {
                        "kind": "python",
                        "code": "result = {'value': 10}",
                        "set": {
                            "computed_value": "{{ output.value }}"
                        }
                    }
                },
                {
                    "double": {
                        "kind": "python",
                        "code": "result = {'doubled': {{ computed_value }} * 2}",
                        "input": {
                            "computed_value": "{{ computed_value }}"
                        }
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");

        assert!(result.is_success(), "pipeline completes successfully");
        let data = result.data.expect("aggregated data present");
        assert!(
            data.get("compute").is_some(),
            "labeled result for first task"
        );
        assert!(
            data.get("double").is_some(),
            "labeled result for second task"
        );
        let doubled = data
            .get("double")
            .and_then(|v| v.get("doubled"))
            .and_then(|v| v.as_i64());
        assert_eq!(
            doubled,
            Some(20),
            "second task should see computed_value = 10 via set:/input: and double it"
        );
    }

    #[tokio::test]
    async fn test_task_sequence_sibling_reference_without_set() {
        // noetl/ai-meta#87: a later sub-tool references an earlier
        // sibling's output directly by label — `{{ <label>.<field> }}`
        // — with NO `set:` and NO `input:` plumbing.  Before the fix
        // the reference rendered empty; here `record_count` collapsing
        // to nothing would make the consumer's `result = {'count': }`
        // a Python syntax error (the same failure shape as the
        // unquoted-SQL `VALUES (..., , ...)` in save_edge_cases).
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "generate_large": {
                        "kind": "python",
                        "code": "result = {'metadata': {'record_count': 100}, 'records': []}"
                    }
                },
                {
                    "save_large_payload": {
                        "kind": "python",
                        // Unquoted numeric position — mirrors the DuckDB
                        // `VALUES ('x', {{ generate_large.metadata.record_count }}, ...)`.
                        "code": "result = {'count': {{ generate_large.metadata.record_count }}}"
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");

        assert!(
            result.is_success(),
            "sibling reference must resolve; pipeline failed: {:?}",
            result.error,
        );
        let data = result.data.expect("data present");
        let count = data
            .get("save_large_payload")
            .and_then(|v| v.get("count"))
            .and_then(|v| v.as_i64());
        assert_eq!(
            count,
            Some(100),
            "later sub-tool must read the earlier sibling's nested field",
        );
    }

    #[tokio::test]
    async fn test_task_sequence_sibling_reference_synthetic_data_accessor() {
        // The sibling result is exposed under both `{{ label.field }}`
        // and `{{ label.data.field }}` (the synthetic `.data`
        // self-reference mirrors the server's build_context shape), and
        // a producer that already returns a `data` key keeps its real
        // nested shape under `{{ label.data.field }}`.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "flat_producer": {
                        "kind": "python",
                        "code": "result = {'n': 7}"
                    }
                },
                {
                    "wrapped_producer": {
                        "kind": "python",
                        // Already carries its own `data` key.
                        "code": "result = {'status': 'ok', 'data': {'m': 9}}"
                    }
                },
                {
                    "consume": {
                        "kind": "python",
                        // Synthetic `.data` on the flat producer +
                        // real `.data` on the wrapped one.
                        "code": "result = {'flat': {{ flat_producer.data.n }}, 'wrapped': {{ wrapped_producer.data.m }}}"
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");

        assert!(
            result.is_success(),
            "both data accessors must resolve; failed: {:?}",
            result.error,
        );
        let data = result.data.expect("data present");
        let consume = data.get("consume").expect("consume result");
        assert_eq!(consume.get("flat").and_then(|v| v.as_i64()), Some(7));
        assert_eq!(consume.get("wrapped").and_then(|v| v.as_i64()), Some(9));
    }

    #[tokio::test]
    async fn test_task_sequence_set_with_dotted_keys() {
        // Verify that `set:` with dotted keys like `data.id`
        // builds nested objects in the running context.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "produce": {
                        "kind": "python",
                        "code": "result = {'id': 42, 'name': 'test'}",
                        "set": {
                            "data.id": "{{ output.id }}",
                            "data.name": "{{ output.name }}"
                        }
                    }
                },
                {
                    "consume": {
                        "kind": "python",
                        "code": "result = {'got_id': {{ data.id }}, 'got_name': '{{ data.name }}'}"
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");

        assert!(result.is_success(), "pipeline completes");
        let data = result.data.expect("data present");
        let got_id = data
            .get("consume")
            .and_then(|v| v.get("got_id"))
            .and_then(|v| v.as_i64());
        assert_eq!(got_id, Some(42));
    }

    #[tokio::test]
    async fn test_task_sequence_input_as_tool_input_data() {
        // Verify that `input:` passes through to the python tool
        // as `input_data` while also making values available as
        // template vars.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "produce": {
                        "kind": "python",
                        "code": "result = {'x': 99}",
                        "set": {
                            "x_val": "{{ output.x }}"
                        }
                    }
                },
                {
                    "consume": {
                        "kind": "python",
                        "input": {
                            "my_x": "{{ x_val }}"
                        },
                        "code": "result = {'from_input': input_data.get('my_x', 'missing')}"
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");

        assert!(result.is_success());
        let data = result.data.expect("data present");
        let from_input = data.get("consume").and_then(|v| v.get("from_input"));
        assert_eq!(from_input, Some(&serde_json::json!(99)));
    }

    #[tokio::test]
    async fn test_task_sequence_short_circuits_on_failure() {
        // First task succeeds; second task raises an exception
        // (exit_code != 0).  Pipeline should stop after the second
        // task and return Error status without running the third.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {"ok":   {"kind": "python", "code": "result = {'k': 1}"}},
                {"boom": {"kind": "python", "code": "raise ValueError('intentional')"}},
                {"never_runs": {"kind": "python", "code": "result = {'should_not': True}"}},
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool
            .execute(&config, &ctx)
            .await
            .expect("execute returns Ok with Error status");

        assert_eq!(result.status, ToolStatus::Error);
        let data = result.data.expect("partial data present");
        // The error envelope marks which task failed; the
        // `never_runs` task did not contribute.
        let failed_idx = data.get("failed_task").and_then(|v| v.as_i64());
        assert_eq!(failed_idx, Some(1), "second task is the failure point");
        let labeled = data
            .get("labeled_results")
            .and_then(|v| v.as_object())
            .unwrap();
        assert!(labeled.contains_key("ok"), "first task's result recorded");
        assert!(
            !labeled.contains_key("never_runs"),
            "third task was skipped after failure"
        );
    }

    #[tokio::test]
    async fn test_task_sequence_policy_rule_set_else() {
        // Verify `spec.policy.rules` with an `else` catch-all
        // applies `set:` mutations using the `output.data.*`
        // envelope convention.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "produce": {
                        "kind": "python",
                        "code": "result = {'counter': 42, 'message': 'works'}",
                        "spec": {
                            "policy": {
                                "rules": [{
                                    "else": {
                                        "then": {
                                            "do": "continue",
                                            "set": {
                                                "ctx.counter": "{{ output.data.counter }}",
                                                "ctx.message": "{{ output.data.message }}"
                                            }
                                        }
                                    }
                                }]
                            }
                        }
                    }
                },
                {
                    "consume": {
                        "kind": "python",
                        "input": {
                            "counter": "{{ ctx.counter }}",
                            "msg": "{{ ctx.message }}"
                        },
                        "code": "result = {'got_counter': counter, 'got_msg': msg}"
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");

        assert!(result.is_success(), "pipeline completes successfully");
        let data = result.data.expect("aggregated data present");
        let consume = data.get("consume").expect("consume result present");
        assert_eq!(
            consume.get("got_counter").and_then(|v| v.as_i64()),
            Some(42),
            "policy-rule set: propagated counter via output.data.counter"
        );
        assert_eq!(
            consume.get("got_msg").and_then(|v| v.as_str()),
            Some("works"),
            "policy-rule set: propagated message via output.data.message"
        );
    }

    #[test]
    fn test_task_sequence_tool_name() {
        let tool = TaskSequenceTool::new();
        assert_eq!(tool.name(), "task_sequence");
    }

    #[test]
    fn test_render_value_roundtrip_complex_object() {
        // Regression test for iterator_save_test: verify that
        // rendering {{ output.data }} where output.data is a complex
        // object round-trips correctly through render_value so that
        // subsequent access to nested fields (.item_name) works.
        use crate::template::TemplateEngine;

        let engine = TemplateEngine::new();

        // Simulate the output envelope the policy evaluation builds
        let output = serde_json::json!({
            "status": "success",
            "data": {"item_name": "item1", "item_value": 100},
            "error": {"retryable": false}
        });
        let mut ctx: HashMap<String, serde_json::Value> = HashMap::new();
        ctx.insert("output".to_string(), output);
        ctx.insert(
            "iter".to_string(),
            serde_json::json!({
                "item": {"name": "item1", "value": 100},
                "_index": 0,
                "_total": 3,
            }),
        );

        // Step 1: Render {{ output.data }} — this is what the set: block does
        let expr = serde_json::json!("{{ output.data }}");
        let rendered = engine.render_value(&expr, &ctx).expect("render_value ok");

        // The rendered value MUST be a JSON object, not a string
        assert!(
            rendered.is_object(),
            "expected object, got: {:?} (type: {})",
            rendered,
            match &rendered {
                serde_json::Value::String(_) => "string",
                serde_json::Value::Object(_) => "object",
                serde_json::Value::Null => "null",
                _ => "other",
            }
        );

        // Step 2: Apply the set mutation: iter.processed_item = rendered
        set_nested_var(&mut ctx, "iter.processed_item", rendered);

        // Step 3: Verify we can access iter.processed_item.item_name
        let result = engine
            .render("{{ iter.processed_item.item_name }}", &ctx)
            .expect("nested field resolves");
        assert_eq!(result, "item1", "nested field access should work");
    }

    #[test]
    fn test_policy_rules_extraction_from_wire_format() {
        // Reproduce the exact wire format the server produces for
        // iterator_save_test and verify that parse_tasks + policy
        // rules extraction works correctly.
        let tool = TaskSequenceTool::new();

        // This is the wire format: tool_config array wrapped in
        // a worker envelope with kind injected.
        let wire_config = serde_json::json!({
            "kind": "task_sequence",
            "tool_config": [
                {
                    "process_item": {
                        "kind": "python",
                        "code": "result = {'item_name': item.get('name', 'unknown'), 'item_value': item.get('value', 0)}",
                        "input": {"item": "{{ iter.item }}"},
                        "name": "process_item",
                        "spec": {
                            "policy": {
                                "rules": [
                                    {
                                        "when": true,
                                        "then": {
                                            "do": "continue",
                                            "set": {
                                                "iter.processed_item": "{{ output.data }}"
                                            }
                                        }
                                    }
                                ]
                            }
                        }
                    }
                },
                {
                    "save_item": {
                        "kind": "postgres",
                        "command": "INSERT INTO test (item_name) VALUES ('{{ iter.processed_item.item_name }}')",
                        "name": "save_item",
                        "host": "localhost",
                        "port": 5432,
                        "database": "test",
                        "user": "test",
                        "password": "test"
                    }
                }
            ]
        });

        let tool_config = crate::registry::ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!({"tool_config": wire_config["tool_config"].clone()}),
            timeout: None,
            retry: None,
            auth: None,
        };

        let tasks = tool
            .parse_tasks(&tool_config)
            .expect("parse_tasks should work");
        assert_eq!(tasks.len(), 2, "should have 2 tasks");

        // Check process_item has spec.policy.rules
        let process_item_entry = &tasks[0];
        assert_eq!(process_item_entry.len(), 1, "single-entry map");
        let (label, spec) = process_item_entry.iter().next().unwrap();
        assert_eq!(label, "process_item");

        let spec_obj = spec.as_object().expect("spec should be object");
        let policy_rules = spec_obj
            .get("spec")
            .and_then(|s| s.get("policy"))
            .and_then(|p| p.get("rules"))
            .and_then(|r| r.as_array());

        assert!(
            policy_rules.is_some(),
            "process_item should have policy rules; spec_obj keys = {:?}, spec_obj = {}",
            spec_obj.keys().collect::<Vec<_>>(),
            serde_json::to_string_pretty(spec_obj).unwrap()
        );
        assert_eq!(policy_rules.unwrap().len(), 1, "should have 1 policy rule");

        // Verify the rule has a set block
        let rule = &policy_rules.unwrap()[0];
        let set_block = rule.get("then").and_then(|t| t.get("set"));
        assert!(set_block.is_some(), "rule should have a set block");
    }

    // ----------------------------------------------------------------
    // noetl/ai-meta#125 — control-flow verbs: jump / break / retry
    // ----------------------------------------------------------------

    #[test]
    fn test_parse_control_action_verbs() {
        let mk = |s: &str| -> serde_json::Map<String, serde_json::Value> {
            s.parse::<serde_json::Value>()
                .unwrap()
                .as_object()
                .unwrap()
                .clone()
        };

        assert!(matches!(
            parse_control_action(&mk(r#"{"do":"continue"}"#)),
            ControlAction::Continue
        ));
        assert!(matches!(
            parse_control_action(&mk(r#"{"do":"break"}"#)),
            ControlAction::Break
        ));
        assert!(matches!(
            parse_control_action(&mk(r#"{"do":"fail"}"#)),
            ControlAction::Fail
        ));
        // Unknown verb falls back to continue (never wedges).
        assert!(matches!(
            parse_control_action(&mk(r#"{"do":"frobnicate"}"#)),
            ControlAction::Continue
        ));
        // Missing `do` defaults to continue.
        assert!(matches!(
            parse_control_action(&mk(r#"{"set":{"a":"b"}}"#)),
            ControlAction::Continue
        ));

        match parse_control_action(&mk(r#"{"do":"jump","to":"claim_batch"}"#)) {
            ControlAction::Jump { to } => assert_eq!(to.as_deref(), Some("claim_batch")),
            other => panic!("expected jump, got {other:?}"),
        }

        // Retry defaults: attempts 3, backoff none, delay 1.0.
        match parse_control_action(&mk(r#"{"do":"retry"}"#)) {
            ControlAction::Retry {
                attempts,
                backoff,
                delay,
            } => {
                assert_eq!(attempts, 3);
                assert_eq!(backoff, "none");
                assert_eq!(delay, 1.0);
            }
            other => panic!("expected retry, got {other:?}"),
        }
        // Retry with explicit fields; attempts as a string coerces.
        match parse_control_action(&mk(
            r#"{"do":"retry","attempts":"5","backoff":"exponential","delay":2}"#,
        )) {
            ControlAction::Retry {
                attempts,
                backoff,
                delay,
            } => {
                assert_eq!(attempts, 5);
                assert_eq!(backoff, "exponential");
                assert_eq!(delay, 2.0);
            }
            other => panic!("expected retry, got {other:?}"),
        }
    }

    #[test]
    fn test_calc_retry_delay_backoff() {
        assert_eq!(calc_retry_delay("none", 1.0, 3), 0.0);
        assert_eq!(calc_retry_delay("linear", 1.5, 3), 4.5);
        assert_eq!(calc_retry_delay("exponential", 1.0, 1), 1.0);
        assert_eq!(calc_retry_delay("exponential", 1.0, 3), 4.0);
        assert_eq!(calc_retry_delay("unknown", 2.0, 9), 2.0);
    }

    #[test]
    fn test_resolve_jump_target() {
        let mut map = HashMap::new();
        map.insert("claim_batch".to_string(), 0usize);
        map.insert("fetch_batch".to_string(), 1usize);
        map.insert("save_batch".to_string(), 2usize);

        assert_eq!(resolve_jump_target("claim_batch", 2, &map), Some(0));
        assert_eq!(resolve_jump_target(" save_batch ", 0, &map), Some(2));
        assert_eq!(resolve_jump_target("nope", 0, &map), None);
        // `previous` jumps one back; invalid from the first task.
        assert_eq!(resolve_jump_target("previous", 2, &map), Some(1));
        assert_eq!(resolve_jump_target("PREV", 1, &map), Some(0));
        assert_eq!(resolve_jump_target("previous", 0, &map), None);
    }

    #[tokio::test]
    async fn test_task_sequence_jump_drains_loop() {
        // Mirrors the pft batch drain loop: `claim` yields work until a
        // counter hits zero (then `do: break`); `save` jumps back to
        // `claim`.  Before the fix `do: jump` was a no-op, so the
        // pipeline ran claim→save exactly once.  With the fix it loops
        // until the break condition, draining the counter to -1.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "claim": {
                        "kind": "python",
                        "input": {"counter": "{{ iter.counter }}"},
                        "code": "result = {'remaining': {{ counter }} - 1, 'work': (1 if {{ counter }} > 0 else 0)}",
                        "spec": {"policy": {"rules": [
                            {"when": "{{ output.data.work == 0 }}", "then": {"do": "break"}},
                            {"else": {"then": {"do": "continue", "set": {
                                "iter.counter": "{{ output.data.remaining }}"
                            }}}}
                        ]}}
                    }
                },
                {
                    "save": {
                        "kind": "python",
                        "code": "result = {'saved': True}",
                        "spec": {"policy": {"rules": [
                            {"else": {"then": {"do": "jump", "to": "claim"}}}
                        ]}}
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let mut ctx = ExecutionContext::default();
        ctx.variables
            .insert("iter".to_string(), serde_json::json!({"counter": 3}));

        let result = tool.execute(&config, &ctx).await.expect("execute ok");
        assert!(
            result.is_success(),
            "drain loop should break cleanly: {:?}",
            result.error
        );
        let data = result.data.expect("data present");
        // Last claim ran at counter=0 → remaining=-1 → work=0 → break.
        // If `jump` were a no-op, claim would have run once (remaining=2).
        let remaining = data
            .get("claim")
            .and_then(|c| c.get("remaining"))
            .and_then(|v| v.as_i64());
        assert_eq!(
            remaining,
            Some(-1),
            "claim must have re-run via jump until the break condition"
        );
    }

    #[tokio::test]
    async fn test_task_sequence_break_stops_cleanly() {
        // `do: break` returns success and skips the rest of the pipeline.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "gate": {
                        "kind": "python",
                        "code": "result = {'go': 0}",
                        "spec": {"policy": {"rules": [
                            {"when": "{{ output.data.go == 0 }}", "then": {"do": "break"}}
                        ]}}
                    }
                },
                {
                    "after": {
                        "kind": "python",
                        "code": "result = {'ran': True}"
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");
        assert!(result.is_success(), "break is a clean success");
        let data = result.data.expect("data present");
        assert!(data.get("gate").is_some(), "gate ran");
        assert!(
            data.get("after").is_none(),
            "tasks after a break must not run"
        );
    }

    #[tokio::test]
    async fn test_task_sequence_retry_counts_attempts() {
        // A task that retries while `_attempt < 3`, then continues.
        // Proves retry re-executes the same task and increments the
        // attempt counter; the final `_attempt` is captured via `set`.
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "flaky": {
                        "kind": "python",
                        "code": "result = {'x': 1}",
                        "spec": {"policy": {"rules": [
                            {"when": "{{ _attempt < 3 }}", "then": {"do": "retry", "attempts": 5}},
                            {"else": {"then": {"do": "continue", "set": {
                                "ctx.final_attempt": "{{ _attempt }}"
                            }}}}
                        ]}}
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");
        assert!(
            result.is_success(),
            "retries then continues: {:?}",
            result.error
        );
        let data = result.data.expect("data present");
        let final_attempt = data
            .get("_context_updates")
            .and_then(|u| u.get("ctx.final_attempt"))
            .and_then(|v| v.as_i64());
        assert_eq!(
            final_attempt,
            Some(3),
            "task should have run 3 times (retried twice) before continuing"
        );
    }

    #[tokio::test]
    async fn test_task_sequence_retry_exhausted_fails() {
        // A task that always errors with `do: retry, attempts: 2`
        // exhausts its budget and the pipeline fails (no infinite loop).
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "always_fail": {
                        "kind": "python",
                        "code": "raise ValueError('nope')",
                        "spec": {"policy": {"rules": [
                            {"when": "{{ output.status == \"error\" }}", "then": {"do": "retry", "attempts": 2}}
                        ]}}
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool
            .execute(&config, &ctx)
            .await
            .expect("execute returns Ok with Error status");
        assert_eq!(result.status, ToolStatus::Error, "retry budget exhausted");
        let failed = result
            .data
            .and_then(|d| d.get("failed_task").and_then(|v| v.as_i64()));
        assert_eq!(failed, Some(0));
    }

    #[tokio::test]
    async fn test_task_sequence_jump_to_unknown_label_errors() {
        let tool = TaskSequenceTool::new();
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {
                    "t": {
                        "kind": "python",
                        "code": "result = {'ok': True}",
                        "spec": {"policy": {"rules": [
                            {"else": {"then": {"do": "jump", "to": "does_not_exist"}}}
                        ]}}
                    }
                },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.expect("execute ok");
        assert_eq!(result.status, ToolStatus::Error);
        assert!(
            result
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("not found"),
            "error should name the missing jump target: {:?}",
            result.error
        );
    }

    // ---- product-fix plan #8: a pipeline task's own `retry:` ----

    fn http_task_sequence(url: String, retry: serde_json::Value) -> ToolConfig {
        ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {"fetch": {"kind": "http", "method": "GET", "url": url, "retry": retry}},
            ]),
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    #[tokio::test]
    async fn pipeline_task_retry_reruns_a_flaky_task() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // First two calls 503, then 200.
        Mock::given(method("GET"))
            .and(path("/flaky"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/flaky"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
            .mount(&server)
            .await;

        let config = http_task_sequence(
            format!("{}/flaky", server.uri()),
            serde_json::json!({"max_attempts": 3, "backoff": "fixed", "initial_delay_ms": 10}),
        );
        let result = TaskSequenceTool::new()
            .execute(&config, &ExecutionContext::default())
            .await
            .expect("execute ok");
        assert!(
            result.is_success(),
            "retried to success: {:?}",
            result.error
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn pipeline_task_without_retry_runs_once() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let config = ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                {"fetch": {"kind": "http", "method": "GET", "url": server.uri()}},
            ]),
            timeout: None,
            retry: None,
            auth: None,
        };
        let result = TaskSequenceTool::new()
            .execute(&config, &ExecutionContext::default())
            .await
            .expect("execute ok");
        assert_eq!(result.status, ToolStatus::Error);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn pipeline_task_retry_with_unknown_key_fails_loudly() {
        let config = http_task_sequence(
            "http://127.0.0.1:9/never".to_string(),
            serde_json::json!({"max_attempts": 3, "retry_on_stauts": [503]}),
        );
        let err = TaskSequenceTool::new()
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)), "{err}");
        let msg = err.to_string();
        assert!(msg.contains("retry_on_stauts"), "{msg}");
        assert!(msg.contains("'fetch'"), "{msg}");
    }

    #[test]
    fn take_retry_lifts_the_block_out_of_the_payload() {
        let mut cfg =
            serde_json::json!({"url": "https://example.com", "retry": {"max_attempts": 2}});
        let retry = take_retry("t", &mut cfg).unwrap().expect("retry lifted");
        assert_eq!(retry.max_retries, 1);
        assert!(cfg.get("retry").is_none());
        let mut cfg = serde_json::json!({"url": "https://example.com"});
        assert!(take_retry("t", &mut cfg).unwrap().is_none());
        let mut cfg = serde_json::json!({"retry": true});
        assert!(take_retry("t", &mut cfg).is_err());
    }
}

#[cfg(test)]
mod transport_errors_reach_the_policy {
    use super::*;
    use crate::context::ExecutionContext;
    use crate::registry::Tool;

    /// A sub-task that fails the way `postgres` does: a Rust `Err` out of the
    /// registry rather than `Ok(ToolResult { status: Error })`.
    fn sequence(rules: Option<serde_json::Value>) -> ToolConfig {
        let mut spec = serde_json::json!({});
        if let Some(r) = rules {
            spec = serde_json::json!({ "policy": { "rules": r } });
        }
        ToolConfig {
            kind: "task_sequence".to_string(),
            config: serde_json::json!([
                { "boom": { "kind": "no_such_tool_kind", "spec": spec } },
                { "after": { "kind": "python", "code": "result = {'ran': True}" } },
            ]),
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    /// ⚠⚠ BEHAVIOUR PRESERVATION, and the most important test here.
    ///
    /// With no rule to handle it, a transport failure must STILL leave this
    /// function as a Rust `Err`. The worker turns an `Err` into
    /// `command.failed`, which is what actually fails the execution; an
    /// `Ok(ToolResult { status: Error })` lands in `command.completed`, and
    /// with `NOETL_EXECUTION_FAIL_ON_STEP_ERROR` off — its default — the DAG
    /// advances past it.
    ///
    /// So a "fix" that merely converted the error into a result would SILENCE a
    /// currently-failing path. That is the opposite of noetl/server#434, and it
    /// is the regression this test exists to catch.
    #[tokio::test]
    async fn an_unhandled_transport_failure_still_propagates_as_an_error() {
        let tool = TaskSequenceTool::new();
        let ctx = ExecutionContext::default();
        let outcome = tool.execute(&sequence(None), &ctx).await;
        assert!(
            outcome.is_err(),
            "an unhandled transport failure must stay an Err — returning Ok here \
             would move it from command.failed to command.completed and stop \
             failing the execution. Got: {:?}",
            outcome.map(|r| r.status)
        );
    }

    /// ⭐ noetl/server#434. The rule can now see the failure at all.
    ///
    /// Before this change the `?` propagated the `Err` BEFORE the rule loop ran,
    /// so no `then:` verb could fire on a tool that fails this way — and
    /// `postgres` fails only this way. `continue` is used as the demonstrator
    /// because its effect is unambiguous: the sequence proceeds to the next
    /// task, which is impossible if the rule never ran.
    #[tokio::test]
    async fn a_rule_can_now_handle_a_transport_failure() {
        let rules = serde_json::json!([{
            "else": { "then": { "do": "continue" } }
        }]);
        let tool = TaskSequenceTool::new();
        let ctx = ExecutionContext::default();
        let result = tool
            .execute(&sequence(Some(rules)), &ctx)
            .await
            .expect("a rule that handles the failure must keep the sequence alive");

        assert!(
            result.is_success(),
            "the handled sequence should complete: {:?}",
            result.error
        );
        // The success shape carries each task's result under its own label.
        let data = result.data.expect("aggregated data");
        assert!(
            data.get("after").is_some(),
            "the task AFTER the failing one must have run — that is the proof the \
             rule fired, because the old `?` returned before ever reaching it: {data:?}"
        );
        assert!(
            data.get("boom").is_some(),
            "the failed task must still be recorded rather than vanishing — a \
             handled failure is not a hidden one: {data:?}"
        );
    }
}

/// noetl/tools#141 stage 1: provenance is forwarded per pipeline entry.
#[cfg(all(test, feature = "pubsub"))]
mod provenance_tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn sequence(endpoint: &str) -> ToolConfig {
        let emit = |extra: serde_json::Value| {
            let mut spec = json!({
                "kind": "subscription", "source": "pubsub", "operation": "publish",
                "endpoint": endpoint, "topic": "projects/p/topics/tpc", "data": "hello",
            });
            for (k, v) in extra.as_object().unwrap() {
                spec[k] = v.clone();
            }
            spec
        };
        ToolConfig {
            kind: "task_sequence".to_string(),
            config: json!({ "tool_config": [
                // The worker merged a service-account field into entry 0.
                { "first": emit(json!({ "private_key": "pk" })) },
                // Entry 1 carries an author typo'd payload key.
                { "second": emit(json!({ "content": "lost" })) },
            ]}),
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    async fn server() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/projects/p/topics/tpc:publish"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "messageIds": ["m1"] })))
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn sub_spec_provenance_is_matched_by_index_and_label() {
        let server = server().await;
        let config = sequence(&server.uri());
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();

        // Legacy path: both publishes go out (`content` silently ignored).
        let out = tool.execute(&config, &ctx).await.unwrap();
        assert!(out.is_success(), "{out:?}");
        assert_eq!(server.received_requests().await.unwrap().len(), 2);

        // Opt in with the right per-entry claim for entry 0: entry 1
        // (`content`, unclaimed) fails the boundary's raw pre-check (review
        // round 3, P1), so the pipeline is rejected before entry 0 runs.
        let p = ConfigProvenance::v1().task(
            0,
            "first",
            ConfigProvenance::v1().credential_injected("private_key"),
        );
        let err = tool
            .execute_with_provenance(&config, &ctx, &p)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a publish field"), "{err}");
        assert!(!err.contains("content") && !err.contains("lost"), "{err}");
        assert_eq!(server.received_requests().await.unwrap().len(), 2);

        // With a per-entry claim for both entries, both publishes go out.
        let p = ConfigProvenance::v1()
            .task(
                0,
                "first",
                ConfigProvenance::v1().credential_injected("private_key"),
            )
            .task(
                1,
                "second",
                ConfigProvenance::v1().worker_inserted("content"),
            );
        let out = tool
            .execute_with_provenance(&config, &ctx, &p)
            .await
            .unwrap();
        assert!(out.is_success(), "{out:?}");
        assert_eq!(server.received_requests().await.unwrap().len(), 4);
        let both = |p0: ConfigProvenance| {
            p0.task(
                1,
                "second",
                ConfigProvenance::v1().worker_inserted("content"),
            )
        };

        // A claim recorded under the wrong label (or the parent map) does
        // not exempt entry 0's `private_key`.
        for p in [
            both(ConfigProvenance::v1().task(
                0,
                "second",
                ConfigProvenance::v1().credential_injected("private_key"),
            )),
            both(ConfigProvenance::v1().credential_injected("private_key")),
        ] {
            let err = tool
                .execute_with_provenance(&config, &ctx, &p)
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("not a publish field"), "{err}");
            assert!(!err.contains("private_key") && !err.contains("pk"), "{err}");
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 4);
    }

    fn publish_spec(endpoint: &str, extra: serde_json::Value) -> serde_json::Value {
        let mut spec = json!({
            "kind": "subscription", "source": "pubsub", "operation": "publish",
            "endpoint": endpoint, "topic": "projects/p/topics/tpc", "data": "hello",
        });
        for (k, v) in extra.as_object().unwrap() {
            spec[k] = v.clone();
        }
        spec
    }

    fn pipeline(entries: serde_json::Value) -> ToolConfig {
        ToolConfig {
            kind: "task_sequence".to_string(),
            config: json!({ "tool_config": entries }),
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    const SENTINEL: &str = "SENTINEL-VALUE-141";

    fn assert_credential_rejected(r: Result<ToolResult, ToolError>, key: &str) {
        let e = r.expect_err("expected the credential-policy error");
        match &e {
            ToolError::Configuration(m) => assert_eq!(
                m,
                crate::provenance::PUBLISH_CREDENTIAL_FIELD_ERROR,
                "{key}: wrong error"
            ),
            other => panic!("{key}: expected a configuration error, got {other:?}"),
        }
        for text in [e.to_string(), format!("{e:?}")] {
            assert!(!text.contains(key), "{key}: key echoed: {text}");
            assert!(!text.contains(SENTINEL), "{key}: value echoed: {text}");
        }
    }

    /// Review round 2, P1: a credential-supplied `retry` (valid or
    /// malformed), `sink` or `timeout` on a sub-spec is rejected with the
    /// fixed error before `take_retry` / `take_auth` or any dispatch.
    #[tokio::test]
    async fn credential_supplied_lifted_sub_spec_fields_are_rejected_before_dispatch() {
        let server = server().await;
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        let cases: Vec<(&str, serde_json::Value)> = vec![
            ("retry", json!({ "max_attempts": 2 })),
            ("retry", json!(SENTINEL)),
            (
                "retry",
                json!({ "max_attempts": SENTINEL, "bogus": SENTINEL }),
            ),
            ("sink", json!(true)),
            ("timeout", json!(SENTINEL)),
            ("auth", json!({ "type": "bearer", "token": SENTINEL })),
        ];
        for (key, val) in cases {
            let config = pipeline(json!([
                { "emit": publish_spec(&server.uri(), json!({ key: val })) },
            ]));
            let p = ConfigProvenance::v1().task(
                0,
                "emit",
                ConfigProvenance::v1().credential_injected(key),
            );
            assert_credential_rejected(tool.execute_with_provenance(&config, &ctx, &p).await, key);
            // Nested one level deeper: same rejection.
            let nested = pipeline(json!([{ "outer": {
                "kind": "task_sequence",
                "tool_config": [{ "emit": publish_spec(&server.uri(), json!({ key: val })) }],
            } }]));
            let p = ConfigProvenance::v1().task(
                0,
                "outer",
                ConfigProvenance::v1().task(
                    0,
                    "emit",
                    ConfigProvenance::v1().credential_injected(key),
                ),
            );
            assert_credential_rejected(tool.execute_with_provenance(&nested, &ctx, &p).await, key);
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// Review round 2, P1: the root handshake version is authoritative.  A
    /// supported child (direct or nested) cannot downgrade an unsupported
    /// root; the sequence fails closed before any sub-task runs.
    #[tokio::test]
    async fn mixed_version_provenance_fails_closed() {
        let server = server().await;
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        let direct = pipeline(json!([
            { "emit": publish_spec(&server.uri(), json!({ "private_key": "pk" })) },
        ]));
        let nested = pipeline(json!([{ "outer": {
            "kind": "task_sequence",
            "tool_config": [{ "emit": publish_spec(&server.uri(), json!({ "private_key": "pk" })) }],
        } }]));
        let leaf = || ConfigProvenance::v1().credential_injected("private_key");
        for root in [0, 2, u32::MAX] {
            let p = ConfigProvenance::with_version(root).task(0, "emit", leaf());
            let e = tool
                .execute_with_provenance(&direct, &ctx, &p)
                .await
                .unwrap_err();
            assert!(
                e.to_string().contains("unsupported config provenance"),
                "{e}"
            );
            let p = ConfigProvenance::with_version(root).task(
                0,
                "outer",
                ConfigProvenance::v1().task(0, "emit", leaf()),
            );
            let e = tool
                .execute_with_provenance(&nested, &ctx, &p)
                .await
                .unwrap_err();
            assert!(
                e.to_string().contains("unsupported config provenance"),
                "{e}"
            );
        }
        // The child a sequence would hand to the subscription tool carries
        // the root's version, so the tool itself rejects it too.
        let p = ConfigProvenance::with_version(2).task(0, "emit", leaf());
        let sub = crate::tools::SubscriptionTool::new();
        let spec = publish_spec(&server.uri(), json!({ "private_key": "pk" }));
        let sub_config = TaskSequenceTool::build_task_config("emit", &spec).unwrap();
        let e = sub
            .execute_with_provenance(&sub_config, &ctx, &p.for_task(0, "emit"))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("unsupported config provenance"),
            "{e}"
        );
        assert!(server.received_requests().await.unwrap().is_empty());

        // A supported root wins over an unsupported child version: the
        // nested publish goes out normally.
        let p = ConfigProvenance::v1().task(
            0,
            "outer",
            ConfigProvenance::with_version(9).task(0, "emit", leaf()),
        );
        let out = tool
            .execute_with_provenance(&nested, &ctx, &p)
            .await
            .unwrap();
        assert!(out.is_success(), "{out:?}");
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    // ---- Review round 3, P1: validate before rendering ----

    const FILTER_SENTINEL: &str = "SENTINEL_SECRET_141";

    fn bad_template() -> serde_json::Value {
        json!(format!("{{{{ 1 | {FILTER_SENTINEL} }}}}"))
    }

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

    /// `spec` as entry 0 of a pipeline, directly and nested one level deep,
    /// with `leaf` as the entry's provenance in both.
    fn direct_and_nested(
        spec: serde_json::Value,
        leaf: ConfigProvenance,
    ) -> [(ToolConfig, ConfigProvenance); 2] {
        [
            (
                pipeline(json!([{ "emit": spec.clone() }])),
                ConfigProvenance::v1().task(0, "emit", leaf.clone()),
            ),
            (
                pipeline(json!([{ "outer": {
                    "kind": "task_sequence", "tool_config": [{ "emit": spec }],
                } }])),
                ConfigProvenance::v1().task(
                    0,
                    "outer",
                    ConfigProvenance::v1().task(0, "emit", leaf),
                ),
            ),
        ]
    }

    /// An unknown sub-spec key with an unrenderable value gets the fixed
    /// unknown-key error before any rendering, directly and nested, for a
    /// literal and a templated `source`; the legacy path is unchanged.
    #[tokio::test]
    async fn unknown_sub_spec_key_is_rejected_before_rendering() {
        let server = server().await;
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        for source in [json!("pubsub"), json!("{{ 'pubsub' }}")] {
            let spec = publish_spec(
                &server.uri(),
                json!({ "content": bad_template(), "source": source }),
            );
            let templated = source.as_str() != Some("pubsub");
            for (n, (config, p)) in direct_and_nested(spec.clone(), ConfigProvenance::v1())
                .into_iter()
                .enumerate()
            {
                let e = tool
                    .execute_with_provenance(&config, &ctx, &p)
                    .await
                    .unwrap_err();
                // A nested entry whose scope is templated can only be
                // resolved by the inner sequence, after the outer one has
                // rendered it, so it gets the (equally fixed) template error.
                let want = if templated && n == 1 {
                    super::super::subscription::PUBLISH_TEMPLATE_ERROR
                } else {
                    super::super::subscription::PUBLISH_UNKNOWN_KEY_ERROR
                };
                assert_fixed(e, want, &["content"]);
            }
            // Legacy path: unchanged (renders first; MiniJinja's own error).
            let e = tool
                .execute(&pipeline(json!([{ "emit": spec }])), &ctx)
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::Template(_)), "{e:?}");
            assert!(e.to_string().contains(FILTER_SENTINEL), "{e}");
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// A claimed inert credential value is never rendered for a publish
    /// sub-spec, directly or nested (review round 4, P2: the outer sequence
    /// keeps a descendant's claimed keys verbatim): both publish, and the
    /// sentinel is in no request.  Without the claim it is the fixed
    /// unknown-key error.
    #[tokio::test]
    async fn claimed_inert_credential_value_is_never_echoed() {
        let server = server().await;
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        let spec = publish_spec(&server.uri(), json!({ "private_key": bad_template() }));
        let leaf = ConfigProvenance::v1().credential_injected("private_key");
        for (config, p) in direct_and_nested(spec.clone(), leaf.clone()) {
            let out = tool
                .execute_with_provenance(&config, &ctx, &p)
                .await
                .unwrap();
            assert!(out.is_success(), "{out:?}");
        }
        // Two levels deep, and next to a sibling whose own templates render.
        let deep = pipeline(json!([{ "outer": {
            "kind": "task_sequence", "tool_config": [
                { "pre": publish_spec(&server.uri(), json!({ "data": "{{ 'x' ~ 'y' }}" })) },
                { "mid": { "kind": "task_sequence", "tool_config": [{ "emit": spec.clone() }] } },
            ],
        } }]));
        let p = ConfigProvenance::v1().task(
            0,
            "outer",
            ConfigProvenance::v1().task(
                1,
                "mid",
                ConfigProvenance::v1().task(0, "emit", leaf.clone()),
            ),
        );
        let out = tool.execute_with_provenance(&deep, &ctx, &p).await.unwrap();
        assert!(out.is_success(), "{out:?}");
        // A claim for another index / label does not exempt it.
        let wrong = ConfigProvenance::v1().task(
            0,
            "outer",
            ConfigProvenance::v1().task(0, "mid", ConfigProvenance::v1().task(0, "emit", leaf)),
        );
        let e = tool
            .execute_with_provenance(&deep, &ctx, &wrong)
            .await
            .unwrap_err();
        assert_fixed(
            e,
            super::super::subscription::PUBLISH_UNKNOWN_KEY_ERROR,
            &["private_key"],
        );
        for (config, p) in direct_and_nested(spec, ConfigProvenance::v1()) {
            let e = tool
                .execute_with_provenance(&config, &ctx, &p)
                .await
                .unwrap_err();
            assert_fixed(
                e,
                super::super::subscription::PUBLISH_UNKNOWN_KEY_ERROR,
                &["private_key"],
            );
        }
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 4);
        for req in &reqs {
            let body = String::from_utf8_lossy(&req.body);
            assert!(!body.contains(FILTER_SENTINEL), "{body}");
            assert!(!body.contains("private_key"), "{body}");
        }
        // The sibling's template still rendered (once at each level).
        assert!(String::from_utf8_lossy(&reqs[2].body).contains(&b64("xy")));
    }

    fn b64(s: &str) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(s)
    }

    /// Review round 4, P1: a nested entry whose `kind` or pipeline container
    /// is a template can become a Pub/Sub publish only after the outer
    /// sequence renders it.  Under the handshake every render failure is the
    /// fixed error anyway, so the sentinel is never echoed; the same shapes
    /// without the sentinel do resolve to a publish (and to the strict check).
    #[tokio::test]
    async fn dynamically_shaped_nested_publish_never_echoes() {
        let server = server().await;
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        let p = ConfigProvenance::v1();
        let templated_kind = |extra: serde_json::Value| {
            let mut emit = publish_spec(&server.uri(), extra);
            emit["kind"] = json!("{{ publish_kind }}");
            pipeline(json!([{ "outer": {
                "kind": "task_sequence",
                "input": { "publish_kind": "subscription" },
                "tool_config": [{ "emit": emit }],
            } }]))
        };
        let templated_tasks = |tool_config: serde_json::Value, extra: serde_json::Value| {
            pipeline(json!([{ "outer": {
                "kind": "task_sequence",
                "input": { "inner": [{ "emit": publish_spec(&server.uri(), extra) }] },
                "tool_config": tool_config,
            } }]))
        };
        let sentinel = json!({ "content": bad_template() });
        let failing = [
            templated_kind(sentinel.clone()),
            templated_tasks(json!("{{ inner }}"), sentinel),
            templated_tasks(
                json!(format!("{{{{ inner | {FILTER_SENTINEL} }}}}")),
                json!({}),
            ),
        ];
        for config in &failing {
            let e = tool
                .execute_with_provenance(config, &ctx, &p)
                .await
                .unwrap_err();
            assert_fixed(e, super::super::subscription::PUBLISH_TEMPLATE_ERROR, &[]);
            // Legacy path: unchanged (MiniJinja's own error).
            let e = tool.execute(config, &ctx).await.unwrap_err();
            assert!(e.to_string().contains(FILTER_SENTINEL), "{e}");
        }
        assert!(server.received_requests().await.unwrap().is_empty());

        // The same shapes resolve to a publish: a literal unknown key gets
        // the strict check at the inner level, and a clean one publishes.
        for config in [
            templated_kind(json!({ "content": "lost" })),
            templated_tasks(json!("{{ inner }}"), json!({ "content": "lost" })),
        ] {
            let e = tool
                .execute_with_provenance(&config, &ctx, &p)
                .await
                .unwrap_err();
            assert_fixed(
                e,
                super::super::subscription::PUBLISH_UNKNOWN_KEY_ERROR,
                &["content"],
            );
        }
        assert!(server.received_requests().await.unwrap().is_empty());
        for config in [
            templated_kind(json!({})),
            templated_tasks(json!("{{ inner }}"), json!({})),
        ] {
            let out = tool
                .execute_with_provenance(&config, &ctx, &p)
                .await
                .unwrap();
            assert!(out.is_success(), "{out:?}");
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    /// Template failures in an allowed publish field, a claimed `input`, or
    /// a templated `source` of a (possible) publish sub-spec are the fixed
    /// template error, directly and nested; a non-publish entry keeps its
    /// ordinary error.
    #[tokio::test]
    async fn publish_sub_spec_template_errors_are_redacted() {
        let server = server().await;
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        let cases = [
            (json!({ "data": bad_template() }), ConfigProvenance::v1()),
            (
                json!({ "input": { "x": bad_template() } }),
                ConfigProvenance::v1().worker_inserted("input"),
            ),
            (json!({ "source": bad_template() }), ConfigProvenance::v1()),
            (
                json!({ "source": "{{ src }}", "input": { "src": bad_template() } }),
                ConfigProvenance::v1().worker_inserted("input"),
            ),
        ];
        for (extra, leaf) in cases {
            let spec = publish_spec(&server.uri(), extra);
            for (config, p) in direct_and_nested(spec, leaf.clone()) {
                let e = tool
                    .execute_with_provenance(&config, &ctx, &p)
                    .await
                    .unwrap_err();
                assert_fixed(e, super::super::subscription::PUBLISH_TEMPLATE_ERROR, &[]);
            }
        }
        assert!(server.received_requests().await.unwrap().is_empty());
        // Review round 4, P1: under the handshake every render failure is
        // the fixed error, whatever the entry (a non-publish subscription,
        // another tool, a `set:` or policy-rule `set:` expression); the
        // legacy path keeps MiniJinja's error.
        let nats = json!({ "kind": "subscription", "source": "nats", "operation": "poll",
            "url": bad_template() });
        let http = json!({ "kind": "http", "url": bad_template() });
        let set = json!({ "kind": "noop", "set": { "x": bad_template() } });
        let rule = json!({ "kind": "noop", "spec": { "policy": { "rules": [
            { "else": { "then": { "set": { "x": bad_template() } } } },
        ] } } });
        for entry in [nats, http, set, rule] {
            let config = pipeline(json!([{ "e": entry }]));
            let e = tool
                .execute_with_provenance(&config, &ctx, &ConfigProvenance::v1())
                .await
                .unwrap_err();
            assert_fixed(e, super::super::subscription::PUBLISH_TEMPLATE_ERROR, &[]);
            let e = tool.execute(&config, &ctx).await.unwrap_err();
            assert!(e.to_string().contains(FILTER_SENTINEL), "{e}");
        }
    }

    /// Review round 5, P2: a value that survives the sequence's own render
    /// (`{% raw %}` keeps it literal) but fails in the dispatched sub-tool's
    /// second render is redacted under the handshake, directly and nested,
    /// keeping the `Template` category; the legacy path still returns
    /// MiniJinja's detail.
    #[tokio::test]
    async fn sub_tool_second_render_error_is_redacted_under_handshake() {
        let ctx = ExecutionContext::default();
        let tool = TaskSequenceTool::new();
        let raw = format!("{{% raw %}}{{{{ 1 | {FILTER_SENTINEL} }}}}{{% endraw %}}");
        let entry = json!({ "kind": "noop", "message": raw });
        let direct = pipeline(json!([{ "e": entry.clone() }]));
        let nested = pipeline(json!([{ "outer": {
            "kind": "task_sequence", "tool_config": [{ "e": entry }],
        } }]));
        let p = ConfigProvenance::v1();
        let p_nested = ConfigProvenance::v1().task(0, "outer", ConfigProvenance::v1());
        for (config, prov) in [(&direct, &p), (&nested, &p_nested)] {
            let e = tool
                .execute_with_provenance(config, &ctx, prov)
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::Template(_)), "{e:?}");
            assert_fixed(e, super::super::subscription::PUBLISH_TEMPLATE_ERROR, &[]);
        }
        // Legacy: the sequence renders `{% raw %}` away, NoopTool's second
        // render fails, and MiniJinja's detail (with the sentinel) surfaces.
        let e = tool.execute(&direct, &ctx).await.unwrap_err();
        assert!(matches!(e, ToolError::Template(_)), "{e:?}");
        assert!(e.to_string().contains(FILTER_SENTINEL), "{e}");
    }
}
