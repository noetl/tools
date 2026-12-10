//! Playbook tool for sub-playbook composition.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

/// How long one `/wait` request is held open (noetl/ai-meta#559). Short enough
/// to sit well inside any proxy's idle timeout; the loop re-issues it.
const WAIT_CHUNK_SECS: u64 = 20;

/// Playbook tool configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaybookConfig {
    /// Catalog path for the child playbook.
    #[serde(default)]
    pub path: Option<String>,
    /// Catalog id for the child playbook.
    #[serde(default)]
    pub catalog_id: Option<i64>,
    /// Optional specific version.
    #[serde(default)]
    pub version: Option<i64>,
    /// Optional explicit payload.
    #[serde(default)]
    pub payload: Option<serde_json::Value>,
    /// Optional args payload (python parity).
    #[serde(default)]
    pub args: Option<serde_json::Value>,
    /// Optional parent execution id override.
    #[serde(default)]
    pub parent_execution_id: Option<i64>,
    /// Legacy: if set, wait for completion and return the child's
    /// `/status` poll payload (`{status, current_step, progress, ...}`).
    /// Kept verbatim for back-compat — every existing caller that sets
    /// `return_step` reads the status-shaped payload.  Use
    /// `return_result` to receive the child's actual result data instead.
    #[serde(default)]
    pub return_step: Option<String>,
    /// noetl/ai-meta#136 — when `true`, block until the child reaches a
    /// terminal state and return the child's *final result payload* (the
    /// data a downstream step reads as `{{ step }}`) instead of a status
    /// envelope.  This is what MCP-composition playbooks (e.g. the travel
    /// itinerary-planner dispatching `mcp/google-places`) need: the parent
    /// step must see the child's real output, not `{status, execution_id}`.
    ///
    /// Opt-in (default `false`) so the 100+ existing `kind: playbook`
    /// callers keep their current async / status-poll semantics untouched.
    /// The env kill-switch `NOETL_PLAYBOOK_AWAIT_CHILD_RESULT` (default
    /// `true`) lets operators revert this path to the legacy status payload
    /// without a redeploy.
    #[serde(default)]
    pub return_result: Option<bool>,
    /// noetl/ai-meta#136 — optional child step name whose result is the
    /// playbook's output.  MCP child playbooks funnel their data through a
    /// dispatch step (e.g. `google_places_dispatch`) before a terminal
    /// `noop` `end` step, so naming the step makes extraction
    /// deterministic.  When unset (and `return_result` is `true`) the tool
    /// falls back to the latest non-terminal `call.done` result.
    #[serde(default)]
    pub result_step: Option<String>,
    /// Timeout while waiting for completion.
    #[serde(default)]
    pub timeout: Option<u64>,
    /// Poll interval seconds.
    #[serde(default)]
    pub poll_interval: Option<u64>,
    /// Cross-instance mode for a remote reference (`noetl://<instance>/…` or
    /// `peer/<instance>/…`): `import` or `delegate` (noetl/ai-meta#548
    /// follow-up). Forwarded to `/api/execute` as is; the server decides,
    /// and refuses `delegate` by name unless `NOETL_CATALOG_REMOTE_CALLS` is on.
    #[serde(default)]
    pub remote: Option<String>,
    /// `sha256:` digest the resolved child must have. Forwarded to
    /// `/api/execute` (honoured under `NOETL_CATALOG_PINNING`).
    #[serde(default)]
    pub digest: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExecuteResponse {
    execution_id: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    commands_generated: Option<i32>,
    /// Present when the server delegated the call to another instance
    /// (`remote: delegate`). `execution_id` is then the server's call id.
    #[serde(default)]
    remote: Option<RemoteCall>,
    /// noetl/ai-meta#559 2b: the server accepted `await_park`.
    #[serde(default)]
    parked: Option<bool>,
}

/// The server's account of a delegated call (noetl/server catalog_remote).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct RemoteCall {
    #[serde(default)]
    instance_id: Option<String>,
    #[serde(default)]
    remote_execution_id: Option<String>,
    #[serde(default)]
    digest: Option<String>,
    /// Server-relative path that serves this call's detail; `{detail_path}/status`
    /// serves its status. Replaces `/api/executions/{id}` for the wait.
    #[serde(default)]
    detail_path: Option<String>,
}

/// Playbook composition tool.
pub struct PlaybookTool {
    template_engine: TemplateEngine,
}

impl PlaybookTool {
    /// Create a new playbook tool.
    pub fn new() -> Self {
        Self {
            template_engine: TemplateEngine::new(),
        }
    }

    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<PlaybookConfig, ToolError> {
        let rendered = self
            .template_engine
            .render_value(&config.config, &ctx.to_template_context())?;
        serde_json::from_value(rendered)
            .map_err(|e| ToolError::Configuration(format!("Invalid playbook config: {}", e)))
    }

    /// Build the child execution's input payload from the playbook config.
    ///
    /// Both `args` (python parity) and `payload` can carry the child's
    /// workload override.  The worker auto-injects an `args` key into the
    /// tool config from the command input
    /// (`worker/src/executor/command.rs`), and for a step that declares
    /// `payload:` (not `args:`) that injected `args` is an **empty object**.
    /// An empty injected `args` must NOT shadow an explicit `payload` —
    /// otherwise the child runs its *default* workload and the call payload
    /// (`method` / `tool` / `arguments`) is silently lost, so an MCP
    /// composition step like `mcp/google-places.search_text` runs the
    /// playbook's default `tools/list` instead (noetl/ai-meta#136).
    ///
    /// Precedence: a **non-empty** `args` wins (python parity), else
    /// `payload`, else `args` as-is (possibly empty), else `{}`.
    fn build_payload(config: &PlaybookConfig) -> serde_json::Value {
        let is_empty = |v: &serde_json::Value| {
            v.is_null() || v.as_object().map(|m| m.is_empty()).unwrap_or(false)
        };
        if let Some(args) = &config.args {
            if !is_empty(args) {
                return args.clone();
            }
        }
        if let Some(payload) = &config.payload {
            return payload.clone();
        }
        config.args.clone().unwrap_or_else(|| serde_json::json!({}))
    }

    /// Where the wait polls. A delegated call (`remote: delegate`) is served
    /// by the server's call route instead of `/api/executions/{id}`; the
    /// path must be server-relative, so a reply can never point the worker
    /// at another host.
    fn detail_url(server_url: &str, child_execution_id: &str, start: &ExecuteResponse) -> String {
        let base = server_url.trim_end_matches('/');
        match start
            .remote
            .as_ref()
            .and_then(|r| r.detail_path.as_deref())
            .filter(|p| p.starts_with("/api/") && !p.contains("://") && !p.contains(".."))
        {
            Some(p) => format!("{base}{p}"),
            None => format!("{base}/api/executions/{child_execution_id}"),
        }
    }

    /// Returns `true` when the status-endpoint payload indicates a terminal
    /// execution state and the polling loop should stop.
    ///
    /// The `/api/executions/{id}/status` endpoint returns a JSON object whose
    /// shape is:
    ///
    /// ```json
    /// {
    ///   "execution_id": 12345,
    ///   "status": "COMPLETED",
    ///   "current_step": null,
    ///   "progress": { "total_steps": 4, "completed_steps": 4, ... },
    ///   "is_cancelled": false
    /// }
    /// ```
    ///
    /// Terminal states are `COMPLETED`, `FAILED`, and `CANCELLED`.
    /// The `is_cancelled` flag is also honoured as a secondary signal because
    /// the `status` field may briefly read `"RUNNING"` while `is_cancelled`
    /// flips first.
    pub(crate) fn is_terminal_status(payload: &serde_json::Value) -> bool {
        let status_str = payload.get("status").and_then(|v| v.as_str()).unwrap_or("");
        let is_cancelled = payload
            .get("is_cancelled")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        matches!(status_str, "COMPLETED" | "FAILED" | "CANCELLED") || is_cancelled
    }

    /// Read the terminal status string out of a `/status` (or
    /// `/api/executions/{id}`) payload.  Returns the upper-cased status
    /// (`COMPLETED` / `FAILED` / `CANCELLED`) or `"CANCELLED"` when only
    /// the `is_cancelled` flag flipped.
    pub(crate) fn terminal_status_str(payload: &serde_json::Value) -> String {
        let status_str = payload
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_ascii_uppercase();
        if status_str.is_empty()
            && payload
                .get("is_cancelled")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
        {
            return "CANCELLED".to_string();
        }
        status_str
    }

    /// The child's result `call.done` is readable: the named step's, or (none
    /// named) any non-terminal one (noetl/ai-meta#559).
    pub(crate) fn result_call_done_present(
        detail: &serde_json::Value,
        result_step: Option<&str>,
    ) -> bool {
        let Some(events) = detail.get("events").and_then(|v| v.as_array()) else {
            return false;
        };
        events.iter().any(|ev| {
            ev.get("event_type").and_then(|v| v.as_str()) == Some("call.done")
                && match result_step {
                    Some(step) => ev.get("node_name").and_then(|v| v.as_str()) == Some(step),
                    None => ev.get("node_name").and_then(|v| v.as_str()) != Some("playbook"),
                }
        })
    }

    /// noetl/ai-meta#559 2b: `NOETL_PLAYBOOK_AWAIT_PARK` (default off) — ask the
    /// server to park a `return_result` await instead of holding the slot.
    pub(crate) fn await_park_enabled() -> bool {
        std::env::var("NOETL_PLAYBOOK_AWAIT_PARK")
            .map(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "True" | "yes" | "on"))
            .unwrap_or(false)
    }

    /// noetl/ai-meta#559: `NOETL_EXECUTION_WAIT` (default off) — wait on the
    /// server's `GET /api/executions/{id}/wait` long poll instead of sleeping
    /// `poll_interval` between `/status` polls.
    pub(crate) fn execution_wait_enabled() -> bool {
        std::env::var("NOETL_EXECUTION_WAIT")
            .map(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "True" | "yes" | "on"))
            .unwrap_or(false)
    }

    /// noetl/ai-meta#136 kill-switch.  Defaults ON: a `return_result: true`
    /// step resolves and returns the child's real result.  Set
    /// `NOETL_PLAYBOOK_AWAIT_CHILD_RESULT=false` (or `0`) to revert the
    /// `return_result` path to the legacy status payload without a
    /// redeploy.
    pub(crate) fn await_child_result_enabled() -> bool {
        match std::env::var("NOETL_PLAYBOOK_AWAIT_CHILD_RESULT") {
            Ok(v) => !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"),
            Err(_) => true,
        }
    }

    /// Extract the child step's *result payload* out of the JSON the
    /// `/api/executions/{id}` endpoint reports for a `call.done` event.
    ///
    /// The worker nests a step's tool output as
    /// `{... , result: {status, context: {status, data: <PAYLOAD>, ...}}}`
    /// (see `worker/src/executor/command.rs::build_call_done_result`), but
    /// the exact outer wrapping varies (some readers see `result_obj`
    /// directly, some see the full `{command_id, call_index, result}`
    /// envelope).  Rather than hard-code one path, descend through the
    /// known wrapper keys (`result` → `context`) up to a few layers, then
    /// return the inner `data` field — which is the serialised
    /// `ToolResult.data`, i.e. the value a sibling step reads as
    /// `{{ step }}`.
    pub(crate) fn extract_child_payload(event_result: &serde_json::Value) -> serde_json::Value {
        let mut current = event_result;
        for _ in 0..5 {
            let serde_json::Value::Object(map) = current else {
                break;
            };
            // `context` is the build_call_done_result wrapper around the
            // serialised ToolResult; prefer it.
            if let Some(inner) = map.get("context").filter(|v| v.is_object()) {
                current = inner;
                continue;
            }
            // `result` is the call.done event-payload wrapper
            // (`{command_id, call_index, result}`); descend into it.
            if let Some(inner) = map.get("result").filter(|v| v.is_object()) {
                current = inner;
                continue;
            }
            break;
        }
        // `current` is now the serialised ToolResult (`{status, data, ...}`)
        // or already the payload.  The child's real output is `data`.
        if let serde_json::Value::Object(map) = current {
            if let Some(data) = map.get("data") {
                return data.clone();
            }
        }
        current.clone()
    }

    /// Select the event carrying the child's final result from an
    /// `/api/executions/{id}` detail payload.  `events` is chronological
    /// (ASC), so scan from the end for the most recent match.
    ///
    /// - When `result_step` is named, return the latest `call.done` event
    ///   for that node (deterministic — what MCP composition relies on).
    /// - Otherwise return the latest `call.done` event that isn't the
    ///   terminal `playbook` node (the dispatch step that produced the
    ///   real output, skipping the trailing `noop` `end` step's empty
    ///   result when present).
    pub(crate) fn select_result_event<'a>(
        detail: &'a serde_json::Value,
        result_step: Option<&str>,
    ) -> Option<&'a serde_json::Value> {
        let events = detail.get("events").and_then(|v| v.as_array())?;
        let is_call_done = |ev: &serde_json::Value| {
            ev.get("event_type").and_then(|v| v.as_str()) == Some("call.done")
        };
        let has_payload = |ev: &serde_json::Value| {
            ev.get("result")
                .map(|r| !r.is_null() && Self::extract_child_payload(r) != serde_json::json!(null))
                .unwrap_or(false)
        };
        if let Some(step) = result_step {
            // Deterministic: latest call.done for the named node.
            if let Some(ev) = events.iter().rev().find(|ev| {
                ev.get("node_name").and_then(|v| v.as_str()) == Some(step) && is_call_done(ev)
            }) {
                return Some(ev);
            }
            // Fallback: any latest event for the named node with a payload.
            if let Some(ev) = events.iter().rev().find(|ev| {
                ev.get("node_name").and_then(|v| v.as_str()) == Some(step) && has_payload(ev)
            }) {
                return Some(ev);
            }
        }
        // No (or unmatched) result_step: latest non-terminal call.done.
        events
            .iter()
            .rev()
            .find(|ev| {
                is_call_done(ev)
                    && ev.get("node_name").and_then(|v| v.as_str()) != Some("playbook")
                    && has_payload(ev)
            })
            .or_else(|| {
                events
                    .iter()
                    .rev()
                    .find(|ev| is_call_done(ev) && has_payload(ev))
            })
    }
}

impl Default for PlaybookTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for PlaybookTool {
    fn name(&self) -> &'static str {
        "playbook"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let playbook_config = self.parse_config(config, ctx)?;
        if playbook_config.path.is_none() && playbook_config.catalog_id.is_none() {
            return Err(ToolError::Configuration(
                "Playbook execution requires `path` or `catalog_id`".to_string(),
            ));
        }

        if ctx.server_url.trim().is_empty() {
            return Err(ToolError::Configuration(
                "ExecutionContext.server_url is required for playbook tool".to_string(),
            ));
        }

        let payload_value = Self::build_payload(&playbook_config);
        let payload_obj: HashMap<String, serde_json::Value> =
            serde_json::from_value(payload_value).unwrap_or_default();

        let mut body = serde_json::json!({
            "payload": payload_obj
        });
        if let Some(path) = &playbook_config.path {
            body["path"] = serde_json::json!(path);
        }
        if let Some(catalog_id) = playbook_config.catalog_id {
            body["catalog_id"] = serde_json::json!(catalog_id);
        }
        if let Some(version) = playbook_config.version {
            body["version"] = serde_json::json!(version);
        }
        if let Some(remote) = playbook_config.remote.as_deref().filter(|s| !s.is_empty()) {
            body["remote"] = serde_json::json!(remote);
        }
        if let Some(digest) = playbook_config.digest.as_deref().filter(|s| !s.is_empty()) {
            body["digest"] = serde_json::json!(digest);
        }

        let parent_execution_id = playbook_config
            .parent_execution_id
            .unwrap_or(ctx.execution_id);
        if parent_execution_id > 0 {
            body["parent_execution_id"] = serde_json::json!(parent_execution_id);
        }

        // noetl/ai-meta#559 2b: ask the server to park this await, so the step
        // frees its worker slot and is resumed with the child's result. Only a
        // `return_result` await of the calling step itself (no parent override),
        // and only when we know our own command; the server decides, and any
        // refusal leaves today's wait.
        let want_park = matches!(playbook_config.return_result, Some(true))
            && Self::await_child_result_enabled()
            && Self::await_park_enabled()
            && playbook_config.parent_execution_id.is_none()
            && ctx.execution_id > 0
            && ctx.command_id.is_some();
        if want_park {
            // noetl/tools#122: `timeout` is a named `ToolConfig` field, so the
            // worker's deserialize lifts the step timeout out of the flattened
            // config and `PlaybookConfig.timeout` arrives as `None`. Honor that
            // lifted step timeout, then one left inside the playbook config (a
            // `task_sequence` sub-task is built by hand and keeps it there).
            // 180 s stays the default when neither is set.
            let park_timeout_secs = config.timeout.or(playbook_config.timeout).unwrap_or(180);
            body["await_park"] = serde_json::json!({
                "parent_execution_id": ctx.execution_id,
                "parent_step": ctx.step,
                "parent_command_id": ctx.command_id,
                "result_step": playbook_config.result_step,
                "timeout_secs": park_timeout_secs,
            });
        }

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.timeout.unwrap_or(30)))
            .build()
            .map_err(ToolError::from)?;

        let execute_url = format!("{}/api/execute", ctx.server_url.trim_end_matches('/'));
        let response = client
            .post(&execute_url)
            .json(&body)
            .send()
            .await
            .map_err(ToolError::from)?;

        let response_status = response.status();
        if !response_status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(ToolError::Http(format!(
                "Failed to start child playbook: {} {}",
                response_status, body
            )));
        }

        let start_result: ExecuteResponse = response
            .json()
            .await
            .map_err(|e| ToolError::Json(crate::redact::reqwest_error(&e)))?;
        let child_execution_id = start_result.execution_id.clone();

        // noetl/ai-meta#136 — opt-in blocking-with-result mode.  Honoured
        // only when the env kill-switch is on (default); flipping it off
        // reverts `return_result` callers to the legacy status payload.
        let want_child_result = matches!(playbook_config.return_result, Some(true))
            && Self::await_child_result_enabled();

        // Async start mode — unchanged for every caller that neither sets
        // `return_step` (legacy status poll) nor `return_result` (#136).
        if playbook_config.return_step.is_none() && !want_child_result {
            let mut started = serde_json::json!({
                "status": start_result.status.clone().unwrap_or_else(|| "started".to_string()),
                "execution_id": child_execution_id,
                "path": playbook_config.path,
                "async": true
            });
            if let Some(r) = &start_result.remote {
                started["remote"] = serde_json::to_value(r).unwrap_or_default();
            }
            return Ok(ToolResult::success(started)
                // Redundant here — the payload already names the child — but set on
                // BOTH paths so the field means "this tool spawned that execution"
                // unconditionally, rather than "…except on the path that happens to
                // inline it", which is the shape that made #328 invisible.
                .with_child_execution_id(child_execution_id));
        }

        // noetl/ai-meta#559 2b: parked — free the slot. The worker skips
        // `call.done` and marks its `command.completed` `pending_callback`; the
        // server emits this step's `call.done` with the child's result.
        if want_park && start_result.parked == Some(true) {
            return Ok(ToolResult::success(serde_json::json!({
                "status": "parked",
                "execution_id": child_execution_id,
                "path": playbook_config.path,
            }))
            .with_pending_callback(true)
            .with_child_execution_id(child_execution_id));
        }

        // Blocking wait mode.  `return_result` (#136) defaults to a longer
        // timeout than the legacy `return_step` poll because composing MCP
        // children incurs several NATS hops + an external API call.
        // Same precedence as the parked path: the step timeout lifted onto
        // `ToolConfig`, then one left inside the playbook config.
        let timeout_seconds = config
            .timeout
            .or(playbook_config.timeout)
            .unwrap_or(if want_child_result { 180 } else { 300 });
        let poll_interval = playbook_config.poll_interval.unwrap_or(2).max(1);
        let detail_url = Self::detail_url(&ctx.server_url, &child_execution_id, &start_result);
        let status_url = format!("{}/status", detail_url);

        let started = std::time::Instant::now();
        let mut use_wait = Self::execution_wait_enabled();
        loop {
            if started.elapsed().as_secs() >= timeout_seconds {
                if want_child_result {
                    // #136 — don't silently hand back synthetic-looking
                    // empty data on timeout; surface it so the parent step
                    // fails loudly instead of rendering placeholders.
                    return Err(ToolError::Timeout(timeout_seconds));
                }
                // Caught by the source guard below, not by review: this
                // return names the child in its payload but did not carry the
                // field, so a timed-out spawn would still have produced a
                // `call.done` the field could not be read from.
                return Ok(ToolResult::success(serde_json::json!({
                    "status": "timeout",
                    "execution_id": child_execution_id,
                    "timeout_seconds": timeout_seconds
                }))
                .with_child_execution_id(child_execution_id.clone()));
            }

            // noetl/ai-meta#559: with NOETL_EXECUTION_WAIT the server holds this
            // request open and answers the moment the child's terminal row is
            // written, instead of the tool sleeping `poll_interval` first. A
            // server without the route (no `x-noetl-wait` header) puts this call
            // back on the poll for good; a transient error polls this once.
            let waited = if use_wait {
                let remaining = timeout_seconds
                    .saturating_sub(started.elapsed().as_secs())
                    .max(1);
                let wait_s = remaining.min(WAIT_CHUNK_SECS);
                match client
                    .get(format!("{detail_url}/wait?timeout={wait_s}"))
                    .timeout(Duration::from_secs(wait_s + 10))
                    .send()
                    .await
                {
                    Ok(res) if res.headers().get("x-noetl-wait").is_none() => {
                        use_wait = false;
                        None
                    }
                    Ok(res) if res.status().is_success() => {
                        res.json::<serde_json::Value>().await.ok()
                    }
                    _ => None,
                }
            } else {
                None
            };

            let status_payload = match waited {
                Some(payload) => Some(payload),
                None => {
                    tokio::time::sleep(Duration::from_secs(poll_interval)).await;
                    let status_response = client.get(&status_url).send().await;
                    match status_response {
                        Ok(res) if res.status().is_success() => {
                            res.json::<serde_json::Value>().await.ok()
                        }
                        _ => match client.get(&detail_url).send().await {
                            Ok(res) if res.status().is_success() => {
                                res.json::<serde_json::Value>().await.ok()
                            }
                            _ => None,
                        },
                    }
                }
            };

            let Some(payload) = status_payload else {
                continue;
            };
            if !Self::is_terminal_status(&payload) {
                continue;
            }

            // Legacy `return_step` path (or kill-switch off): hand back the
            // status payload exactly as before.
            if !want_child_result {
                return Ok(ToolResult::success(payload)
                    .with_child_execution_id(child_execution_id.clone()));
            }

            // #136 blocking-with-result path.
            let terminal = Self::terminal_status_str(&payload);
            if terminal == "FAILED" || terminal == "CANCELLED" {
                let detail_msg = payload
                    .get("error")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| {
                        format!("child execution {} {}", child_execution_id, terminal)
                    });
                return Err(ToolError::ExecutionFailed(format!(
                    "child playbook {} ({}): {}",
                    playbook_config.path.as_deref().unwrap_or("?"),
                    child_execution_id,
                    detail_msg
                )));
            }

            // COMPLETED — fetch the full detail (the `/status` payload
            // carries no events) and resolve the child's final result.
            //
            // noetl/ai-meta#559: woken by `/wait` the moment the terminal row is
            // written, the result `call.done` may not be readable yet (the
            // materializer can write the terminal row first), and the selection
            // would fall back to a `command.completed` envelope. Re-read briefly
            // until it is (the 2 s poll used to hide this).
            let mut settle = 0u32;
            let detail: serde_json::Value = loop {
                let detail: serde_json::Value = match client.get(&detail_url).send().await {
                    Ok(res) if res.status().is_success() => res
                        .json()
                        .await
                        .map_err(|e| ToolError::Json(crate::redact::reqwest_error(&e)))?,
                    Ok(res) => {
                        return Err(ToolError::Http(format!(
                            "GET {} returned {}",
                            crate::redact::redact_url(&detail_url),
                            res.status()
                        )));
                    }
                    Err(e) => return Err(ToolError::from(e)),
                };
                // Only on the wait path; flag off is byte-identical to today.
                if !Self::execution_wait_enabled()
                    || settle >= 20
                    || Self::result_call_done_present(&detail, playbook_config.result_step.as_deref())
                {
                    break detail;
                }
                settle += 1;
                tokio::time::sleep(Duration::from_millis(250)).await;
            };

            let Some(event) =
                Self::select_result_event(&detail, playbook_config.result_step.as_deref())
            else {
                return Err(ToolError::ExecutionFailed(format!(
                    "child playbook {} completed but no result event found (result_step={:?})",
                    child_execution_id, playbook_config.result_step
                )));
            };
            let event_result = event
                .get("result")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            let payload = Self::extract_child_payload(&event_result);

            tracing::debug!(
                child_execution_id = %child_execution_id,
                result_step = ?playbook_config.result_step,
                "playbook tool resolved child result (#136)"
            );
            // noetl/ai-meta#328 — THE fix. This path replaced the async-start
            // envelope with the child's own payload, and the envelope was the
            // only thing naming the child. Ten prod executions were permanently
            // unrecoverable because of it (#326): their parent's `call.done`
            // named no child, so when the child's own `parent_execution_id`
            // column was lost there was no second copy anywhere in `noetl.*`.
            return Ok(ToolResult::success(payload).with_child_execution_id(child_execution_id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// noetl/ai-meta#559 — with NOETL_EXECUTION_WAIT the awaiting step returns as
    /// soon as the server's `/wait` reports the child terminal: no `poll_interval`
    /// sleep (2 s here) before the first look. And against a server without the
    /// route (no `x-noetl-wait` header) the same call falls back to the poll and
    /// still completes. One test, serially, because both arms set the same
    /// process-wide env var.
    #[tokio::test(flavor = "multi_thread")]
    async fn await_uses_the_wait_long_poll_and_falls_back_without_it() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let detail = serde_json::json!({"events": [
            {"event_type": "call.done", "node_name": "end",
             "result": {"status": "COMPLETED", "context": {"answer": 42}}}
        ]});
        let terminal = serde_json::json!({"execution_id": 99, "status": "COMPLETED", "is_cancelled": false});
        let cfg = |server: &MockServer| {
            let ctx = ExecutionContext::new(1, "parent", server.uri());
            let config = ToolConfig {
                kind: "playbook".into(),
                config: serde_json::json!({
                    "path": "bench/child", "return_result": true, "result_step": "end",
                    "poll_interval": 2, "timeout": 30
                }),
                timeout: None,
                retry: None,
                auth: None,
            };
            (ctx, config)
        };

        // Arm 1: the server serves /wait.
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/api/execute"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"execution_id": "99"})))
            .mount(&server).await;
        Mock::given(method("GET")).and(path("/api/executions/99/wait"))
            .respond_with(ResponseTemplate::new(200).insert_header("x-noetl-wait", "1").set_body_json(terminal.clone()))
            .mount(&server).await;
        Mock::given(method("GET")).and(path("/api/executions/99"))
            .respond_with(ResponseTemplate::new(200).set_body_json(detail.clone()))
            .mount(&server).await;
        std::env::set_var("NOETL_EXECUTION_WAIT", "true");
        let (ctx, config) = cfg(&server);
        let t = std::time::Instant::now();
        let out = PlaybookTool::new().execute(&config, &ctx).await.expect("await completes");
        let took = t.elapsed();
        assert!(took < std::time::Duration::from_millis(1500),
            "the wait path must not sleep poll_interval first (took {took:?})");
        assert_eq!(out.child_execution_id.as_deref(), Some("99"));
        let polled_status = server.received_requests().await.unwrap_or_default().iter()
            .any(|r| r.url.path() == "/api/executions/99/status");
        assert!(!polled_status, "with /wait served, /status is never polled");

        // Arm 2: no /wait route (a flag-off server): fall back to the poll.
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path("/api/execute"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"execution_id": "99"})))
            .mount(&server).await;
        Mock::given(method("GET")).and(path("/api/executions/99/status"))
            .respond_with(ResponseTemplate::new(200).set_body_json(terminal))
            .mount(&server).await;
        Mock::given(method("GET")).and(path("/api/executions/99"))
            .respond_with(ResponseTemplate::new(200).set_body_json(detail))
            .mount(&server).await;
        let (ctx, config) = cfg(&server);
        let t = std::time::Instant::now();
        let out = PlaybookTool::new().execute(&config, &ctx).await.expect("poll fallback completes");
        std::env::remove_var("NOETL_EXECUTION_WAIT");
        assert!(t.elapsed() >= std::time::Duration::from_secs(2), "fallback sleeps poll_interval as before");
        assert_eq!(out.child_execution_id.as_deref(), Some("99"));
    }

    /// noetl/tools#122 — a parked `kind: playbook` step must send the step's
    /// own `timeout` as `await_park.timeout_secs`.
    ///
    /// The worker deserializes the dispatched command into `ToolConfig`.
    /// `timeout` is a named field, so serde lifts it out of the flattened
    /// `config` and `PlaybookConfig.timeout` arrives as `None`. The park
    /// deadline then fell back to 180 s even when the step set `timeout: 60`.
    /// A step that sets no timeout keeps 180 s. A timeout left inside the
    /// playbook config (a `task_sequence` sub-task is built by hand) still
    /// counts. One test, serially, because it toggles `NOETL_PLAYBOOK_AWAIT_PARK`.
    #[tokio::test(flavor = "multi_thread")]
    async fn parked_playbook_honors_the_step_timeout() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn park_timeout(reqs: &[wiremock::Request]) -> u64 {
            let body = reqs
                .iter()
                .find(|r| r.url.path() == "/api/execute")
                .map(|r| serde_json::from_slice::<serde_json::Value>(&r.body).unwrap())
                .expect("execute was called");
            body["await_park"]["timeout_secs"]
                .as_u64()
                .expect("await_park.timeout_secs")
        }

        async fn run(config: ToolConfig) -> u64 {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/execute"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"execution_id": "99", "parked": true}),
                ))
                .mount(&server)
                .await;
            let mut ctx = ExecutionContext::new(1, "save_profile", server.uri());
            ctx.command_id = Some("1:save_profile:2".into());
            let out = PlaybookTool::new()
                .execute(&config, &ctx)
                .await
                .expect("park returns");
            assert_eq!(
                out.data.as_ref().and_then(|d| d.get("status")),
                Some(&serde_json::json!("parked"))
            );
            park_timeout(&server.received_requests().await.unwrap())
        }

        std::env::set_var("NOETL_PLAYBOOK_AWAIT_PARK", "true");

        // The real command shape: `timeout` is lifted onto `ToolConfig` and
        // is absent from the flattened config `PlaybookConfig` is parsed from.
        let lifted: ToolConfig = serde_json::from_value(serde_json::json!({
            "kind": "playbook",
            "path": "muno/playbooks/profile",
            "return_result": true,
            "timeout": 60
        }))
        .unwrap();
        assert_eq!(lifted.timeout, Some(60), "serde lifts timeout onto ToolConfig");
        assert!(
            lifted.config.get("timeout").is_none(),
            "the flattened config must not still carry timeout: {:?}",
            lifted.config
        );
        assert_eq!(
            run(lifted).await,
            60,
            "the park deadline must be the step timeout, not the 180 s default"
        );

        // No timeout on the step and none inside the playbook config → 180.
        let unset: ToolConfig = serde_json::from_value(serde_json::json!({
            "kind": "playbook",
            "path": "muno/playbooks/profile",
            "return_result": true
        }))
        .unwrap();
        assert_eq!(unset.timeout, None);
        assert_eq!(run(unset).await, 180);

        // Tool-list shape: the sequence builds `ToolConfig` by hand, so
        // `timeout` stays inside `config` and `ToolConfig.timeout` is `None`.
        let inline = ToolConfig {
            kind: "playbook".into(),
            config: serde_json::json!({
                "path": "muno/playbooks/profile",
                "return_result": true,
                "timeout": 60
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        assert_eq!(run(inline).await, 60);

        std::env::remove_var("NOETL_PLAYBOOK_AWAIT_PARK");
    }

    /// The blocking (non-parked) wait must honour the step's own `timeout`
    /// too. serde lifts it onto `ToolConfig.timeout`, so reading only
    /// `PlaybookConfig.timeout` fell back to 180 s (`return_result`) or 300 s
    /// (`return_step`). The child never finishes here, so the wait ends at
    /// the step's 1 s deadline. No `command_id` on the context, so parking
    /// is off whatever `NOETL_PLAYBOOK_AWAIT_PARK` another test has set.
    #[tokio::test(flavor = "multi_thread")]
    async fn polling_playbook_honors_the_step_timeout() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        async fn server() -> MockServer {
            let server = MockServer::start().await;
            let running = serde_json::json!({"execution_id": 99, "status": "RUNNING", "is_cancelled": false});
            Mock::given(method("POST"))
                .and(path("/api/execute"))
                .respond_with(ResponseTemplate::new(200).set_body_json(
                    serde_json::json!({"execution_id": "99"}),
                ))
                .mount(&server)
                .await;
            // Every read reports the child still running; `/wait` (if another
            // test turned it on) has no `x-noetl-wait` header, so it falls
            // back to the poll.
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_json(running))
                .mount(&server)
                .await;
            server
        }

        // `return_result`: the real command shape, `timeout` lifted onto
        // `ToolConfig` and absent from the flattened config.
        let lifted: ToolConfig = serde_json::from_value(serde_json::json!({
            "kind": "playbook",
            "path": "muno/playbooks/profile",
            "return_result": true,
            "poll_interval": 1,
            "timeout": 1
        }))
        .unwrap();
        assert_eq!(lifted.timeout, Some(1), "serde lifts timeout onto ToolConfig");
        assert!(lifted.config.get("timeout").is_none());
        let server_a = server().await;
        let ctx = ExecutionContext::new(1, "save_profile", server_a.uri());
        assert!(ctx.command_id.is_none(), "no command_id, so no park");
        let t = std::time::Instant::now();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            PlaybookTool::new().execute(&lifted, &ctx),
        )
        .await
        .expect("the wait must end at the step timeout, not the 180 s default")
        .expect_err("a child that never finishes times out");
        assert!(
            matches!(err, ToolError::Timeout(1)),
            "timeout must be the step's 1 s, got {err:?}"
        );
        assert!(t.elapsed() < std::time::Duration::from_secs(10));

        // Legacy `return_step`: the timeout payload names the step timeout,
        // not the 300 s default.
        let legacy: ToolConfig = serde_json::from_value(serde_json::json!({
            "kind": "playbook",
            "path": "muno/playbooks/profile",
            "return_step": "end",
            "poll_interval": 1,
            "timeout": 1
        }))
        .unwrap();
        assert_eq!(legacy.timeout, Some(1));
        let server_b = server().await;
        let ctx = ExecutionContext::new(1, "save_profile", server_b.uri());
        let out = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            PlaybookTool::new().execute(&legacy, &ctx),
        )
        .await
        .expect("the wait must end at the step timeout, not the 300 s default")
        .expect("legacy timeout returns a status payload");
        let data = out.data.expect("payload");
        assert_eq!(data["status"], serde_json::json!("timeout"));
        assert_eq!(data["timeout_seconds"], serde_json::json!(1));
    }

    /// ⚠ The #328 regression, pinned at the shape that caused it.
    ///
    /// The `return_result` path returns the CHILD'S payload, which does not
    /// name the child. If the spawn id is not carried beside it, the parent's
    /// `call.done` names no child — and when the child's own
    /// `parent_execution_id` was lost (noetl/ai-meta#326) there was then no
    /// second copy anywhere in `noetl.*`. Ten prod executions were permanently
    /// unrecoverable for exactly this reason.
    #[test]
    fn a_result_carrying_the_child_id_does_not_put_it_in_the_payload() {
        let child_payload = serde_json::json!({"hotels": [], "source": "hotelbeds"});
        let r = ToolResult::success(child_payload.clone())
            .with_child_execution_id("354004070719037440");

        assert_eq!(
            r.child_execution_id.as_deref(),
            Some("354004070719037440"),
            "the spawn id must survive the unwrap"
        );
        assert_eq!(
            r.data.as_ref(),
            Some(&child_payload),
            "⚠ and it must NOT be smuggled into `data` — the child's result is a \
             contract its consumer parses, and widening it to close an \
             observability gap makes every return_result caller's shape depend \
             on this field"
        );
    }

    /// ⚠⚠ The tests above are pure-function tests and are **structurally unable**
    /// to see whether the `return_result` path actually calls the builder — that
    /// needs a live child execution. Removing `.with_child_execution_id(...)`
    /// from that path leaves every one of them green, which is precisely the
    /// noetl/ai-meta#389 shape (a metric registered on the wrong registry, with
    /// a full suite of pure tests that could not see the wiring).
    ///
    /// So this reads the source instead: every success return in this tool must
    /// carry the spawn id, because every one of them follows a child start.
    #[test]
    fn every_success_return_in_this_tool_carries_the_spawn_id() {
        let src = include_str!("playbook.rs");
        // Cut the test module off first, or this guard matches its own fixtures.
        let body = src.split("#[cfg(test)]").next().unwrap();
        let needle = format!("ToolResult{}success(", "::");
        let mut checked = 0;
        let mut bare = Vec::new();
        for (i, _) in body.match_indices(&needle) {
            checked += 1;
            // The builder may sit on the next line, so look at a window rather
            // than the same line.
            // ⚠ 1600, not 400: the first version cut at 400 and reported a
            // FALSE POSITIVE on a return whose builder sat past a `json!` macro
            // and a comment block. An under-reaching window makes a compliant
            // site look like an offender, which is the noisy-check failure that
            // teaches people to skim past the one finding that is real.
            let window: String = body[i..].chars().take(1600).collect();
            let call_end = window.find(';').unwrap_or(window.len());
            if !window[..call_end].contains("with_child_execution_id") {
                let line = body[..i].matches('\n').count() + 1;
                bare.push(line);
            }
        }
        assert!(
            checked >= 3,
            "only {checked} success returns found — the extraction broke and a \
             guard measuring nothing passes"
        );
        assert!(
            bare.is_empty(),
            "success returns at lines {bare:?} do not carry the spawn id. Every \
             return from this tool follows a child start, so a bare one means the \
             parent's `call.done` will name no child — noetl/ai-meta#328, which \
             left ten prod executions permanently unrecoverable."
        );
    }

    /// Positive control for the assertion above: a result with no spawn is
    /// `None`, so the `Some(...)` in that test is about the builder and not
    /// about some default that is always set.
    #[test]
    fn a_tool_that_spawns_nothing_carries_no_child_id() {
        let r = ToolResult::success(serde_json::json!({"ok": true}));
        assert_eq!(r.child_execution_id, None);
    }

    /// The field must not appear on the wire when unset, so every existing
    /// tool's serialised result stays byte-identical.
    #[test]
    fn the_field_is_absent_from_the_wire_when_unset() {
        let r = ToolResult::success(serde_json::json!({"ok": true}));
        let j = serde_json::to_string(&r).unwrap();
        assert!(
            !j.contains("child_execution_id"),
            "an unset field must not widen every other tool's payload: {j}"
        );
        let r2 = r.with_child_execution_id("42");
        assert!(serde_json::to_string(&r2)
            .unwrap()
            .contains("child_execution_id"));
    }

    // --- Terminal-status helper ---

    #[test]
    fn test_playbook_tool_terminates_on_completed_status() {
        let payload = serde_json::json!({
            "execution_id": 1,
            "status": "COMPLETED",
            "is_cancelled": false
        });
        assert!(
            PlaybookTool::is_terminal_status(&payload),
            "COMPLETED should be terminal"
        );
    }

    #[test]
    fn test_playbook_tool_terminates_on_failed_status() {
        let payload = serde_json::json!({
            "execution_id": 2,
            "status": "FAILED",
            "is_cancelled": false
        });
        assert!(
            PlaybookTool::is_terminal_status(&payload),
            "FAILED should be terminal"
        );
    }

    #[test]
    fn test_playbook_tool_terminates_on_cancelled_status() {
        let payload = serde_json::json!({
            "execution_id": 3,
            "status": "CANCELLED",
            "is_cancelled": true
        });
        assert!(
            PlaybookTool::is_terminal_status(&payload),
            "CANCELLED should be terminal"
        );
    }

    #[test]
    fn test_playbook_tool_terminates_on_is_cancelled_flag() {
        // status field still reads RUNNING but is_cancelled has already flipped —
        // the polling loop must honour this secondary signal.
        let payload = serde_json::json!({
            "execution_id": 4,
            "status": "RUNNING",
            "is_cancelled": true
        });
        assert!(
            PlaybookTool::is_terminal_status(&payload),
            "is_cancelled=true should be terminal even when status=RUNNING"
        );
    }

    #[test]
    fn test_playbook_tool_keeps_polling_on_running_status() {
        let payload = serde_json::json!({
            "execution_id": 5,
            "status": "RUNNING",
            "is_cancelled": false
        });
        assert!(
            !PlaybookTool::is_terminal_status(&payload),
            "RUNNING should NOT be terminal"
        );
    }

    #[test]
    fn test_playbook_tool_keeps_polling_when_status_missing() {
        // A payload with no status key (e.g. unexpected server shape) must not
        // trigger a spurious terminal exit — keep polling.
        let payload = serde_json::json!({
            "execution_id": 6
        });
        assert!(
            !PlaybookTool::is_terminal_status(&payload),
            "missing status key should NOT be terminal"
        );
    }

    // --- noetl/ai-meta#136 — child input payload precedence ---

    #[test]
    fn build_payload_empty_args_does_not_shadow_payload() {
        // The worker injects an empty `args: {}` for a step that declares
        // `payload:`.  That empty args must NOT win — otherwise the child
        // runs its default workload (the bug that made the planner's
        // `search_text` step run `tools/list`).
        let cfg = PlaybookConfig {
            path: Some("automation/agents/mcp/google-places".to_string()),
            catalog_id: None,
            version: None,
            payload: Some(serde_json::json!({"method": "tools/call", "tool": "search_text"})),
            args: Some(serde_json::json!({})),
            parent_execution_id: None,
            return_step: None,
            return_result: Some(true),
            result_step: None,
            timeout: None,
            poll_interval: None,
            remote: None,
            digest: None,
        };
        let p = PlaybookTool::build_payload(&cfg);
        assert_eq!(p["method"], "tools/call");
        assert_eq!(p["tool"], "search_text");
    }

    #[test]
    fn build_payload_null_args_does_not_shadow_payload() {
        let cfg = PlaybookConfig {
            path: None,
            catalog_id: None,
            version: None,
            payload: Some(serde_json::json!({"method": "tools/call"})),
            args: Some(serde_json::Value::Null),
            parent_execution_id: None,
            return_step: None,
            return_result: None,
            result_step: None,
            timeout: None,
            poll_interval: None,
            remote: None,
            digest: None,
        };
        assert_eq!(PlaybookTool::build_payload(&cfg)["method"], "tools/call");
    }

    #[test]
    fn build_payload_nonempty_args_wins_python_parity() {
        // A genuinely-supplied `args` still wins over `payload` (python
        // parity preserved).
        let cfg = PlaybookConfig {
            path: None,
            catalog_id: None,
            version: None,
            payload: Some(serde_json::json!({"from": "payload"})),
            args: Some(serde_json::json!({"from": "args"})),
            parent_execution_id: None,
            return_step: None,
            return_result: None,
            result_step: None,
            timeout: None,
            poll_interval: None,
            remote: None,
            digest: None,
        };
        assert_eq!(PlaybookTool::build_payload(&cfg)["from"], "args");
    }

    // --- noetl/ai-meta#136 — blocking-with-result mode ---

    #[test]
    fn config_round_trips_return_result_and_result_step() {
        let cfg: PlaybookConfig = serde_json::from_value(serde_json::json!({
            "path": "automation/agents/mcp/google-places",
            "return_result": true,
            "result_step": "google_places_dispatch",
        }))
        .unwrap();
        assert_eq!(cfg.return_result, Some(true));
        assert_eq!(cfg.result_step.as_deref(), Some("google_places_dispatch"));
    }

    #[test]
    fn config_reads_remote_and_digest() {
        let cfg: PlaybookConfig = serde_json::from_value(serde_json::json!({
            "path": "noetl://ni-b/xc/target",
            "remote": "delegate",
            "digest": "sha256:ab",
            "return_result": true,
        }))
        .unwrap();
        assert_eq!(cfg.remote.as_deref(), Some("delegate"));
        assert_eq!(cfg.digest.as_deref(), Some("sha256:ab"));
        let plain: PlaybookConfig =
            serde_json::from_value(serde_json::json!({"path": "a/b"})).unwrap();
        assert_eq!((plain.remote, plain.digest), (None, None));
    }

    fn start(remote: Option<serde_json::Value>) -> ExecuteResponse {
        let mut v = serde_json::json!({"execution_id": "77", "status": "started"});
        if let Some(r) = remote {
            v["remote"] = r;
        }
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn a_delegated_call_is_polled_at_its_detail_path() {
        let s = start(Some(serde_json::json!({
            "mode": "delegate",
            "instance_id": "ni-b",
            "remote_execution_id": "99",
            "path": "xc/target",
            "version": 1,
            "digest": "sha256:ab",
            "detail_path": "/api/catalog/remote/calls/77"
        })));
        assert_eq!(
            PlaybookTool::detail_url("http://srv:8082/", "77", &s),
            "http://srv:8082/api/catalog/remote/calls/77"
        );
        assert_eq!(
            PlaybookTool::detail_url("http://srv:8082", "77", &start(None)),
            "http://srv:8082/api/executions/77"
        );
    }

    #[test]
    fn a_detail_path_can_never_leave_the_server() {
        for bad in [
            "http://evil/api/x",
            "//evil/api/x",
            "/api/../../x",
            "api/catalog/remote/calls/1",
            "/health",
        ] {
            let s = start(Some(serde_json::json!({ "detail_path": bad })));
            assert_eq!(
                PlaybookTool::detail_url("http://srv", "77", &s),
                "http://srv/api/executions/77",
                "{bad}"
            );
        }
    }

    #[test]
    fn config_defaults_keep_async_semantics() {
        // No return_step + no return_result → the async path is taken
        // (return_result defaults to None, not Some(true)).
        let cfg: PlaybookConfig = serde_json::from_value(serde_json::json!({
            "path": "automation/agents/mcp/firestore",
        }))
        .unwrap();
        assert!(cfg.return_step.is_none());
        assert_ne!(cfg.return_result, Some(true));
    }

    #[test]
    fn terminal_status_str_reads_status_and_cancel_flag() {
        assert_eq!(
            PlaybookTool::terminal_status_str(&serde_json::json!({"status": "completed"})),
            "COMPLETED"
        );
        assert_eq!(
            PlaybookTool::terminal_status_str(&serde_json::json!({"status": "FAILED"})),
            "FAILED"
        );
        // status absent but is_cancelled flipped → CANCELLED
        assert_eq!(
            PlaybookTool::terminal_status_str(&serde_json::json!({"is_cancelled": true})),
            "CANCELLED"
        );
    }

    /// Full nested shape exactly as `/api/executions/{id}` reports a
    /// `call.done` event's `result` field: the call.done payload wrapper
    /// (`{command_id, call_index, result}`) around the
    /// build_call_done_result wrapper (`{status, context}`) around the
    /// serialised `ToolResult` (`{status, data: PAYLOAD}`).  The extracted
    /// value must be PAYLOAD — what a sibling step reads as `{{ step }}`.
    #[test]
    fn extract_child_payload_unwraps_full_call_done_nesting() {
        let event_result = serde_json::json!({
            "command_id": "123",
            "call_index": 0,
            "result": {
                "status": "COMPLETED",
                "context": {
                    "status": "success",
                    "data": {
                        "status": "ok",
                        "data": { "items": [ {"id": "ChIJ-real-place"} ] },
                        "summary": "1 Google place(s)"
                    }
                }
            }
        });
        let payload = PlaybookTool::extract_child_payload(&event_result);
        // PAYLOAD is the google-places python `result` dict.
        assert_eq!(payload["status"], "ok");
        assert_eq!(payload["data"]["items"][0]["id"], "ChIJ-real-place");
    }

    /// Exact shape captured from a live kind `/api/executions/{id}`
    /// `call.done` event (google-places `tools/list`).  The real wrapping
    /// is one layer deeper than the minimal case: an outer `context`
    /// envelope around `{call_index, command_id, result}`, then the inner
    /// build_call_done_result `{status, context: {status, data}}`.  The
    /// iterative descent must still land on the python `data` payload.
    #[test]
    fn extract_child_payload_matches_live_kind_call_done_shape() {
        let event_result = serde_json::json!({
            "status": "COMPLETED",
            "context": {
                "call_index": 0,
                "command_id": "328447056660140032:google_places_dispatch:328447057243148289",
                "result": {
                    "status": "success",
                    "context": {
                        "status": "success",
                        "data": {
                            "status": "ok",
                            "data": { "items": [ {"id": "ChIJ-paris"} ], "calls_made": 1 },
                            "summary": "1 Google place(s)"
                        }
                    }
                }
            }
        });
        let payload = PlaybookTool::extract_child_payload(&event_result);
        // The extracted value is the google-places python `result` dict.
        assert_eq!(payload["status"], "ok");
        assert_eq!(payload["data"]["items"][0]["id"], "ChIJ-paris");
        assert_eq!(payload["data"]["calls_made"], 1);
    }

    #[test]
    fn extract_child_payload_unwraps_result_obj_only_shape() {
        // Some readers see result_obj directly (no command_id wrapper).
        let event_result = serde_json::json!({
            "status": "success",
            "context": { "status": "success", "data": { "ok": true, "items": [] } }
        });
        let payload = PlaybookTool::extract_child_payload(&event_result);
        assert_eq!(payload["ok"], true);
        assert!(payload["items"].is_array());
    }

    #[test]
    fn extract_child_payload_handles_already_flat_payload() {
        let event_result = serde_json::json!({ "data": { "x": 1 } });
        let payload = PlaybookTool::extract_child_payload(&event_result);
        assert_eq!(payload["x"], 1);
    }

    fn detail_with_events(events: serde_json::Value) -> serde_json::Value {
        serde_json::json!({ "execution_id": 42, "status": "COMPLETED", "events": events })
    }

    #[test]
    fn select_result_event_prefers_named_result_step() {
        let detail = detail_with_events(serde_json::json!([
            {"event_type": "call.done", "node_name": "google_places_dispatch",
             "result": {"status": "success", "context": {"status": "success", "data": {"hit": "places"}}}},
            {"event_type": "call.done", "node_name": "end",
             "result": {"status": "success", "context": {"status": "success", "data": {}}}},
            {"event_type": "playbook.completed", "node_name": "playbook",
             "result": {"status": "COMPLETED"}}
        ]));
        let ev =
            PlaybookTool::select_result_event(&detail, Some("google_places_dispatch")).unwrap();
        let payload = PlaybookTool::extract_child_payload(ev.get("result").unwrap());
        assert_eq!(payload["hit"], "places");
    }

    #[test]
    fn select_result_event_skips_terminal_when_no_step_named() {
        // No result_step → latest non-`playbook` call.done.  The terminal
        // playbook.completed event (just `{status: COMPLETED}`) is skipped.
        let detail = detail_with_events(serde_json::json!([
            {"event_type": "call.done", "node_name": "duffel_dispatch",
             "result": {"status": "success", "context": {"status": "success", "data": {"offers": [1, 2]}}}},
            {"event_type": "playbook.completed", "node_name": "playbook",
             "result": {"status": "COMPLETED"}}
        ]));
        let ev = PlaybookTool::select_result_event(&detail, None).unwrap();
        let payload = PlaybookTool::extract_child_payload(ev.get("result").unwrap());
        assert_eq!(payload["offers"], serde_json::json!([1, 2]));
    }

    #[test]
    fn select_result_event_none_when_no_call_done() {
        let detail = detail_with_events(serde_json::json!([
            {"event_type": "playbook.initialized", "node_name": "playbook", "result": null}
        ]));
        assert!(PlaybookTool::select_result_event(&detail, None).is_none());
    }

    #[test]
    fn await_child_result_enabled_default_on_and_kill_switch() {
        // Default (var unset) is ON.  We can't safely mutate process env
        // in parallel tests, so just assert the default branch holds when
        // the var is absent in this test process.
        if std::env::var("NOETL_PLAYBOOK_AWAIT_CHILD_RESULT").is_err() {
            assert!(PlaybookTool::await_child_result_enabled());
        }
    }

    #[test]
    fn test_playbook_tool_keeps_polling_on_started_status() {
        // STARTED is an intermediate state emitted during command dispatch —
        // not a terminal state.
        let payload = serde_json::json!({
            "execution_id": 7,
            "status": "STARTED",
            "is_cancelled": false
        });
        assert!(
            !PlaybookTool::is_terminal_status(&payload),
            "STARTED should NOT be terminal"
        );
    }
}
