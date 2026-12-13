//! Shell command execution tool.
//!
//! The child does not inherit the worker environment verbatim: it is filtered
//! by [`crate::subprocess_env`] (worker secrets such as
//! `NOETL_INTERNAL_API_TOKEN*` / `NATS_*` are stripped; see
//! `docs/subprocess-environment.md`), and the step `env:` is applied last.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::timeout;

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

/// Legacy CLI-dialect `cmds:` value — a single command string or a
/// list of commands, each run as its own process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ShellCmds {
    /// `cmds: "echo hi"` — same as `command:`.
    One(String),
    /// `cmds: ["a", "b"]` — run in order, stop at the first failure.
    Many(Vec<String>),
}

/// Shell tool configuration.
///
/// Exactly one of `command` (canonical) or `cmds` (deprecated CLI
/// dialect, product-fix plan #11) must be set; see [`ShellConfig::commands`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShellConfig {
    /// Command to execute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,

    /// Deprecated: CLI-dialect command(s).  Accepted only when
    /// `command` is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmds: Option<ShellCmds>,

    /// Shell to use (default: "bash").
    #[serde(default = "default_shell")]
    pub shell: String,

    /// Working directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,

    /// Environment variables.
    ///
    /// Values are coerced to strings. A template renders with the value's
    /// own type, so `{{ workload.replicas }}` arrives as a number and an
    /// explicit null arrives as null; an env var is a string at the
    /// process boundary either way (noetl/tools#130). Null becomes `""`
    /// so a playbook guard that checks the variable can still run.
    /// Objects and arrays are rejected: an env var has no container-shaped
    /// value, and stringifying one would hide the mistake.
    #[serde(default, deserialize_with = "deserialize_env")]
    pub env: HashMap<String, String>,

    /// Timeout in seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,

    /// Whether to capture output (default: true).
    #[serde(default = "default_capture")]
    pub capture: bool,
}

/// Default shell — `sh` because it's POSIX-guaranteed on every
/// Unix-like OS the worker might run on (including minimal Alpine
/// images where `bash` is not installed).  Playbooks that need
/// bash-specific features set `shell: bash` explicitly AND must
/// ensure their runtime image carries `/bin/bash`.
///
/// Pre-fix this defaulted to `"bash"` which broke shell-tool
/// dispatch in any Alpine-based worker image with:
///
/// ```text
/// Process error: Failed to spawn process: No such file or directory (os error 2)
/// ```
///
/// Surfaced by the noetl-worker (Rust) kind validation pass on
/// 2026-05-31; tracked on [noetl/tools#3].
fn default_shell() -> String {
    "sh".to_string()
}

fn default_capture() -> bool {
    true
}

/// Coerce env values to strings. See [`ShellConfig::env`].
fn deserialize_env<'de, D>(deserializer: D) -> Result<HashMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error as _;
    let raw = HashMap::<String, serde_json::Value>::deserialize(deserializer)?;
    let mut env = HashMap::with_capacity(raw.len());
    for (key, value) in raw {
        let text = match value {
            serde_json::Value::Null => String::new(),
            serde_json::Value::String(s) => s,
            serde_json::Value::Number(n) => n.to_string(),
            serde_json::Value::Bool(b) => b.to_string(),
            other => {
                return Err(D::Error::custom(format!(
                    "env.{key} must be a string, number, bool, or null; got {other}"
                )));
            }
        };
        env.insert(key, text);
    }
    Ok(env)
}

impl ShellConfig {
    /// Resolve the configured command(s) into the ordered list of
    /// commands to run, one process each.
    ///
    /// * `command` alone → that single command.
    /// * `cmds` string alone → that single command (deprecated).
    /// * `cmds` list alone → each entry in order (deprecated).
    /// * both, or neither → configuration error.
    pub fn commands(&self) -> Result<Vec<String>, ToolError> {
        match (&self.command, &self.cmds) {
            (Some(_), Some(_)) => Err(ToolError::Configuration(
                "Invalid shell config: set either `command` or the legacy `cmds`, not both"
                    .to_string(),
            )),
            (None, None) => Err(ToolError::Configuration(
                "Invalid shell config: missing `command` (the command to run)".to_string(),
            )),
            (Some(command), None) => Ok(vec![command.clone()]),
            (None, Some(cmds)) => {
                tracing::warn!(
                    "shell tool: `cmds` is deprecated (CLI dialect); use `command` instead \
                     (product-fix plan #11)"
                );
                match cmds {
                    ShellCmds::One(command) => Ok(vec![command.clone()]),
                    ShellCmds::Many(list) if list.is_empty() => Err(ToolError::Configuration(
                        "Invalid shell config: `cmds` list is empty".to_string(),
                    )),
                    ShellCmds::Many(list) => Ok(list.clone()),
                }
            }
        }
    }
}

/// Shell command execution tool.
pub struct ShellTool {
    template_engine: TemplateEngine,
}

impl ShellTool {
    /// Create a new shell tool.
    pub fn new() -> Self {
        Self {
            template_engine: TemplateEngine::new(),
        }
    }

    /// Execute a shell command directly.
    pub async fn execute_command(
        &self,
        command: &str,
        shell: &str,
        cwd: Option<&str>,
        env: &HashMap<String, String>,
        timeout_duration: Option<Duration>,
        capture: bool,
    ) -> Result<ToolResult, ToolError> {
        let start = std::time::Instant::now();

        // Build the command
        let mut cmd = Command::new(shell);
        cmd.arg("-c").arg(command);

        // Set working directory
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }

        // Inherited environment: filtered (noetl/noetl#84 F6).  env_clear()
        // must precede every other .env() call or it would wipe them.
        cmd.env_clear();
        cmd.envs(crate::subprocess_env::filtered_process_env());

        // Step-level `env:` LAST: explicit playbook intent, may set any name
        // (including ones the filter denies for implicit inheritance).
        for (k, v) in env {
            cmd.env(k, v);
        }

        // Configure output capture
        if capture {
            cmd.stdout(std::process::Stdio::piped());
            cmd.stderr(std::process::Stdio::piped());
        }

        // Spawn the process
        let mut child = cmd
            .spawn()
            .map_err(|e| ToolError::Process(format!("Failed to spawn process: {}", e)))?;

        // Handle output capture
        let (stdout_result, stderr_result) = if capture {
            let stdout = child.stdout.take();
            let stderr = child.stderr.take();

            // Read stdout and stderr concurrently
            let stdout_handle = tokio::spawn(async move {
                let mut output = String::new();
                if let Some(stdout) = stdout {
                    let mut reader = BufReader::new(stdout).lines();
                    while let Ok(Some(line)) = reader.next_line().await {
                        output.push_str(&line);
                        output.push('\n');
                    }
                }
                output
            });

            let stderr_handle = tokio::spawn(async move {
                let mut output = String::new();
                if let Some(stderr) = stderr {
                    let mut reader = BufReader::new(stderr).lines();
                    while let Ok(Some(line)) = reader.next_line().await {
                        output.push_str(&line);
                        output.push('\n');
                    }
                }
                output
            });

            (stdout_handle, stderr_handle)
        } else {
            (
                tokio::spawn(async { String::new() }),
                tokio::spawn(async { String::new() }),
            )
        };

        // Wait for completion with optional timeout
        let wait_result = if let Some(duration) = timeout_duration {
            match timeout(duration, child.wait()).await {
                Ok(result) => result,
                Err(_) => {
                    // Kill the process on timeout
                    let _ = child.kill().await;
                    let duration_ms = start.elapsed().as_millis() as u64;
                    return Ok(ToolResult::timeout(duration.as_secs()).with_duration(duration_ms));
                }
            }
        } else {
            child.wait().await
        };

        let status = wait_result
            .map_err(|e| ToolError::Process(format!("Failed to wait for process: {}", e)))?;

        let exit_code = status.code().unwrap_or(-1);
        let stdout = stdout_result.await.unwrap_or_default();
        let stderr = stderr_result.await.unwrap_or_default();

        let duration_ms = start.elapsed().as_millis() as u64;

        Ok(ToolResult::from_shell(exit_code, stdout, stderr).with_duration(duration_ms))
    }

    /// Execute commands in order, one process each, with the same shell,
    /// cwd, env and capture settings.  Stops at the first command that
    /// does not succeed and returns its result; otherwise returns the
    /// last command's result (matching the CLI's local behaviour).  The
    /// timeout, if any, is a budget for the whole sequence.
    pub async fn execute_commands(
        &self,
        commands: &[String],
        shell: &str,
        cwd: Option<&str>,
        env: &HashMap<String, String>,
        timeout_duration: Option<Duration>,
        capture: bool,
    ) -> Result<ToolResult, ToolError> {
        let start = std::time::Instant::now();
        let total = commands.len();
        let mut last: Option<ToolResult> = None;

        for (index, command) in commands.iter().enumerate() {
            let remaining = match timeout_duration {
                Some(budget) => match budget.checked_sub(start.elapsed()) {
                    Some(left) if !left.is_zero() => Some(left),
                    _ => {
                        let duration_ms = start.elapsed().as_millis() as u64;
                        return Ok(ToolResult::timeout(budget.as_secs()).with_duration(duration_ms));
                    }
                },
                None => None,
            };

            tracing::debug!(
                // Length only: the rendered command may embed secrets (F5).
                command_len = command.len(),
                index,
                total,
                shell = %shell,
                cwd = ?cwd,
                timeout = ?remaining,
                "Executing shell command"
            );

            let result = self
                .execute_command(command, shell, cwd, env, remaining, capture)
                .await?;

            // execute_command reports the limit it was handed, which is the
            // shrinking remainder; report the configured budget instead.
            if result.status.is_timeout() {
                if let Some(budget) = timeout_duration {
                    let duration_ms = start.elapsed().as_millis() as u64;
                    return Ok(ToolResult::timeout(budget.as_secs()).with_duration(duration_ms));
                }
            }

            if !result.is_success() {
                if total > 1 {
                    tracing::debug!(index, total, "shell command failed; stopping sequence");
                }
                let duration_ms = start.elapsed().as_millis() as u64;
                return Ok(result.with_duration(duration_ms));
            }
            last = Some(result);
        }

        let duration_ms = start.elapsed().as_millis() as u64;
        last.map(|r| r.with_duration(duration_ms)).ok_or_else(|| {
            ToolError::Configuration("Invalid shell config: no command to run".to_string())
        })
    }

    /// Parse shell config from tool config.
    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ShellConfig, ToolError> {
        // First render templates in the config
        let template_ctx = ctx.to_template_context();
        let rendered_config = self
            .template_engine
            .render_value(&config.config, &template_ctx)?;

        // Parse the config
        let mut shell_config: ShellConfig = serde_json::from_value(rendered_config)
            .map_err(|e| ToolError::Configuration(format!("Invalid shell config: {}", e)))?;

        // Override timeout if set at tool config level
        if let Some(timeout_secs) = config.timeout {
            shell_config.timeout_seconds = Some(timeout_secs);
        }

        Ok(shell_config)
    }
}

impl Default for ShellTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for ShellTool {
    fn name(&self) -> &'static str {
        "shell"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let shell_config = self.parse_config(config, ctx)?;
        let commands = shell_config.commands()?;

        let timeout_duration = shell_config.timeout_seconds.map(Duration::from_secs);

        self.execute_commands(
            &commands,
            &shell_config.shell,
            shell_config.cwd.as_deref(),
            &shell_config.env,
            timeout_duration,
            shell_config.capture,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result::ToolStatus;

    #[tokio::test]
    async fn test_shell_echo() {
        let tool = ShellTool::new();
        let result = tool
            .execute_command(
                "echo 'hello world'",
                "bash",
                None,
                &HashMap::new(),
                None,
                true,
            )
            .await
            .unwrap();

        assert!(result.is_success());
        assert_eq!(result.exit_code, Some(0));
        assert!(result.stdout.as_ref().unwrap().contains("hello world"));
    }

    /// Default shell is `sh` (POSIX-guaranteed) — locks in the
    /// portability invariant for Alpine-based worker images.
    /// Pre-fix the default was `bash` which broke shell dispatch
    /// in any image without `/bin/bash`.  See noetl/tools#3.
    #[test]
    fn default_shell_is_sh() {
        assert_eq!(default_shell(), "sh");
    }

    /// Shell substitutions (`$(...)`) work through the `sh -c`
    /// wrapper — the kind-validation regression test.  Pre-fix
    /// this failed because the default shell `bash` wasn't
    /// available in the Alpine worker image; new default `sh`
    /// is always present and supports `$(...)` per POSIX.
    #[tokio::test]
    async fn test_shell_substitution_with_default_sh() {
        let tool = ShellTool::new();
        let result = tool
            .execute_command(
                "echo \"hello from $(uname -s)\"",
                "sh",
                None,
                &HashMap::new(),
                None,
                true,
            )
            .await
            .unwrap();

        assert!(result.is_success(), "got: {:?}", result);
        let stdout = result.stdout.as_ref().unwrap();
        assert!(
            stdout.starts_with("hello from "),
            "substitution must execute; stdout={:?}",
            stdout,
        );
        // The substitution must actually have run — otherwise the
        // literal `$(uname -s)` would still be in the output.
        assert!(
            !stdout.contains("$(uname -s)"),
            "substitution didn't fire; shell tool isn't passing -c correctly; stdout={:?}",
            stdout,
        );
    }

    #[tokio::test]
    async fn test_shell_exit_code() {
        let tool = ShellTool::new();
        let result = tool
            .execute_command("exit 42", "bash", None, &HashMap::new(), None, true)
            .await
            .unwrap();

        assert!(!result.is_success());
        assert_eq!(result.exit_code, Some(42));
    }

    #[tokio::test]
    async fn test_shell_stderr() {
        let tool = ShellTool::new();
        let result = tool
            .execute_command(
                "echo 'error' >&2",
                "bash",
                None,
                &HashMap::new(),
                None,
                true,
            )
            .await
            .unwrap();

        assert!(result.is_success());
        assert!(result.stderr.as_ref().unwrap().contains("error"));
    }

    #[tokio::test]
    async fn test_shell_env() {
        let tool = ShellTool::new();
        let mut env = HashMap::new();
        env.insert("MY_VAR".to_string(), "my_value".to_string());

        let result = tool
            .execute_command("echo $MY_VAR", "bash", None, &env, None, true)
            .await
            .unwrap();

        assert!(result.is_success());
        assert!(result.stdout.as_ref().unwrap().contains("my_value"));
    }

    /// noetl/noetl#84 F6: worker secrets in the parent env do not reach the
    /// shell child, ordinary vars still do, and step `env:` (applied last)
    /// may set even a hard-denied name explicitly.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_shell_does_not_inherit_worker_secrets() {
        if !crate::subprocess_env::ambient_mode_is_default() {
            return;
        }
        let tok = "NOETL_INTERNAL_API_TOKEN_F6_SHELL_TEST";
        let nats = "NATS_PASSWORD_F6_SHELL_TEST";
        let plain = "F6_SHELL_PLAIN_TEST";
        let explicit = "NATS_F6_SHELL_EXPLICIT_TEST";
        let mut step_env = HashMap::new();
        step_env.insert(explicit.to_string(), "from-step".to_string());
        step_env.insert(plain.to_string(), "step-overrides".to_string());
        let command = format!(
            "printf '%s|%s|%s|%s' \"${{{tok}:-unset}}\" \"${{{nats}:-unset}}\" \
             \"${{{plain}:-unset}}\" \"${{{explicit}:-unset}}\""
        );

        let result = {
            let _guard = crate::subprocess_env::TEST_ENV_LOCK.lock().await;
            std::env::set_var(tok, "secret-token");
            std::env::set_var(nats, "secret-pass");
            std::env::set_var(explicit, "from-parent");
            std::env::set_var(plain, "from-parent");
            let r = ShellTool::new()
                .execute_command(&command, "sh", None, &HashMap::new(), None, true)
                .await;
            let r2 = ShellTool::new()
                .execute_command(&command, "sh", None, &step_env, None, true)
                .await;
            for v in [tok, nats, explicit, plain] {
                std::env::remove_var(v);
            }
            (r.unwrap(), r2.unwrap())
        };
        assert_eq!(
            result.0.stdout.as_deref(),
            Some("unset|unset|from-parent|unset\n")
        );
        assert_eq!(
            result.1.stdout.as_deref(),
            Some("unset|unset|step-overrides|from-step\n")
        );
    }

    #[tokio::test]
    async fn test_shell_timeout() {
        let tool = ShellTool::new();
        let result = tool
            .execute_command(
                "sleep 10",
                "bash",
                None,
                &HashMap::new(),
                Some(Duration::from_millis(100)),
                true,
            )
            .await
            .unwrap();

        assert_eq!(result.status, ToolStatus::Timeout);
    }

    /// Through `Tool::execute`, a timeout reports the CONFIGURED limit, not
    /// the remainder left after setup (which would truncate 1s to "0").
    #[tokio::test]
    async fn test_shell_timeout_reports_configured_limit() {
        let tool = ShellTool::new();
        let config = ToolConfig {
            kind: "shell".to_string(),
            config: serde_json::json!({ "command": "sleep 10" }),
            timeout: Some(1),
            retry: None,
            auth: None,
        };
        let result = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap();
        assert_eq!(result.status, ToolStatus::Timeout);
        assert_eq!(
            result.error.as_deref(),
            Some("Execution timed out after 1 seconds")
        );
    }

    #[tokio::test]
    async fn test_shell_tool_interface() {
        let tool = ShellTool::new();
        assert_eq!(tool.name(), "shell");

        let config = ToolConfig {
            kind: "shell".to_string(),
            config: serde_json::json!({
                "command": "echo 'test'"
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        let ctx = ExecutionContext::default();
        let result = tool.execute(&config, &ctx).await.unwrap();
        assert!(result.is_success());
    }

    #[tokio::test]
    async fn test_shell_template_rendering() {
        let tool = ShellTool::new();
        let config = ToolConfig {
            kind: "shell".to_string(),
            config: serde_json::json!({
                "command": "echo '{{ message }}'"
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        let mut ctx = ExecutionContext::default();
        ctx.set_variable("message", serde_json::json!("rendered"));

        let result = tool.execute(&config, &ctx).await.unwrap();
        assert!(result.is_success());
        assert!(result.stdout.as_ref().unwrap().contains("rendered"));
    }

    fn shell_tool_config(config: serde_json::Value) -> ToolConfig {
        ToolConfig {
            kind: "shell".to_string(),
            config,
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    /// Legacy `cmds:` as a string behaves like `command:` (product-fix plan #11).
    #[tokio::test]
    async fn test_shell_legacy_cmds_string() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({ "cmds": "echo legacy" }));
        let result = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap();
        assert!(result.is_success(), "got: {:?}", result);
        assert_eq!(result.stdout.as_deref(), Some("legacy\n"));
    }

    /// Legacy `cmds:` as a list runs each entry as its own process, in
    /// order, and returns the LAST command's stdout.
    #[tokio::test]
    async fn test_shell_legacy_cmds_list_runs_in_order_returns_last() {
        let dir = std::env::temp_dir().join(format!(
            "noetl-shell-cmds-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "cmds": [
                "echo first > order.txt",
                // separate process: a shell variable set here must not leak
                "LEAK=1; echo second >> order.txt",
                "echo \"leak=[$LEAK]\"; cat order.txt"
            ],
            "cwd": dir.to_string_lossy(),
        }));
        let result = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(result.is_success(), "got: {:?}", result);
        assert_eq!(result.exit_code, Some(0));
        assert_eq!(result.stdout.as_deref(), Some("leak=[]\nfirst\nsecond\n"));
    }

    /// A list stops at the first non-zero exit; that is the step's result.
    #[tokio::test]
    async fn test_shell_legacy_cmds_list_stops_on_first_failure() {
        let dir = std::env::temp_dir().join(format!(
            "noetl-shell-cmds-stop-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "cmds": ["echo one", "echo boom >&2; exit 3", "touch never.marker"],
            "cwd": dir.to_string_lossy(),
        }));
        let result = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap();
        let ran_third = dir.join("never.marker").exists();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!result.is_success());
        assert_eq!(result.exit_code, Some(3));
        assert!(result.stderr.as_deref().unwrap().contains("boom"));
        assert!(!ran_third, "third command ran after a failure");
    }

    #[tokio::test]
    async fn test_shell_command_and_cmds_both_present_errors() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "command": "echo a",
            "cmds": ["echo b"]
        }));
        let err = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap_err();
        match err {
            ToolError::Configuration(msg) => assert!(msg.contains("not both"), "{msg}"),
            other => panic!("expected configuration error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_shell_missing_command_errors_clearly() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({ "shell": "sh" }));
        let err = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .unwrap_err();
        match err {
            ToolError::Configuration(msg) => assert!(msg.contains("missing `command`"), "{msg}"),
            other => panic!("expected configuration error, got {other:?}"),
        }
    }

    #[test]
    fn test_shell_empty_cmds_list_errors() {
        let cfg: ShellConfig = serde_json::from_value(serde_json::json!({ "cmds": [] })).unwrap();
        assert!(matches!(cfg.commands(), Err(ToolError::Configuration(_))));
    }

    /// Serialization keeps the canonical shape: no `cmds` key when unset.
    #[test]
    fn test_shell_config_serialization_round_trip() {
        let cfg: ShellConfig =
            serde_json::from_value(serde_json::json!({ "command": "echo hi" })).unwrap();
        let value = serde_json::to_value(&cfg).unwrap();
        assert_eq!(value["command"], "echo hi");
        assert!(value.get("cmds").is_none());
        let back: ShellConfig = serde_json::from_value(value).unwrap();
        assert_eq!(back.commands().unwrap(), vec!["echo hi".to_string()]);

        let legacy: ShellConfig =
            serde_json::from_value(serde_json::json!({ "cmds": ["a", "b"] })).unwrap();
        let value = serde_json::to_value(&legacy).unwrap();
        assert_eq!(value["cmds"], serde_json::json!(["a", "b"]));
        assert!(value.get("command").is_none());
    }

    /// noetl/tools#130. A missing env template used to render as JSON
    /// null, and `HashMap<String, String>` rejected the step before the
    /// command ran. The guard itself must run and exit 2.
    #[tokio::test]
    async fn test_shell_env_missing_template_runs_guard() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "command": "[ -n \"$NAME\" ] || { echo \"refusing: no resource\" >&2; exit 2; }",
            "env": {"NAME": "{{ workload.mcp_resource.metadata.name }}"}
        }));
        let mut ctx = ExecutionContext::default();
        ctx.set_variable(
            "workload",
            serde_json::json!({"empty": "", "obj": {"a": 1}}),
        );
        let result = tool.execute(&config, &ctx).await.unwrap();
        assert_eq!(result.exit_code, Some(2), "guard must run, got {result:?}");
        assert!(
            result
                .stderr
                .as_deref()
                .unwrap_or("")
                .contains("refusing: no resource"),
            "got {result:?}"
        );
    }

    /// A present name is passed through, and an empty string already in
    /// the context stays empty (the guard still fires).
    #[tokio::test]
    async fn test_shell_env_present_and_empty_string() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "command": "printf '%s' \"[$NAME]\"",
            "env": {"NAME": "{{ workload.mcp_resource.metadata.name }}"}
        }));
        let mut ctx = ExecutionContext::default();
        ctx.set_variable(
            "workload",
            serde_json::json!({"mcp_resource": {"metadata": {"name": "ehgraph-demo"}}}),
        );
        let result = tool.execute(&config, &ctx).await.unwrap();
        assert_eq!(result.stdout.as_deref(), Some("[ehgraph-demo]\n"));

        let config = shell_tool_config(serde_json::json!({
            "command": "printf '%s' \"[$NAME]\"",
            "env": {"NAME": "{{ workload.empty }}"}
        }));
        let mut ctx = ExecutionContext::default();
        ctx.set_variable("workload", serde_json::json!({"empty": ""}));
        let result = tool.execute(&config, &ctx).await.unwrap();
        assert_eq!(result.stdout.as_deref(), Some("[]\n"));
    }

    /// noetl/tools#130. `{{ workload.replicas }}` is a number. Env values
    /// are strings, so the number is stringified instead of failing
    /// config parsing. Bools and an explicit null do the same; null
    /// becomes `""`.
    #[tokio::test]
    async fn test_shell_env_scalar_templates_are_strings() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "command": "printf '%s' \"$REPLICAS|$DEBUG|[$NAME]\"",
            "env": {
                "REPLICAS": "{{ workload.replicas }}",
                "DEBUG": "{{ workload.debug }}",
                "NAME": "{{ workload.name }}"
            }
        }));
        let mut ctx = ExecutionContext::default();
        ctx.set_variable(
            "workload",
            serde_json::json!({"replicas": 1, "debug": true, "name": null}),
        );
        let result = tool.execute(&config, &ctx).await.unwrap();
        assert!(result.is_success(), "got {result:?}");
        assert_eq!(result.stdout.as_deref(), Some("1|true|[]\n"));
    }

    /// A digits-only string stays a string all the way to the process.
    /// Stringifying a JSON number would look the same for this value,
    /// so the type is asserted on the template engine; this checks the
    /// shell path does not truncate or decorate it.
    #[tokio::test]
    async fn test_shell_env_digit_string_is_unchanged() {
        let tool = ShellTool::new();
        let mut ctx = ExecutionContext::default();
        ctx.set_variable(
            "workload",
            serde_json::json!({"execution_id": "387521147429720064"}),
        );
        let config = shell_tool_config(serde_json::json!({
            "command": "printf '%s' \"$EXECUTION_ID\"",
            "env": {"EXECUTION_ID": "{{ workload.execution_id }}"}
        }));
        let result = tool.execute(&config, &ctx).await.unwrap();
        assert_eq!(result.stdout.as_deref(), Some("387521147429720064\n"));
    }

    /// Literal scalars in the config (no template) take the same path.
    #[test]
    fn test_shell_env_literal_scalars_coerce() {
        let cfg: ShellConfig = serde_json::from_value(serde_json::json!({
            "command": "printf '%s' \"$PORT\"",
            "env": {"PORT": 5432, "RATIO": 1.5, "DEBUG": false, "NAME": null, "HOST": "db"}
        }))
        .unwrap();
        assert_eq!(cfg.env.get("PORT").map(String::as_str), Some("5432"));
        assert_eq!(cfg.env.get("RATIO").map(String::as_str), Some("1.5"));
        assert_eq!(cfg.env.get("DEBUG").map(String::as_str), Some("false"));
        assert_eq!(cfg.env.get("NAME").map(String::as_str), Some(""));
        assert_eq!(cfg.env.get("HOST").map(String::as_str), Some("db"));
    }

    /// An object or array is an authoring mistake, not a scalar to stringify.
    #[test]
    fn test_shell_env_container_value_is_rejected() {
        let err = serde_json::from_value::<ShellConfig>(serde_json::json!({
            "command": "echo hi",
            "env": {"NAME": {"a": 1}}
        }))
        .unwrap_err();
        assert!(err.to_string().contains("env.NAME"), "{err}");

        let err = serde_json::from_value::<ShellConfig>(serde_json::json!({
            "command": "echo hi",
            "env": {"NAME": ["x"]}
        }))
        .unwrap_err();
        assert!(err.to_string().contains("env.NAME"), "{err}");
    }

    /// Through the tool, a rendered object still fails the step.
    #[tokio::test]
    async fn test_shell_env_rendered_object_is_rejected() {
        let tool = ShellTool::new();
        let config = shell_tool_config(serde_json::json!({
            "command": "echo hi",
            "env": {"NAME": "{{ workload.obj }}"}
        }));
        let mut ctx = ExecutionContext::default();
        ctx.set_variable("workload", serde_json::json!({"obj": {"a": 1}}));
        let err = tool.execute(&config, &ctx).await.unwrap_err();
        match err {
            ToolError::Configuration(msg) => assert!(msg.contains("env.NAME"), "{msg}"),
            other => panic!("expected configuration error, got {other:?}"),
        }
    }
}
