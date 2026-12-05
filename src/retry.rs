//! Tool-level `retry:` — parsing and the retry loop (product-fix plan #8).
//!
//! Before this module, `ToolConfig.retry` was parsed and then ignored:
//! `ToolRegistry::execute` ran the tool exactly once. Turning it on naively
//! would have been worse than leaving it off, because live playbooks already
//! write `retry:` blocks in shapes the old `RetryConfig` did not know
//! (`{max_attempts, retry_on_status, backoff_seconds}`,
//! `{max_attempts, retry_on, backoff}`); serde silently dropped those keys and
//! would have run them with the *defaults*.
//!
//! So the deserializer here **normalises** every shape in use onto one
//! canonical form and **rejects unknown keys**, so a typo is a loud
//! `Configuration` error instead of a silent default.
//!
//! Accepted keys:
//!
//! | key                         | meaning                                              |
//! |-----------------------------|------------------------------------------------------|
//! | `max_retries`               | retries after the first run                          |
//! | `max_attempts`              | total runs; `max_retries = max_attempts - 1`         |
//! | `initial_delay_ms`          | first backoff delay, milliseconds                    |
//! | `initial_delay`, `backoff_seconds` | first backoff delay, seconds                  |
//! | `backoff`                   | number → first delay in seconds; `exponential` / `linear` / `fixed` → strategy |
//! | `max_delay_ms` / `max_delay`| delay cap, milliseconds / seconds                    |
//! | `backoff_multiplier`        | exponential growth factor (>= 1)                     |
//! | `retry_on_status`           | HTTP status codes that retry an HTTP result (default 429, 502, 503, 504) |
//! | `retry_on`                  | optional filter on error categories                  |
//!
//! `retry:` must be a mapping. `retry: {}` gives the defaults;
//! `retry: {max_attempts: 3}` is the usual short form. The scalar forms
//! `retry: true` / `retry: 3` and a `jitter` key are **deliberately
//! unsupported**: the server registration check (noetl/server#611) and the
//! ops lint reject them too, so the parser stays strict rather than accepting
//! a form the rest of the platform refuses. Each is a `Configuration` error
//! whose message gives the mapping form.
//!
//! `max_retries` is clamped to 10 and `max_delay_ms` to 60 000 (with a warning).
//!
//! # Retry budget
//!
//! Each retry loop also has a **retry budget**, `NOETL_TOOL_RETRY_BUDGET_MS`
//! (alias `NOETL_TOOL_RETRY_MAX_TOTAL_MS`, read when the primary is unset)
//! (default 60 000), measured from the start of the first attempt. Before
//! every retry the loop checks `elapsed + planned_sleep`; if that exceeds the
//! budget, no further attempt is started and the last outcome is returned.
//! The budget limits the backoff and further attempts; it does **not**
//! cancel an attempt that is already running — a single run is bounded by
//! the tool's own `timeout`. So the loop can end later than the budget by at
//! most the length of the last attempt.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::future::Future;
use std::time::Duration;

use crate::error::ToolError;
use crate::result::ToolResult;

/// Upper bound on `max_retries`; larger values are clamped with a warning.
pub const MAX_RETRIES_CAP: u32 = 10;
/// Upper bound on `max_delay_ms`; larger values are clamped with a warning.
pub const MAX_DELAY_MS_CAP: u64 = 60_000;
/// HTTP statuses retried when `retry_on_status` is not given.
pub const DEFAULT_RETRY_ON_STATUS: [u16; 4] = [429, 502, 503, 504];
/// Env var holding the retry budget for one retry loop, in milliseconds
/// (see the module docs: it gates backoff and further attempts, it does not
/// cancel a running attempt).
pub const RETRY_BUDGET_MS_ENV: &str = "NOETL_TOOL_RETRY_BUDGET_MS";
/// Compatibility alias for [`RETRY_BUDGET_MS_ENV`] (the name used in the
/// product-fix plan's retry contract). Read only when the primary name is
/// unset.
pub const RETRY_MAX_TOTAL_MS_ENV: &str = "NOETL_TOOL_RETRY_MAX_TOTAL_MS";
/// Default retry budget for one retry loop.
pub const DEFAULT_RETRY_BUDGET_MS: u64 = 60_000;

/// Kinds that are never retried at the tool level: each run dispatches a
/// child execution, so a retry would start a second one.
const NO_RETRY_KINDS: &[&str] = &["playbook", "agent"];

/// Error categories a `retry_on:` filter may name. `connection` /
/// `connection_error` are aliases covering http, io and database failures.
const RETRY_ON_CATEGORIES: &[&str] = &[
    "timeout",
    "http",
    "database",
    "io",
    "process",
    "execution",
    "connection",
    "connection_error",
];

/// How to write a `retry:` block; appended to "wrong shape" errors.
const MAPPING_FORM_HINT: &str = "write `retry:` as a mapping, e.g. \
     `retry: {max_attempts: 3}`, or `retry: {}` for the defaults \
     (`retry: true`, `retry: <number>` and `jitter` are not supported)";

const ACCEPTED_KEYS: &str = "max_retries, max_attempts, initial_delay_ms, initial_delay, \
     backoff_seconds, backoff, max_delay_ms, max_delay, backoff_multiplier, retry_on_status, retry_on";

/// How the delay grows between retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum BackoffStrategy {
    /// `initial_delay * multiplier^(n-1)`.
    #[default]
    Exponential,
    /// `initial_delay * n`.
    Linear,
    /// `initial_delay` every time.
    Fixed,
}

/// Retry configuration for tool execution, in canonical form.
///
/// Deserialize through [`RetryConfig::from_value`] semantics (see the module
/// docs for every accepted shape). Serializes back to the canonical keys,
/// which deserialize to the same value.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct RetryConfig {
    /// Maximum number of retries after the first run.
    pub max_retries: u32,
    /// Initial delay between retries in milliseconds.
    pub initial_delay_ms: u64,
    /// Maximum delay between retries in milliseconds.
    pub max_delay_ms: u64,
    /// Exponential backoff multiplier.
    pub backoff_multiplier: f64,
    /// Delay growth strategy.
    pub backoff: BackoffStrategy,
    /// HTTP status codes that make an HTTP error result retryable.
    pub retry_on_status: Vec<u16>,
    /// Optional filter: only errors in these categories are retried.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_on: Option<Vec<String>>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_delay_ms: 500,
            max_delay_ms: 10_000,
            backoff_multiplier: 2.0,
            backoff: BackoffStrategy::Exponential,
            retry_on_status: DEFAULT_RETRY_ON_STATUS.to_vec(),
            retry_on: None,
        }
    }
}

impl<'de> Deserialize<'de> for RetryConfig {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Self::from_value(&value).map_err(serde::de::Error::custom)
    }
}

fn cfg_err(msg: impl std::fmt::Display) -> ToolError {
    ToolError::Configuration(format!("retry: {msg}"))
}

/// Record that `key` filled `slot`; a second key for the same slot is an
/// error (e.g. both `max_retries` and `max_attempts`).
fn claim<'a>(slot: &mut Option<&'a str>, key: &'a str) -> Result<(), ToolError> {
    if let Some(prev) = slot {
        return Err(cfg_err(format!(
            "`{prev}` and `{key}` both set the same value; use only one"
        )));
    }
    *slot = Some(key);
    Ok(())
}

/// A finite, non-negative number (numeric strings allowed, since a templated
/// value renders to a string).
fn as_f64(key: &str, v: &Value) -> Result<f64, ToolError> {
    let n = match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    };
    match n {
        Some(n) if n.is_finite() && n >= 0.0 => Ok(n),
        _ => Err(cfg_err(format!(
            "`{key}` must be a non-negative number, got {v}"
        ))),
    }
}

fn as_u64(key: &str, v: &Value) -> Result<u64, ToolError> {
    if let Some(n) = v.as_u64() {
        return Ok(n);
    }
    let n = as_f64(key, v)?;
    if n.fract() != 0.0 || n > u64::MAX as f64 {
        return Err(cfg_err(format!(
            "`{key}` must be a non-negative integer, got {v}"
        )));
    }
    Ok(n as u64)
}

fn secs_to_ms(n: f64) -> u64 {
    (n * 1000.0).round() as u64
}

fn as_list(v: &Value) -> Vec<&Value> {
    match v {
        Value::Array(items) => items.iter().collect(),
        other => vec![other],
    }
}

impl RetryConfig {
    /// Parse and normalise a `retry:` block. Unknown keys, conflicting keys
    /// and malformed values are a [`ToolError::Configuration`].
    pub fn from_value(value: &Value) -> Result<Self, ToolError> {
        let obj = value.as_object().ok_or_else(|| {
            cfg_err(format!(
                "expected a mapping, got {value}; {MAPPING_FORM_HINT}"
            ))
        })?;

        let mut out = Self::default();
        let mut count_key: Option<&str> = None;
        let mut delay_key: Option<&str> = None;
        let mut max_delay_key: Option<&str> = None;
        let mut max_retries: u64 = out.max_retries as u64;

        for (key, v) in obj {
            let key = key.as_str();
            match key {
                "max_retries" => {
                    claim(&mut count_key, key)?;
                    max_retries = as_u64(key, v)?;
                }
                "max_attempts" => {
                    claim(&mut count_key, key)?;
                    max_retries = as_u64(key, v)?.saturating_sub(1);
                }
                "initial_delay_ms" => {
                    claim(&mut delay_key, key)?;
                    out.initial_delay_ms = as_u64(key, v)?;
                }
                "initial_delay" | "backoff_seconds" => {
                    claim(&mut delay_key, key)?;
                    out.initial_delay_ms = secs_to_ms(as_f64(key, v)?);
                }
                "backoff" => {
                    let strategy = match v {
                        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
                            "exponential" => Some(BackoffStrategy::Exponential),
                            "linear" => Some(BackoffStrategy::Linear),
                            "fixed" | "constant" => Some(BackoffStrategy::Fixed),
                            _ => None,
                        },
                        _ => None,
                    };
                    match strategy {
                        Some(s) => out.backoff = s,
                        None => {
                            // Not a strategy name: a number of seconds.
                            if as_f64(key, v).is_err() {
                                return Err(cfg_err(format!(
                                    "`backoff` must be a number of seconds or one of \
                                     exponential, linear, fixed; got {v}"
                                )));
                            }
                            claim(&mut delay_key, key)?;
                            out.initial_delay_ms = secs_to_ms(as_f64(key, v)?);
                        }
                    }
                }
                "max_delay_ms" => {
                    claim(&mut max_delay_key, key)?;
                    out.max_delay_ms = as_u64(key, v)?;
                }
                "max_delay" => {
                    claim(&mut max_delay_key, key)?;
                    out.max_delay_ms = secs_to_ms(as_f64(key, v)?);
                }
                "backoff_multiplier" => {
                    let m = as_f64(key, v)?;
                    if m < 1.0 {
                        return Err(cfg_err(format!(
                            "`backoff_multiplier` must be >= 1, got {v}"
                        )));
                    }
                    out.backoff_multiplier = m;
                }
                "retry_on_status" => {
                    let mut codes = Vec::new();
                    for item in as_list(v) {
                        let code = as_u64(key, item)?;
                        if !(100..=599).contains(&code) {
                            return Err(cfg_err(format!(
                                "`retry_on_status` entries must be HTTP status codes \
                                 (100-599), got {item}"
                            )));
                        }
                        codes.push(code as u16);
                    }
                    out.retry_on_status = codes;
                }
                "retry_on" => {
                    let mut cats = Vec::new();
                    for item in as_list(v) {
                        let cat = item
                            .as_str()
                            .map(|s| s.trim().to_ascii_lowercase())
                            .ok_or_else(|| {
                                cfg_err(format!("`retry_on` entries must be strings, got {item}"))
                            })?;
                        if !RETRY_ON_CATEGORIES.contains(&cat.as_str()) {
                            return Err(cfg_err(format!(
                                "unknown `retry_on` category {cat:?}; expected one of {}",
                                RETRY_ON_CATEGORIES.join(", ")
                            )));
                        }
                        cats.push(cat);
                    }
                    out.retry_on = Some(cats);
                }
                "retry_when" | "stop_when" => {
                    return Err(cfg_err(format!(
                        "`{key}` is not supported on a tool `retry:` block; use a policy \
                         rule (`spec.policy.rules` with `then: {{do: retry}}`) instead"
                    )));
                }
                "jitter" => {
                    return Err(cfg_err(format!(
                        "`jitter` is not supported on a tool `retry:` block; remove it. \
                         {MAPPING_FORM_HINT}"
                    )));
                }
                other => {
                    return Err(cfg_err(format!(
                        "unknown key `{other}`; accepted keys: {ACCEPTED_KEYS}"
                    )));
                }
            }
        }

        if max_retries > MAX_RETRIES_CAP as u64 {
            tracing::warn!(
                requested = max_retries,
                cap = MAX_RETRIES_CAP,
                "tool retry: max_retries clamped"
            );
            max_retries = MAX_RETRIES_CAP as u64;
        }
        out.max_retries = max_retries as u32;

        if out.max_delay_ms > MAX_DELAY_MS_CAP {
            tracing::warn!(
                requested = out.max_delay_ms,
                cap = MAX_DELAY_MS_CAP,
                "tool retry: max_delay_ms clamped"
            );
            out.max_delay_ms = MAX_DELAY_MS_CAP;
        }

        Ok(out)
    }

    /// Delay before retry number `retry` (1-based), capped at `max_delay_ms`.
    pub fn delay_for_retry(&self, retry: u32) -> Duration {
        let initial = self.initial_delay_ms as f64;
        let n = retry.max(1);
        let ms = match self.backoff {
            BackoffStrategy::Exponential => {
                initial * self.backoff_multiplier.powi((n - 1).min(64) as i32)
            }
            BackoffStrategy::Linear => initial * n as f64,
            BackoffStrategy::Fixed => initial,
        };
        let capped = ms.min(self.max_delay_ms as f64).max(0.0);
        Duration::from_millis(capped as u64)
    }

    /// Whether `err` should be retried: it must be a retryable class and,
    /// when `retry_on` is set, match one of its categories.
    pub fn should_retry_error(&self, err: &ToolError) -> bool {
        if !err.is_retryable() {
            return false;
        }
        let Some(filter) = &self.retry_on else {
            return true;
        };
        let category = err.category();
        filter.iter().any(|c| match c.as_str() {
            "connection" | "connection_error" => {
                matches!(category, "http" | "io" | "database")
            }
            other => other == category,
        })
    }

    /// If `result` is an HTTP-style error result (non-success status with a
    /// numeric `data.status_code`, as the `http` tool returns for non-2xx)
    /// whose code is in `retry_on_status`, return that code. Any other `Ok`
    /// result is never retried.
    pub fn retryable_status(&self, result: &ToolResult) -> Option<u16> {
        if result.is_success() {
            return None;
        }
        let code = result.data.as_ref()?.get("status_code")?.as_u64()?;
        let code = u16::try_from(code).ok()?;
        self.retry_on_status.contains(&code).then_some(code)
    }
}

/// The retry budget for one retry loop, from [`RETRY_BUDGET_MS_ENV`], or
/// its compatibility alias [`RETRY_MAX_TOTAL_MS_ENV`] when the primary name is
/// unset (default [`DEFAULT_RETRY_BUDGET_MS`]). See the module docs for what
/// it does and does not bound.
pub fn retry_budget_from_env() -> Duration {
    retry_budget_from(|name| std::env::var(name).ok())
}

/// [`retry_budget_from_env`] with an injectable variable lookup, so the
/// name/alias precedence can be tested without mutating the process
/// environment (other tests run concurrently).
fn retry_budget_from(lookup: impl Fn(&str) -> Option<String>) -> Duration {
    let found = [RETRY_BUDGET_MS_ENV, RETRY_MAX_TOTAL_MS_ENV]
        .into_iter()
        .find_map(|name| lookup(name).map(|raw| (name, raw)));
    let ms = match found {
        Some((name, raw)) => match raw.trim().parse::<u64>() {
            Ok(ms) => ms,
            Err(_) => {
                tracing::warn!(
                    value = %raw,
                    default = DEFAULT_RETRY_BUDGET_MS,
                    "tool retry: invalid {name}, using default"
                );
                DEFAULT_RETRY_BUDGET_MS
            }
        },
        None => DEFAULT_RETRY_BUDGET_MS,
    };
    Duration::from_millis(ms)
}

/// Run `run` under `policy`, retrying retryable failures with backoff.
///
/// Stops on the first non-retryable outcome, after `max_retries` retries, or
/// when the retry budget would be overrun; the last outcome is returned
/// unchanged. Kinds that dispatch a child execution (`playbook`, `agent`)
/// run once.
///
/// `retry_budget` is checked **before every retry attempt**: a retry starts
/// only if the time elapsed since the first attempt began, plus the planned
/// backoff sleep, fits within it. It never cancels a running attempt (the
/// tool's own `timeout` bounds a single run), so the loop may end after the
/// budget by at most the length of the last attempt.
pub async fn execute_with_retry<F, Fut>(
    kind: &str,
    policy: &RetryConfig,
    retry_budget: Duration,
    mut run: F,
) -> Result<ToolResult, ToolError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<ToolResult, ToolError>>,
{
    if NO_RETRY_KINDS.contains(&kind) {
        tracing::warn!(
            kind,
            "tool retry: `retry:` is ignored for this kind (a retry would dispatch a \
             second child execution)"
        );
        return run().await;
    }

    let start = tokio::time::Instant::now();
    let mut attempt: u32 = 1;
    loop {
        let outcome = run().await;
        let reason = match &outcome {
            Ok(result) => match policy.retryable_status(result) {
                Some(code) => format!("HTTP {code}"),
                None => return outcome,
            },
            Err(err) if policy.should_retry_error(err) => err.to_string(),
            Err(_) => return outcome,
        };

        if attempt > policy.max_retries {
            tracing::warn!(
                kind,
                attempts = attempt,
                reason = %reason,
                "tool retry: retries exhausted"
            );
            return outcome;
        }

        // Gate 1: the planned sleep must fit in what is left of the budget.
        let delay = policy.delay_for_retry(attempt);
        if start.elapsed().saturating_add(delay) > retry_budget {
            log_budget_exhausted(kind, attempt, retry_budget, start, &reason);
            return outcome;
        }

        tracing::warn!(
            kind,
            attempt,
            max_attempts = policy.max_retries + 1,
            delay_ms = delay.as_millis() as u64,
            reason = %reason,
            "tool retry: attempt failed, retrying"
        );
        tokio::time::sleep(delay).await;

        // Gate 2: re-check right before starting the attempt, in case the
        // sleep overshot.
        if start.elapsed() > retry_budget {
            log_budget_exhausted(kind, attempt, retry_budget, start, &reason);
            return outcome;
        }
        attempt += 1;
    }
}

fn log_budget_exhausted(
    kind: &str,
    attempts: u32,
    retry_budget: Duration,
    start: tokio::time::Instant,
    reason: &str,
) {
    tracing::warn!(
        kind,
        attempts,
        budget_ms = retry_budget.as_millis() as u64,
        elapsed_ms = start.elapsed().as_millis() as u64,
        reason = %reason,
        "tool retry: retry budget exhausted, not starting another attempt"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parse(v: Value) -> Result<RetryConfig, ToolError> {
        RetryConfig::from_value(&v)
    }

    /// Runs `execute_with_retry` with an always-failing (retryable) attempt
    /// that takes `attempt_ms` of (paused) clock; returns the start time of
    /// each attempt relative to the loop start, and the total elapsed time.
    async fn slow_attempts(
        policy: &RetryConfig,
        attempt_ms: u64,
        budget_ms: u64,
    ) -> (Vec<Duration>, Duration) {
        let start = tokio::time::Instant::now();
        let starts = std::sync::Mutex::new(Vec::new());
        let out = execute_with_retry("http", policy, Duration::from_millis(budget_ms), || {
            starts.lock().unwrap().push(start.elapsed());
            async move {
                tokio::time::sleep(Duration::from_millis(attempt_ms)).await;
                Err::<ToolResult, _>(ToolError::Http("connection reset".into()))
            }
        })
        .await;
        assert!(matches!(out, Err(ToolError::Http(_))));
        (starts.into_inner().unwrap(), start.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn attempt_longer_than_budget_is_not_retried() {
        // Each attempt takes 3s, the budget is 2s: the first attempt runs to
        // completion (it is not cancelled), and no second attempt starts.
        let policy =
            parse(json!({"max_retries": 5, "backoff": "fixed", "initial_delay_ms": 10})).unwrap();
        let (starts, elapsed) = slow_attempts(&policy, 3000, 2000).await;
        assert_eq!(starts, vec![Duration::ZERO]);
        assert_eq!(elapsed, Duration::from_millis(3000));
    }

    #[tokio::test(start_paused = true)]
    async fn no_attempt_starts_after_budget_is_spent() {
        // 700ms attempts, 100ms fixed backoff, 2s budget:
        // run 0-0.7, sleep, run 0.8-1.5, sleep, run 1.6-2.3; 2.3+0.1 > 2 → stop.
        let policy =
            parse(json!({"max_retries": 10, "backoff": "fixed", "initial_delay_ms": 100})).unwrap();
        let (starts, elapsed) = slow_attempts(&policy, 700, 2000).await;
        assert_eq!(
            starts,
            vec![
                Duration::ZERO,
                Duration::from_millis(800),
                Duration::from_millis(1600)
            ]
        );
        assert!(starts.iter().all(|s| *s < Duration::from_millis(2000)));
        // Overrun is bounded by one attempt.
        assert_eq!(elapsed, Duration::from_millis(2300));
    }

    #[test]
    fn scalar_forms_rejected_with_mapping_hint() {
        for v in [json!(true), json!(false), json!(3), json!("3"), json!(null)] {
            let err = parse(v.clone()).unwrap_err();
            assert!(matches!(err, ToolError::Configuration(_)), "{v}: {err}");
            let msg = err.to_string();
            assert!(msg.contains("retry: {max_attempts: 3}"), "{v}: {msg}");
            assert!(msg.contains("retry: {}"), "{v}: {msg}");
        }
    }

    #[test]
    fn jitter_rejected_with_mapping_hint() {
        let err = parse(json!({"max_attempts": 3, "jitter": true})).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("jitter"), "{msg}");
        assert!(msg.contains("retry: {max_attempts: 3}"), "{msg}");
    }

    #[test]
    fn empty_block_is_defaults() {
        let c = parse(json!({})).unwrap();
        assert_eq!(c, RetryConfig::default());
        assert_eq!(c.retry_on_status, vec![429, 502, 503, 504]);
    }

    #[test]
    fn canonical_shape() {
        let c = parse(json!({
            "max_retries": 5,
            "initial_delay_ms": 100,
            "max_delay_ms": 2000,
            "backoff_multiplier": 3.0
        }))
        .unwrap();
        assert_eq!(c.max_retries, 5);
        assert_eq!(c.initial_delay_ms, 100);
        assert_eq!(c.max_delay_ms, 2000);
        assert_eq!(c.backoff_multiplier, 3.0);
    }

    /// ops diagnose_execution.yaml / ai_os status.yaml / e2e amadeus shape.
    #[test]
    fn legacy_max_attempts_backoff_seconds_shape() {
        let c = parse(json!({
            "max_attempts": 3,
            "retry_on_status": [429, 500, 502, 503, 504],
            "backoff_seconds": 2
        }))
        .unwrap();
        assert_eq!(c.max_retries, 2);
        assert_eq!(c.initial_delay_ms, 2000);
        assert_eq!(c.retry_on_status, vec![429, 500, 502, 503, 504]);
    }

    /// e2e master_regression_test.yaml shape.
    #[test]
    fn legacy_max_attempts_retry_on_backoff_number_shape() {
        let c = parse(json!({
            "max_attempts": 2,
            "retry_on": ["timeout", "connection_error"],
            "backoff": 5
        }))
        .unwrap();
        assert_eq!(c.max_retries, 1);
        assert_eq!(c.initial_delay_ms, 5000);
        assert_eq!(
            c.retry_on,
            Some(vec!["timeout".to_string(), "connection_error".to_string()])
        );
    }

    #[test]
    fn backoff_strategy_strings() {
        assert_eq!(
            parse(json!({"backoff": "linear"})).unwrap().backoff,
            BackoffStrategy::Linear
        );
        assert_eq!(
            parse(json!({"backoff": "FIXED"})).unwrap().backoff,
            BackoffStrategy::Fixed
        );
        assert!(parse(json!({"backoff": "wobbly"})).is_err());
    }

    #[test]
    fn max_attempts_zero_or_one_means_no_retry() {
        assert_eq!(parse(json!({"max_attempts": 1})).unwrap().max_retries, 0);
        assert_eq!(parse(json!({"max_attempts": 0})).unwrap().max_retries, 0);
    }

    #[test]
    fn numeric_strings_accepted() {
        let c = parse(json!({"max_attempts": "4", "backoff_seconds": "0.5"})).unwrap();
        assert_eq!(c.max_retries, 3);
        assert_eq!(c.initial_delay_ms, 500);
    }

    #[test]
    fn unknown_key_is_configuration_error() {
        let err = parse(json!({"max_retires": 3})).unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)));
        assert!(err.to_string().contains("max_retires"), "{err}");
    }

    #[test]
    fn retry_when_rejected_loudly() {
        let err = parse(json!({"retry_when": "{{ true }}"})).unwrap_err();
        assert!(err.to_string().contains("retry_when"), "{err}");
    }

    #[test]
    fn conflicting_keys_rejected() {
        assert!(parse(json!({"max_retries": 1, "max_attempts": 2})).is_err());
        assert!(parse(json!({"initial_delay_ms": 1, "backoff_seconds": 2})).is_err());
        assert!(parse(json!({"backoff": 1, "backoff_seconds": 2})).is_err());
        // A strategy-string `backoff` does not set the delay, so this is fine.
        assert!(parse(json!({"backoff": "linear", "backoff_seconds": 2})).is_ok());
    }

    #[test]
    fn bad_values_rejected() {
        assert!(parse(json!({"max_retries": -1})).is_err());
        assert!(parse(json!({"max_retries": 1.5})).is_err());
        assert!(parse(json!({"retry_on_status": [99]})).is_err());
        assert!(parse(json!({"retry_on": ["timout"]})).is_err());
        assert!(parse(json!({"backoff_multiplier": 0.5})).is_err());
        assert!(parse(json!(true)).is_err());
    }

    #[test]
    fn caps_are_clamped() {
        let c = parse(json!({"max_retries": 50, "max_delay_ms": 600000})).unwrap();
        assert_eq!(c.max_retries, MAX_RETRIES_CAP);
        assert_eq!(c.max_delay_ms, MAX_DELAY_MS_CAP);
    }

    #[test]
    fn serialize_round_trips() {
        let c = parse(json!({
            "max_attempts": 3,
            "backoff": "linear",
            "retry_on": ["http"],
            "retry_on_status": [503]
        }))
        .unwrap();
        let back: RetryConfig = serde_json::from_value(serde_json::to_value(&c).unwrap()).unwrap();
        assert_eq!(back, c);
    }

    #[test]
    fn delay_schedule() {
        let mut c = RetryConfig {
            initial_delay_ms: 100,
            max_delay_ms: 1000,
            backoff_multiplier: 2.0,
            ..RetryConfig::default()
        };
        let ms = |c: &RetryConfig, n| c.delay_for_retry(n).as_millis() as u64;
        assert_eq!(
            [ms(&c, 1), ms(&c, 2), ms(&c, 3), ms(&c, 5)],
            [100, 200, 400, 1000]
        );
        c.backoff = BackoffStrategy::Linear;
        assert_eq!([ms(&c, 1), ms(&c, 3), ms(&c, 20)], [100, 300, 1000]);
        c.backoff = BackoffStrategy::Fixed;
        assert_eq!([ms(&c, 1), ms(&c, 9)], [100, 100]);
    }

    #[test]
    fn retry_on_filter() {
        let c = parse(json!({"retry_on": ["timeout", "connection_error"]})).unwrap();
        assert!(c.should_retry_error(&ToolError::Timeout(1)));
        assert!(c.should_retry_error(&ToolError::Http("x".into())));
        assert!(c.should_retry_error(&ToolError::Database("x".into())));
        assert!(!c.should_retry_error(&ToolError::Process("x".into())));
        // The filter never widens past is_retryable().
        let c = parse(json!({"retry_on": ["http"]})).unwrap();
        assert!(!c.should_retry_error(&ToolError::Configuration("x".into())));
    }

    #[test]
    fn retryable_status_only_for_http_error_results() {
        let c = RetryConfig::default();
        let http = |code: u16| {
            ToolResult::error(format!("HTTP {code} response"))
                .with_data(json!({"status_code": code, "data": null}))
        };
        assert_eq!(c.retryable_status(&http(503)), Some(503));
        assert_eq!(c.retryable_status(&http(429)), Some(429));
        assert_eq!(c.retryable_status(&http(404)), None);
        assert_eq!(c.retryable_status(&http(500)), None);
        // A plain error result without a status code is not retried.
        assert_eq!(c.retryable_status(&ToolResult::error("boom")), None);
        // A success is never retried, whatever its data says.
        assert_eq!(
            c.retryable_status(&ToolResult::success(json!({"status_code": 503}))),
            None
        );
    }

    #[test]
    fn retry_budget_reads_primary_then_max_total_alias() {
        use std::collections::HashMap;
        let env = |pairs: &[(&str, &str)]| {
            let m: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            move |name: &str| m.get(name).cloned()
        };
        let ms = |d: Duration| d.as_millis() as u64;
        assert_eq!(ms(retry_budget_from(env(&[]))), DEFAULT_RETRY_BUDGET_MS);
        assert_eq!(
            ms(retry_budget_from(env(&[(RETRY_MAX_TOTAL_MS_ENV, "5000")]))),
            5000
        );
        assert_eq!(
            ms(retry_budget_from(env(&[
                (RETRY_BUDGET_MS_ENV, "7000"),
                (RETRY_MAX_TOTAL_MS_ENV, "5000"),
            ]))),
            7000
        );
        assert_eq!(
            ms(retry_budget_from(env(&[(RETRY_MAX_TOTAL_MS_ENV, "soon")]))),
            DEFAULT_RETRY_BUDGET_MS
        );
        assert_eq!(RETRY_MAX_TOTAL_MS_ENV, "NOETL_TOOL_RETRY_MAX_TOTAL_MS");
    }
}
