//! Tool execution error types.

use thiserror::Error;

/// Errors that can occur during tool execution.
#[derive(Debug, Error)]
pub enum ToolError {
    /// Tool not found in registry.
    #[error("Tool not found: {0}")]
    NotFound(String),

    /// Tool execution failed.
    #[error("Execution failed: {0}")]
    ExecutionFailed(String),

    /// Tool execution timed out.
    #[error("Execution timed out after {0} seconds")]
    Timeout(u64),

    /// Configuration error.
    #[error("Configuration error: {0}")]
    Configuration(String),

    /// Template rendering error.
    #[error("Template error: {0}")]
    Template(String),

    /// HTTP request error.
    #[error("HTTP error: {0}")]
    Http(String),

    /// Database error.
    #[error("Database error: {0}")]
    Database(String),

    /// Authentication error.
    #[error("Authentication error: {0}")]
    Auth(String),

    /// Process spawn error.
    #[error("Process error: {0}")]
    Process(String),

    /// JSON serialization/deserialization error.
    #[error("JSON error: {0}")]
    Json(String),

    /// I/O error.
    #[error("I/O error: {0}")]
    Io(String),

    /// Script evaluation error.
    #[error("Script error: {0}")]
    Script(String),

    /// A side-effecting call failed after it may already have taken effect
    /// (e.g. a Pub/Sub publish that timed out after sending, or was answered
    /// with 5xx). Never retried by a `retry:` block: a re-run could repeat
    /// the side effect. Displays like [`ToolError::ExecutionFailed`].
    #[error("Execution failed: {0}")]
    AmbiguousSideEffect(String),
}

impl ToolError {
    /// Whether a tool-level `retry:` block may re-run the tool after this
    /// error (product-fix plan #8).
    ///
    /// Transient classes — transport, database, I/O, process spawn, a generic
    /// execution failure and a timeout — are retryable. Errors that a second
    /// run cannot fix (bad configuration, template, JSON, auth, an unknown
    /// tool, a script error) are not: retrying them only multiplies the noise.
    /// An [`ToolError::AmbiguousSideEffect`] is never retryable: the failed
    /// attempt may already have taken effect.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            ToolError::Http(_)
                | ToolError::Database(_)
                | ToolError::Io(_)
                | ToolError::Process(_)
                | ToolError::ExecutionFailed(_)
                | ToolError::Timeout(_)
        )
    }

    /// Short, stable category name, matched against a `retry_on:` filter.
    pub fn category(&self) -> &'static str {
        match self {
            ToolError::NotFound(_) => "not_found",
            ToolError::ExecutionFailed(_) => "execution",
            ToolError::Timeout(_) => "timeout",
            ToolError::Configuration(_) => "configuration",
            ToolError::Template(_) => "template",
            ToolError::Http(_) => "http",
            ToolError::Database(_) => "database",
            ToolError::Auth(_) => "auth",
            ToolError::Process(_) => "process",
            ToolError::Json(_) => "json",
            ToolError::Io(_) => "io",
            ToolError::Script(_) => "script",
            ToolError::AmbiguousSideEffect(_) => "execution",
        }
    }
}

impl From<std::io::Error> for ToolError {
    fn from(e: std::io::Error) -> Self {
        ToolError::Io(e.to_string())
    }
}

/// Bridge the lean `noetl-directives` error (noetl/ai-meta#92) into the
/// tool-execution channel so a `DirectiveSpec::parse(...)?` inside a
/// `Result<_, ToolError>` context maps cleanly.
impl From<noetl_directives::DirectiveError> for ToolError {
    fn from(e: noetl_directives::DirectiveError) -> Self {
        match e {
            noetl_directives::DirectiveError::Configuration(m) => ToolError::Configuration(m),
        }
    }
}

impl From<serde_json::Error> for ToolError {
    fn from(e: serde_json::Error) -> Self {
        ToolError::Json(e.to_string())
    }
}

impl From<reqwest::Error> for ToolError {
    fn from(e: reqwest::Error) -> Self {
        // Never `e.to_string()`: it embeds the full request URL (F5).
        ToolError::Http(crate::redact::reqwest_error(&e))
    }
}

impl From<minijinja::Error> for ToolError {
    fn from(e: minijinja::Error) -> Self {
        ToolError::Template(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        let err = ToolError::NotFound("shell".to_string());
        assert_eq!(err.to_string(), "Tool not found: shell");

        let err = ToolError::Timeout(30);
        assert_eq!(err.to_string(), "Execution timed out after 30 seconds");

        let err = ToolError::AmbiguousSideEffect("x".to_string());
        assert_eq!(err.to_string(), "Execution failed: x");
    }

    #[test]
    fn test_is_retryable_classification() {
        for e in [
            ToolError::Http("x".into()),
            ToolError::Database("x".into()),
            ToolError::Io("x".into()),
            ToolError::Process("x".into()),
            ToolError::ExecutionFailed("x".into()),
            ToolError::Timeout(1),
        ] {
            assert!(e.is_retryable(), "{e:?} should be retryable");
        }
        for e in [
            ToolError::Configuration("x".into()),
            ToolError::Template("x".into()),
            ToolError::Json("x".into()),
            ToolError::Auth("x".into()),
            ToolError::NotFound("x".into()),
            ToolError::Script("x".into()),
            ToolError::AmbiguousSideEffect("x".into()),
        ] {
            assert!(!e.is_retryable(), "{e:?} must not be retryable");
        }
    }

    #[test]
    fn test_error_from_io() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file not found");
        let tool_err: ToolError = io_err.into();
        assert!(matches!(tool_err, ToolError::Io(_)));
    }
}
