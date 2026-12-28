//! Built-in tool implementations.
//!
//! This module provides implementations for various tools:
//! - `shell` - Execute shell commands
//! - `rhai` - Execute Rhai scripts
//! - `http` - Make HTTP requests
//! - `duckdb` - Query DuckDB databases
//! - `postgres` - Query PostgreSQL databases
//! - `python` - Execute Python scripts
//! - `snowflake` - Execute Snowflake SQL queries
//! - `transfer` - Transfer data between sources
//! - `script` - Execute scripts as Kubernetes jobs
//! - `mcp` - MCP (Model Context Protocol) JSON-RPC bridge
//! - `provider` - Cloud provider operations (Google Cloud REST APIs; AWS/Azure
//!   later) with plan/apply modes and explicit-auth-for-mutations
//! - `subscription` - Bounded-drain message subscription poll (NATS /
//!   Pub/Sub / Kafka) behind the [`source`] source-client abstraction
//!   (noetl/ai-meta#90 Phase 1)
//! - `object_store` - Buckets and objects on Google Cloud Storage and
//!   S3-compatible stores
//! - `agent` - Native Claude tool-use loop (Anthropic Messages API), driven
//!   turn-by-turn through [`AgentSession`] so the host runs the agent's tools

mod agent;
mod artifact;
mod container;
// The DuckDB tool implementation compiles the bundled DuckDB C++ amalgamation
// (`libduckdb-sys`) and is therefore gated behind the non-default
// `duckdb-integration` feature (noetl/ai-meta#185), so builds that never run
// duckdb steps skip the multi-hour C++ compile.  With the feature OFF the stub
// is compiled instead: `DuckdbTool` keeps its full public surface but its
// dispatch path returns a clear opt-in error, so `ducklake`, `transfer`, the
// registry, and every downstream consumer still compile unchanged.  Runtime
// consumers of the duckdb kinds (noetl-worker, noetl-cli) enable the feature.
#[cfg(feature = "duckdb-integration")]
#[path = "duckdb.rs"]
mod duckdb;
#[cfg(not(feature = "duckdb-integration"))]
#[path = "duckdb_stub.rs"]
mod duckdb;
mod ducklake;
mod http;
mod mcp;
mod nats;
mod noop;
pub mod object_store;
mod playbook;
mod postgres;
mod postgres_tls;
mod provider;
mod python;
pub mod remote_agent;
mod result_fetch;
mod rhai;
mod script;
mod shell;
mod snowflake;
pub mod source;
mod subscription;
mod task_sequence;
mod transfer;

pub use self::agent::{
    AgentConfig, AgentFramework, AgentSession, AgentTool, AgentToolCall, AgentToolOutput,
    AgentToolSpec, AgentTurn, McpServerSpec,
};
pub use self::artifact::ArtifactTool;
pub use self::container::ContainerTool;
// noetl/ai-meta#145 G2 — poll-based completion fallback.  Re-exported so
// the worker can resolve a dispatched Job from a detached task without
// taking a direct `kube`/`k8s-openapi` dependency (the helper returns the
// plain `JobTerminalOutcome`).
pub use self::container::{poll_job_to_terminal, JobTerminalOutcome, PollOptions};
pub use self::duckdb::DuckdbTool;
pub use self::ducklake::DucklakeTool;
pub use self::http::HttpTool;
pub use self::mcp::{
    header_names as mcp_header_names, request_headers as mcp_request_headers, McpClient, McpTool,
    McpToolInfo,
};
pub use self::nats::NatsTool;
pub use self::noop::NoopTool;
pub use self::object_store::ObjectStoreTool;
pub use self::playbook::PlaybookTool;
pub use self::postgres::PostgresTool;
/// Provider ownership / drift / orphan projection (Fork 1) — the pure fold over
/// the provider event stream.  Consumed by the EHDB-backed state adapter.
pub use self::provider::state as provider_state;
pub use self::provider::ProviderTool;
pub use self::python::PythonTool;
pub use self::result_fetch::ResultFetchTool;
pub use self::rhai::RhaiTool;
pub use self::script::ScriptTool;
pub use self::shell::ShellTool;
pub use self::snowflake::SnowflakeTool;
pub use self::subscription::{
    build_persistent_source, build_source, SubscriptionConfig, SubscriptionTool,
};
pub use self::task_sequence::TaskSequenceTool;
pub use self::transfer::TransferTool;

use crate::registry::ToolRegistry;

/// Create a tool registry with all built-in tools registered.
pub fn create_default_registry() -> ToolRegistry {
    let mut registry = ToolRegistry::new();

    registry.register(ShellTool::new());
    registry.register(RhaiTool::new());
    registry.register(HttpTool::new());
    registry.register(DuckdbTool::new());
    registry.register(DucklakeTool::new());
    registry.register(PostgresTool::new());
    registry.register(PythonTool::new());
    registry.register(SnowflakeTool::new());
    registry.register(TransferTool::new());
    registry.register(ScriptTool::new());
    registry.register(PlaybookTool::new());
    registry.register(ProviderTool::new());
    registry.register(NoopTool::new());
    registry.register(ObjectStoreTool::new());
    registry.register(TaskSequenceTool::new());
    registry.register(ResultFetchTool::new());
    registry.register(ArtifactTool::new());
    registry.register(ContainerTool::new());
    registry.register(NatsTool::new());
    registry.register(McpTool::new());
    registry.register(SubscriptionTool::new());

    registry
}
