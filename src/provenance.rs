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
//! Currently only the `subscription` tool (`source: pubsub`,
//! `operation: publish`) enforces anything with it, and `task_sequence`
//! forwards per-sub-task provenance (see [`ConfigProvenance::task`]).  Full
//! contract: `docs/subscription-pubsub.md`, "Provenance-aware validation".

use std::collections::BTreeSet;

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
    pub fn for_task(&self, index: usize, label: &str) -> Self {
        self.tasks
            .iter()
            .find(|t| t.index == index && t.label == label)
            .map(|t| t.provenance.clone())
            .unwrap_or_else(|| Self::with_version(self.version))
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
}
