//! Version discovery and ordering for the model repository.
//!
//! The registry no longer reaches into the server module for this policy: the
//! ordering rule is application logic, and a future filesystem-backed
//! repository adapter implements the same port.

use std::path::{Path, PathBuf};

/// Version discovery and ordering.
///
/// This trait is sealed: only the engine crate may implement it.
pub trait ModelRepository: crate::sealed::Sealed + Send + Sync {
    /// Version directories under an artifact root, in repository order.
    ///
    /// # Errors
    ///
    /// The default implementation is infallible — an unreadable root
    /// yields an empty list. Implementors returning I/O errors document
    /// them here.
    fn discover_versions(&self, artifact: &Path) -> std::io::Result<Vec<String>> {
        let mut versions = Vec::new();
        let Ok(entries) = std::fs::read_dir(artifact) else {
            return Ok(versions);
        };
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                if let Some(name) = entry.file_name().to_str() {
                    versions.push(name.to_string());
                }
            }
        }
        versions.sort();
        Ok(versions)
    }

    /// Pick the version a `load_policy = "latest"` model should serve.
    fn pick_latest_version(&self, versions: &[String]) -> Option<String> {
        pick_latest_version(versions)
    }
}

/// Filesystem-backed repository adapter.
#[derive(Debug, Default)]
pub struct FilesystemModelRepository;

impl FilesystemModelRepository {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    /// Repository root for an artifact (identity in 0.9; kept for adapters).
    #[must_use]
    pub fn artifact_path(&self, root: &Path, model: &str) -> PathBuf {
        root.join(model)
    }
}

impl crate::sealed::Sealed for FilesystemModelRepository {}

impl ModelRepository for FilesystemModelRepository {}

/// Lenient semver parse: accepts a `v` prefix and 1- or 2-component versions
/// (`v2`, `1.2`). Returns `None` for non-numeric schemes like `nightly`.
#[must_use]
pub fn parse_lenient_semver(v: &str) -> Option<semver::Version> {
    let v = v.strip_prefix('v').unwrap_or(v);
    if let Ok(parsed) = semver::Version::parse(v) {
        return Some(parsed);
    }
    match v.split('.').count() {
        1 => semver::Version::parse(&format!("{}.0.0", v)).ok(),
        2 => semver::Version::parse(&format!("{}.0", v)).ok(),
        _ => None,
    }
}

/// Pick the "latest" version for `load_policy = "latest"`.
///
/// Semver comparison when *every* candidate parses (fixing the lexicographic
/// `"v10" < "v2"` bug); any unparseable candidate falls the whole set back to
/// lexicographic order — predictable for mixed naming schemes.
#[must_use]
pub fn pick_latest_version(versions: &[String]) -> Option<String> {
    let parsed: Option<Vec<semver::Version>> =
        versions.iter().map(|v| parse_lenient_semver(v)).collect();
    match parsed {
        Some(sems) => versions
            .iter()
            .zip(sems.iter())
            .max_by_key(|(_, sem)| *sem)
            .map(|(orig, _)| orig.clone()),
        None => versions.iter().max().cloned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_prefers_v10_over_v2() {
        let versions = vec!["v2".to_string(), "v10".to_string(), "v1".to_string()];
        assert_eq!(pick_latest_version(&versions), Some("v10".to_string()));
    }

    #[test]
    fn semver_handles_dotted_versions() {
        let versions = vec!["1.2.0".to_string(), "1.10.0".to_string(), "1.2".to_string()];
        assert_eq!(pick_latest_version(&versions), Some("1.10.0".to_string()));
    }

    #[test]
    fn mixed_schemes_fall_back_to_lexicographic() {
        let versions = vec!["v2".to_string(), "nightly".to_string()];
        assert_eq!(pick_latest_version(&versions), Some("v2".to_string()));
    }

    #[test]
    fn empty_versions_have_no_latest() {
        assert_eq!(pick_latest_version(&[]), None);
    }

    #[test]
    fn filesystem_adapter_uses_the_same_ordering() {
        let repo = FilesystemModelRepository::new();
        let versions = vec!["v2".to_string(), "v10".to_string()];
        assert_eq!(repo.pick_latest_version(&versions), Some("v10".to_string()));
    }
}
