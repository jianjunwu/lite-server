//! Parity fixture loading and normalization.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One shared parity fixture.
///
/// Two shapes coexist: single-request fixtures carry top-level `request` /
/// `expect`, while case-table fixtures (`response_helpers`, `tensor_raw`,
/// `json_schema`, ...) carry a `cases` array their drivers iterate. Both
/// load through this struct; the absent side defaults to `null`/`[]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fixture {
    pub id: String,
    pub kind: String,
    pub capability: String,
    #[serde(default)]
    pub request: Value,
    #[serde(default)]
    pub expect: Value,
    #[serde(default)]
    pub cases: Vec<Value>,
    #[serde(default)]
    pub normalize: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum FixtureError {
    #[error("read {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("parse {path}: {source}")]
    Json {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
}

impl Fixture {
    /// # Errors
    /// Returns [`FixtureError::Io`] when the file cannot be read, or
    /// [`FixtureError::Json`] when its contents are not a valid fixture.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, FixtureError> {
        let path = path.as_ref();
        let bytes = std::fs::read(path).map_err(|source| FixtureError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let fixture: Fixture =
            serde_json::from_slice(&bytes).map_err(|source| FixtureError::Json {
                path: path.to_path_buf(),
                source,
            })?;
        Ok(fixture)
    }

    /// Request body as JSON.
    pub fn request_body(&self) -> &Value {
        &self.request["body"]
    }

    /// Request path (the endpoint the fixture drives).
    pub fn request_path(&self) -> &str {
        self.request["path"].as_str().unwrap_or_default()
    }

    /// Expected response body with the declared normalized fields removed.
    pub fn normalized_expect(&self) -> Value {
        self.normalize_value(self.expect.clone())
    }

    /// Apply this fixture's normalization to an arbitrary value.
    pub fn normalize_value(&self, value: Value) -> Value {
        strip_normalized(value, &self.normalize)
    }
}

/// Remove every object key named in `fields`, recursively.
pub fn strip_normalized(mut value: Value, fields: &[String]) -> Value {
    match &mut value {
        Value::Object(map) => {
            for field in fields {
                map.remove(field);
            }
            for child in map.values_mut() {
                *child = strip_normalized(child.clone(), fields);
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                *item = strip_normalized(item.clone(), fields);
            }
        }
        _ => {}
    }
    value
}

/// # Errors
/// Same conditions as [`Fixture::load`].
pub fn load_fixture(path: impl AsRef<Path>) -> Result<Fixture, FixtureError> {
    Fixture::load(path)
}

/// Load every `*.json` fixture in `directory`, sorted by id.
///
/// # Errors
/// Returns [`FixtureError::Io`] when the directory cannot be listed, or
/// [`FixtureError::Io`]/[`FixtureError::Json`] from loading any fixture file.
pub fn load_dir(directory: impl AsRef<Path>) -> Result<Vec<Fixture>, FixtureError> {
    let directory = directory.as_ref();
    let mut fixtures = Vec::new();
    let entries = std::fs::read_dir(directory).map_err(|source| FixtureError::Io {
        path: directory.to_path_buf(),
        source,
    })?;
    for entry in entries {
        let path = entry
            .map_err(|source| FixtureError::Io {
                path: directory.to_path_buf(),
                source,
            })?
            .path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("json") {
            fixtures.push(Fixture::load(&path)?);
        }
    }
    fixtures.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(fixtures)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn normalization_removes_declared_fields_recursively() {
        let value = json!({
            "id": "x",
            "created": 1,
            "choices": [{"id": "y", "text": "hi"}]
        });
        let normalized = strip_normalized(value, &["id".to_string(), "created".to_string()]);
        assert_eq!(normalized, json!({"choices": [{"text": "hi"}]}));
    }

    #[test]
    fn fixtures_load_sorted_by_id() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("tests")
            .join("parity")
            .join("fixtures");
        let fixtures = load_dir(dir).unwrap();
        assert!(fixtures.len() >= 10);
        let mut ids: Vec<_> = fixtures.iter().map(|fixture| fixture.id.clone()).collect();
        ids.sort();
        let loaded: Vec<_> = fixtures.iter().map(|fixture| fixture.id.clone()).collect();
        assert_eq!(ids, loaded);
    }

    #[test]
    fn case_table_fixtures_load_without_a_top_level_request() {
        // Regression: `response_helpers`/`tensor_raw`/`json_schema` carry a
        // `cases` array instead of top-level request/expect; the loader must
        // accept both shapes.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("tests")
            .join("parity")
            .join("fixtures");
        let fixtures = load_dir(dir).unwrap();
        let case_tables: Vec<_> = fixtures
            .iter()
            .filter(|fixture| !fixture.cases.is_empty())
            .collect();
        assert!(
            case_tables.len() >= 3,
            "the case-table fixtures are discovered: {:?}",
            case_tables
                .iter()
                .map(|fixture| &fixture.id)
                .collect::<Vec<_>>()
        );
        for fixture in case_tables {
            assert!(fixture.request.is_null(), "{}", fixture.id);
        }
    }
}
