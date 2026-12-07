//! The single configuration resolver.

use std::collections::BTreeSet;
use std::path::PathBuf;

use super::{load_config, CliOverrides, Config, ConfigResult};

/// Where the raw configuration came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigSource {
    /// No config file was supplied; built-in defaults were used.
    Defaults,
    /// The configuration was loaded from this path.
    File(PathBuf),
}

/// Configuration resolved once at composition.
///
/// The resolver owns the single precedence path: file (or defaults) → CLI
/// overrides → validation. Use cases receive the resolved [`Config`] through
/// [`Self::config`]; nothing downstream re-applies overrides or re-validates.
#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    config: Config,
    source: ConfigSource,
    cli_overridden: BTreeSet<String>,
}

impl ResolvedConfig {
    /// Apply CLI overrides to an in-memory config and validate the result.
    ///
    /// # Errors
    ///
    /// Returns [`crate::config::ConfigError::Invalid`] when the merged configuration fails
    /// [`Config::validate`].
    pub fn resolve(config: Config, cli: &CliOverrides) -> ConfigResult<Self> {
        Self::resolve_with_source(config, cli, ConfigSource::Defaults)
    }

    /// Load (or default) the configuration, apply CLI overrides, and validate.
    ///
    /// # Errors
    ///
    /// Returns a read/parse error from [`load_config`], or
    /// [`crate::config::ConfigError::Invalid`] when the merged configuration fails
    /// validation.
    pub fn load(path: Option<&str>, cli: &CliOverrides) -> ConfigResult<Self> {
        match path {
            Some(path) => {
                let config = load_config(path)?;
                Self::resolve_with_source(config, cli, ConfigSource::File(path.into()))
            }
            None => Self::resolve_with_source(Config::default(), cli, ConfigSource::Defaults),
        }
    }

    fn resolve_with_source(
        mut config: Config,
        cli: &CliOverrides,
        source: ConfigSource,
    ) -> ConfigResult<Self> {
        config.apply_overrides(cli);
        config.validate()?;
        Ok(Self {
            config,
            source,
            cli_overridden: cli.overridden_paths(),
        })
    }

    /// The validated configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Consume the resolution and return the validated configuration.
    pub fn into_config(self) -> Config {
        self.config
    }

    /// Where the raw configuration came from.
    pub fn source(&self) -> &ConfigSource {
        &self.source
    }

    /// Dot-paths forced by CLI overrides, for source attribution.
    pub fn cli_overridden(&self) -> &BTreeSet<String> {
        &self.cli_overridden
    }
}
