//! Runtime log-level control: the composition-root half of the `/v2/logging`
//! seam. Wraps the reload handles of the filters `logging::init` installs and
//! exposes them through the transport-neutral
//! [`LogLevelControl`] trait, so no tracing-subscriber generics cross the
//! crate boundary.

use super::default_directives;
use std::sync::{Arc, Mutex, OnceLock};
use tracing_subscriber::EnvFilter;
use transport_common::log_control::{LogLevel, LogLevelControl};

/// A filter reload closure with the layer generics erased. The init path
/// captures the typed `reload::Handle` (whose subscriber parameter is an
/// unnameable layered type) inside the closure; the control only ever passes
/// a rebuilt `EnvFilter` through it.
type FilterReload = Box<dyn Fn(EnvFilter) -> Result<(), String> + Send + Sync>;

/// Runtime control over the filters `logging::init` installed.
///
/// The main filter and the info-file filter are reloaded as one logical
/// update; the error-file filter is deliberately not reachable from here —
/// it stays error-only regardless of the runtime level.
pub struct RuntimeLogControl {
    main_reload: FilterReload,
    info_reload: Option<FilterReload>,
    level: Mutex<LogLevel>,
    env_locked: bool,
    log_file: Option<String>,
}

impl RuntimeLogControl {
    pub(super) fn new(
        initial: LogLevel,
        env_locked: bool,
        log_file: Option<String>,
        main_reload: FilterReload,
        info_reload: Option<FilterReload>,
    ) -> Self {
        Self {
            main_reload,
            info_reload,
            level: Mutex::new(initial),
            env_locked,
            log_file,
        }
    }

    #[must_use]
    pub fn current_level(&self) -> LogLevel {
        *self.level.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[must_use]
    pub fn env_locked(&self) -> bool {
        self.env_locked
    }

    #[must_use]
    pub fn log_file(&self) -> Option<String> {
        self.log_file.clone()
    }

    /// # Errors
    /// Returns a human-readable message when the level is env-locked or a
    /// filter reload failed (with the sibling filter rolled back).
    pub fn set_level(&self, level: LogLevel) -> Result<(), String> {
        if self.env_locked {
            return Err(
                "the log level is pinned by a valid RUST_LOG environment variable; \
                 unset RUST_LOG and restart to make it adjustable at runtime"
                    .to_string(),
            );
        }
        let mut current = self.level.lock().unwrap_or_else(|e| e.into_inner());
        let previous = *current;
        // Info-file filter first, main filter second: when the main reload
        // fails the info filter is rolled back, so the pair either moves
        // together or reports the inconsistency — it never silently splits.
        if let Some(info_reload) = &self.info_reload {
            info_reload(filter_for_level(level))
                .map_err(|e| format!("failed to update the info-file log filter: {e}"))?;
        }
        if let Err(e) = (self.main_reload)(filter_for_level(level)) {
            if let Some(info_reload) = &self.info_reload {
                if let Err(rollback) = info_reload(filter_for_level(previous)) {
                    return Err(format!(
                        "failed to update the main log filter ({e}) and rolling the \
                         info-file filter back failed too ({rollback}); log filters \
                         are inconsistent — restart the server"
                    ));
                }
            }
            return Err(format!("failed to update the main log filter: {e}"));
        }
        *current = level;
        Ok(())
    }
}

impl LogLevelControl for RuntimeLogControl {
    fn current_level(&self) -> LogLevel {
        self.current_level()
    }

    fn set_level(&self, level: LogLevel) -> Result<(), String> {
        self.set_level(level)
    }

    fn env_locked(&self) -> bool {
        self.env_locked()
    }

    fn log_file(&self) -> Option<String> {
        self.log_file()
    }
}

/// The filter a runtime level change installs: the same directive shape the
/// startup path builds (server targets at the level, noisy dependencies
/// pinned, the audit target re-pinned to info), so a network update can
/// never silence the control-plane audit trail.
fn filter_for_level(level: LogLevel) -> EnvFilter {
    EnvFilter::new(default_directives(level.as_str()))
}

/// The control of the FIRST successfully installed subscriber. A re-`serve`
/// in the same process must reuse it: a freshly built control would hold
/// reload handles into a subscriber that was never installed and report
/// updates that do nothing.
static INSTALLED: OnceLock<Arc<RuntimeLogControl>> = OnceLock::new();

pub(super) fn installed() -> Option<Arc<RuntimeLogControl>> {
    INSTALLED.get().cloned()
}

/// Hand out the control for this `logging::init` call.
///
/// - `installed_subscriber`: this call's `try_init` succeeded — the process
///   subscriber is ours; store (or, defensively, reuse) the control.
/// - otherwise the global subscriber was already taken: a re-serve (our own
///   first subscriber — the slot is filled, reuse its control) or an
///   external subscriber (slot empty — no control exists, `None`; the
///   endpoint reports 503 rather than fake success).
fn resolve(
    installed_subscriber: bool,
    slot: &OnceLock<Arc<RuntimeLogControl>>,
    build: impl FnOnce() -> RuntimeLogControl,
) -> Option<Arc<RuntimeLogControl>> {
    if installed_subscriber {
        Some(slot.get_or_init(|| Arc::new(build())).clone())
    } else {
        slot.get().cloned()
    }
}

pub(super) fn resolve_installed(
    installed_subscriber: bool,
    build: impl FnOnce() -> RuntimeLogControl,
) -> Option<Arc<RuntimeLogControl>> {
    resolve(installed_subscriber, &INSTALLED, build)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A control whose reload closures record the levels they were asked to
    /// install; `fail_main` / `fail_info` script the failure arms.
    struct Recorder {
        main: Arc<Mutex<Vec<String>>>,
        info: Arc<Mutex<Vec<String>>>,
        fail_main: bool,
        fail_info: bool,
    }

    impl Recorder {
        fn new() -> Self {
            Self {
                main: Arc::new(Mutex::new(Vec::new())),
                info: Arc::new(Mutex::new(Vec::new())),
                fail_main: false,
                fail_info: false,
            }
        }

        fn control(&self, env_locked: bool) -> RuntimeLogControl {
            let main = self.main.clone();
            let info = self.info.clone();
            let fail_main = self.fail_main;
            let fail_info = self.fail_info;
            RuntimeLogControl::new(
                LogLevel::Info,
                env_locked,
                Some("/var/log/server.log".to_string()),
                Box::new(move |filter| {
                    main.lock().unwrap().push(hint(&filter));
                    if fail_main {
                        Err("main reload boom".to_string())
                    } else {
                        Ok(())
                    }
                }),
                Some(Box::new(move |filter| {
                    info.lock().unwrap().push(hint(&filter));
                    if fail_info {
                        Err("info reload boom".to_string())
                    } else {
                        Ok(())
                    }
                })),
            )
        }
    }

    /// A stable, comparable rendering of a filter: the full directive string
    /// (`max_level_hint` cannot discriminate here — the pinned audit
    /// directive keeps it at INFO for every level at or below info).
    fn hint(filter: &EnvFilter) -> String {
        filter.to_string()
    }

    #[test]
    fn set_level_reloads_main_and_info_filters_together() {
        let rec = Recorder::new();
        let control = rec.control(false);
        control.set_level(LogLevel::Debug).unwrap();
        assert_eq!(control.current_level(), LogLevel::Debug);
        let main = rec.main.lock().unwrap();
        let info = rec.info.lock().unwrap();
        assert_eq!(main.len(), 1, "main filter reloaded once: {main:?}");
        assert_eq!(info.len(), 1, "info filter reloaded once: {info:?}");
        assert_eq!(main[0], info[0], "both filters moved to the same level");
        assert!(
            main[0].contains("=debug"),
            "the new filter is at debug: {main:?}"
        );
    }

    /// Every filter the control installs must re-pin the audit target — an
    /// `off` update that also silenced `lite_server::audit` would erase the
    /// control-plane trail exactly when an operator is changing state.
    #[test]
    fn rebuilt_filters_keep_the_audit_target_at_info_even_when_off() {
        for level in [LogLevel::Off, LogLevel::Error, LogLevel::Warn] {
            let filter = filter_for_level(level);
            let targets = super::super::tests::capture_targets(filter, || {
                crate::audit::control_plane(
                    None,
                    &crate::access_control::AccessControl::default(),
                    crate::callback::Protocol::Http,
                    "logging_update",
                    "-",
                    None,
                    "details",
                );
            });
            assert!(
                targets.iter().any(|t| t == "lite_server::audit"),
                "the audit record must survive level {level}: {targets:?}"
            );
        }
    }

    #[test]
    fn set_level_failure_on_info_filter_leaves_main_untouched() {
        let mut rec = Recorder::new();
        rec.fail_info = true;
        let control = rec.control(false);
        let err = control.set_level(LogLevel::Error).unwrap_err();
        assert!(err.contains("info-file"), "{err}");
        assert!(
            rec.main.lock().unwrap().is_empty(),
            "the main filter must not move when the info filter failed"
        );
        assert_eq!(
            control.current_level(),
            LogLevel::Info,
            "a failed update must not change the reported level"
        );
    }

    /// The partial-failure arm: the info filter moved, the main reload
    /// failed — the control must roll the info filter back to the previous
    /// level instead of leaving the two filters disagreeing silently.
    #[test]
    fn set_level_main_failure_rolls_the_info_filter_back() {
        let mut rec = Recorder::new();
        rec.fail_main = true;
        let control = rec.control(false);
        let err = control.set_level(LogLevel::Error).unwrap_err();
        assert!(err.contains("main"), "{err}");
        let info = rec.info.lock().unwrap();
        assert_eq!(info.len(), 2, "apply + rollback: {info:?}");
        assert_ne!(
            info[0], info[1],
            "the rollback restores the previous filter"
        );
        assert_eq!(
            control.current_level(),
            LogLevel::Info,
            "a rolled-back update must not change the reported level"
        );
    }

    #[test]
    fn set_level_is_refused_when_env_locked() {
        let rec = Recorder::new();
        let control = rec.control(true);
        let err = control.set_level(LogLevel::Debug).unwrap_err();
        assert!(err.contains("RUST_LOG"), "{err}");
        assert!(rec.main.lock().unwrap().is_empty());
        assert!(rec.info.lock().unwrap().is_empty());
        assert_eq!(control.current_level(), LogLevel::Info);
    }

    #[test]
    fn getters_expose_the_construction_state() {
        let rec = Recorder::new();
        let control = rec.control(false);
        assert_eq!(control.current_level(), LogLevel::Info);
        assert!(!control.env_locked());
        assert_eq!(control.log_file().as_deref(), Some("/var/log/server.log"));
        let trait_view: &dyn LogLevelControl = &control;
        assert_eq!(trait_view.current_level(), LogLevel::Info);
        assert!(!trait_view.env_locked());
    }

    /// First install stores the control; a later call whose `try_init`
    /// failed (the re-serve path) must get the SAME control back and must
    /// not build a new one — a fresh control's reload handles would point at
    /// a subscriber that was never installed.
    #[test]
    fn re_serve_reuses_the_first_installed_control() {
        let slot = OnceLock::new();
        let builds = AtomicUsize::new(0);
        let first = resolve(true, &slot, || {
            builds.fetch_add(1, Ordering::SeqCst);
            Recorder::new().control(false)
        })
        .expect("the installing call gets a control");
        let second = resolve(false, &slot, || {
            builds.fetch_add(1, Ordering::SeqCst);
            Recorder::new().control(false)
        })
        .expect("the re-serve call reuses the stored control");
        assert!(
            Arc::ptr_eq(&first, &second),
            "re-serve must reuse the first control, not mint a new one"
        );
        assert_eq!(builds.load(Ordering::SeqCst), 1, "no throwaway control");
    }

    /// An external subscriber owns the process and no control was ever
    /// stored: the endpoint must report unavailability, never fake success.
    #[test]
    fn externally_owned_subscriber_yields_no_control() {
        let slot = OnceLock::new();
        let control = resolve(false, &slot, || {
            panic!("an external subscriber must not trigger a control build")
        });
        assert!(control.is_none());
    }
}
