use super::super::*;

/// A retaining rotation (daily/hourly/size) with `backup_count: 0` deletes
/// every rotated file: size mode rejects it at writer construction and the
/// daily/hourly cleanup deletes each archive on the sweep. Fail fast at
/// config validation instead of silently losing logs.
#[test]
fn validate_rejects_zero_backup_count_for_retaining_rotations() {
    for rotation in ["daily", "hourly", "size"] {
        let cfg: Config = serde_yaml::from_str(&format!(
            "logging:\n  rotation: {rotation}\n  backup_count: 0\n"
        ))
        .unwrap();
        let err = cfg
            .validate()
            .expect_err("a retaining rotation with 0 backups must be rejected");
        assert!(
            err.to_string().contains("logging.backup_count"),
            "error must name the field for {rotation}: {err}"
        );
    }
    // "none" keeps no backups, so backup_count is irrelevant there.
    let cfg: Config =
        serde_yaml::from_str("logging:\n  rotation: none\n  backup_count: 0\n").unwrap();
    cfg.validate().expect("rotation none ignores backup_count");
    // A retaining rotation with room for at least one archive is valid.
    for rotation in ["daily", "hourly", "size"] {
        let cfg: Config = serde_yaml::from_str(&format!(
            "logging:\n  rotation: {rotation}\n  backup_count: 3\n"
        ))
        .unwrap();
        cfg.validate()
            .unwrap_or_else(|e| panic!("{rotation} with backups must validate: {e}"));
    }
}

/// An unknown rotation string used to fall back to "none" with only an
/// eprintln (invisible to config-check). Reject it at validation instead.
#[test]
fn validate_rejects_unknown_log_rotation() {
    let cfg: Config = serde_yaml::from_str("logging:\n  rotation: weekly\n").unwrap();
    let err = cfg
        .validate()
        .expect_err("unknown rotation values must be rejected");
    assert!(
        err.to_string().contains("logging.rotation"),
        "error must name the field: {err}"
    );
    for rotation in ["none", "size", "daily", "hourly"] {
        let cfg: Config =
            serde_yaml::from_str(&format!("logging:\n  rotation: {rotation}\n")).unwrap();
        cfg.validate()
            .unwrap_or_else(|e| panic!("{rotation} must validate: {e}"));
    }
}
