"""profile config search.

Thin-shell architecture: ProfileEngine sits on top of BenchmarkEngine + all
targets, owning config application (Admin ReloadModel + server-side disk
re-read), search (nested grid / quick), constraint filtering, and
recommendations. Submodules:
- grid: nested-grid enumeration and declaration-state constraints
- config_writer: atomic config.yaml rewrite and backup/restore
- preflight: preflight gates
- checkpoint: trial records and campaign hashing
- engine: ProfileEngine main loop
"""
