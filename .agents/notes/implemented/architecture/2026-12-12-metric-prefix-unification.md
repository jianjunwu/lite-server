# Agent Note: Unify the Prometheus metric prefix on liteserver_

Status: implemented

## Problem

The Prometheus surface carried two spellings of the same product name. Most
native families used `liteserver_`, while a minority still used `lite_server_`,
six ensemble families had no prefix at all, and worker custom metrics inherited
`lite_server_` with a doubled `_total` when the declared counter name already
ended in that suffix. Operators could not predict a family name from the
documentation, and dashboards had to guess.

## Decision

Every native Prometheus family and every worker-declared custom family shares
the `liteserver_` prefix.

- The remaining `lite_server_` families were renamed: `http_request_body_bytes`,
  `prefill_ms`, `decode_ms`, `tokens_generated_total`, `tokens_input_total`,
  `tokens_output_total`, `kv_cache_utilization`, and the four `accelerator_*`
  families.
- The six ensemble families that were exported without any prefix gained it:
  `ensemble_streaming_active`, `ensemble_autoload_wait_seconds`,
  `ensemble_pipeline_chain_depth`, `ensemble_pipeline_channel_saturation_seconds`,
  `ensemble_bidi_aggregate_bytes`, and `ensemble_bidi_aggregate_seconds` are now
  `liteserver_ensemble_*`.
- Worker custom metrics from both the Python and Rust SDK paths export as
  `liteserver_<name>`. Counters export as `liteserver_<name>_total`, and the
  `_total` suffix is idempotent: a declared name already ending in `_total` is
  not doubled. The old `lite_server_demo_predictions_total_total` output from
  the custom-metrics example is gone.
- The naming policy lives in `crates/engine/src/metrics/naming.rs`
  (`METRIC_NAME_PREFIX`, `custom_family_name`). A registry-wide guard test in
  `crates/engine/src/metrics/mod.rs` asserts every gathered family starts with
  the prefix, with the GIE/EPP `{namespace}:name` compatibility families as the
  only documented exception.
- The rename is a hard cut: no alias series are emitted. Operators update
  dashboards, recording rules, and alerts according to
  `docs/migration.md` M27.

`liteserver_` is the majority prefix and was already used by the shipped
dashboards, the KEDA scaler documentation, and the GIE default namespace.
Choosing `lite_server_` instead would have churned more than 60 existing
families plus the external integrations that query them.

## Alternatives considered

**Standardize on `lite_server_`.** Rejected: it is the minority spelling. It
would rename every already-correct family and break the dashboards, recording
rules, and KEDA defaults that use `liteserver_` today, trading a small
inconsistency for a much larger migration.

**Emit both names as alias series during a deprecation window.** Rejected:
duplicate series double scrape and storage cost, and each alias must be
maintained in every recording path. The project is pre-1.0 and already ships
deliberately breaking releases with a migration guide, so a hard rename is the
cheaper, simpler contract.

**Special-case only the `_total_total` bug and leave the prefix split.**
Rejected: it fixes the most visible symptom but leaves operators unable to
predict family names. Both changes are user-visible and belong in one migration
entry.

**Leave the six unprefixed ensemble families alone.** Rejected: the naming
guard would then need a second exception besides the GIE compatibility
namespace, and the scheme would keep a hole precisely where ensemble operators
look for metrics.

## Consequences

- Existing queries over `lite_server_*` or unprefixed `ensemble_*` series return
  no data after upgrade. There is no in-product alias, so the mitigation is the
  changelog and M27, not compatibility code.
- Model authors who declared custom metrics must update dashboards to
  `liteserver_<name>`; counters declared with or without `_total` now land on
  the same single-`_total` family.
- The GIE/EPP compatibility namespace `{namespace}:...` (default `liteserver`)
  is unchanged, as is the `lite_server::audit` tracing target.
- The guard test prevents a future family from escaping the namespace without a
  deliberate exception, and `metrics::naming` is the single construction point
  for worker-declared names.
- No HTTP, gRPC, worker protobuf, or configuration schema changed; only
  Prometheus series names and their documentation moved.
