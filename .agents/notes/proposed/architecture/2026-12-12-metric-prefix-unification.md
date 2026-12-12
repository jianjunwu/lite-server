# Agent Note: Unify the Prometheus metric prefix on liteserver_

Status: proposed

## Problem

The Prometheus surface carries two spellings of the same product name. Most
native families already use `liteserver_` (`liteserver_requests_total`,
`liteserver_streaming_ttft_seconds`, the process and worker families), while a
minority still use `lite_server_` (`lite_server_http_request_body_bytes`,
`lite_server_tokens_*`, `lite_server_kv_cache_utilization`,
`lite_server_accelerator_*`). Worker custom metrics inherit a third variation:
the core prepends `lite_server_`, and a counter whose declared name already
ends in `_total` is exported as `..._total_total`.

Operators cannot predict a family name from the documentation, and dashboards
must guess which prefix a given metric uses. The inconsistency is small but
user-visible on every scrape.

## Proposal

Unify every native Prometheus family on the `liteserver_` prefix. The rename is
a hard cut with no alias series: the old names stop being exported in 0.9.3.

- Rename the remaining `lite_server_` families to `liteserver_`
  (`http_request_body_bytes`, `prefill_ms`, `decode_ms`, `tokens_generated_total`,
  `tokens_input_total`, `tokens_output_total`, `kv_cache_utilization`, and the
  four `accelerator_*` families).
- Prefix the six ensemble families that were exported without any prefix
  (`ensemble_streaming_active`, `ensemble_autoload_wait_seconds`,
  `ensemble_pipeline_chain_depth`, `ensemble_pipeline_channel_saturation_seconds`,
  `ensemble_bidi_aggregate_bytes`, `ensemble_bidi_aggregate_seconds`) with
  `liteserver_` so the scheme has no exceptions.
- Export worker custom metrics from both the Python and Rust SDK paths as
  `liteserver_<name>`. Counters export as `liteserver_<name>_total`, and the
  `_total` suffix becomes idempotent: a declared name already ending in `_total`
  is not doubled, so `demo_predictions_total` becomes
  `liteserver_demo_predictions_total` rather than `_total_total`.
- Keep the GIE/EPP compatibility namespace `{namespace}:...` (default
  `liteserver`) separate. It is a compatibility surface, not part of the
  prefix scheme.
- Document the scheme in the observability reference and record the break in
  the migration guide and changelog.

`liteserver_` is the majority prefix, already used by the shipped dashboards,
the KEDA scaler documentation, and the GIE default namespace. Choosing
`lite_server_` instead would churn more than 60 existing families and the
external integrations that already query them.

## Alternatives considered

**Standardize on `lite_server_`.** Rejected: it is the minority spelling. It
would rename every already-correct family — 60+ series — and break the
dashboards, recording rules, and KEDA defaults that use `liteserver_` today,
trading a small inconsistency for a much larger migration.

**Emit both names as alias series during a deprecation window.** Rejected for
this line: duplicate series double scrape and storage cost, and each alias must
be maintained in every recording path. The project is pre-1.0 and already ships
deliberately breaking releases with a migration guide, so a hard rename is the
cheaper, simpler contract.

**Special-case only the `_total_total` bug and leave the prefix split.** Rejected:
it fixes the most visible symptom but leaves operators unable to predict family
names. Both changes are user-visible and belong in one migration entry.

## Acceptance criteria

- Every native Prometheus family starts with `liteserver_`; no `lite_server_`
  metric family is exported.
- Python and Rust worker custom metrics export as `liteserver_<name>`, counters
  as `liteserver_<name>_total`, with no double `_total`.
- The observability reference documents the prefix scheme, the GIE/EPP
  compatibility namespace, and the distinction from the `lite_server::audit`
  tracing target.
- The changelog and migration guide (M27) list every renamed family and tell
  operators to update dashboards, recording rules, and alerts; no alias series
  are promised.
- No HTTP, gRPC, or worker protobuf schema change.

## Risks

- **Dashboard and alert breakage.** Existing queries over `lite_server_`-prefixed
  series return no data after upgrade. The migration guide and changelog make
  this explicit; there is no in-product alias, so the mitigation is
  documentation, not compatibility code.
- **Silent under-counting.** A missed recording rule does not fail loudly; it
  graphs as an empty series. Listing every renamed family in M27 is the
  mitigation.
- **Custom-metric naming surprise.** Authors who adapted to the old
  `_total_total` output may now expect a doubled suffix. The idempotent rule is
  documented in `register_metric` and the model-authoring guide.
- **GIE/EPP confusion.** The `{namespace}:...` families look adjacent but are a
  separate namespace. The docs call out that the rename does not touch them.
