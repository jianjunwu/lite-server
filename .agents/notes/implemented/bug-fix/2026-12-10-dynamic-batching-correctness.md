# Agent Note: Dynamic batching correctness fixes

Status: implemented

## Problem

A focused review of the existing inference queue found correctness gaps in
synthetic timeout responses, queue-timeout enforcement, and sequence affinity
when unrelated sequences share a batch. It also found smaller mismatches in
stream-permit accounting, retry exclusion, and user-facing scheduling
documentation. These were defects in the existing dynamic batcher, not a
reason to replace its policy or import Triton's scheduler.

The most serious gap converted an exhausted worker timeout into a response with
an unrecognized status and no HTTP status code. Both unary transports then
rendered success. Queue-timeout rejection was checked only at channel dequeue,
so time spent in the batch buffer or waiting for a replacement worker was not
covered. The collector could also place requests with conflicting registered
sequence affinities into one batch, forcing an avoidable migration; recording
the worker that actually serves each sequence is correct and needed to remain.

## Decision

Fix the confirmed defects incrementally, with transport- or queue-level
regression tests preceding each behavioral change:

- Carry a structured 504 response through the existing numeric-status error
  convention, so native HTTP returns 504 and gRPC returns DeadlineExceeded
  instead of rendering an unknown timeout status as success.
- Apply queue-timeout rejection to the complete enqueue-to-first-execution
  interval. The collector wakes at the earliest queue expiry as well as the
  batch deadline, and dispatch filters expired items individually at entry and
  during replacement-worker waits. Retries after an execution attempt remain
  governed by request timeout and retry policy.
- Anchor the replacement window at wait entry while recomputing only surviving
  items' request deadlines. Removed items cannot shorten a fresh batchmate's
  wait, and a disabled request timeout cannot make the replacement window
  slide forward forever.
- Track the open batch's registered sequence worker incrementally. A candidate
  mapped to a different worker flushes the open batch; unmapped sequences and
  unanimous mappings still batch. Each candidate costs at most one registry
  lookup rather than rescanning the open batch.
- Make unlimited stream permits record whether acquire actually counted them,
  and make dispatch errors carry an optional worker index so only real worker
  failures enter the retry exclusion set.
- Document the implemented priority clamp, total-attempt `max_retries`
  semantics, backlog-sensitive `batch_timeout`, and full queue-timeout scope
  across authoritative docs, CLI help, generated config, and examples.

Do not tune allocation, cloning, task-spawn, or worker-scan hot paths until a
queue benchmark demonstrates a material problem. Those observations remain
performance hypotheses, not measured defects.

## Alternatives considered

**Split every batch by sequence affinity.** Rejected: it reduces batching
opportunities for stateless models without a routing conflict. Only a
conflicting registered affinity flushes the open batch; recording the actual
handler remains correct, including retries and deliberate load fallback.

**Preserve old mappings after a mixed batch executes elsewhere.** Rejected:
the registry records the last actual handler, which may now hold the sequence's
execution state. Preventing the conflicting batch is the correctness fix;
leaving stale mappings would merely hide the migration.

**Rescan the open batch for every affinity candidate.** Rejected during review:
even traffic without sequence IDs would pay quadratic meta checks as the batch
grew. Incremental collector state gives the same conflict boundary with
constant work per candidate.

**Recompute the entire replacement deadline on every poll.** Rejected after a
regression test exposed the sliding window. The replacement anchor is fixed;
only per-item deadlines derived from surviving items are recomputed.

**Change `max_retries` to mean retries after the first attempt.** Rejected:
deployed configurations rely on the current total-attempt bound, and altering
it changes latency and failure behavior under load. Documentation now states
the existing semantics explicitly.

**Add every suspected optimization alongside the fixes.** Rejected: unrelated
hot-path changes would obscure regression attribution and lack benchmark
justification.

## Consequences

- Timeout callers receive an explicit failure rather than an empty successful
  response, and request metrics reflect the failure family.
- `queue_timeout_action=reject` bounds scheduler waiting, including time in a
  partially formed batch and replacement waits. Fresh batchmates continue in
  order when only some items expire.
- Replacement waits expire even with request timeout disabled, and abandoned
  or rejected items no longer impose their earlier deadlines on survivors.
- Conflicting registered sequence affinities form separate batches;
  non-conflicting requests retain batching opportunities, and execution still
  records the actual handler for every sequence. Affinity remains best-effort
  if concurrent dispatches change registry state after collection.
- Unlimited stream-permit drops no longer underflow their counter, and
  synthetic no-worker failures no longer exclude worker zero from retries.
- Existing retry counts and client-priority safety rules remain backward
  compatible; their exact semantics are visible in docs, CLI help, generated
  configuration, and the overload example.

## Verification

Each behavioral fix landed with a regression test demonstrated to fail without
it. Coverage includes final HTTP/gRPC status rendering, batch buffering,
replacement waits, partially expired batches, abandoned batchmates, retry
attempts, conflicting and non-conflicting sequence affinities, and limited and
unlimited stream permits.

- `cargo test -p engine -p transport-http -p transport-grpc --lib`: 1182
  engine, 599 HTTP, and 234 gRPC tests passed (two engine tests ignored).
- `cargo test -p engine --lib inference_queue`: 180 focused queue tests passed.
- `.venv/bin/python -m pytest python/tests/test_init_generator.py python/tests/test_cli.py`:
  116 tests passed after the CLI and generated-config wording changes.
- `cargo clippy --all-targets --all-features -- -D warnings`, `cargo fmt`, and
  the architecture, file-size, comment-language, and Agent Notes gates.
- No full real-server suite or queue performance benchmark was run; the new
  tests exercise production handlers and queue logic with isolated in-process
  workers and transports. No optimization was made without benchmark evidence.
