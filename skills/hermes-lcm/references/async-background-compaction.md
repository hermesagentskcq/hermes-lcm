# Async/background compaction — implementation invariants

Normative source: `docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md` (rules ABC-1…23, §3.5–§3.8, §7 cutover gate). The design spike `docs/async-background-compaction.md` is superseded. Feature is default-off; when disabled, `compress()` is synchronous end-to-end and no async tables are created.

## Preparation lifecycle (§3.5)

- **Monotonic prep frontier (ABC-6).** A new batch starts beyond `max(lifecycle frontier, frontier_end of every active pending/preparing/ready/promoting batch for the conversation)`. Apply the frontier filter at claim time even when eligibility was precomputed in the trigger thread — a precomputed prefix is stale by worker time and will re-prepare a covered range.
- **Resume is bounded.** Recompute chunking only over the stored `[frontier_start, frontier_end]` range (frontier = `start - 1`, upper bound = `end`); skip covered chunks. A grown eligible prefix must not add leaves beyond `frontier_end`.
- **Readiness is `==`, never `>=`.** Mark `ready` only when `prepared_leaf_count == expected_leaf_count` and no pending chunks remain; promotion enforces the same equality, so a `>=` mark produces a ready batch promotion then rejects.
- **Failure semantics (§3.5(5)).** One summary failure stops the pass: increment the consecutive `failure_count`, store `last_error`, set `next_retry_at` from the retry backoff, return the batch to `pending`. At 3 consecutive failures the batch becomes `failed`. A `pending`/`failed` batch is claimable only after `next_retry_at` elapses; `failed` batches are retried only after backoff and only when the shared spend guard permits. Reset `failure_count` to 0 when any leaf completes.
- **Guard/circuit pause (ABC-14).** Before each chunk, check the shared `SummarySpendGuard.allows()` and `SummaryCircuitBreaker.allows(summary_model)`. When either says no, pause: batch back to `pending` with `next_retry_at`, no `failure_count` increment, no summarizer call. Sealed-parent condensation pauses the same way (batch stays leaf-only ready). Foreground still converges via deterministic L3 rescue; background does not fall back to truncation.
- **Atomic claims (ABC-8).** Resume claims via a conditional `UPDATE ... WHERE state IN ('pending','failed') AND (next_retry_at IS NULL OR next_retry_at <= now)` and require `rowcount == 1`. Live-leased `preparing` rows are never reclaimed (expired leases are reclaimed first). The `max_batches` check and new-batch insert share one `BEGIN IMMEDIATE` transaction. Refresh `lease_expires_at` before each chunk so a long prep is not reclaimed mid-flight.
- **Continuity (ABC-15).** The previous pending leaf travels into the next chunk's `focus_topic` as continuity context; record `derived_from_store_ids` for the whole eligible range, not just the first store id.

## Worker isolation (ABC-16)

- Compute eligibility and the store-id mapping in the **trigger thread** (bind/ingest) and hand the worker an immutable snapshot plus precomputed eligibility. The worker uses only private SQLite connections and the snapshot — never the engine's live `_store`/`_dag`/`_lifecycle`.
- Never mutate shared `_current_compress_store_ids_by_message_id` from a worker thread; pass an explicit `store_id_map` into `_summarize_leaf_chunk_with_rescue`.
- **Shutdown cancels active work (ABC-17).** `cancel_owner` must flag the owner's active job, not just drop queued jobs; the prep loop checks the flag between chunks and returns the batch to `pending`. `max_concurrent` is a real worker pool, configured at schedule time — a single worker silently caps concurrency at 1 regardless of config.

## Promotion (§3.6, ABC-9…ABC-13)

- The enabled check precedes `ensure_async_compaction_tables` — a disabled-flag direct call must not create feature tables (ABC-1).
- Pre-transaction `promoting` claim, then one `BEGIN IMMEDIATE` transaction. Re-read the batch inside the transaction and require state `promoting` before validating/publishing.
- Supersede only **strictly older** `pending`/`ready` batches in the conversation (`frontier_start_store_id <` the promoted batch's). Promoting an older batch must not kill a newer ready one.
- **Promotion trusts leaf identity hashes, not the insert-time `source_coverage_hash`.** That column is snapshotted when the batch is inserted and rewritten from the leaf hashes when the batch becomes ready. Source rows can change in place before a chunk is summarized. Reject `source_identity_mismatch` only when a stored leaf hash disagrees with the live row. A rejected ready batch is discarded and `compress()` would otherwise summarize that range again on the turn.
- **Do not start a synchronous leaf summary while any batch lease is still `preparing`.** That pass already holds the shared summary route. `compress()` returns without calling it; the worker keeps the backlog. An expired preparing lease does not block the foreground pass.

## Fingerprints and diagnostics (§3.4, §3.8)

- Route fingerprint keys on the **parsed** provider/model route when the model carries a `provider:model` or `provider/model` prefix, so separator-only spellings fingerprint identically; fall back to the raw model string.
- Doctor (warn-only, never `fail`): stale `preparing` judged by `lease_expires_at` (not `created_at`); ready batches whose live policy/route fingerprint no longer matches; `failed` batches past backoff with no retry scheduled; pending rows whose batch is missing.

## Testing this feature

- No production test hooks: no `leave_state`-style parameters, no `_publish_failure_hook` attributes. Seed state with direct SQL inserts (expired/live leases, ready batches) or monkeypatch a real dependency (`count_tokens` to inject a mid-publish failure and prove rollback).
- Tests exercising promotion paths must install a healthy `summarize_with_escalation` fixture. With the real escalation path, two provider failures open the shared circuit breaker and prep correctly pauses (ABC-14) — tests that relied on L3 fallback completing prep fail once the pause lands. Failure/backoff tests install their own patch and drive three attempts (backoff zeroed) to reach `failed`.
- Prove a "green" full suite honestly: record the pre-existing failure count with a stash comparison first; a suite at the pre-existing baseline is baseline-relative green, not green. The §7 cutover gate needs a clean review pass, the suite result, and explicit operator approval — pushing the branch is not a cutover.
