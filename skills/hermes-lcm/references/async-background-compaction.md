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
- **Bare worker threads start with an empty `contextvars` context.** Profile secret scopes (e.g. `TIINY_API_KEY`) are contextvar-bound, so a job run on a bare `threading.Thread` raises `UnscopedSecretError` even though the key is present. Capture `contextvars.copy_context()` at `schedule()` time and run the job under `ctx.run(job)`. The same rule applies to delayed retry timers: capture the context at arm time, not in the timer thread.
- **The scheduler is event-driven only** (ingest, session bind). A batch left `pending`/`failed` with a future `next_retry_at` that elapses while the session is idle hangs until the next trigger — and a gateway restart discards in-flight schedules entirely. Arm a per-key delayed re-enqueue from the prep function's `finally` whenever a batch waits on a backoff (guard pause, failure, not-yet-due): one timer per key, re-arming replaces the previous timer, and `cancel_owner` must drop armed timers too. Bind recovery only reclaims expired `preparing` leases; it does not requeue `pending` batches.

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

## Debug logging

- `LCM_ASYNC_BACKGROUND_COMPACTION_DEBUG_LOGGING` (default off) gates decision logs: every schedule guard/dedup/follow-up, claim vs. new batch, guard pause, failure, leaf persist, retry-timer arm/fire, promotion outcome, and bind recovery. Enabling the flag must also surface the records: the host's root `agent.log` handler sits at INFO, so raising only the module logger's level still drops every DEBUG record. Attach a dedicated `FileHandler` filtered to this logger only (global `$HERMES_HOME/logs/agent.log`, stderr fallback) when the flag turns on, and remove it when it turns off. When checking whether to raise the logger level, use `getEffectiveLevel()`, not `logger.level` — the default `NOTSET` (0) is lower than `DEBUG`, so a `level > DEBUG` check never fires.

## Syncing a feature worktree with the installed tree

- The installed plugin may be a **linked worktree of the same repo** as the feature worktree, checked out on a different branch — `git worktree list` settles it before assuming two divergent clones. Do not hand-port a "live" fix: check `git merge-base` and `git rev-list --left-right --count` between the branches; when the live branch is a fast-forward descendant, stash uncommitted edits, `git merge --ff-only` the live branch into the feature worktree, then restore the stash. A same-named branch cannot be checked out in two worktrees at once, so push new work to the live branch explicitly and fast-forward the installed worktree with `git merge --ff-only origin/<live-branch>` after fetching (preserving its pre-existing uncommitted skill/uv.lock edits). Re-verify line numbers cited from the other tree after the sync — they shift.

## Diagnosing a stalled backlog

- Pending batches with `failure_count=0`, `next_retry_at=NULL`, `last_error=NULL` are **not** in backoff: the single worker (`_max_workers = 1` default) may still be inside one chunk. Check the last `leaf … persisted` line against the last `worker starting job` line, and treat `schedule, key … active; storing follow-up` as "job still running", not a new pass.
- `_summarize_leaf_chunk_with_rescue` retries up to 3 shrinking attempts, each able to burn a full primary timeout plus a full fallback timeout (e.g. 300 s + 300 s), and the preparer records no failure until the rescue exhausts — so one slow chunk can starve every conversation for ~30 min with no DB trace of why. Verify summarizer health separately: a fast `/v1/models` response proves the endpoint is up, not that generation finishes within the timeout.

## Live verification

- After a gateway restart, prove the deployed code before claiming a fix works: compare `lcm_status` `runtime_identity.plugin_git_commit` against `git HEAD` (and `plugin_git_dirty` is false). The process loads the shared `~/.hermes/plugins/hermes-lcm` tree, but a restart is still required for any edit.
- With debug logging on, decision lines land in the **global** `~/.hermes/logs/agent.log`, not per-profile logs and not the journal. Inspect batch state directly with sqlite3 on the profile's `lcm.db` (`compaction_batches`: state, prepared/expected leaves, failure_count, next_retry_at, last_error).
- A batch rejected with `source_identity_mismatch` may be a legitimate transient: a source row can differ at the promotion instant (e.g. during a replay re-ingest) and match again moments later. Recompute the stored-leaf vs. live-row hashes before calling it a false positive; a genuinely mismatched leaf hash means the summary was computed over different content and the rejection is correct.
