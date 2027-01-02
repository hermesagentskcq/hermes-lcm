# Async/background compaction — Implementation Spec

**Status:** Draft
**Date:** 2027-01-01
**Repo:** `hermes-lcm` (plugin; host: `hermes-agent`)
**Supersedes / refines:** `docs/async-background-compaction.md` (upstream design spike). Where this spec and the design spike disagree, this spec wins; the spike's acceptance-test intent is preserved by §6 and Appendix C and the existing RED tests in `tests/test_async_background_compaction_design.py`.
**Scope:** Deployment-agnostic. This spec names no provider, model, context-window size, threshold value, or host deployment. It defines the mechanism for any LCM installation whose summarizer route is slow enough that synchronous summarization during a turn is a latency problem. Defaults are mechanism defaults, not deployment tunings.

## 1. Purpose and normative rules

Purpose: let LCM prepare summaries for the older, unprocessed raw backlog in the background, while the active (raw) context stays untouched, so that when foreground compaction eventually fires it publishes pre-made work instead of summarizing inline. Foreground compaction remains the only path that changes active context.

Each rule has a stable ID (`ABC-n`). "Must" is normative.

### 1.1 Default-off and storage hygiene

- **ABC-1** The feature is off by default. With the enable flag off, no background preparation runs, no promotion is attempted, no new tables are created, and all existing behaviour is unchanged.
- **ABC-2** Feature tables are additive named feature tables, created lazily only on the enabled path (the pattern used by `ensure_temporal_rollup_tables` and `ensure_embedding_tables` in `db_bootstrap.py`). Creating them must not change the core numeric `schema_version` stamp, so a database written by this build stays openable by a build without the feature.

### 1.2 Raw-context invariant

- **ABC-3** Background work must never mutate `summary_nodes`, the active replay context, compaction counts, lifecycle frontier markers, transcript-GC state, or placeholder-ledger state. Prepared summaries live only in the pending tables (§3.3).
- **ABC-4** Preparation operates only on raw messages outside the fresh tail at preparation time. The fresh tail is the boundary computed by the same `_fresh_tail_boundary()` logic foreground compaction uses (both the count bound and the token bound). The newest, still-growing context is never a preparation target.
- **ABC-5** Active readers default to canonical rows only: assembly, `lcm_grep` summary search, `lcm_expand`, `lcm_describe`, transcript GC, and doctor active-context integrity checks ignore pending rows. Pending rows are visible only through the async diagnostics surface (§3.8).

### 1.3 Prep frontier and no reprocessing

- **ABC-6** Preparation advances a monotonic prep frontier per conversation. A batch always starts at the last prepared end store id plus one (or at the first unprepared eligible store id); store ids already covered by a `pending`, `preparing`, or `ready` batch are never re-summarized.
- **ABC-7** Preparation is resumable at leaf granularity: each completed leaf is persisted immediately, and a `preparing` batch resumes from its next uncovered range rather than restarting. A batch is `ready` only when `prepared_leaf_count == expected_leaf_count` and every expected range is covered exactly once.
- **ABC-8** At most one active batch per conversation may claim a given frontier range. Claims are enforced by batch state plus a lease expiry (`lease_expires_at`); an expired `preparing` claim may be reclaimed as `pending`. A single process-wide concurrency cap (§3.2) bounds simultaneous summarizer calls across all engines.

### 1.4 Promotion (foreground only)

- **ABC-9** Promotion is attempted only from the foreground `compress()` path, before any synchronous summarization for that invocation, when `should_compress_preflight()` has already decided compaction is wanted. Prepared work never publishes by itself.
- **ABC-10** Promotion runs in exactly one SQLite transaction on a single connection, opened with `BEGIN IMMEDIATE`. Canonical node inserts, lifecycle frontier advance, terminal batch state transitions (`promoted`/`rejected`/`superseded`), and superseding of older batches share that one transaction boundary. Promotion must not call helpers that commit on separate connections. The sole exception is the pre-transaction `promoting` claim write (§3.6), which exists only so a crash leaves a recoverable row; it publishes nothing. In-process markers (e.g. `_last_compacted_store_id`, `_compress_boundary_marker`, telemetry) update only after the transaction commits.
- **ABC-11** Inside the transaction, promotion validates: (1) the feature flag is still enabled; (2) the batch is `promoting` for this `conversation_id` and `session_id` (it was `ready` when the pre-transaction claim write marked it `promoting`); (3) live policy fingerprint equals the batch's; (4) live summary-route fingerprint equals the batch's; (5) the current lifecycle frontier equals the batch's expected start frontier; (6) the fresh-tail boundary still permits promoting the full prepared range — if only a prefix is safe, the batch is rejected (prefix promotion is out of scope for v1); (7) source rows exist, are ordered, and match every source identity hash; (8) pending nodes cover the full source range without gaps or overlaps; (9) no canonical `summary_nodes` already cover the same source ids. Any failure marks the batch `rejected` with a reason in a transaction that inserts no canonical nodes and advances no frontier, then foreground compaction falls back to the existing synchronous path.
- **ABC-12** On success, promotion inserts canonical nodes copied from pending rows, advances the lifecycle frontier to the promoted end store id, marks the batch `promoted`, and marks older pending/ready batches for the same conversation `superseded` — all in the one transaction. Assembly from canonical summaries happens only after commit.
- **ABC-13** If a foreground synchronous pass wins the race first, later promotion sees a frontier mismatch or canonical source overlap and rejects/supersedes the stale batch, leaving the foreground result intact. Promotion failure, summary failure, and backoff never create compaction debt that blocks foreground recovery.

### 1.5 Shared inference state

- **ABC-14** Background summarization uses the same `SummaryCircuitBreaker` and `SummarySpendGuard` instances as the foreground path (passed in, as the rollup worker does). Background calls count against the same spend budget. When the circuit is open or the spend guard is tripped, preparation pauses and backs off; the foreground path still converges through its existing deterministic rescue levels.
- **ABC-15** Background preparation derives its own focus topic at preparation time (or uses none), stores the derivation inputs, and includes the focus policy in the policy fingerprint. Foreground `focus_topic` arguments are never required for, and never block, preparation.

### 1.6 Worker placement and lifecycle

- **ABC-16** The worker lives inside `LCMEngine`, scheduled from existing entry points (session bind and ingest). No new host-contract hook is added. The worker operates through private SQLite connections and immutable snapshots (database path plus source-row snapshots), never through the engine's live `_store`/`_dag`/`_lifecycle` connections.
- **ABC-17** The scheduler is process-wide with per-conversation ownership and keys (the `_RollupMaintenanceScheduler` pattern). `shutdown()` drains or cancels owned work; `preparing` rows left by a crash are recovered on next bind per §3.6. Bypassed, ignored, and stateless sessions never prepare.
- **ABC-18** All new configuration goes through `ENV_FIELD_SPECS` in `config.py` (the single source of truth from which `from_env` and `presets` derive). No new config field may exist only as a dataclass attribute.

### 1.7 Phasing

- **ABC-19** Phase 1 is leaf-only promotion. Phase 2 adds pre-computed condensation for *sealed* fanin groups only: a parent may be prepared only when every leaf in its fanin group is `ready` in the same batch generation. Partial groups are never pre-condensed. Leaf and sealed-parent promotion commit in the same transaction.
- **ABC-20** Persisted prepared metadata is evidence to validate against live policy, never policy itself. A live config, threshold, or route change rejects prepared batches at promotion; it does not silently rewrite them.

### 1.8 Development and cutover

- **ABC-21** All work on this feature — spec, implementation, tests, and docs — happens on one dedicated branch, `feat/async-background-compaction`, branched from the tip of `fix/preserve-user-prompt-after-lcm-fold`, in an isolated git worktree (the working location) at `/media/nas0/repos/hermes-lcm-async-background-compaction`. No work on this feature is done in the installed plugin directory (`~/.hermes/plugins/hermes-lcm`), on any other branch, or on a detached HEAD. The first commit on the feature branch moves this spec into the worktree; no spec edits are made in the installed plugin directory thereafter.
- **ABC-22** The live gateway install is never edited, rebuilt, or restarted for this feature until the cutover gate (§7) passes. All development, test runs, and review happen in the worktree only.
- **ABC-23** Cutover is a single, deliberate step, taken only after the cutover gate (§7) passes and the operator explicitly approves it: the stable branch is merged into the installed location and the gateway is restarted once. Partial cutovers (schema-only, config-only, diagnostics-only) are not permitted. Pushing the feature branch to the fork's origin is not a cutover.

## 2. Current-state evidence

Verified against the repo at draft time (branch `fix/preserve-user-prompt-after-lcm-fold`, commit `2d9e5b6`). Observations, not prescriptions.

| Fact | Evidence |
|---|---|
| `compress()` is fully synchronous: ingest → select oldest chunk outside fresh tail → serial `_summarize_leaf_chunk_with_rescue()` loop → pre-compaction extraction/assertions → `_maybe_condense()` → assemble. | `compaction.py:368, 520–620, 768–812` |
| The host calls `should_compress_preflight()` once and then exactly one `compress()` if it returns true. | `~/.hermes/hermes-agent/agent/compaction/turn/preflight_flow.py:793` |
| The host `ContextEngine` contract has no background-worker, idle, or post-ingest hook. | `~/.hermes/hermes-agent/agent/context_engine/contract.py:185–376` |
| Per-turn ingest happens via the `post_llm_call` hook into `LCMEngine.ingest()`, sharing the `_ingest_messages` cursor with `compress()`. | `engine.py:1863` |
| Eligibility is decided by `_leaf_compaction_candidate_status()` (backlog outside the tail must reach a leaf chunk) and `_fresh_tail_boundary()`; deferred maintenance and threshold gates are separate. | `compaction.py:275–366`, `engine.py:2299` |
| Background precedent 1: process-wide `_RollupMaintenanceScheduler` with owner tracking, `drain_owner()`, scheduled from session bind; worker opens a private `SummaryDAG(db_path)`. | `engine.py:387–600, 2031–2078, 2131` |
| Background precedent 2: assertion extraction as a daemon thread given only `db_path` plus immutable snapshots, guarded by a process-wide `BoundedSemaphore(1)`. | `engine.py:5932–6010` |
| Feature tables are additive, lazily created, and do not bump the core `schema_version` (currently 5). | `db_bootstrap.py:41, 725–745, 1306–1330` |
| Canonical node insertion goes through `SummaryDAG.add_node()`; `nodes_fts` is maintained by triggers on `summary_nodes`. | `dag.py:115–155, 215, 247` |
| Lifecycle frontier advance is monotonic (`MAX(...)` in SQL) and session-checked. | `lifecycle_state.py:906–935` |
| `summarize_with_escalation()` takes `circuit_breaker` and `spend_guard` and always converges via deterministic level 3. | `escalation.py:63–186, 606–626` |
| Status is assembled in `LCMEngine.get_status()`, which extends the host `ContextEngine.get_status()` base (`contract.py:407`), and surfaced via `handle_tool_call("lcm_status")`; doctor runs via `lcm_tools.lcm_doctor`. | `engine.py:4261, 4293, 4358`; `contract.py:407` |
| `ENV_FIELD_SPECS` is the single source of truth for scalar `LCM_*` overrides; `from_env` and presets derive from it. | `config.py:305–340, 780–845`, `presets.py:9, 37–46` |
| The upstream design spike and 12 strict-xfail RED tests exist but no implementation: no `compaction_batches`/`pending_summary_nodes` tables and no `prepare_*`/`promote_*` methods in non-test code. | `docs/async-background-compaction.md`; `tests/test_async_background_compaction_design.py:19` |

## 3. Design

### 3.1 Components

- **Preparer** — engine-internal function that claims the next eligible frontier range, generates leaf (and, in Phase 2, sealed-parent) summaries into pending tables, and marks the batch `ready`. Invoked by the manual one-shot entry point (§3.5) or by the scheduler (§3.7).
- **Promoter** — foreground-only path inside `compress()` implementing §ABC-9..ABC-13.
- **Scheduler** — process-wide, owner-keyed, bounded queue (rollup-scheduler pattern) that enqueues prep work and enforces the concurrency cap and backpressure.
- **Pending store** — the two new tables (§3.3) plus `ensure_async_compaction_tables(conn)` in `db_bootstrap.py`, called only on the enabled path.

### 3.2 Configuration

All fields go through `ENV_FIELD_SPECS` (ABC-18). Defaults are mechanism defaults:

| Field | Env | Default | Meaning |
|---|---|---|---|
| `async_background_compaction_enabled` | `LCM_ASYNC_BACKGROUND_COMPACTION_ENABLED` | `false` | Enables the feature surface (tables, prep, promotion, diagnostics). |
| `async_background_compaction_worker_enabled` | `LCM_ASYNC_BACKGROUND_COMPACTION_WORKER_ENABLED` | `false` | Allows automatic scheduling. The manual one-shot preparer may still be called when the feature is enabled. |
| `async_background_compaction_max_batches` | `LCM_ASYNC_BACKGROUND_COMPACTION_MAX_BATCHES` | `2` | Backpressure cap: maximum non-terminal batches per conversation. |
| `async_background_compaction_max_concurrent` | `LCM_ASYNC_BACKGROUND_COMPACTION_MAX_CONCURRENT` | `1` | Maximum simultaneous background summarizer calls process-wide. |
| `async_background_compaction_retry_backoff_seconds` | `LCM_ASYNC_BACKGROUND_COMPACTION_RETRY_BACKOFF_SECONDS` | `300` | Cooldown after a summary failure before the batch is retried. |
| `async_background_compaction_stale_preparing_timeout_seconds` | `LCM_ASYNC_BACKGROUND_COMPACTION_STALE_PREPARING_TIMEOUT_SECONDS` | `900` | A `preparing` batch older than this (or past its lease) is reclaimable. |

Reader filters must still exclude pending rows if rows exist after the flag is later disabled (ABC-5 is unconditional).

### 3.3 Storage

`compaction_batches` — one row per prepared generation:

`batch_id TEXT PK`, `conversation_id`, `session_id`, `state` (`pending`/`preparing`/`ready`/`promoting`/`promoted`/`rejected`/`failed`/`superseded`), `frontier_start_store_id`, `frontier_end_store_id`, `fresh_tail_count`, `fresh_tail_max_tokens`, `leaf_chunk_tokens`, `policy_fingerprint`, `summary_route_fingerprint`, `source_coverage_hash`, `expected_leaf_count`, `prepared_leaf_count`, `failure_count`, `focus_topic`, `focus_derivation` (JSON: the derivation inputs stored per §ABC-15), `next_retry_at`, `last_error`, `lease_expires_at`, `created_at`, `updated_at`, `promoted_at`, `rejected_reason`. Indexes: `(conversation_id, state, created_at)`, `(session_id, state, created_at)`, `(next_retry_at, state)`.

`pending_summary_nodes` — prepared but non-canonical summaries:

`pending_id TEXT PK`, `batch_id`, `conversation_id`, `session_id`, `depth`, `summary`, `token_count`, `source_token_count`, `source_ids` (JSON array of store ids for depth 0, pending ids for depth > 0), `source_identity_hashes` (JSON array, aligned with `source_ids`), `source_range_start_store_id`, `source_range_end_store_id`, `previous_pending_ids`, `created_at`, `earliest_at`, `latest_at`, `expand_hint`. Index: `(batch_id, source_range_start_store_id)`. Depth > 0 rows are only produced for sealed groups (ABC-19). For depth > 0 rows, `source_ids` are pending ids of same-batch leaves (or parents), `source_range_start_store_id`/`source_range_end_store_id` are the union of the children's store ranges, and promotion validation checks that every referenced pending id exists in the same batch and is promoted in the same transaction — distinct from the depth-0 store-row identity-hash check in ABC-11(7).

Pending rows are never inserted into `summary_nodes`; canonical insertion happens only inside the promotion transaction, which is what makes the `nodes_fts` triggers and all canonical readers correct by construction.

### 3.4 Fingerprints

**Policy fingerprint** — hash of a normalized JSON object of every compaction-policy input that affects chunking or active-context semantics: protocol version (`async_compaction_protocol_v1`), `fresh_tail_count`, `fresh_tail_max_tokens`, `leaf_chunk_tokens`, dynamic-leaf-chunk enable/max, `context_threshold` and `threshold_tokens`, `ignore_message_patterns` plus their source, sensitive-pattern config, large-output externalization/stubbing settings that change serializer input, `custom_instructions`, `l2_budget_ratio`, `l3_truncate_tokens`, condensation fanin, `incremental_max_depth`, `cache_friendly_condensation_enabled`, and `cache_friendly_min_debt_groups` (the last four only when the batch contains depth > 0 rows), and the focus policy (§ABC-15).

**Summary-route fingerprint** — hash of the effective summarizer contract: `summary_model`, `summary_fallback_models` **in order**, parsed provider/model route when available, and plugin/protocol version. Timeout class is excluded (operational timing, not output contract).

**Source coverage hash** — for every source row in the prepared range, hash the canonical tuple `store_id | session_id | conversation_id | role | content_sha256 | tool_call_id | tool_calls_sha256 | tool_name | timestamp`. Promotion validates both the ordered `store_id` set and every identity hash (catches reconciliation, late ingest, externalization/GC rewrites, ordinal drift).

### 3.5 Preparation lifecycle

1. Resolve live config; skip entirely when disabled, bypassed, ignored, or stateless.
2. Slice the message list to the unprepared prefix (from the prep frontier store id onward) and evaluate `_leaf_compaction_candidate_status()` on that slice — the function takes only a message list, so the frontier is applied by slicing, not as a parameter; skip when no eligible range exists.
3. Create or resume a `pending`/`preparing` batch for the next frontier range (ABC-6, ABC-7), claiming it with a lease (`lease_expires_at` = claim time + `stale_preparing_timeout_seconds`). Respect `max_batches` (backpressure) and the concurrency cap.
4. Generate leaf summaries into `pending_summary_nodes` using the same serialization and summarizer route as foreground, with the previous pending leaf as continuity context where available, and the shared circuit breaker / spend guard (ABC-14). Derive the focus topic at preparation time from the chunk plus continuity context (OI-AB-2, decided) and store the derivation inputs; never wait for a foreground `focus_topic`. Yield immediately when the guard or circuit says no.
5. Mark `ready` only per ABC-7. On summary failure: increment `failure_count` (a consecutive-failure counter, reset to 0 when any leaf completes), store a compact `last_error`, set `next_retry_at` per backoff, and return the batch to `pending`. When `failure_count` reaches 3 the batch becomes `failed` (OI-AB-3, decided); a `failed` batch is retried only after its backoff has expired and only if the shared spend guard permits. Never write canonical state.

The manual entry point is `prepare_background_compaction_once(messages) -> BatchSummary | None` (returning `None` or a disabled-state summary when ABC-1 applies). Its signature, return dataclass, and `promote_prepared_compaction(batch_id, messages) -> PromotionResult` are pinned in Appendix C.

### 3.6 Promotion and recovery

Promotion follows §ABC-9..ABC-13 exactly, implemented before the leaf loop of `_compress_impl()`. Before opening the validation/publish transaction, promotion marks the batch `promoting` in a separate short write, so a crash between that write and the transaction leaves a recoverable `promoting` row (see Recovery below); the state transition to `promoted`/`rejected`/`superseded` happens only inside the single transaction of §ABC-10. If a batch promotes, the normal pass then continues on the remaining backlog (sweep and deferred-maintenance rules unchanged); if it rejects, the pass proceeds synchronously as today. `compress()` must not promote more than one batch per invocation. Phase 2 sealed parents are inserted in the same transaction, in depth order, children before parents (OI-AB-4, decided). No new host hook is added for host-side detached compaction: promotion relies on `BEGIN IMMEDIATE` busy handling, and lock contention aborts promotion and falls back to the synchronous path (OI-AB-6, decided).

Recovery on session bind: `promoting` rows with no committed canonical effect return to `ready` (revalidated at promotion) or are marked `rejected`; `preparing` rows past the stale timeout become `pending` (reclaimable); `ready` batches are left ready. Pending rows are never used by active context during recovery.

### 3.7 Scheduler, triggers, and shutdown

The scheduler is process-wide and owner-keyed by `(conversation_id, session_id)`. Triggers: session bind and ingest (post-`post_llm_call`), only when `worker_enabled` and the feature is enabled. The scheduler itself decides eligibility; triggers never summarize inline. `drain_async_compaction(timeout)` mirrors `drain_rollup_maintenance()`; `shutdown()` cancels owned queued work and closes its connections. A batch claim uses the lease, so a crashed worker's range is reclaimable after `stale_preparing_timeout_seconds`. Retention (OI-AB-7, decided): prune `superseded` and `failed` batches older than 24 h, or beyond the newest 50 terminal batches per conversation; `pending`, `preparing`, and `ready` batches are never pruned by retention.

### 3.8 Diagnostics

`get_status()` gains an `async_compaction` section (also returned by `get_async_compaction_status()`): `enabled`, `worker_enabled`, `pending_batches`, `preparing_batches`, `prepared_batches` (ready), `promoted_batches`, `rejected_batches`, `failed_batches`, `superseded_batches`, `pending_summaries`, `oldest_pending_age_seconds`, `last_rejected_reason`, `last_error`. Doctor reports `pass` when the feature is disabled (inert, zero counts) and `warn`, never `fail`, for async anomalies when enabled (OI-AB-8, decided): `preparing` batches older than `stale_preparing_timeout_seconds`, ready batches whose live fingerprint no longer matches, failed batches past backoff with no retry scheduled, and pending rows whose batch is missing.

### 3.9 Interactions

- **Threshold full sweep:** promotion is attempted first; a promoted batch counts as completed leaf work, and the sweep continues draining the remaining backlog under its existing deadline/pass caps.
- **Deferred maintenance:** promotion does not clear or set raw-backlog debt by itself; the foreground pass's existing debt handling runs as usual after promotion.
- **Cache-friendly condensation:** Phase 2 sealed-parent prep must not condense groups that cache-friendly policy would suppress; the policy fingerprint includes the relevant gates, and promotion re-checks them.
- **Large-output externalization / stubbing:** handled at ingest/store time, not by the preparer; the policy fingerprint covers the settings so a change rejects stale batches.
- **Extraction and assertions:** side work may be scheduled per chunk from the preparer (Phase 3, U-AB-7), reusing the existing best-effort paths; it is not required for promotion and never gates it.

## 4. Open Issues

Open Issues are defects or missing mechanisms in this spec, distinct from product questions (which carry defaults above). **All issues below are RESOLVED** — the recommended decision in each row was applied, and each decision is now normative in the section cited in its "Normative home" column. Do not reopen a row without new evidence; a reopened row returns here as a defect, not a preference.

| ID | Issue | Evidence | Decision (resolved) | Normative home | Lands in |
|---|---|---|---|---|---|
| OI-AB-1 | Exact trigger set for the worker (bind only, ingest only, both?). | §3.7; precedents schedule rollups on bind (`engine.py:2131`) and assertions inside `_compress_impl` (`compaction.py:786`). | **DECIDED:** Schedule on both bind and ingest; the scheduler decides eligibility. Triggers never summarize inline. | §3.7 | P1 |
| OI-AB-2 | Focus policy for background summaries. | Foreground derives focus in `_compress_impl` (`compaction.py:708`); prep has no turn. | **DECIDED:** Derive focus at prep time from the chunk plus continuity context, store the derivation, fingerprint the policy. | §ABC-15, §3.5(4) | P1 |
| OI-AB-3 | Terminal failure count and spend-guard accounting for prep. | `escalation.py:120–186` (guard); design spike gives backoff but no terminal count. | **DECIDED:** Background calls count against the shared guard. A batch becomes `failed` after 3 consecutive failures; `failed` batches are retried only after backoff and only if the guard permits. | §ABC-14, §3.5(5) | P1 |
| OI-AB-4 | Promotion of sealed parents together with their leaves. | `dag.py:529` (`get_uncondensed_at_depth`) groups canonical nodes; pending parents reference pending ids. | **DECIDED:** Promote leaves and sealed parents in the same transaction; parents are inserted after their leaves, in depth order. | §ABC-19, §3.6 | P2 |
| OI-AB-5 | Publish only a prefix when the tail boundary moved. | Design spike recommends reject in v1. | **DECIDED:** Reject the whole batch in v1. Prefix promotion is a later phase. | §ABC-11(6) | P0 (decision) |
| OI-AB-6 | Host-side detached compaction (gateway hygiene) interaction. | Host compaction has its own worker/lock machinery outside the plugin contract (§2). | **DECIDED:** No new host hook. Promotion relies on `BEGIN IMMEDIATE` busy handling; lock contention aborts promotion and falls back to the synchronous path. | §ABC-10, §3.6 | P1 |
| OI-AB-7 | Retention of terminal batches and pending rows. | No retention rule in the design spike. | **DECIDED:** Prune `superseded`/`failed` batches older than 24 h or beyond the newest 50 terminal batches per conversation. `pending`/`preparing`/`ready` are never pruned by retention. | §3.7 | P1 |
| OI-AB-8 | Doctor stale-`preparing` threshold and fingerprint-mismatch severity. | §3.8. | **DECIDED:** Use `stale_preparing_timeout_seconds`; disabled is `pass` (inert); anomalies `warn` only (never fail) for all async health checks. | §3.8 | P1 |

## 5. Phasing

- **P0 — Surface only:** schema + config + diagnostics (no summarization). With the feature disabled, compaction behaviour is identical to the pre-feature build; `lcm_status`/`lcm_doctor` gain only a zero-count `async_compaction` section.
- **P1 — Leaf prep and promotion:** manual preparer, atomic promotion, worker scheduler, recovery. The 12 RED tests go green.
- **P2 — Sealed condensation prep:** depth > 0 pending parents, same-transaction promotion.
- **P3 — Side-work migration:** extraction/assertions scheduled from the preparer. Optional; never blocks P0–P2.

## 6. Implementation Plan

A unit is not done until its new tests **and all prior tests** pass. The RED test module is strict-xfail: units that make individual tests pass must un-xfail those tests (per-test markers) as they land; U-AB-8 removes the module-level marker once all 12 pass.

| ID | Unit | Description | Depends on | Tests |
|---|---|---|---|---|
| U-AB-1 | Schema + config | `compaction_batches` / `pending_summary_nodes` DDL via `ensure_async_compaction_tables()` (additive, lazy); six fields in `LCMConfig` and `ENV_FIELD_SPECS`. Covers ABC-1, ABC-2, ABC-18. | — | Unit: disabled install creates no tables and `schema_version` stays 5; env parsing and preset derivation pick up the new fields. |
| U-AB-2 | Async diagnostics | `async_compaction` section in `get_status()` and `get_async_compaction_status()`; doctor async checks (pass when disabled, warn-only anomalies). Covers §3.8, OI-AB-8. | U-AB-1 | Unit: zero counts when disabled; counts reflect seeded batch states. |
| U-AB-3 | Manual leaf preparer | `prepare_background_compaction_once()` with private connection, claim/lease, resume, continuity context, shared guard/circuit breaker, failure backoff. Covers ABC-3, ABC-6, ABC-7, ABC-14, ABC-15, OI-AB-2, OI-AB-3. | U-AB-1 | RED: pending invisibility, failure/backoff, restart recovery; unit: resume does not re-summarize completed leaves. |
| U-AB-4 | Atomic promotion | Promotion path in `compress()` before the leaf loop; single-transaction publish; reject + fallback on any validation failure. Covers ABC-9..ABC-13, OI-AB-5, OI-AB-6. | U-AB-3 | RED: all atomic-promotion, stale-source/config/route/threshold, foreground-race, rollback, and all-or-nothing tests. |
| U-AB-5 | Worker scheduler | Process-wide owner-keyed scheduler, bind/ingest triggers, `drain_async_compaction()`, shutdown drain, retention pruning. Covers ABC-8, ABC-17, OI-AB-1, OI-AB-7. | U-AB-3 | Integration: worker_enabled schedules prep off-path; shutdown drains; double-claim impossible. |
| U-AB-6 | Sealed condensation prep | Depth > 0 pending parents for complete fanin groups; same-transaction leaf+parent promotion. Covers ABC-19, OI-AB-4. | U-AB-4 | Integration: partial groups wait; sealed parents promote atomically with leaves; cache-friendly suppression honoured. |
| U-AB-7 | Side-work migration (optional) | Schedule extraction/assertions per chunk from the preparer, reusing existing best-effort paths. Covers §3.9. | U-AB-5 | Integration: side work runs without promotion; failure of side work never blocks prep. |
| U-AB-8 | Docs and marker removal | Operator guide + skill references updated; module-level strict-xfail marker removed; design spike cross-linked as superseded. | U-AB-4, U-AB-6 | Full suite green with no xfails remaining for this feature. |

Phase-completion rule: P0 is complete when U-AB-1 and U-AB-2 pass with the feature disabled; P1 when U-AB-3..U-AB-5 pass and all 12 RED tests are un-xfailed; P2 when U-AB-6 passes; P3 (U-AB-7) is optional and never blocks P1/P2 acceptance. Phase completion is not cutover authorization; gateway cutover is governed only by the §7 cutover gate.

## 7. Cutover gate

Cutover (ABC-23) is allowed only when every criterion below is met and the operator explicitly approves it. Until then the live gateway install is untouched (ABC-22).

- U-AB-1 through U-AB-6 are complete (P1 and P2 done); U-AB-7 is optional and does not gate cutover.
- All 12 RED tests in `tests/test_async_background_compaction_design.py` are un-xfailed and passing, and the full plugin test suite is green in the worktree.
- Disabled-install behaviour is verified: no `compaction_batches`/`pending_summary_nodes` tables are created, `schema_version` stays 5, and status/doctor report zero counts with `pass`.
- A review pass over the final diff is clean, and §4 has no open issues.
- The feature branch is pushed to the fork's origin.

After cutover, verify the gateway with `lcm_status` and `lcm_doctor`. If verification fails, roll back by restoring the installed location to the pre-cutover commit and restarting the gateway once; record the pre-cutover commit before merging.

## Appendix A — DDL sketch

```sql
CREATE TABLE IF NOT EXISTS compaction_batches (
  batch_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, session_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','preparing','ready','promoting','promoted','rejected','failed','superseded')),
  frontier_start_store_id INTEGER NOT NULL, frontier_end_store_id INTEGER NOT NULL,
  fresh_tail_count INTEGER NOT NULL, fresh_tail_max_tokens INTEGER NOT NULL, leaf_chunk_tokens INTEGER NOT NULL,
  policy_fingerprint TEXT NOT NULL, summary_route_fingerprint TEXT NOT NULL, source_coverage_hash TEXT NOT NULL,
  expected_leaf_count INTEGER NOT NULL, prepared_leaf_count INTEGER NOT NULL DEFAULT 0,
  failure_count INTEGER NOT NULL DEFAULT 0, focus_topic TEXT, focus_derivation TEXT,
  next_retry_at REAL, last_error TEXT, lease_expires_at REAL,
  created_at REAL NOT NULL, updated_at REAL NOT NULL, promoted_at REAL, rejected_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_compaction_batches_conv_state ON compaction_batches(conversation_id, state, created_at);
CREATE INDEX IF NOT EXISTS idx_compaction_batches_session_state ON compaction_batches(session_id, state, created_at);
CREATE INDEX IF NOT EXISTS idx_compaction_batches_retry ON compaction_batches(next_retry_at, state);

CREATE TABLE IF NOT EXISTS pending_summary_nodes (
  pending_id TEXT PRIMARY KEY, batch_id TEXT NOT NULL REFERENCES compaction_batches(batch_id),
  conversation_id TEXT NOT NULL, session_id TEXT NOT NULL, depth INTEGER NOT NULL DEFAULT 0,
  summary TEXT NOT NULL, token_count INTEGER NOT NULL, source_token_count INTEGER NOT NULL,
  source_ids TEXT NOT NULL, source_identity_hashes TEXT NOT NULL,
  source_range_start_store_id INTEGER NOT NULL, source_range_end_store_id INTEGER NOT NULL,
  previous_pending_ids TEXT NOT NULL DEFAULT '[]',
  created_at REAL NOT NULL, earliest_at REAL, latest_at REAL, expand_hint TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_pending_summary_nodes_batch_range ON pending_summary_nodes(batch_id, source_range_start_store_id);
```

## Appendix B — Status shape

```json
"async_compaction": {
  "enabled": false, "worker_enabled": false,
  "pending_batches": 0, "preparing_batches": 0, "prepared_batches": 0,
  "promoted_batches": 0, "rejected_batches": 0, "failed_batches": 0, "superseded_batches": 0,
  "pending_summaries": 0, "oldest_pending_age_seconds": null,
  "last_rejected_reason": null, "last_error": null
}
```

## Appendix C — Public API

```python
@dataclass
class BatchSummary:
    batch_id: str
    state: str            # "disabled" when the feature is off
    conversation_id: str
    session_id: str
    frontier_start_store_id: int
    frontier_end_store_id: int
    expected_leaf_count: int
    prepared_leaf_count: int

@dataclass
class PromotionResult:
    promoted: bool
    batch_id: str
    reason: str           # "" on success; rejection reason otherwise
    promoted_leaf_count: int = 0
    promoted_node_count: int = 0   # leaves + sealed parents (Phase 2)

def prepare_background_compaction_once(self, messages) -> BatchSummary | None
def promote_prepared_compaction(self, batch_id: str, messages) -> PromotionResult
def get_async_compaction_status(self) -> dict
def drain_async_compaction(self, timeout: float | None = None) -> bool
```

## Appendix D — Test matrix

The 12 scenarios in `tests/test_async_background_compaction_design.py` map as follows: default-disabled → U-AB-1/U-AB-2; pending invisibility → U-AB-3; stale source / live config / summary route / threshold rejection → U-AB-4; foreground race → U-AB-4; failure backoff → U-AB-3; restart recovery → U-AB-3/U-AB-5; all-or-nothing and rollback → U-AB-4; status/doctor counts → U-AB-2. Worker triggering, sealed condensation, and side-work migration add the integration tests listed in §6.

## Appendix E — Supplemental plan: post-review improvements (S-series)

**Status:** S-0 landed in `a44d41a`; S-1 through S-4 implemented on
top of it (async suite 86 passed; full suite 3,206 passed, 1
skipped). No `ABC-n` rule above is amended. The S-series implements
improvements found in the review of commit `a44d41a` (promotion
trusting persisted leaf hashes; foreground `compress()` no-op while
a prep lease is live). That review verified the fix live in the
installed plugin: new tests pass, full async suite 80 passed, and
the one live rejection (`f8e99d75`, `source_identity_mismatch`) was
recomputed against the live DB as a true positive (116 unique source
ids, 0 mismatches at review time; the row had differed transiently
during replay re-ingest, which is exactly what the check is for).

**Provenance (second source session):** the fixes were diagnosed and
applied in session `local-44718bcc3d978428dcf556c169c07e7ed6a60b8dac1a12a97ac6dca87c2cde0d`
(profile `grok`, 419 messages), which traced the 2027-01-01 18:10
hang to the same two bugs: ready batch `f8e99d75` rejected in 160 ms
with `source_identity_mismatch` (116/116 leaf hashes matched live
rows), then a synchronous Tiiny summary contended with the background
worker on the same summary route and hit the 300 s auxiliary timeout.
The fix was pushed as `a44d41a` (full:
`a44d41aa19fdae176e71750e11e53c1f0d390164`) —
`fix(async): promote leaf hashes and skip foreground summary while
preparing` — to branch `cutover/async-background-compaction`, with
`pytest tests/test_async_background_compaction_*.py` → 80 passed.
The post-restart follow-ups in that session (stale lease after a
process death; worker claiming a later batch while an earlier one is
leased-but-idle) are S-3/S-4 below. The earlier
`'NoneType' object is not iterable` failures seen before the 18:06
restart were already fixed in the then-running process; no commit
attributing that fix appears in the session, so it is recorded here
only as un-attributed background, not as an S-unit.

**Worktree alignment:** the installed plugin
(`~/.hermes/plugins/hermes-lcm`) is a linked worktree of this same
repo on `cutover/async-background-compaction`; this worktree was
fast-forwarded to the same tip (`a44d41a`) so both copies match
before S-1–S-4 were implemented. S-1 and S-2 do not amend the §7
cutover gate.

**Invariants preserved by every S-unit:** ABC-1 (disabled = inert, no
tables, no prep, no promotion), ABC-3 (background never mutates
canonical state), ABC-8 (one active claim per frontier range, lease
reclaim), ABC-10/ABC-11 (single-transaction promotion; per-leaf
identity-hash check remains authoritative), ABC-14 (shared circuit
breaker / spend guard). Each S-unit is independently revertible and
lands with its tests; a unit is not done until its tests **and** the
full async suite pass.

### S-0 — Port the `a44d41a` promotion and foreground-block semantics into the branch (landed in `a44d41a`)

1. Add `_async_compaction_stored_leaf_coverage_hash` (name may follow
   local convention): recompute the coverage hash from the persisted
   depth-0 leaves' `source_identity_hashes` (in source-id order), not
   from `source_coverage_hash` snapshotted at batch insert. Promotion
   compares the live recomputed hash against this stored-leaf hash.
   A source row that changed in place between batch insert and leaf
   summarization must not by itself reject a good batch; the existing
   per-leaf hash check (`async_compaction.py:1383–1389`) stays
   authoritative underneath.
2. Refresh `source_coverage_hash` from leaf hashes in the same
   `UPDATE … SET state = 'ready'` statement (one commit) at **both**
   ready transitions: the resume/no-pending-chunks path
   (`async_compaction.py:690–701`) and the final path
   (`async_compaction.py:959–963`). Do not refresh it in a separate
   write that a crash could split from the `ready` transition.
3. Add the foreground block to the leaf-pass loop in
   `_compress_impl` (checked before a leaf summarizer call, following
   the existing fresh-tail break pattern at `compaction.py:600–605`):
   while any `preparing` batch has an unexpired lease, break with
   `noop_reason = "async compaction worker is summarizing"`. Expired
   leases never block. Promotion (`compaction.py:486`) is unaffected
   and still runs first.

Tests: in-place source-row change between insert and summarize →
batch promotes; transient change at promotion time → `source_identity_mismatch`
rejection, no canonical nodes, foreground falls back synchronously;
coverage-hash refresh on both ready paths; foreground no-op during a
live lease and proceeds after lease expiry; full async suite green
(the 80 tests that passed live).

### S-1 — Canonicalize the coverage-hash inputs (dedup + single helper)

The review noted the stored-leaf hash did not dedupe store ids the way
the live hash does (`sorted(set(...))`). Audit found three hash
constructions that must agree exactly: insert-time
(`async_compaction.py:963–972`), stored-leaf (`async_compaction.py:713`), and live
(`async_compaction.py:1691–1708`).

1. Dedupe and sort with `sorted(set(...))` in the stored-leaf helper,
   matching the live hash.
2. Unify the three sites on one canonicalization helper (hash over
   identity hashes ordered by `sorted(set(source_ids))`). The helper
   must produce byte-identical hashes to today for unique, already
   ordered inputs — no existing batch may change meaning.
3. Dedup must **not** mask duplicates: the existing
   unsorted/duplicate rejection at `async_compaction.py:1665`
   (`pending_coverage_gap`) stays authoritative and runs before any
   hash comparison. The dedup is belt-and-braces for the helper only.

Tests: helper unit test — duplicate source ids hash identically to the
deduped input; duplicate/unsorted leaf coverage still rejects via
`pending_coverage_gap`, not via hash mismatch; insert-time, stored,
and live hashes agree for a normal batch.

### S-2 — Block the foreground only while the worker is actually summarizing

Problem: the S-0 foreground block is global — any conversation's live
lease no-ops `compress()` everywhere, including other profiles. That
was defensible in review (the auxiliary summary route is
process-wide), but the lease is refreshed before every chunk
(`async_compaction.py:1122–1130`), so a live lease means "batch
claimed", not "summarizer in flight": a long prep (e.g. 183 leaves)
blocks foreground compression for the whole batch, including the
idle time between leaves. Keying the block by conversation alone
would **not** fix this if the route/guard are process-wide, so do
not do that as the first move.

1. **S-2.1 Audit and instrument (no behaviour change).** Confirm from
   code whether the summary route, circuit breaker, and spend guard
   are process-wide singletons or per-conversation. Add diagnostics
   only: foreground-block count and cumulative blocked time, holder
   `conversation_id`/`session_id`, lease age at block time, and
   whether the shared guard/circuit was tripped. Surface in the
   existing `async_compaction` status section (§3.8); keep
   `noop_reason` as the foreground-visible signal.
2. **S-2.2 Decision gate.** Record one decision, with the S-2.1
   evidence: (a) **in-flight-only blocking** (recommended target):
   track an in-flight marker set only around the actual summarizer
   invocation in the preparer chunk loop and cleared on every exit
   path (success, failure, guard yield, shutdown); the foreground
   blocks only while the marker is set. The lease stays purely a
   claim/reclaim mechanism (ABC-8). Between leaves the foreground
   may proceed, and ABC-14's shared guard/circuit still gates both
   paths. (b) **Keep lease-global blocking** if the audit shows
   interleaving is unsafe even between leaves; then the improvement
   is limited to the S-2.1 visibility plus a documented maximum
   expected block duration tied to `stale_preparing_timeout_seconds`.
   Do not implement (a) and (b) together.
3. **Crash safety for (a):** the in-flight marker must be bounded by
   the same lease expiry — a crashed worker leaves no marker that
   blocks longer than its lease, and recovery (§3.6) clears stale
   markers. No new TTL, table, or config field unless S-2.1 shows
   one is required, and then via `ENV_FIELD_SPECS` (ABC-18).

Tests (for (a)): another conversation's `compress()` proceeds while a
prep is leased but between leaves; it no-ops while a summarizer call
is in flight; expired lease never blocks; same-conversation prep
still blocks during its own in-flight call; guard-tripped foreground
still converges through its existing rescue levels (ABC-14); shutdown
and simulated crash clear the marker within lease expiry. If (b) is
chosen, tests assert the global behaviour is unchanged and the new
diagnostics report holder/age correctly.

### S-3 — Reclaim preparing leases whose owner process is gone, on startup

Problem (observed live after the 18:33:49 restart): recovery reclaims
only `preparing` batches with `lease_expires_at < now`
(`async_compaction.py:2046` bind recovery, and the preparer-side reclaim at
`async_compaction.py:861`, whose comment states live-leased rows
are never taken over). Batch `e34a35c1` was 9/183 with a lease held
by the dead process until 18:47:14; both recovery passes reclaimed
0 stale preparing rows, so the batch sat idle for ~14 minutes even
though nothing could refresh its lease.

1. **S-3.1 Deployment assumption first.** Confirm whether a second
   live gateway process can hold leases against the same DB. If
   not (the process-wide `max_concurrent = 1` cap in ABC-8 already
   assumes one summarizer owner), a fresh process holds no lease
   by definition, and startup recovery may reclaim *all*
   `preparing` rows, unexpired or not. If multiple processes are
   possible, do not do that: add an owner token issued at claim and
   refreshed with the lease, and reclaim only unexpired leases
   whose owner token is not this process and has not refreshed
   within one lease interval. Record which path was taken.
2. Reclaim returns the batch to `pending` (existing semantics;
   persisted leaves are kept and resumed, ABC-6/ABC-8) and logs
   `bind recovery reclaimed N stale preparing` with the batch ids,
   so the reclaim is visible in the same log line operators already
   watch. Do not touch `ready`/`promoting` handling.
3. Interaction with S-0/S-2: a reclaimed lease also unblocks the
   foreground (no unexpired lease remains) — that is intended, and
   the foreground still runs promotion first (`compaction.py:486`).

Tests: restart with an unexpired `preparing` lease → batch returns
to `pending` and is resumed from its persisted leaves, no duplicate
leaves; restart with a lease still held by a live second process
(multi-process path only) → lease untouched; reclaim count/log
present; `ready` batches unaffected.

### S-4 — Claim in frontier order; do not skip a leased-but-idle earlier batch

Problem (same incident): the resumable query picks
`ORDER BY created_at ASC LIMIT 1` (pre-S-4, now `frontier_start_store_id` order at `async_compaction.py:906`),
not frontier order. After the restart the worker claimed
`1f60d681` (0/16, store ids 25750–27511) while the earlier
`e34a35c1` (9/183, ending at 25749) was leased-but-idle — and
promotion requires the lifecycle frontier to equal the batch
start, so the later batch cannot publish first anyway. The single
worker spent its slot on unpromotable work for the whole time the
earlier batch was idle.

1. Claim selection must be ordered by frontier position
   (`source_range_start_store_id`, then `source_range_end_store_id`)
   within the conversation, so the earliest unpromoted batch is
   always considered first.
2. If the earliest unpromoted batch is `preparing` with an
   unexpired lease (leased-but-idle, per S-2's distinction), the
   worker must not claim a later batch for that conversation:
   wait/poll with backoff (bounded by the lease expiry) and take
   the earlier batch when its lease lapses or is reclaimed (S-3).
   Claiming later batches in *other* conversations is unaffected
   (subject to the process-wide cap).
3. Keep the atomic conditional claim (ABC-8) unchanged; only the
   candidate ordering and the skip rule change.

Tests: earlier batch leased-but-idle + later batch pending → later
batch is not claimed until the earlier batch is claimable; earlier
batch promoted → later batch becomes claimable; claim order is by
frontier start across created_at order; two conversations do not
block each other under the cap.

### S-5 — Recorded non-fix: one worker per session / raising `max_concurrent`

The grok session considered one worker per session and raising
`async_background_compaction_max_concurrent` above 1. Both were
rejected on evidence, and this plan records the rejection so it is
not re-litigated: the scheduler already keys work by
`(conversation_id, session_id)` with one job per key, so a
per-session worker still serializes `e34a35c1` and `1f60d681`
(same session, frontier-ordered promotion); and the summarizer is
a single Tiiny route, so parallel calls contend for one model —
that contention is what produced the original 300 s timeout.
ABC-8's process-wide cap stays 1. The multi-hour stall was
catch-up on a frozen 183-leaf range created when async compaction
was first enabled against ~3,800 unprepared messages; in steady
state a batch is the messages just past the fresh tail (usually
one leaf), and the remaining exposure is a single Tiiny call or
one lease-expiry pause (~15 min worst case), not hours. A new
large batch recurs only if the summarizer is down long enough for
another huge unprepared prefix to grow, or async compaction is
enabled on another already-backlogged session — check the backlog
before enabling on a new session.

### S-series sequencing

| ID | Unit | Depends on | Gate |
|---|---|---|---|
| S-0 | Port `a44d41a` semantics (stored-leaf hash, ready-refresh, foreground block) | — | Required for branch/live equivalence; not a §7 change |
| S-1 | Coverage-hash canonicalization (dedup + one helper) | S-0 | Optional improvement; non-gating |
| S-2.1 | Shared-route audit + block diagnostics | S-0 | Optional; no behaviour change |
| S-2.2 | In-flight-only (or confirmed lease-global) foreground block | S-2.1 | Optional; decision recorded in this appendix when made |
| S-3 | Startup reclaim of owner-dead preparing leases | S-0 | Optional improvement; non-gating |
| S-4 | Frontier-ordered claiming; no skipping a leased-but-idle earlier batch | S-3 | Optional improvement; non-gating |
| S-5 | Recorded non-fix: per-session workers / `max_concurrent` > 1 | — | Decision only; ABC-8 cap stays 1 |

Rollback for any S-unit: revert that unit alone; S-0's promotion
change falls back to the insert-time snapshot check, S-1 falls back
to the three local constructions, and S-2.2 falls back to the S-0
lease-global block. Disabled installs are unaffected throughout
(ABC-1).

## Appendix F — Incident findings and fix plan: single-worker starvation by a slow summarizer chunk

**Status:** Implemented (F-1, F-2, F-3; F-4 decision-only). Tests:
`tests/test_async_background_compaction_fseries.py` (8 passed); async
+ engine suites 852 passed; full suite 3,219 passed, 1 skipped.
Written during the post-restart monitoring hour (gateway restarted
19:16:04 on `04fbb78`); monitoring stopped at 19:31 when this was
found. Code lands on `feat/async-background-compaction`; restart the
gateway to load it — bind recovery reclaims any stale `preparing`
batch left by the old process.

### Findings (observed 19:16–19:31, coder profile)

- Batch `0785ced4` (stores 28733–28943, 5 leaves) was claimed at
  19:16:40 and persisted leaf 1/5 at 19:18:25 and leaf 2/5 at
  19:20:07. No leaf 3 has persisted since; the batch still shows
  `state=pending, prepared_leaf_count=2, failure_count=0,
  next_retry_at=NULL, last_error=NULL`.
- The worker has not started any other job since: the scheduler is
  process-wide with `_max_workers = 1` (ABC-8; the
  `async_background_compaction_max_concurrent` env var is unset,
  default 1). The 19:19:37 job for `local-c7e340…` was enqueued
  and never started; later schedules for `local-0bbb…` logged
  `schedule, key … active; storing follow-up`. All other pending
  batches (`e34a35c1` 9/183, `e172a314` 3/73) are likewise
  untouched — they are not in backoff; they are queued behind one
  occupied worker.
- The worker is inside `_summarize_leaf_chunk_with_rescue` for
  leaf 3. `summarize_with_escalation` tried Tiiny
  (`127.0.0.1:8072`, Inkling-2-Mini): `timed out after 300.0s`
  at 19:25:07, fell back to the main model glimmer:30b
  (`localhost:8081`): `timed out … all fallbacks exhausted`
  at 19:30:07, then immediately re-entered Tiiny for the next
  rescue attempt. Tiiny's `/v1/models` responds in ~10 ms (401
  unauthenticated), so the endpoint is up; the *generation* for
  this chunk exceeds the 300 s `auxiliary.compression.timeout`.
- The rescue loop (`engine.py:1960`) retries up to 3 shrinking
  attempts, and the preparer passes no `deadline`, so one chunk
  can burn up to ~3 × (300 s primary + 300 s fallback) ≈ 30 min
  before the preparer's §3.5(5) backoff path ever runs. No
  failure is recorded until then, which is why the batch shows
  `failure_count=0` while stalled.

### Root cause

The ABC-8 single-worker design serializes all conversations
behind one summarizer call, and the shared auxiliary route's
per-attempt fallback chain multiplies the wall-clock cost of a
single slow chunk. A chunk that Tiiny cannot finish in 300 s
therefore starves the whole backlog, instead of yielding the
worker with backoff.

### Fix plan (F-series)

- **F-1 — Bound the chunk wall-clock budget (primary fix).**
  Pass a per-chunk `deadline` from `prepare_background_compaction_once`
  into `_summarize_leaf_chunk_with_rescue` (the parameter already
  exists and caps `timeout_seconds`), sized from a new
  `async_background_compaction_chunk_budget_seconds` config field
  (default: one primary attempt's timeout, i.e. `summary_timeout_ms`,
  so a chunk gets one Tiiny attempt and at most one fallback
  attempt, never three full chains). On deadline expiry the
  rescue raises, the preparer records the failure and applies its
  existing backoff (ABC-14/§3.5(5) unchanged), and the worker
  moves on. Tests: fake summarizer that blocks past the deadline
  → chunk fails, batch returns to `pending` with `next_retry_at`
  set and `failure_count` incremented, and the next batch is
  claimed; a fast summarizer is unaffected.
- **F-2 — Do not re-enter a just-failed primary route in the
  same chunk.** When `summarize_with_escalation` exhausts its
  fallback chain, the rescue's next attempt should skip the
  primary route (or the shared circuit breaker should trip on
  timeout-exhaustion, per ABC-14) instead of re-issuing the same
  300 s request. Tests: after a Tiiny-timeout + fallback-timeout,
  the second rescue attempt does not call Tiiny again.
- **F-3 — Surface the stall.** Add `last_error`/`failure_count`
  updates on deadline expiry (F-1 already does this via the
  preparer path) and a DEBUG log line at claim time stating the
  chunk budget, so a future stall is diagnosable from logs
  without DB inspection. Tests: status shows the failure after a
  deadline-expired chunk.
- **F-4 — Consider (decision only, do not implement without
  evidence):** raising `max_concurrent` above 1 or per-conversation
  workers (S-5's rejection stands — one Tiiny route). Only
  revisit if F-1/F-2 leave the backlog draining slower than the
  foreground fresh-tail pressure, measured over a full hour of
  the F-1 build.

Sequencing: F-1 first (it alone bounds the worst case), then F-2,
then F-3; F-4 only on measurement. Each lands with tests and a
full async-suite pass, and none changes ABC-1, ABC-8, ABC-14,
or the §7 gate.
