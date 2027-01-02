# Async Background Compaction — Full Review

- **Repo:** `hermes-lcm-async-background-compaction`
- **Reviewed commit:** `760a0db2b053e84b368e5b614f6ea0f2262d1bbb` (`fix(async): cap batches and keep turns off the summarizer`)
- **Review date:** 2027-01-02
- **Scope:** `async_compaction.py` (2540 lines) and its integration in `engine.py`,
  `compaction.py`, `tools.py`, `db_bootstrap.py`, `lifecycle_state.py`, `store.py`,
  `config.py`, plus the async-background-compaction test suite.
- **Status:** review only. No code was changed in producing this document.

## Evidence rules used

- **Live log evidence:** only lines at or after the last gateway restart anchor,
  `2027-01-02 10:03:06,586` (global `agent.log` line 13237, `gateway.log` line
  22199), through approximately 10:17. No pre-restart log line is cited as
  evidence anywhere in this document.
- **State evidence:** read-only queries against the current
  `~/.hermes/profiles/coder/lcm.db` snapshot and `lcm_status` / `lcm_doctor`
  tool output. State findings are labelled as such, not as log findings.
- **Code findings:** line references are to the reviewed commit.

## Verdict

The core mechanism works since the restart — bind recovery, stale-batch
retirement, the 8-leaf cap, and leaf persistence all fired correctly, with zero
errors. But the trigger/frontier design has real correctness and throughput
defects that the current single-session, single-worker run happened not to
expose. Two are high severity and should be fixed before this is relied on for
large backlogs:

1. Ingest schedules compute eligibility over the *active* (post-compaction)
   history, not the stored backlog, and can mint a batch frontier from that
   partial view, permanently skipping older stored messages.
2. Chunking token-counts the entire eligible prefix and only then discards
   everything past the first 8 chunks.

Everything else is medium/low severity or latent, listed below with the
evidence that supports each item.

---

## Live evidence since the restart (10:03:06,586 onward)

### Clean

- **0 ERROR / CRITICAL** in all six logs (global and coder-profile
  `agent.log`, `gateway.log`, `errors.log`), counting timestamped lines at or
  after the anchor.
- **11 warnings** in the global agent log, all non-async: `allowlist`, push
  `404`, webhook cron paused, custom-provider `api_key` placeholder. The
  coder-profile agent log has 4 warnings (plugin registration, skill security
  ×2, push), also non-async.
- No `trying fallback`, timeout, or `L2 skipped` lines. No async-compaction
  warning or error line of any kind.
- Auxiliary route: Tiiny `thinkingmachines/Inkling-2-Mini` at
  `127.0.0.1:8072` (coder agent log). Exactly one call per leaf — 7 calls
  matching the 6 persisted leaves plus one in flight — no retries or
  fallbacks.

### Working as intended

- 10:04:29 — bind recovery reclaimed **1** stale `preparing` batch.
- 10:04:30 — worker pass retired `689bfe87…` → `rejected
  (canonical_source_overlap)` (stale retirement on the canonical filter).
- 10:04:30 — new batch created from **9968 eligible messages**, capped at
  **8 leaves** (the HEAD commit's cap fix is effective in the live tree).
- 10:10:48 — a second bind (new session) reclaimed **0** stale `preparing`
  batches while the worker was mid-pass: the pass-owned-batch guard worked.
- Leaves 1–6 persisted in store order (12627–14346).

### Throughput (measured from leaf-persist timestamps)

| Transition | Gap |
|---|---|
| worker start (10:04:30.815) → leaf 1 (10:06:34.863) | 124.0 s |
| leaf 1 → leaf 2 | 121.5 s |
| leaf 2 → leaf 3 | 93.8 s |
| leaf 3 → leaf 4 | 140.2 s |
| leaf 4 → leaf 5 | 125.2 s |
| leaf 5 → leaf 6 | 117.9 s |

Mean ≈ **120 s/leaf** against a 300 s chunk budget (2.5× headroom; no
timeouts observed). One worker: `max_concurrent` default 1, and no
`LCM_ASYNC_*MAX_CONCURRENT*` / `*MAX_BATCHES*` / `*CHUNK*` / `*BACKOFF*`
override exists in any profile `.env`. An 8-leaf batch therefore runs
≈16–17 minutes; at 9968 eligible messages and ~2,126 store ids per 8-leaf
batch (12627–14753) that is ≈5 batches, **≈75–80 minutes** of continuous
summarizer time. All 12 profile `.env` files enable the feature, so the
first busy profile starves the rest of the single worker.

### Trigger population mismatch (the live symptom of Finding 1)

- Bind schedule (full stored-history fetch): **9968 eligible messages**.
- 10:11:59 ingest schedule, same conversation: **193 eligible messages** —
  the active post-compaction history. The job was stored as a follow-up
  because the worker was active, so no batch was minted from the partial
  view this time. The follow-up closure still captures that stale
  `eligible` list.

### Not exercised since the restart

Promotion success (only "promotion skipped, no ready batch" at 10:14:36),
sealed-parent tail preparation, guard/circuit pause, failure backoff, and
`failed` handling. The current batch was 6/8 when last observed, so none of
the post-completion paths have live evidence this session.

### State snapshot (read-only DB, not logs)

- `compaction_batches`: 12 total (5 rejected, 1 ready, 1 pending, 1
  preparing, 4 promoted — see note below).
- `pending_summary_nodes`: 330 rows.
- Current batch `7af3ef77…`: `preparing`, 12627–14753, 6/8 leaves.
- `lcm_lifecycle_state` for the batch's conversation:
  `current_frontier_store_id = 0`, `last_finalized_frontier_store_id =
  31839` (see Finding 3).
- `lcm_status` / `lcm_doctor` for a fresh session (`bc89…`) reported
  `async_compaction: pass` with all counts zero (see Medium finding: status
  is scoped to the current conversation).

> Note on the batch-state tally: the counts above are from the DB snapshot
> taken during the review and may have moved since; the code and log
> findings do not depend on them.

---

## High severity

### 1. Ingest schedules use the active history, not the stored backlog

`_schedule_async_compaction` (`async_compaction.py:2353-2410`) computes
eligibility over whatever `messages` list it is handed. The per-turn caller
passes `conversation_history` from the `post_llm_call` hook
(`__init__.py:602` → `engine.py:1894`), i.e. the post-compaction active
context, not the stored rows. The worker then creates a new batch from that
subset (`async_compaction.py:1245-1254`) and the next prep frontier is
`max(active batch ends, current_frontier)` (`:1220-1227`).

Any stored ids below that subset's minimum but above the previous frontier
are then filtered by `pair[1] > frontier` **forever**: they are never
summarized and never promoted. The live 9968-vs-193 mismatch above is this
defect in miniature; it was masked only by the dedup/follow-up path while
the worker was busy.

Related cap: the bind and retry paths call
`get_session_messages_after(session_id, after_store_id=0)` with no `limit`,
so the default **10000** applies (`store.py:859`). The live session already
holds 11,828 stored rows, so fresh-tail and eligibility are computed over
the first 10k rows only.

**Fix direction:** schedules should fetch the full stored history
(paginated, no 10k cap), or defer eligibility entirely to the worker. A
partial snapshot must never mint a batch frontier. Add tests for
`_schedule_async_compaction` — none exist today.

### 2. Chunking token-counts the entire eligible prefix, then discards most of it

The new-batch path calls
`chunks = self._async_compaction_split_chunks(eligible, working_chunk)`
(`:1245`) over **all** eligible messages (9968 at bind) and only afterwards
`chunks = chunks[:max_leaves]` (`:1252-1254`). `_async_compaction_split_chunks`
(`:1893-1909`) recounts `count_message_tokens` for every message on every
chunk iteration. Cost is O(chunks × messages) per new batch, in the worker,
before any summarizer call — and it grows with the backlog the feature
exists to drain.

**Fix direction:** cap inside the splitter, or stop splitting once
`max_leaves` chunks exist.

### 3. Prep frontier ignores the durable frontier

Prep (`:1213-1219`), stale retirement (`:1030-1035`), and promotion
(`:2053-2058`) all read only `current_frontier_store_id`.
`lifecycle_state.py:181-183` resets that field to **0** on every session
switch; the durable value lives in `last_finalized_frontier_store_id`
(live snapshot: `current=0`, `last_finalized=31839`, while batch
12627–14753 is preparing). Promotion then writes
`MAX(current_frontier, batch_end)` (`:2201`), moving the per-session
frontier to a mid-history value below the durable one.

The system survives this only because the canonical depth-0 filter is the
real guard and the promotion frontier check was weakened from equality to
`current_frontier >= start` (`:2064`). ABC-6/ABC-11's monotonic-frontier
invariant is therefore not actually enforced across binds; it is
re-derived from canonical state on every pass.

**Fix direction:** use `max(current_frontier, last_finalized_frontier)`
consistently in prep and promotion, or make canonical state the sole
frontier authority and delete the lifecycle-frontier checks.

### 4. Bind recovery demotes batches the process still owns, and leaves stale leases

`_recover_async_compaction_on_bind` (`:2511-2532`) flips every non-live
`preparing` row to `pending` **without clearing `lease_expires_at`**, and
restores every `promoting` row to `ready` unconditionally. The live-batch
guard only covers the window after `_async_compaction_mark_pass`
(`:1364`): a batch claimed at `:1098` but not yet pass-marked (resume
recompute, contained-leaf drop) can be demoted by a concurrent bind on
another session, after which the preparer keeps writing leaves into a
`pending` batch whose final-state transitions no longer fire.

The `promoting -> ready` restore also assumes "no promotion path has run
yet", which is false when a second engine's `compress()` is mid-promotion
in the same gateway process.

**Fix direction:** clear `lease_expires_at` on demotion; mark pass ownership
at claim time, not after resume recompute.

### 5. Generic prep exceptions retry immediately, forever, without backoff

The summarizer-failure path correctly increments `failure_count`, sets
`next_retry_at`, and can reach `failed` (`:1442-1481`). The outer handler
(`:1590-1605`) does none of that: it returns the batch to `pending` with
no backoff and no failure count. A deterministic error (bad snapshot
shape, missing method) tight-loops through the worker on every trigger.
No such exception appeared since the restart — latent code defect, not a
live log finding.

**Fix direction:** apply the same backoff/failure-count discipline as the
summarizer path, and log the exception type at DEBUG.

---

## Medium

### Diagnostics can report all-zero while other conversations are stuck

`get_async_compaction_status` scopes to `current_conversation_id`
(`:556-561`); `lcm_doctor` presents that as the async health check
(`tools.py:6890-6897`). `lcm_status`/`lcm_doctor` for a fresh session
reported `async_compaction: pass` with all counts zero while the DB held
12 batches. Doctor anomalies (`:638-710`) are global but only flag
expired-lease `preparing`, past-backoff `failed`, fingerprint-mismatched
`ready`, and orphaned pending rows — a `pending` batch with an expired
lease, or `prepared > expected`, is invisible. The `get_async_compaction_status`
exception path also reports `worker_enabled=False` even when enabled
(`:632-636`).

### Scheduler worker threads are never pruned

`_workers` only grows (`:163, 190-194`); `_run` (`:327`) has no
`try/finally` discarding itself. If a worker thread ever exits
unexpectedly, `_ensure_workers_locked` sees `len(_workers) >= _max_workers`
and never spawns a replacement — the queue stalls silently, with no log.

### Retention deletes retryable work

`_prune_async_compaction_retention` (`:2423-2472`) deletes `failed`
batches (and their pending leaves) older than 24h or beyond 50 terminal
batches per conversation, although `failed` is explicitly retryable after
backoff. It also only runs from the prep job's `finally`, so a long-idle
gateway never prunes. `pending` rows for rejected/promoted batches are
kept indefinitely until the 50-per-conversation cap, which is how 330
pending rows accumulated in the live snapshot.

### Foreground blocking is invisible

`compaction.py:604-608` sets `noop_reason` only; there is no log line when
a turn returns without a synchronous leaf because the worker is
summarizing. Since-restart, the 10:14:37 compress telemetry
(`chunk_count: 0`, `method: none`) cannot be distinguished from a
cleanup-only pass from logs alone.

### Schedule errors are mis-recorded, and one failure mode is silent

`_schedule_async_compaction` (`:2353-2410`) has no error guard, so an
exception there propagates into `ingest()`'s `try` (`engine.py:1889-1895`)
and is mis-recorded as an ingest failure. The `BEGIN IMMEDIATE` failure
on new-batch insert returns `None` with no log at all (`:1286-1287`).

### Debug logging only reaches the global agent.log

Since the restart, all 18 async DEBUG lines are in the global
`agent.log`; the per-profile `agent.log` contains **zero** async lines.
Correct by design, but an operator tailing profile logs sees nothing.

---

## Low / observations

- `reject_prepared_compaction` (`:1913`) is dead code in production
  (tests only) and accepts state `preparing` — rejecting a batch another
  worker is actively summarizing.
- Promotion's `reject()` commits inside the `BEGIN IMMEDIATE` transaction
  (`:2020-2027`) — intentional, but fragile; the exception handler
  restores `ready` without checking `rowcount` (`:2221-2234`).
- Sealed-parent preparation has no per-node progress log; the tail after
  the last leaf is silent (unverifiable since the restart — the batch was
  still incomplete at last check).
- `_async_compaction_canonical_source_ids` (`:1831`) loads and
  JSON-parses all depth-0 `source_ids` for the session on every prep pass.
  Trivial at 53 nodes today; grows with total session history.
- `_prune_async_compaction_retention` runs after every prep job and scans
  all conversations; trivial now, O(terminal batches) always.
- `get_async_compaction_status` issues 9 COUNT queries plus joins per
  `lcm_status` call; trivial now.

---

## Verification performed

- `pytest tests/test_async_background_compaction_*.py -q` → **117 passed**.
- `ruff check async_compaction.py compaction.py config.py` → clean;
  `py_compile async_compaction.py` → ok.
- `git status` clean at the reviewed commit.
- Live gateway on the same commit (plugin `git_dirty` flag refers only to
  uncommitted skill-doc changes in the installed tree, not code).
- Log analysis anchored by line number to the last
  `Starting Hermes Gateway...` (global `agent.log` 13237, `gateway.log`
  22199); per-profile logs filtered by timestamp `>= 2027-01-02
  10:03:06,586`.
- DB queries were read-only (`mode=ro`).

## 8. Integration: Grok session `local-f86c3116…`

Source: the `grok` profile's LCM database
(`~/.hermes/profiles/grok/lcm.db`, store_ids 6332–6421, single user
prompt, final report at store_id 6421). The LCM tools search only the
`coder` profile's database, so the session was recovered by read-only
query of the `grok` profile's `lcm.db`. Grok reviewed the same commit
(`760a0db`) under the same since-restart rule, independently, and ran
later than the first pass (through ~10:29). Its findings are integrated
below; every load-bearing claim was re-verified against the code and
the post-restart logs before inclusion.

### Confirmed and new

- **The follow-up *replaces* the previous follow-up.** `_enqueue_locked`
  assigns `self._follow_up[key] = (job, ctx)` unconditionally
  (`async_compaction.py:219-224`) — a single follow-up slot per key, not
  a queue. The 10:11:59 ingest job (193 eligible) replaced the remainder
  of the 10:04:30 full-store job (9968 eligible).
- **The replacement job's snapshot became a batch.** The follow-up ran
  at 10:23:24,288 and minted `5128f8aa` (31954–32145, 3 leaves) —
  192 store ids, i.e. exactly the 193-message active-history snapshot.
  The original 9968-message scan's remainder was discarded, not
  resumed. The `_job` closure captures `eligible` and `snapshot_copy` at
  schedule time (`:2395-2401`), so a follow-up can never see fresher
  stored state.
- **Two `ready` batches with a hole between them.** `7af3ef77`
  (12627–14753) became ready at 10:23:24; `5128f8aa` (31954–32145) at
  10:27:16. Between them, 11,886 of the 17,200 store ids in
  14754–31953 are uncovered by any depth-0 summary (verified by
  read-only DB query; 5,314 are covered, mostly by earlier foreground
  promotions). `max_batches = 2` (`config.py:785`) then blocks queueing
  a gap batch while both ready batches sit.
- **Grok's prediction was confirmed by the logs after it wrote the
  report.** At 10:30:53 the next `compress()` attempted promotion of
  the *earliest* ready batch, `7af3ef77` (ancient holes), and promoted
  it at 10:30:54. `5128f8aa` is still `ready` and the gap is still
  open. Promotion then set `current_frontier_store_id` to 14753
  (verified in the live snapshot) while `last_finalized_frontier_store_id`
  remains 31839.
- **Sealed-parent tail is silent and slow.** Leaf 8 of `7af3ef77`
  persisted at 10:19:48,311; the batch only became `ready` at
  10:23:24,265 — 216.0 s of sealed-parent preparation with no per-node
  log line (the code logs only the final `complete -> ready`).
- **"Process-wide" single-owner enforcement is per plugin module.**
  `_ASYNC_COMPACTION_PASS_OWNED` (`:42`) and `_ASYNC_COMPACTION_SCHEDULER`
  (`:358`) are module globals, but the loader gives every profile its
  own module copy (`hermes_cli/plugins_loader.py:179,195` —
  `__home_<sha256[:12]>`; live logs show
  `hermes_plugins.hermes_lcm__home_0cba6f03e47c.async_compaction`).
  The pass-owned guard therefore does not cross profiles, and the
  batch claim (`:1098-1105`) checks only `state` and `next_retry_at`,
  never the lease — two modules could claim the same batch, and
  `max_concurrent = 1` is per-module, not per gateway. This restart
  only ever ran the coder module, so no double-summarization was
  observed; the defect is structural.
- **`cancel_owner` logs an unidentifiable owner.** `engine.py:890`
  sets `self._async_compaction_owner = object()`; `cancel_owner` logs
  it with `%r` (`:324`), producing `<object object at 0x…>` in the log.
- **Stale comment.** The leased-but-idle comment (`:997-1002`) says
  "Promotion requires the lifecycle frontier to equal the batch
  start"; the check at `:2064` rejects when `current_frontier >=
  frontier_start`, so equality is a `frontier_mismatch`, not a
  requirement.
- **Test runs pollute profile logs.** The 10:21:28,811 coder-profile
  `agent.log` line is a pytest run writing under the plain
  `hermes_lcm.async_compaction` logger (conversation
  `fseries-conversation`), while production async DEBUG goes to the
  global `agent.log` under the `__home_…` logger. Grepping the profile
  log mixes test fixtures with production decisions.
- **One enabled profile has no feature code at all.** The `grok`
  profile's plugin checkout is on
  `fix/preserve-user-prompt-after-lcm-fold` (2d9e5b6) and contains no
  `async_compaction.py`; its `LCM_ASYNC_*` env flags are inert. The
  other 12 plugin checkouts (default + 11 profiles) are at `760a0db`.
  This also means Grok's own review was done from a tree without the
  code it was reviewing — its code findings came from the shared
  `feat/async-background-compaction` tree, as it stated.

### Corrections to Grok's report (do not cite the original figures)

- **Gap size.** Grok reported "7346 messages (14754–31953) in neither
  batch and not in any depth-0 summary". Verified: 17,200 store ids,
  5,314 covered, **11,886 uncovered**. The hole is larger than
  reported, not smaller.
- **Below-finalized-frontier hole.** Grok reported 7,540 of 11,313.
  Verified against `local-c7e340…` depth-0 nodes: **7,268 of 11,313**
  uncovered (272-id method difference, not load-bearing).
- **`compress()` at 10:14:36 does not prove the foreground block.**
  It ran at ~141,244 tokens, below the 235,929 threshold
  (`coder/logs/agent.log` 10:14:36,377–10:14:36,456), did a
  cleanup-only pass, and logged `promotion skipped, no ready batch`.
  It proves the promotion-skip path, not that a live worker blocked
  a would-be synchronous leaf. The foreground-block invisibility
  finding (Medium, above) stands on code inspection only.
- The "120 of 220 declared ids" figure for the `689bfe87` retirement
  was not independently re-verified and is omitted here; the log
  itself (`retired -> rejected (canonical_source_overlap)`) is the
  evidence.

---

## 9. Root-cause analysis (combined findings)

The individual defects above reduce to six root causes. Work items in
§10 are keyed to these, not to the symptom list.

### RC-1 — Eligibility is a caller-supplied snapshot, not stored state

`_schedule_async_compaction` (`:2353-2410`) computes eligibility from
whatever list the caller passes: bind passes `None` → full stored
history; `ingest()` passes the host's active `conversation_history`.
The `_job` closure then captures `eligible` and `snapshot_copy`
permanently (`:2395-2401`). The worker never re-derives eligibility
from the store for a new batch; it only re-derives it for a resumable
batch (`eligible is None` path, `:1130-1159`). Every ingest schedule
therefore *replaces* the work description with a strictly smaller,
post-compaction view of the conversation.

### RC-2 — Coverage is a scalar frontier, not a set

Prep (`:1213-1227`) derives the next batch floor as
`max(current_frontier, frontier_end of active batches)`, and
`current_frontier` is reset to 0 on every session switch
(`lifecycle_state.py:181-183`) while `last_finalized_frontier` is
ignored. A scalar cannot represent "covered 12627–14753 and
31954–32145, hole in between". Earliest-ready promotion then jumps
the scalar to the promoted batch's end, and once both sides of a hole
have published, the hole is below the floor and permanently
ineligible. `max_batches = 2` freezes the state by blocking a gap
batch while both ready batches sit. This is why a restart looks like
a catch-up that never finishes: only a bind ever sees the full store,
and the first ingest throws the rest of that scan away (RC-1 + RC-2
compound).

### RC-3 — Single-owner enforcement is module-global, not process-global

The scheduler, the pass-owned set, and the `max_concurrent` cap live
in module globals (`:42`, `:358`), while the loader imports one copy
of the plugin per profile (`__home_<digest>`). The claim UPDATE
(`:1098-1105`) checks `state`/`next_retry_at` but not the lease, so
nothing at the DB layer enforces single ownership either. Within one
module the guard demonstrably works (bind recovery reclaimed 0 at
10:10:48 while a pass was live; no double-summarization this
restart). Across profiles it is unenforced, and the shared Tiiny
summarizer would see concurrent load.

### RC-4 — Token counting is done three times, once for nothing

Schedule time tokenizes the snapshot to compute eligibility
(`_async_compaction_eligible_prefix`); the worker then runs
`count_messages_tokens(eligible)` again (`:1242`), and
`_async_compaction_split_chunks` recounts per chunk (`:1893-1909`)
over the *entire* prefix before the 8-leaf cap (`:1252-1254`).
With `dynamic_leaf_chunk_enabled` defaulting to `False`
(`config.py:477`), `_working_leaf_chunk_tokens` ignores the worker's
count and returns the 20,000 base — the count is pure overhead, and
the job also holds the full `snapshot_copy` until the pass ends.

### RC-5 — Recovery and retry assume a single, quiescent writer

Bind recovery demotes `preparing -> pending` without clearing the
lease (`:2515-2524`) and restores `promoting -> ready`
unconditionally (`:2528-2532`), trusting `live_batch_ids` — which is
only populated at pass-mark time (`:1364`), after claim. The outer
prep exception handler returns batches to `pending` with no backoff
or failure count (`:1590-1605`), unlike the summarizer-failure path
(`:1442-1481`). Both defects are invisible in a single-process,
single-session run and bite exactly when the gateway is busiest.

### RC-6 — Observability describes the mechanism, not the decisions

The debug handler writes only the global `agent.log`; the owner is
an anonymous `object()`; sealed parents (216 s of work) and
foreground blocks leave no trace; a stale comment inverts the
promotion frontier rule; and pytest fixtures write into the same
profile log file under a different logger name. An operator cannot
reconstruct *why* a batch, a block, or a skip happened from logs
alone.

---

## 10. Proposed work items

Ordered by blast radius. Each item states its root cause, scope, and
acceptance test. No item here is implemented yet.

### WI-01 — Replace the scalar prep frontier with a durable coverage view (RC-2)

**Problem.** A hole between two ready batches is unrepresentable and
becomes permanently ineligible once both sides promote (live:
14754–31953, 11,886 uncovered ids, after `7af3ef77` promoted at
10:30:54).

**Work.** Derive the next batch floor from *uncovered* stored ids:
scan the session's stored messages, drop ids covered by depth-0
`summary_nodes` (existing `_async_compaction_canonical_source_ids`,
`:1831`) or claimed by any non-terminal batch, and take the oldest
remaining uncovered id as the floor — regardless of
`current_frontier`/`last_finalized_frontier`. Promotion must not move
a scalar past an uncovered gap; either keep the scalar for
lifecycle/legacy callers only, or make promotion advance it only
over a contiguous covered prefix. Reconsider `max_batches = 2`:
ready batches should not block prep of a gap (count only
`preparing`/`pending` against the cap, or raise the cap).

**Acceptance.** Test: two ready batches with a hole; a third pass
prepares the hole, not the live tail. Test: after the earliest
promotes, the hole is still eligible. Regression: the 10:04:30
retirement of `689bfe87` still fires.

### WI-02 — Make scheduling snapshot-independent; follow-ups re-derive (RC-1)

**Problem.** Ingest schedules replace the full-scan job with a
193-message active-history job (`_follow_up[key] = …` overwrite,
`:219-224`), and the closure's captured `eligible` mints batches from
stale views.

**Work.** Ingest schedules should not compute or capture an eligible
list. Pass only `(conversation_id, session_id)`; the worker fetches
stored history itself (see WI-03). A follow-up should be a *request
to re-run*, not a captured job: store at most one follow-up flag per
key, and re-derive eligibility at fire time. Keep the bind-time full
fetch only if it is used to prime the worker, not as the job's
authority.

**Acceptance.** Test: schedule with a 193-message snapshot while a
full-scan pass is active; the follow-up prepares the oldest uncovered
stored range, not the snapshot's tail. Test: repeated ingest
schedules do not shrink the work set.

### WI-03 — Paginate the stored-history fetch; drop the 10,000 cap (RC-1)

**Problem.** Bind and retry fetches use
`get_session_messages_after(session_id, after_store_id=0)` with the
default `limit=10000` (`store.py:859`); the live session already has
11,828 rows, so fresh-tail and eligibility are computed over a
truncated prefix.

**Work.** Paginate with `after_store_id` cursors (or add a
`limit=None` full-history helper) in `_schedule_async_compaction`
(`:2381-2384`) and the retry path (`:2331-2335`). Prefer pushing the
fresh-tail/eligibility computation into SQL (`store_id` bounds +
token estimate) or computing it incrementally, so the worker does
not hold 10k+ message dicts in memory.

**Acceptance.** Test with a synthetic session of 12,000 messages:
bind eligibility includes ids past the 10,000th row. Memory test:
worker peak does not hold the full snapshot for the pass duration.

### WI-04 — Enforce single ownership at the DB layer, not the module (RC-3)

**Problem.** Scheduler + pass-owned set are module globals; the
loader creates one module per profile; the claim UPDATE does not
check the lease. `max_concurrent = 1` is per-module.

**Work.** Make the claim conditional on the lease as well as state:
`AND (lease_expires_at IS NULL OR lease_expires_at < ?)` (mirroring
the expired-reclaim at `:989-994`), and treat `rowcount != 1` as the
only ownership signal. For the cross-profile cap, either (a) share
one scheduler instance across profile modules (register it on a
stable object, e.g. a `sys.modules` sentinel keyed by plugin name
rather than per-home digest), or (b) enforce a global summarizer
budget in the claim path via a small lease table. Bind recovery's
`live_batch_ids` guard stays, but becomes a hint, not the mechanism.

**Acceptance.** Test: two engine instances (two module copies or
simulated second scheduler) racing the same batch — exactly one
claims; the loser returns `None`. Test: a live-leased `preparing`
batch is never claimed by a second pass.

### WI-05 — Stop tokenizing three times; cap inside the splitter (RC-4)

**Problem.** Schedule-time eligibility tokenizes the snapshot; the
worker recounts the full eligible list (`:1242`) even when dynamic
chunking is off (count discarded); `_async_compaction_split_chunks`
recounts per chunk over the whole prefix before the 8-leaf cap
(`:1252-1254`).

**Work.** Skip the worker's `count_messages_tokens(eligible)` when
`dynamic_leaf_chunk_enabled` is false. Cap inside
`_async_compaction_split_chunks` (stop after `max_leaves` chunks, or
pass a `max_chunks` parameter). Do not retain `snapshot_copy` for the
whole pass when only the chunk being summarized is needed.

**Acceptance.** Test: with dynamic chunking off, a new-batch pass
makes zero full-list token counts before the first leaf. Perf test:
splitting a 10,000-message prefix for 8 chunks touches only the
first 8 chunks' worth of messages.

### WI-06 — Harden bind recovery and the outer exception handler (RC-5)

**Problem.** Recovery demotes `preparing -> pending` without clearing
`lease_expires_at` (`:2515-2524`) and restores `promoting -> ready`
unconditionally (`:2528-2532`); ownership is marked only at
pass-mark (`:1364`), after claim. The outer prep exception handler
(`:1590-1605`) applies no backoff or failure count.

**Work.** Clear `lease_expires_at` on demotion. Mark pass ownership
at claim time (both resumable and new-batch claims). Guard the
`promoting -> ready` restore on the promotion transaction not being
in flight (e.g. only restore when `promoting` and no live owner —
rely on WI-04's lease check). Apply the summarizer-path discipline
(backoff + `failure_count` + `failed` at the limit) in the outer
handler, and log the exception type at DEBUG.

**Acceptance.** Test: bind recovery on a batch claimed but not yet
pass-marked does not demote it. Test: a deterministic prep exception
backs off and eventually reaches `failed` instead of tight-looping.

### WI-07 — Fix observability: owners, sealed parents, blocks, stale comment (RC-6)

**Problem.** `cancel_owner` logs an anonymous `object()` (`:324`);
sealed-parent preparation (216 s live) logs nothing per node;
foreground blocks set only `noop_reason` (`compaction.py:604-608`);
the leased-but-idle comment (`:997-1002`) inverts the promotion rule;
pytest writes into profile logs under `hermes_lcm.…` while
production writes to the global log under `__home_…`.

**Work.** Give owners a stable, loggable identity (profile +
session) and log it by value. Log each sealed parent with depth and
source count. Log foreground blocks and promotion declines at DEBUG
with batch id and reason. Correct the leased-but-idle comment.
Route the debug handler (or tests) so pytest runs cannot write into
a profile's production `agent.log` (e.g. require an env opt-in for
the file handler, or point tests at a scratch log).

**Acceptance.** Grepping the global log after a full batch shows a
line per sealed parent and per foreground block; `cancel_owner`
lines identify the owner; the comment matches `:2064`.

### WI-08 — Global status/doctor view; stop deleting retryable work (RC-6, retention)

**Problem.** `get_async_compaction_status` is per-conversation
(`:556-561`), so `lcm_doctor` can report `pass` with all-zero counts
while other conversations have stuck batches; anomalies
(`:638-710`) miss pending batches with expired leases or
`prepared > expected`. Retention deletes `failed` batches (and their
pending leaves) after 24h / past 50 terminal, although `failed` is
retryable (`:2423-2472`).

**Work.** Add an unscoped status/doctor view (all conversations) and
flag pending batches with expired leases and counter drift.
Restrict retention deletion to terminal states (`rejected`,
`promoted`); never delete `failed` or `pending` rows on age alone —
expire them only via the stale/retire paths.

**Acceptance.** Test: a stuck pending batch in a non-current
conversation makes doctor warn. Test: retention preserves a `failed`
batch older than 24h.

### WI-09 — Plugin-checkout parity and inert-flag detection (deployment)

**Problem.** 12 of 13 plugin checkouts are at `760a0db`; `grok` is on
`fix/preserve-user-prompt-after-lcm-fold` with no
`async_compaction.py`, so its 13 `LCM_ASYNC_*` env settings do
nothing. There is no signal that an enabled profile lacks the code.

**Work.** Decide the canonical checkout topology (one shared
installed plugin vs per-profile checkouts) and enforce it: after any
branch merge, verify every profile checkout contains
`async_compaction.py` at the same commit. Add a doctor check that
warns when `async_background_compaction_enabled` is true but the
module has no async-compaction API.

**Acceptance.** A scripted check over all profiles reports a single
commit and presence of the async API; doctor warns on a checkout
without it.

### WI-10 — Scheduler worker-thread cleanup (latent stall)

**Problem.** `_workers` is never pruned and `_run` (`:327`) has no
`try/finally`; a dead worker thread would make
`_ensure_workers_locked` (`:188-194`) believe a worker still exists,
stalling the queue silently.

**Work.** Wrap `_run`'s loop body so the thread discards itself from
`_workers` on exit (and logs the exit). Keep `max_workers` as the
ceiling, not a count of live threads.

**Acceptance.** Test: kill a worker thread; the next enqueue spawns
a replacement and the job completes.

---

## Revised fix order (supersedes the earlier list)

1. **WI-01 + WI-02** — coverage view and snapshot-independent
   scheduling. Together they fix the live gap defect; neither alone
   does (a coverage view fed by stale snapshots, or fresh snapshots
   feeding a scalar frontier, still lose the hole).
2. **WI-04** — DB-layer ownership; the only fix that survives the
   per-profile module loader.
3. **WI-03** — pagination; needed before WI-01's stored scan is
   correct at >10,000 messages.
4. **WI-05** — token-count waste; cheap, and WI-01's scan should be
   designed to avoid re-introducing it.
5. **WI-06** — recovery/retry hardening.
6. **WI-07, WI-08** — observability and retention.
7. **WI-09, WI-10** — deployment parity and the latent worker stall.

