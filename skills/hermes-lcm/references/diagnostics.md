# Diagnostics

Use read-only product tools before changing configuration or running an apply path.

## Fast path

1. `hermes plugins`: confirm `hermes-lcm` is enabled and the selected context engine is `lcm`.
2. Send one normal message if the session has not been bound since restart.
3. `lcm_status`: inspect runtime identity, database path, context pressure, summary/store counts, filters, and lifecycle state.
4. `lcm_inspect`: inspect current-session lineage, frontiers, fresh tail, externalized-ref readability, and skip/no-op reasons without retrieving content.
5. `lcm_doctor`: run database, FTS, lifecycle, configuration, and context-pressure diagnostics.

If optional slash commands are enabled, `/lcm status` and `/lcm doctor` expose the corresponding operator views.

## Safe mutation order

For cleanup, repair, source normalization, or rotate:

1. run the read-only preview;
2. inspect exact candidates and paths;
3. create/confirm a backup;
4. obtain user authorization for the specific apply operation;
5. run one bounded apply and verify integrity afterward.

Cleanup apply is separately feature-gated. Never infer permission to enable it from a diagnosis request.

## Verifying a profile change without restarting the gateway

All profiles on this install share one gateway process (`hermes gateway list` shows a single PID), so `hermes gateway restart` from inside the gateway is blocked and would restart every profile — leave that restart to the user from a separate shell. A fresh one-shot CLI process reads config from disk and proves model/provider validity without a restart:

```bash
HERMES_HOME=/home/kaseyq/.hermes/profiles/<profile> hermes chat -q "Reply with exactly: OK" -Q --max-turns 1
```

Then grep the profile's `logs/agent.log` for `API call #1: model=<expected> provider=<expected>`. This does not exercise compression (single turn) and does not pick up `LCM_*` env changes — those still need the gateway restart; verify them via `lcm_status` afterwards. Back up `config.yaml` and `.env` before `hermes config set` changes (`.env` is write-protected for file tools; append `LCM_*` lines via shell).

## Common states

- Unbound status after restart: send a normal message, then check again.
- Database exists but stays empty: verify plugin enablement, `context.engine`, profile, database path, and ignore/stateless patterns.
- Weak exact recall: verify source rows exist, query construction/scope is correct, summary health is sound, and embedding coverage/provenance matches the requested mode.
- Conflicting summary and raw evidence: prefer the newer exact raw evidence and inspect lineage.
- Path B/context-engine schema log: expected on hosts where plugin-registry handlers do not receive active messages; context-engine schemas and dispatch remain the healthy route.
- `async_compaction` doctor check warns (never fails): stale `preparing` batches past the lease timeout, failed batches past backoff with no retry scheduled, or orphan pending rows. Disabled async compaction reports `pass` with zero counts; prepared summaries are invisible to search/recall until promotion.

## Diagnosing compression for a named session

Do this read-only, in order, before proposing a tuning or routing change. A named session may be the wrong one (for example, the successor session started after a model switch) — prove identity first.

1. **Verify the session in `state.db`** (read-only URI), not just the logs: `sessions` row (`model`, `billing_provider`, `billing_base_url`, `message_count`, `input_tokens`, `archived`) plus `session_model_usage` rows and the `messages` `compacted`/`active` breakdown. A session with zero compacted messages and a peak prompt far below every threshold never compressed, whatever the user recalls.
2. **Find the actual provider sessions** when the named one does not match: query `sessions` / `session_model_usage` by `model` or `billing_provider` (e.g. `grok-4.7`, `xai-oauth`). The predecessor session ending just before the named one started is often the real evidence.
3. **Read all log rotations** (`logs/agent.log*`, `gateway.log*`, `errors.log*`) for the session ID, grepping `context compression started|done`, `preflight maintenance`, `compression attempt telemetry`, and `Auxiliary compression: using`. Check the date range and per-model counts — a session that only ever ran the local model has no Grok evidence in it.
4. **Separate trigger classes.** Host-threshold compression fires near `threshold_tokens` from `lcm_status`; LCM `engine_preflight` maintenance (`trigger_source: engine_preflight`, "below … threshold") fires on raw-backlog debt at far lower token counts and is normal-but-frequent, not context pressure. Compare the peak single `in=` prompt, not cumulative `input_tokens`, against the window.
5. **Prove the summary route per attempt.** The first `Auxiliary compression: using …` line may show the session's switched provider while a later retry in the same attempt shows the persisted `model.provider` from `config.yaml` — `auto` re-resolves to the on-disk default when the session runtime is not in scope. A pin (see `configuration.md`) is what makes re-resolution deterministic; raising timeouts alone does not fix a wrong-provider retry.
6. **Check the timeout actually applied.** LCM passes an explicit per-call timeout, so attempts can die at exactly 60.0s (`LCM_SUMMARY_TIMEOUT_MS` default 60000) even when `auxiliary.compression.timeout` is 120. Confirm with `lcm_status` (`summary_timeout_ms` and its source). Also check the failure tail: a primary timeout followed by a fallback-chain entry returning 404 / "not loaded" means the fallback is dead weight, not a rescue.
7. **Verify context length from the catalog, not memory.** `models_dev_cache.json` (and the `xai` provider entry) is the source: grok-4.6/4.7 are 500,000; the ~256k figure belongs to the retired `grok-4`. Confirm the live threshold in the preflight log lines (`below 450,000 threshold` = 0.9 × 500k) before claiming a window mismatch.
8. **Cross-check `lcm.db` (profile dir), not just `state.db`.** `state.db` `messages.compacted`/`active` counts and `sessions.compression_count` are host-side and `compression_count` is not the attempt count. `lcm.db` gives the real compaction evidence: `summary_nodes` by depth (`token_count` vs `source_token_count` — a node at ~1% of source that opens with raw `[Tool calls:` text is a truncated dump, not a summary), `messages.token_estimate` totals, and `lcm_lifecycle_state` frontier/debt. Join both: e.g. thousands of compacted state rows with only dozens of summary nodes means many host attempts no-opped or folded only a leaf chunk.
9. **Mind log vs DB timezones.** Profile `logs/agent.log` timestamps are local (PST), `state.db`/`lcm.db` timestamps are UTC epoch — an 8-hour offset makes log lines look out of order against DB rows unless converted. The active set can also contain a summary carrier timestamped out of order (inserted after a fold), which is normal.
10. **Parse compression telemetry, don't count `started` lines.** `compression attempt telemetry` JSON lines give `commit_status`/`trigger_source`/`total_duration_ms`/`failure_class`: committed attempts are the real folds (report their duration distribution, not the all-attempt median, which is dominated by 4–9 ms `lock_contended` aborts); `explicit_interrupt` aborts after 100–350 s are interrupted folds. `gateway.session_mutations: context compression done … in Ns` lines are the detached hygiene worker's completions, a subset of telemetry, not extra folds.
11. **Name the detached hygiene path separately from LCM preflight.** Gateway hygiene runs detached with a 10 s turn-hold (`hygiene_max_turn_hold_seconds`) and watermark-fenced adoption; when it exceeds the hold it proceeds without compression and the worker adopts later — the surviving `sessions.compression_failure_error` may still say "detached attempt did not commit" even after later successes. A `lock_contended` storm plus HTTP 400s at the window edge is a hygiene worker holding the compression lock, not LCM preflight misbehaving.
12. **Runtime config ≠ on-disk config.** `lcm_status` may report a threshold (e.g. 0.9) that `config.yaml` no longer contains (e.g. 0.70) when the file was edited after the gateway bound the session — the gateway caches config at bind. Report both values and the file mtime; do not "fix" the discrepancy by re-editing the file, and do not prescribe tuning from the file alone.

## Async/background support audit

Answer this from code and tests, not from config names. A follow-up session lookup does not replace the original audit ask — answer the original question first, or state explicitly that you are deferring it.

1. **Read `compaction.py` `compress()` / `_compress_impl()`** and confirm whether the leaf-summarize loop is inline. It is — but only after promotion: `_attempt_async_compaction_promotion(working_messages)` runs first and publishes one ready batch atomically, then the leaf loop handles whatever remains (and handles everything when async is disabled). The inline path is ingest → select backlog outside the fresh tail → `_summarize_leaf_chunk_with_rescue` (blocking `summarize_with_escalation`) → canonical DAG write → condense → assemble. `should_compress_preflight()` is only the gate; the host calls exactly one `compress()` per preflight (see `hermes-agent/agent/compaction/turn/preflight_flow.py` `_engine_preflight_maintenance`).
2. **Do not mistake `deferred_maintenance` for async.** `LCM_DEFERRED_MAINTENANCE_ENABLED` only records raw-backlog debt in lifecycle state (`_should_run_deferred_maintenance`, `_refresh_raw_backlog_debt`) and caps catch-up passes per later turn. A deferred pass still summarizes synchronously in that turn. `threshold_full_sweep` is likewise explicitly synchronous.
3. **Grep for the async feature surface** — `LCM_ASYNC_*` config fields, `compaction_batches` / `pending_summary_nodes` tables, `prepare_background_compaction_once` / `promote_prepared_compaction` / `get_async_compaction_status`. The feature is implemented in `async_compaction.py` (preparer, promotion, scheduler, retention) per `docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md`, default-off; `docs/async-background-compaction.md` is the superseded design spike and `tests/test_async_background_compaction_design.py` is the now-passing RED suite. Tables are created lazily via `ensure_async_compaction_tables()` only when the feature is enabled — a disabled install has no async tables and `schema_version` stays 5. Verify live state with `lcm_status` / `lcm_doctor` (`async_compaction` section), not by grepping config names.
4. **Separate real background work that does not help compaction:** the process-wide `_RollupMaintenanceScheduler` (temporal rollups only), assertion-extraction daemon worker, FTS-integrity scans, local embedding workers. None touch leaf summarization.
5. **The gaps are closed; check the spec, not the spike.** `docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md` pins who calls the preparer and how `worker_enabled` triggers; the promotion transaction's exact writers; fingerprint inputs including `fresh_tail_max_tokens` and effective `threshold_tokens`; focus-topic handling when prep has no foreground focus; spend-guard / circuit-breaker / fallback-order treatment for background calls; retention/GC and session-rollover/rewind behaviour; and the migration pattern (feature tables as additive named markers leaving `schema_version` untouched, per `db_bootstrap.py`). `docs/async-background-compaction.md` predates that spec — do not judge readiness from it. When auditing a *new* upstream design doc, judge it against the generic contracts (host `ContextEngine` + LCM internals), not against the operator's deployment (models, profiles, env pins).
6. **"Who calls" is answered: the scheduler, never inline.** The host `ContextEngine` ABC (`hermes-agent/agent/context_engine/contract.py`) has `compress`, `should_compress_preflight`, `on_turn_complete`, `on_session_start/end`, `update_model`, `bind_host` — no worker, idle, or post-ingest hook. So prep is scheduled from existing LCM entry points: `engine.ingest()` and `on_session_start` (plus bind recovery), never inline in `compress()` or the turn path. The `_AsyncCompactionScheduler` (owner-keyed, one daemon worker per loaded plugin module, rollup-scheduler pattern) uses private SQLite connections plus immutable snapshots, never the engine's live `_store`/`_dag`/`_lifecycle`, shares (does not copy) the spend-guard/circuit-breaker objects, and is cancelled from `shutdown()` with `drain_async_compaction()` for tests.
7. **Prep direction: unprocessed older backlog, never new entries.** "New entries" in this context means messages not yet summarized. The worker advances a separate prep frontier over the oldest raw backlog *outside* the fresh tail; the fresh tail stays raw and untouched. A worker that summarizes the newest messages produces batches that are stale the moment the tail moves. Prepared work is invisible until `compress()` promotes it, and `compress()` only runs when `should_compress_preflight()` fires, so staging a ready batch ahead of the threshold is what makes the eventual fold a publish rather than a summarize.
8. **Tier pre-done-able work when asked what reduces eventual fold cost.** Leaf summaries first; then condensation of *sealed* fanin groups only (a complete group of pending leaves, rejected with its parent if any leaf is rejected — partial groups wait); then deterministic prep (chunk boundaries, source-identity hashes, fingerprint/classification work) computed incrementally per `store_id` so promotion validation is O(batch); then non-canonical side work already best-effort in foreground (pre-compaction extraction, assertion scheduling, temporal rollups), resumable by receipt. Keep foreground-only: promotion transaction, final assembly, overflow/force recovery, and GC of compacted tool results. Mark-off is a prep frontier plus batch state machine (`pending → preparing → ready → promoted/rejected/failed/superseded`), per-leaf persistence for restart resume, and a single-flight claim so two engines cannot summarize the same chunk twice.

## Summarizer health (local Inkling)

Judge the leaf, then the model. The Hermes line `context compression done … rough_tokens=` still includes the preserved fresh tail (`LCM preserved in-place compression boundary`), so a good fold can leave the live session large. The summary size is the `LCM compaction #N: … source→summary tokens` line in that profile's `logs/agent.log`, and `summary_nodes.token_count` versus `source_token_count` in that profile's `lcm.db`.

Responsiveness:

1. Confirm the loaded id with `GET /v1/models` on the Tiiny base URL, using the bearer from `.env`. A 401 is missing auth, not a down server. `/health` can be healthy while `/slots` 404s — this server is not llama.cpp.
2. Send one tiny completion with thinking off. Once the prefix is warm, `prompt_tokens_details.cached_tokens` should cover the prompt and the call should return in a fraction of a second. `cached_tokens: 0` on every repeat means idle-slot reuse is off (`--cache-ram 0`).
3. Do not read a multi-ten-second tiny call as a sick model while `LCM leaf compaction` is in progress in the profile log. One Tiiny process serves every local profile, so the probe is queued behind the summary. Re-probe after `LCM leaf compaction finished`.

Quality: read the newest `summary_nodes` row for that `session_id` and spot-check one path and one line citation against the repo before calling the summary good. No `<think` block and the user's ask kept is the expected shape. A leaf whose `token_count` stays a large fraction of `source_token_count`, with the active message count barely down, is a fat summary — not proof the model is hung. A summary that opens by restating the summarizer's own task ("the user wants me to summarize", "let me analyze") is narration stored as content, not a thinking-channel leak.

## Summary prompts

The system text the summarizer sees is built in `_build_l1_prompt` and `_build_l2_prompt` (`escalation.py`). Two separate files, not symlinks: `~/.hermes/plugins/hermes-lcm/escalation.py` (what coder and the default `HERMES_HOME` load) and `profiles/grok/plugins/hermes-lcm/escalation.py`. Change both or they drift. The running gateway keeps the imported module until restart; leave that restart to the user (same constraint as the context-length cache above).

Write the output contract as a reply rule: the reply is the summary only; do not open with a plan or with "the user wants me to", "let me", or "I will". Do not write character-level contracts ("the first character is…") — the model treats them as a parser rule. Do not ask it to think out loud, and do not tell it a reasoning channel exists or to use one. Inkling has thinking off and no such channel, so that sentence is stored as `message.content`. The sanitizer strips closed `<think>` blocks and rejects a reply that still starts as an unclosed reasoning tag; it does not drop plain prose. Once that reply rule is in, do not add more banned phrases, a required section template, or a tighter token target — the caller already sets the budget, and extra instruction-like sentences get copied into the summary.

`custom_instructions` / `LCM_CUSTOM_INSTRUCTIONS` is a style preference placed in the user-role JSON envelope. The boundary rules tell the model that envelope is data, not instructions, so a hard output rule put there will not hold.

`messages.pinned` only stops garbage collection from replacing an externalized tool result with a stub. Compaction does not read it, and no agent tool sets it. What stays verbatim is the fresh tail (`fresh_tail_count`, default 32). Memory and skills are separate stores, not summary pins.

## Lost request after a fold

When the agent continues an older task immediately after compression, read that session's `state.db` `messages` before touching prompts.

1. Find the newest real user message before the summary row. If `compacted=1` and the next active user message is an older `[Session Arc Summary …]`, the live prompt is that older arc, not the message just sent. The same node id showing up again is the previous arc being re-injected, not a new summary of the latest request.
2. Search the transcript for `[Current user objective preserved from compacted history]`. `_latest_user_context_anchor` in `engine.py` copies a user message omitted from the fresh tail into the summary block, including when the leftover summary budget is already full. Do not delete that block to get back under the assembly cap.
3. A turn longer than `fresh_tail_count` (default 32) can push the user message that started it outside the tail. That is not the only path: the newest message can be the last row and still be compacted. Confirm the summary body does not contain the lost text, then check the host reinsert.
4. `_ensure_compressed_has_user_turn` puts the latest real user message back only when the compressed list has no real user row. The prefix list is `starts_with_lcm_summary` in hermes-agent `session_rules/summary_markers.py`, called from `turns.py`. Do not add it inline in `turns.py`: that file is under the 2000-line cap. The openings currently recognized are `[Session Arc Summary`, `[Recent Summary`, `[Durable Summary`, `[Depth-N Summary`, `[Current user objective preserved from compacted history]`, and `The only task is the user message after this summary.` Do not add another English prefix to that list. A new carrier shape gets one bracketed marker written by the plugin at the start of the row; the host matches only that marker, and the instruction sentence stays after it. The assembled carrier in hermes-lcm `_assemble_context` starts with that last sentence. Replay still recognizes the preserved-objective scaffold when the sentence is in front of it (`_opens_with_preserved_objective` in `reconcile.py`). Those plugin edits are not a substitute for the host check. A gateway process that imported the old modules does not have this until restart.

Do not start this diagnosis at focus-topic truncation or summarizer narration. Those are a different failure. Do not stop once the compacted row is found. Do not put the handoff sentence only in the summarizer prompt.

Before calling any part of that change unnecessary, name the carrier it handles and rerun the test that uses that carrier with only that part removed. A pass means that test does not prove the part. A replay fixture that still contains a summary heading does not exercise the engine handoff strip: the heading regex matches the body anyway. The full-budget carrier is only the handoff line plus the preserved objective, with no summary heading and no expand hint. `test_over_cap_objective_without_summary_heading_is_not_replayed` fails without the always-keep, the in-loop keep, the handoff prepend, or the engine strip. It still passes if the reconcile handoff strip is removed, and it still passes if the old assembly trim that deletes objective parts is put back. Do not cite it as proof of those two. The host prefix check and the reconcile recognition of a headed carrier are separate tests.

Ablate in a detached worktree, not the gateway checkout. `git checkout <parent> -- path` puts the parent blob in the index, so a later `git checkout -- path` restores the parent, not HEAD. Restore with `git checkout HEAD -- path`. A host patch that only matches a summary heading at the start of the row does not replace `starts_with_lcm_summary` once the carrier starts with the handoff sentence.

## Gateway on the fork

The unit runs `~/.hermes/hermes-agent/.hermes/bin/hermes`, and that launcher inserts `~/.hermes/hermes-agent` on `sys.path`. Do not point the unit at the worktree. The launcher and virtualenv are gitignored and exist only in the gateway checkout.

The plugin clones can already be on the fork commit while that checkout is still an older detached HEAD with the host check as a dirty patch. Do not treat the plugin as unswitched. Commit or stash uncommitted summarizer-prompt and skill-note edits onto a side branch before `hermes plugins update`: a conflicting update stashes them and resets the tree to HEAD.

Cut over with `~/.local/bin/hermes-fork-cutover`, from another shell, after the user asks. No arguments is a dry run and must pass before `--apply`. The script refuses if the gateway checkout is not the expected detached SHA or already on the fork commit, if anything besides the two host files is dirty, or if either plugin clone is not on the fork commit. It does not reset uncommitted plugin files.

`--apply` saves the old SHA and the dirty host patch under `~/.hermes/fork-cutover-backups/`, sets `updates.auto_switch_parked_branch` false, stops the gateway, restores those two files, removes the worktree, fetches the fork branch, checks it out, adds `upstream` if missing, points the branch at the fork remote, then runs `hermes --run-module hermes_cli.venv_sync`. It starts the gateway only if that sync succeeds. `--no-start` leaves it stopped. Do not reapply the saved patch onto the fork: that patch is the old-tree inline check, and the fork commit already has `summary_markers.py`. Do not run `hermes update` for the dependency sync. A clean parked branch whose commits are not in `origin/main` is switched back to `main` unless auto-switch is false.

If the fork commits move, change the expected SHAs in the script. Do not check the branch out by hand while the gateway is up.

Push the agent branch with `git -c credential.helper='!gh auth git-credential'` and a fully qualified refspec. A clean HEAD push of the Python-only host commit uses the changed-files pre-push lane. A dirty tree or a push that is not HEAD runs the full desktop typecheck, which fails in a worktree with no desktop install.

Later upstream sync is fetch `upstream` `main` and merge it into the fork branch, then push the fork. Do the same for the plugin branch against its upstream. Do not check `main` out in the gateway directory.

To land only the fix on official main, cherry-pick the fork commit or open a PR from that branch. Do not replay the saved old-tree patch.

`--rollback` stops the gateway, checks out the saved SHA, reapplies the saved patch, syncs the virtualenv, and starts again. It does not move the plugin checkouts. The plugin rollback is the parent of the fork commit. Keep the old virtualenv until one real session on the fork looks right.
