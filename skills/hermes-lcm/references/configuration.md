# Configuration and activation

Hermes-LCM is a general Hermes plugin and a context engine. Both identities must be active:

```yaml
plugins:
  enabled:
    - hermes-lcm

context:
  engine: lcm
```

Restart Hermes after changing plugin or context-engine configuration. Verify with `hermes plugins`, then use `lcm_status` after a normal message has bound the session.

## Installation

An existing checkout can install profile-aware plugin and skill links:

```bash
./scripts/install.sh
HERMES_PROFILE=myprofile ./scripts/install.sh
```

The installer exposes both:

- `plugins/hermes-lcm` for plugin loading;
- `skills/hermes-lcm` for normal skill discovery.

It refuses conflicting paths rather than overwriting an existing install.

## High-impact controls

Use `docs/operator-guide.md` as the complete current source. Start with:

- `LCM_CONTEXT_THRESHOLD`: when normal context pressure triggers compaction;
- `LCM_FRESH_TAIL_COUNT`: newest messages kept raw;
- `LCM_LEAF_CHUNK_TOKENS`: maximum raw material per leaf compaction group;
- `LCM_DATABASE_PATH`: profile-local SQLite path when the default is unsuitable;
- `LCM_IGNORE_SESSION_PATTERNS` and `LCM_STATELESS_SESSION_PATTERNS`: storage ownership boundaries;
- `LCM_ASYNC_BACKGROUND_COMPACTION_ENABLED` (plus `*_WORKER_ENABLED` for off-path scheduling): prepare leaf summaries in the background and promote them atomically in `compress()`; see `docs/operator-guide.md` and `docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md`;
- summary/embedding provider settings only after confirming credentials, cost, and data handling.

`lcm_status` keeps trigger policy separate from usage telemetry. `context_length`,
`context_threshold`, and `threshold_tokens` describe the active compaction
trigger. `last_prompt_tokens` is the latest host-reported prompt size, while
`last_cache_read_tokens` and `cache_read_ratio` describe retrospective provider
usage. The ratio is `last_cache_read_tokens / last_prompt_tokens`. It is not a
measure of recall quality, summary quality, context retention, compression
efficiency, or billing. Billing needs the active model/provider price table and
its token definitions. Use `lcm_doctor`, retrieval or answer checks, and observed
latency alongside the trigger fields when judging a tuning change.

## Compression routing (LCM + `auxiliary.compression`)

There is **one global compression route, no per-main-provider conditional** (`auxiliary.compression.by_provider` does not exist). LCM summaries call the auxiliary client with `task: "compression"`, so `auxiliary.compression` is the authoritative route whenever `LCM_SUMMARY_MODEL` is unset (`lcm_status` then reports `summary_model: "(auxiliary)"`).

- `auxiliary.compression.provider: auto` (default) resolves to **main provider + main model first** — compression already follows the active main provider. Switching the main model to a remote provider should switch summarization too. If it still hits the local model, check for a pin first (`hermes config get auxiliary.compression`, `grep '^LCM_SUMMARY_MODEL=' <profile>/.env`), then start a `/new` session — a session bound before the `/model` switch may keep the old main runtime. Pitfall: even in a switched session, a retry in a preflight/deferred attempt can re-resolve `auto` to the persisted `model.provider` in `config.yaml` (the first `Auxiliary compression: using` line may be correct while retries show the local default); verify per attempt in `logs/agent.log` and use a pin if that re-resolution is what breaks summarization.
- To pin summarization to a remote provider regardless of main model, set it per profile with `hermes config set` under that profile's `HERMES_HOME` (`auxiliary.compression.provider` + `auxiliary.compression.model`, optionally `reasoning_effort: none` for the fast lane). The credential lives in that profile's own `.env` (e.g. `XAI_API_KEY`) — profile `.env` files do not inherit from root. Take the model ID from the `hermes model` picker / provider catalog, never invent one. Match the provider slug to the actual auth: OAuth device-code Grok sessions use `xai-oauth` (`hermes auth list`), not the API-key `xai` provider. A pin also makes re-resolution deterministic — see the retry pitfall under `auto` above. On this install do not leave a glimmer profile on `auto`: that summarizes on glimmer. Do not put `auxiliary.compression` in `/etc/hermes/config.yaml`: managed keys win for every profile, including grok, and grok is remote-only (`xai-oauth` / `grok-4.7` in its own config). Local profiles get the Tiiny block below via `hermes config set`. Do not pin `xai-oauth` / `grok-4.7` onto a local agent.
- **Trap:** `LCM_SUMMARY_MODEL=<prefix>/<model>` only splits into provider + model for named custom providers (plus a conservative registry allowlist, currently `cerebras`). `xai/grok-…` stays a bare model slug on whatever route `auxiliary.compression` resolves to, and a plain model name with `provider: auto` runs that slug on the main provider. Leave `LCM_SUMMARY_MODEL` unset when pinning via `auxiliary.compression`.
- `auxiliary.compression.fallback_chain` is ordered **failure-only** fallback (`{provider, model}` entries), not a conditional on the main provider.
- Timeouts: LCM passes an explicit per-call timeout, so attempts can die at exactly 60.0s (`LCM_SUMMARY_TIMEOUT_MS` default 60000, as `lcm_status` reports) even when `auxiliary.compression.timeout` is 120 — raising only the auxiliary timeout is not reliable for LCM summaries. Raise `LCM_SUMMARY_TIMEOUT_MS` explicitly in the profile `.env` and verify the new value and its source via `lcm_status` after restart; raising the timeout helps a slow summarizer but does not change providers. `auxiliary.compression` edits take effect on the next message without a gateway restart; `LCM_*` env changes are read at plugin load and need a restart.
- Summarizer must write text. Pin `auxiliary.compression` at a chat model whose `/v1/models` entry has `supports_chat` (Tiiny store: `capabilities` includes `main`, `output: Text`). Text Classification / system-one models (`capabilities: [systemone]`, served at `/v1/systemone`) return option probabilities and never emit a summary. A 16k window cannot hold a 20k leaf. Do not pin whatever id is currently `running` if it is a classifier or an image model.
- On this install each local profile's own `config.yaml` carries the Tiiny pin (not `/etc/hermes`, not `provider: auto`). Grok stays on `xai-oauth` / `grok-4.7` and must not receive this block:

```yaml
auxiliary:
  compression:
    provider: tiiny
    model: Qwen/Qwen3.6-35B-A3B
    reasoning_effort: none
    timeout: 300
    extra_body:
      chat_template_kwargs:
        enable_thinking: false
```

  The loaded writer is `Qwen/Qwen3.6-35B-A3B` until a replacement is `running`. Do not pin `glimmer:30b` (both llama.cpp slots, default reasoning `xhigh`, next chat re-prefills cold). Do not pin `xai-oauth` / `grok-4.7` for local agents. Do not co-load it with `Qwen/Qwen3.6-35B-A3B-Turbo` (47%+49% NPU). `openai/gpt-oss-120b` is 100% exclusive and only 131k — not the everyday summarizer. `reasoning_effort: low` does not turn Qwen thinking off. The custom profile sends it as top-level `reasoning_effort`, Qwen still opens a `<think>` block, and LCM drops that block. If the think tag never closes, the summary is discarded and the leaf falls through to a short fallback. That is the slow, lossy summary. Thinking off is `chat_template_kwargs.enable_thinking: false` together with `reasoning_effort: none` (Qwen 400s if effort is set while thinking is false). `reasoning_effort: none` is not sent on the xAI Responses wire (`is_xai` omits `effort: none`); that wire is not this pin.

  Replacing the summarizer: read the live store (`GET /api/v1/models/online_models` on the Pocket), not a saved catalogue. Require `output: Text`, `capabilities` including `main`, and `context_window` ≥ 262144 — a leaf plus the summary prompt has already exceeded 128k, so a 131072 model does not fit. Require thinking unsupported, or toggleable and sent off. Reject a dense ~27B for this job: a long prefill sits on the gateway timeout. Reject the Turbo build of the current base (same writer, faster). Reject a partial download even if the store card says 1M. `thinkingmachines/Inkling-2-Mini` is the store id that meets those constraints (~3.4B active of 26.4B, 41% NPU, thinking unsupported). Download and launch it before changing `model:`. Leaf output is still capped in the plugin at `min(20% of source, 12000)` tokens — a ~100k leaf stays lossy after a model swap; do not promise the new model will keep every hash.
- Load and unload on the Pocket (USB `172.25.8.177`, proxy `:8072`, Bearer `TIINY_API_KEY`, never print the key). `POST /api/v1/models/{urlencoded-id}/stop` unloads. `DELETE /api/v1/models/{id}` deletes the weights — do not DELETE to unload. `GET .../unload_candidate` before launch; if `unload_required`, stop the named occupant, then `POST .../launch` `{"model_id": id}`. Launch is async: poll `GET /api/v1/models/running` until that exact id is `running`, then one short `/v1/chat/completions` with thinking off. A store model has no NPU pin: `PATCH /api/v1/models/{id}` with `npu_usage` returns `LOCAL_MODEL_NOT_EDITABLE`. A launched model stays resident until `POST .../stop`. A chat call to an id that is not running returns 404; Hermes does not load or unload the Pocket per summary. The Pocket llama-server starts from the image `/runtime/server.sh` with `--cache-ram 0`, so the prompt cache is dropped after each request and the next summary re-prefills. Do not raise that to the 8192 MiB default or add `--load-mode mlock` without reading `free` on the Pocket: when swap is already full, locking the GGUF or an 8 GB cache swaps harder instead of making the next summary faster. If a summary was slow, check `running`, the think flag, and whether the slot was released before hunting a pin API. Direct import is `POST /api/v1/models/import` `{"hf_url": ...}` and it starts a real download. `GET /api/v1/models/import/toolkits` lists the only bases a fine-tune may use. Do not POST import to discover the schema, and do not import a repo whose id is already installed — the device creates a `-1` id and pulls the full Hugging Face weights. Pause a bad import with `POST .../pause_download`, then DELETE only that duplicate id.
- Cache pitfall: preflight leaf compaction runs inline, before the model call, once the raw backlog outside the fresh tail exceeds `leaf_chunk_tokens`. That summary blocks the user turn (`api_calls=0`, then an explicit stop) and looks like the chat timed out. Stop aborts the reply, not a summary already in flight. Do not "fix" it by raising `lcm.context_threshold` — preflight already fires far below that. A glimmer prompt-cache miss with no other local session is this session's own replay rewrite, not slot theft. `LCM_FRESH_TAIL_MAX_TOKENS=24000` plus the 20k leaf chunk commits far below the slot cap, including sub-second in-place commits that barely shrink the transcript; llama.cpp then re-prefills the whole prompt (~1000 tok/s, nothing streamed until prefill ends). `LCM_LARGE_OUTPUT_ACTIVE_REPLAY_STUBBING_ENABLED=true` rewrites aged tool results the same way. Those two knobs belong only in `/etc/hermes/.env` (`LCM_FRESH_TAIL_MAX_TOKENS=180000`, stubbing `false`). Managed env is applied last and beats per-profile copies. Do not put the model pin in `.env`. `LCM_*` is read at plugin load, so the tail change waits for a gateway restart. Do not restart the shared gateway from inside a chat.

Optional slash commands are disabled by default with `LCM_ENABLE_SLASH_COMMAND=false`. Destructive cleanup apply is separately guarded. Do not enable mutation surfaces merely to diagnose a problem.

Change one tuning variable at a time, then re-check `lcm_status`, context pressure, summary health, latency, and actual answer quality.
