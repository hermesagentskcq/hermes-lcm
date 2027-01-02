"""Async/background compaction (opt-in) — engine mixin.

Implements the design in ``docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md``:
diagnostics (``get_async_compaction_status`` / doctor anomalies),
preparation (``prepare_background_compaction_once``), atomic promotion
(``promote_prepared_compaction``), the worker scheduler, sealed-parent
condensation, and per-chunk side work.

Diagnostics reads are strictly read-only: they never create the feature
tables, so a disabled install stays at ``schema_version`` 5 with zero
async debt (ABC-1, ABC-2).
"""

from __future__ import annotations

import contextvars
import hashlib
import json
import logging
import sqlite3
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from .tokens import count_message_tokens, count_messages_tokens, count_tokens

logger = logging.getLogger(__name__)

# Process-wide, not per engine. Each session has its own engine, but they
# share one auxiliary summarizer. An instance set lets another session's
# compress() start a second call while a worker is already inside one.
_ASYNC_COMPACTION_INFLIGHT: Dict[str, Any] = {
    "lock": threading.Lock(),
    "batch_ids": set(),
    "blocks": 0,
}
# Set for the whole prepare pass, including the gap between chunks.
# Bind recovery must not demote a batch this process is still writing.
_ASYNC_COMPACTION_PASS_OWNED: Dict[str, Any] = {
    "lock": threading.Lock(),
    "batch_ids": set(),
}

# Async/background compaction debug logging (LCM_ASYNC_BACKGROUND_COMPACTION_DEBUG_LOGGING).
# Gated by a module flag rather than the host log level so enabling the
# flag alone makes every decision fork, retry, and state transition in
# this feature visible in the logs. Synced from config once at engine
# construction; _debug_log also honours a host-configured DEBUG level.
_DEBUG_LOGGING = False


def _set_debug_logging(enabled: bool) -> None:
    global _DEBUG_LOGGING
    _DEBUG_LOGGING = bool(enabled)
    if _DEBUG_LOGGING:
        if logger.getEffectiveLevel() > logging.DEBUG:
            logger.setLevel(logging.DEBUG)
        _attach_debug_handler()
    else:
        for handler in list(logger.handlers):
            if getattr(handler, "_hermes_lcm_async_debug", False):
                logger.removeHandler(handler)
                handler.close()


def _attach_debug_handler() -> None:
    """Give this logger its own DEBUG handler so the flag alone surfaces
    records even though the host's root agent.log handler sits at INFO.

    Writes to the global ``$HERMES_HOME/logs/agent.log`` (falling back to
    stderr) with a filter restricting it to this logger only, so no
    other logger's DEBUG output is affected.
    """
    if any(getattr(h, "_hermes_lcm_async_debug", False) for h in logger.handlers):
        return

    def _only_this_logger(record: logging.LogRecord) -> bool:
        return record.name == __name__

    handler: logging.Handler
    try:
        import os as _os
        from pathlib import Path as _Path

        log_path = _Path(
            _os.environ.get("HERMES_HOME", "~/.hermes")
        ).expanduser() / "logs" / "agent.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(log_path, mode="a", encoding="utf-8")
    except Exception:
        handler = logging.StreamHandler()
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    )
    handler.addFilter(_only_this_logger)
    handler._hermes_lcm_async_debug = True  # type: ignore[attr-defined]
    logger.addHandler(handler)


def _debug_log(msg: str, *args: Any) -> None:
    if _DEBUG_LOGGING or logger.isEnabledFor(logging.DEBUG):
        logger.debug(msg, *args)

_STATE_KEYS = {
    "pending": "pending_batches",
    "preparing": "preparing_batches",
    "promoting": "preparing_batches",
    "ready": "prepared_batches",
    "promoted": "promoted_batches",
    "rejected": "rejected_batches",
    "failed": "failed_batches",
    "superseded": "superseded_batches",
}

_ACTIVE_STATES = ("pending", "preparing", "ready", "promoting")


@dataclass
class BatchSummary:
    """Summary of one background preparation batch (spec Appendix C)."""

    batch_id: str
    state: str  # "disabled" when the feature is off
    conversation_id: str
    session_id: str
    frontier_start_store_id: int
    frontier_end_store_id: int
    expected_leaf_count: int
    prepared_leaf_count: int
    source_ids: List[int] = field(default_factory=list)


@dataclass
class PromotionResult:
    """Outcome of a promotion attempt (spec Appendix C)."""

    promoted: bool
    batch_id: str
    reason: str  # "" on success; rejection reason otherwise
    promoted_leaf_count: int = 0
    promoted_node_count: int = 0  # leaves + sealed parents (Phase 2)


class _AsyncCompactionScheduler:
    """Process-wide, owner-keyed prep scheduler (rollup-scheduler pattern).

    A worker pool bounded by the configured ``max_concurrent`` cap runs
    jobs; keys are deduplicated while queued, and a key requested while
    active gets at most one follow-up pass. Triggers never summarize
    inline. ``cancel_owner`` drops queued work and flags the owner's
    active job so its prep loop returns the batch to ``pending`` between
    chunks instead of running to completion.
    """

    def __init__(self, max_pending_jobs: int = 64) -> None:
        self._condition = threading.Condition()
        self._max_pending_jobs = max(1, int(max_pending_jobs))
        self._max_workers = 1
        self._workers: set[threading.Thread] = set()
        self._jobs: deque[Tuple[Tuple[str, str], Callable[[], None], contextvars.Context]] = deque()
        self._queued_keys: set[Tuple[str, str]] = set()
        self._active_keys: set[Tuple[str, str]] = set()
        self._follow_up: Dict[Tuple[str, str], Tuple[Callable[[], None], contextvars.Context]] = {}
        self._owned_keys: Dict[object, set[Tuple[str, str]]] = {}
        self._key_owners: Dict[Tuple[str, str], set[object]] = {}
        self._cancelled_owners: set[object] = set()
        # One retry timer per key: (timer, job, context captured at arm
        # time, owner). Fires re-enqueue the key under the captured
        # context so batches whose backoff elapses while the session is
        # idle are retried without waiting for the next turn/session
        # bind.
        self._delayed: Dict[Tuple[str, str], Tuple[threading.Timer, Callable[[], None], contextvars.Context, object]] = {}

    def configure_max_workers(self, max_workers: int) -> None:
        with self._condition:
            self._max_workers = max(1, int(max_workers))
            self._ensure_workers_locked()
            self._condition.notify_all()

    def is_cancelled(self, owner) -> bool:
        with self._condition:
            return owner in self._cancelled_owners

    def _ensure_workers_locked(self) -> None:
        while self._jobs and len(self._workers) < self._max_workers:
            worker = threading.Thread(
                target=self._run, name="lcm-async-background-compaction", daemon=True
            )
            self._workers.add(worker)
            worker.start()

    def _track_owner_locked(self, key, owner) -> None:
        if owner is None:
            return
        self._owned_keys.setdefault(owner, set()).add(key)
        self._key_owners.setdefault(key, set()).add(owner)

    def _release_key_owners_if_idle_locked(self, key) -> None:
        if key in self._queued_keys or key in self._active_keys or key in self._follow_up:
            return
        for owner in self._key_owners.pop(key, set()):
            owned = self._owned_keys.get(owner)
            if owned is None:
                continue
            owned.discard(key)
            if not owned:
                self._owned_keys.pop(owner, None)

    def _enqueue_locked(self, key, job, ctx, *, owner=None) -> bool:
        """Enqueue ``job`` under caller-captured ``ctx``. Condition held."""
        if key in self._queued_keys:
            _debug_log("async compaction: schedule dedup, key %s already queued", key)
            self._track_owner_locked(key, owner)
            return True
        if key in self._active_keys:
            _debug_log("async compaction: schedule, key %s active; storing follow-up", key)
            self._follow_up[key] = (job, ctx)
            self._track_owner_locked(key, owner)
            self._condition.notify_all()
            return True
        if len(self._jobs) >= self._max_pending_jobs:
            _debug_log("async compaction: schedule deferred, queue full (%s)", key)
            logger.warning("async background compaction queue full; deferring %s", key)
            return False
        _debug_log("async compaction: enqueued key %s (queue depth %d)", key, len(self._jobs) + 1)
        self._jobs.append((key, job, ctx))
        self._queued_keys.add(key)
        self._track_owner_locked(key, owner)
        self._ensure_workers_locked()
        self._condition.notify_all()
        return True

    def schedule(self, key, job, *, owner=None) -> bool:
        # Capture the caller's context (profile secret scope is a
        # contextvar; bare worker threads start with an empty one).
        ctx = contextvars.copy_context()
        with self._condition:
            if owner is not None:
                self._cancelled_owners.discard(owner)
            return self._enqueue_locked(key, job, ctx, owner=owner)

    def schedule_delayed(self, key, job, delay_seconds: float, *, owner=None) -> bool:
        """Re-enqueue ``key`` after ``delay_seconds`` (one timer per key).

        Used for retry backoff: a batch left ``pending`` with a future
        ``next_retry_at`` must be retried when the backoff elapses even
        if no turn or session bind arrives in the meantime. The job runs
        under the context captured here, not the timer thread's empty
        context. Re-arming a key replaces its previous timer.
        """
        delay = min(3600.0, max(1.0, float(delay_seconds)))
        with self._condition:
            if owner is not None:
                self._cancelled_owners.discard(owner)
            previous = self._delayed.pop(key, None)
            if previous is not None:
                previous[0].cancel()
                _debug_log("async compaction: retry timer for %s re-armed (previous cancelled)", key)
            ctx = contextvars.copy_context()
            timer = threading.Timer(delay, self._fire_delayed, args=(key,))
            timer.daemon = True
            self._delayed[key] = (timer, job, ctx, owner)
            _debug_log("async compaction: retry timer armed for %s in %.1fs", key, delay)
            timer.start()
            return True

    def _fire_delayed(self, key) -> None:
        with self._condition:
            entry = self._delayed.pop(key, None)
            if entry is None:
                _debug_log("async compaction: retry timer fired for %s but no entry (already consumed)", key)
                return
            _timer, job, ctx, owner = entry
            if owner is not None and owner in self._cancelled_owners:
                _debug_log("async compaction: retry timer for %s skipped, owner %r cancelled", key, owner)
                return
            _debug_log("async compaction: retry timer fired for %s, re-enqueueing", key)
            if not self._enqueue_locked(key, job, ctx, owner=owner):
                timer = threading.Timer(60.0, self._fire_delayed, args=(key,))
                timer.daemon = True
                self._delayed[key] = (timer, job, ctx, owner)
                timer.start()
                _debug_log(
                    "async compaction: retry enqueue deferred, timer re-armed for %s",
                    key,
                )

    def drain_owner(self, owner, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        with self._condition:
            while self._owned_keys.get(owner):
                if deadline is None:
                    self._condition.wait()
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return True

    def cancel_owner(self, owner) -> None:
        """Drop queued (not yet started) jobs owned by ``owner`` and flag
        its active job cancelled so the prep loop stops between chunks."""
        with self._condition:
            if owner is not None:
                self._cancelled_owners.add(owner)
            keys = set(self._owned_keys.get(owner, ()))
            self._jobs = deque(
                item for item in self._jobs if item[0] not in keys
            )
            for key in keys:
                self._queued_keys.discard(key)
                self._follow_up.pop(key, None)
                self._release_key_owners_if_idle_locked(key)
            for key, entry in list(self._delayed.items()):
                if entry[3] is owner or key in keys:
                    entry[0].cancel()
                    self._delayed.pop(key, None)
                    _debug_log("async compaction: cancel_owner dropped retry timer for %s", key)
            _debug_log("async compaction: cancel_owner %r dropped %d owned key(s)", owner, len(keys))
            self._condition.notify_all()

    def _run(self) -> None:
        while True:
            with self._condition:
                while not self._jobs:
                    self._condition.wait()
                key, job, ctx = self._jobs.popleft()
                self._queued_keys.discard(key)
                self._active_keys.add(key)
            _debug_log("async compaction: worker starting job for %s", key)
            while True:
                try:
                    # Run under the context captured at schedule() time so
                    # contextvar-bound profile secret scopes are visible.
                    ctx.run(job)
                except Exception:
                    logger.exception("async background compaction job failed for %s", key)
                else:
                    _debug_log("async compaction: worker finished job for %s", key)
                with self._condition:
                    follow_up = self._follow_up.pop(key, None)
                    if follow_up is not None:
                        _debug_log("async compaction: running stored follow-up for %s", key)
                        job, ctx = follow_up
                        self._condition.notify_all()
                        continue
                    self._active_keys.discard(key)
                    self._release_key_owners_if_idle_locked(key)
                    self._condition.notify_all()
                    break


_ASYNC_COMPACTION_SCHEDULER = _AsyncCompactionScheduler()


def async_compaction_zero_counts(*, enabled: bool = False, worker_enabled: bool = False) -> Dict[str, Any]:
    """The zero-count async_compaction shape (spec Appendix B)."""
    return {
        "enabled": bool(enabled),
        "worker_enabled": bool(worker_enabled),
        "pending_batches": 0,
        "preparing_batches": 0,
        "prepared_batches": 0,
        "promoted_batches": 0,
        "rejected_batches": 0,
        "failed_batches": 0,
        "superseded_batches": 0,
        "pending_summaries": 0,
        "oldest_pending_age_seconds": None,
        "last_rejected_reason": None,
        "last_error": None,
        # S-2: foreground compress() calls that no-opped because a prep
        # pass was inside a summarizer call (in-flight, not just leased).
        "foreground_blocks_total": 0,
    }


class AsyncCompactionMixin:
    """Diagnostics + disabled-guard surface for async/background compaction."""

    # -- helpers -----------------------------------------------------------

    def _async_compaction_enabled(self) -> bool:
        return bool(getattr(self._config, "async_background_compaction_enabled", False))

    def _apply_async_compaction_debug_logging(self) -> None:
        """Sync the module debug flag from config (once, at construction)."""
        _set_debug_logging(
            bool(getattr(self._config, "async_background_compaction_debug_logging", False))
        )

    def _async_compaction_conn(self):
        store = getattr(self, "_store", None)
        return getattr(store, "connection", None) if store is not None else None

    def _async_compaction_tables_exist(self, conn) -> bool:
        try:
            rows = conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name IN ('compaction_batches', 'pending_summary_nodes')"
            ).fetchall()
        except Exception:
            return False
        return {row[0] for row in rows} == {"compaction_batches", "pending_summary_nodes"}

    # -- in-flight summarizer tracking (S-2) -------------------------------
    # The prep lease (ABC-8) is a claim, refreshed before every chunk, so
    # a live lease means "batch claimed", not "summarizer in flight".
    # Foreground blocking keys on the process-wide in-flight set: it is
    # set only around an actual summarizer invocation and cleared on
    # every exit path, so a crashed worker cannot leave a stale marker
    # (the process dies with it). Engines are per session; the auxiliary
    # route is not, so the set cannot live on the instance.
    def _async_compaction_inflight_state(self) -> Dict[str, Any]:
        return _ASYNC_COMPACTION_INFLIGHT

    def _async_compaction_mark_inflight(self, batch_id: str) -> None:
        with self._async_compaction_inflight_state()["lock"]:
            self._async_compaction_inflight_state()["batch_ids"].add(batch_id)

    def _async_compaction_unmark_inflight(self, batch_id: str) -> None:
        with self._async_compaction_inflight_state()["lock"]:
            self._async_compaction_inflight_state()["batch_ids"].discard(batch_id)

    def _async_compaction_mark_pass(self, batch_id: str) -> None:
        with _ASYNC_COMPACTION_PASS_OWNED["lock"]:
            _ASYNC_COMPACTION_PASS_OWNED["batch_ids"].add(batch_id)

    def _async_compaction_unmark_pass(self, batch_id: str) -> None:
        with _ASYNC_COMPACTION_PASS_OWNED["lock"]:
            _ASYNC_COMPACTION_PASS_OWNED["batch_ids"].discard(batch_id)

    def _async_compaction_live_batch_ids(self) -> List[str]:
        """Batches this process is summarizing or still inside a prep pass."""
        with self._async_compaction_inflight_state()["lock"]:
            live = set(self._async_compaction_inflight_state()["batch_ids"])
        with _ASYNC_COMPACTION_PASS_OWNED["lock"]:
            live.update(_ASYNC_COMPACTION_PASS_OWNED["batch_ids"])
        return sorted(live)

    def _async_compaction_drop_contained_leaves(self, conn, batch_id: str) -> int:
        """Delete a depth-0 leaf whose source ids are contained in another.

        A resume that re-chunks can persist a wider leaf over a short one.
        The extra row makes ``prepared_leaf_count`` exceed expected, and the
        duplicate ids can never pass promotion. Keep the wider leaf.
        """
        rows = conn.execute(
            "SELECT pending_id, source_ids, depth FROM pending_summary_nodes "
            "WHERE batch_id = ?",
            (batch_id,),
        ).fetchall()
        leaves: List[Tuple[str, set]] = []
        referenced: set[str] = set()
        for row in rows:
            pending_id = str(row["pending_id"])
            try:
                parsed = json.loads(row["source_ids"])
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            if int(row["depth"] or 0) > 0:
                if isinstance(parsed, list):
                    referenced.update(str(item) for item in parsed)
                continue
            if isinstance(parsed, list):
                leaves.append((pending_id, {int(sid) for sid in parsed}))
        drop: List[str] = []
        for pending_id, ids in leaves:
            if not ids or pending_id in referenced or pending_id in drop:
                continue
            for other_id, other in leaves:
                if other_id == pending_id or other_id in drop:
                    continue
                if ids < other or (ids == other and pending_id > other_id):
                    drop.append(pending_id)
                    break
        if not drop:
            return 0
        conn.executemany(
            "DELETE FROM pending_summary_nodes WHERE pending_id = ?",
            [(pending_id,) for pending_id in drop],
        )
        remaining = conn.execute(
            "SELECT COUNT(*) FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 0",
            (batch_id,),
        ).fetchone()[0]
        conn.execute(
            "UPDATE compaction_batches SET prepared_leaf_count = ?, updated_at = ? "
            "WHERE batch_id = ?",
            (int(remaining), time.time(), batch_id),
        )
        conn.commit()
        _debug_log(
            "async compaction: batch %s dropped %d contained leaf(s); prepared now %s",
            batch_id, len(drop), remaining,
        )
        return len(drop)

    def _async_compaction_leaf_cover_count(self, conn, batch_row) -> int:
        """Leaf count when stored depth-0 rows cover the frontier exactly.

        Returns 0 when the rows overlap, leave a gap, or miss an endpoint.
        """
        rows = conn.execute(
            "SELECT source_ids FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 0 "
            "ORDER BY source_range_start_store_id, source_range_end_store_id",
            (batch_row["batch_id"],),
        ).fetchall()
        flat: List[int] = []
        for row in rows:
            try:
                flat.extend(int(sid) for sid in json.loads(row["source_ids"]))
            except (TypeError, ValueError, json.JSONDecodeError):
                return 0
        if (
            not flat
            or sorted(flat) != flat
            or len(set(flat)) != len(flat)
            or flat[0] != int(batch_row["frontier_start_store_id"])
            or flat[-1] != int(batch_row["frontier_end_store_id"])
        ):
            return 0
        return len(rows)

    def _async_compaction_foreground_summary_blocked(self) -> bool:
        """True while this process is inside a prepare pass or a summarizer call.

        ``compress()`` must not start a synchronous leaf summary then:
        the worker is on the same auxiliary route, and waiting behind it
        blocks the turn until ``auxiliary.compression.timeout``. The
        pass-owned set covers the gap between chunks and sealed-parent
        calls, which are not in the in-flight set. A live lease alone,
        with no pass in this process, does not block.
        """
        if not self._async_compaction_enabled():
            return False
        inflight = self._async_compaction_inflight_state()
        with inflight["lock"]:
            busy = bool(inflight["batch_ids"])
        if not busy:
            with _ASYNC_COMPACTION_PASS_OWNED["lock"]:
                busy = bool(_ASYNC_COMPACTION_PASS_OWNED["batch_ids"])
        if not busy:
            return False
        with inflight["lock"]:
            inflight["blocks"] += 1
            return True

    def _async_compaction_scope(self):
        """(WHERE clause, params) scoping counts to the current conversation."""
        conversation_id = getattr(self, "current_conversation_id", None)
        if conversation_id:
            return "conversation_id = ?", (conversation_id,)
        return "1 = 1", ()

    # -- diagnostics (U-AB-2) ----------------------------------------------

    def get_async_compaction_status(self) -> Dict[str, Any]:
        """Return the async_compaction status shape; never raises, never writes."""
        try:
            enabled = self._async_compaction_enabled()
            if not enabled:
                return async_compaction_zero_counts(enabled=False, worker_enabled=False)
            worker_enabled = bool(
                getattr(self._config, "async_background_compaction_worker_enabled", False)
            )
            conn = self._async_compaction_conn()
            if conn is None or not self._async_compaction_tables_exist(conn):
                return async_compaction_zero_counts(
                    enabled=True, worker_enabled=worker_enabled
                )

            scope, params = self._async_compaction_scope()
            status = async_compaction_zero_counts(
                enabled=True, worker_enabled=worker_enabled
            )
            for state, key in _STATE_KEYS.items():
                row = conn.execute(
                    f"SELECT COUNT(*) FROM compaction_batches WHERE state = ? AND {scope}",
                    (state, *params),
                ).fetchone()
                if row:
                    status[key] += int(row[0])

            active_placeholders = ",".join("?" * len(_ACTIVE_STATES))
            row = conn.execute(
                f"SELECT COUNT(*) FROM pending_summary_nodes AS p "
                f"JOIN compaction_batches AS b ON b.batch_id = p.batch_id "
                f"WHERE b.state IN ({active_placeholders}) AND p.{scope}",
                (*_ACTIVE_STATES, *params),
            ).fetchone()
            if row:
                status["pending_summaries"] = int(row[0])

            row = conn.execute(
                f"SELECT MIN(created_at) FROM compaction_batches "
                f"WHERE state IN ({active_placeholders}) AND {scope}",
                (*_ACTIVE_STATES, *params),
            ).fetchone()
            if row and row[0] is not None:
                status["oldest_pending_age_seconds"] = max(0.0, time.time() - float(row[0]))

            row = conn.execute(
                f"SELECT rejected_reason FROM compaction_batches "
                f"WHERE state = 'rejected' AND rejected_reason IS NOT NULL "
                f"AND {scope} ORDER BY updated_at DESC LIMIT 1",
                params,
            ).fetchone()
            if row:
                status["last_rejected_reason"] = row[0]

            row = conn.execute(
                f"SELECT last_error FROM compaction_batches "
                f"WHERE last_error IS NOT NULL AND {scope} ORDER BY updated_at DESC LIMIT 1",
                params,
            ).fetchone()
            if row:
                status["last_error"] = row[0]

            inflight = self._async_compaction_inflight_state()
            with inflight["lock"]:
                status["foreground_blocks_total"] = int(inflight["blocks"])

            return status
        except Exception:
            return async_compaction_zero_counts(
                enabled=self._async_compaction_enabled(),
                worker_enabled=False,
            )

    def async_compaction_doctor_anomalies(self) -> List[str]:
        """Async health anomalies for lcm_doctor (spec section 3.8, OI-AB-8).

        Warn-only by construction: callers must never turn these into a
        ``fail``.
        """
        if not self._async_compaction_enabled():
            return []
        conn = self._async_compaction_conn()
        if conn is None or not self._async_compaction_tables_exist(conn):
            return []
        try:
            now = time.time()
            timeout = float(
                getattr(
                    self._config,
                    "async_background_compaction_stale_preparing_timeout_seconds",
                    900,
                )
            )
            anomalies: List[str] = []
            row = conn.execute(
                "SELECT COUNT(*) FROM compaction_batches "
                "WHERE state = 'preparing' AND ("
                "(lease_expires_at IS NOT NULL AND lease_expires_at < ?) "
                "OR (lease_expires_at IS NULL AND created_at < ?))",
                (now, now - timeout),
            ).fetchone()
            if row and row[0]:
                anomalies.append(
                    f"{row[0]} preparing batch(es) older than "
                    f"{timeout:g}s stale timeout"
                )
            row = conn.execute(
                "SELECT COUNT(*) FROM compaction_batches "
                "WHERE state = 'failed' AND (next_retry_at IS NULL OR next_retry_at <= ?)",
                (now,),
            ).fetchone()
            if row and row[0]:
                anomalies.append(
                    f"{row[0]} failed batch(es) past backoff with no retry scheduled"
                )
            # Ready batches whose live fingerprint no longer matches are
            # stale: promotion will reject them, so surface it as a warn.
            for batch_row in conn.execute(
                "SELECT batch_id, policy_fingerprint, summary_route_fingerprint "
                "FROM compaction_batches WHERE state = 'ready'"
            ).fetchall():
                depth_row = conn.execute(
                    "SELECT COUNT(*) FROM pending_summary_nodes "
                    "WHERE batch_id = ? AND depth > 0",
                    (batch_row[0],),
                ).fetchone()
                if self._async_compaction_policy_fingerprint(
                    include_depth0_only=not bool(depth_row and depth_row[0])
                ) != batch_row[1] or (
                    self._async_compaction_route_fingerprint() != batch_row[2]
                ):
                    anomalies.append(
                        f"ready batch {batch_row[0]} fingerprint no longer matches live config"
                    )
            row = conn.execute(
                "SELECT COUNT(*) FROM pending_summary_nodes AS p "
                "LEFT JOIN compaction_batches AS b ON b.batch_id = p.batch_id "
                "WHERE b.batch_id IS NULL"
            ).fetchone()
            if row and row[0]:
                anomalies.append(
                    f"{row[0]} pending summary row(s) reference a missing batch"
                )
            return anomalies
        except Exception:
            return []

    # -- preparer (U-AB-3) ---------------------------------------------------

    _FOCUS_POLICY = "prep_time_auto"

    def _async_compaction_private_conn(self):
        """Open a private SQLite connection for pending-table work.

        Returns ``None`` when no file-backed database exists (``:memory:``
        installs); callers then fall back to the engine store connection.
        Pending writes never go through the live ``_dag``/``_lifecycle``
        connections (ABC-16).
        """
        db_path = str(getattr(getattr(self, "_store", None), "db_path", "") or "")
        if not db_path or db_path == ":memory:":
            return None
        conn = sqlite3.connect(db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def _async_compaction_policy_fingerprint(self, *, include_depth0_only: bool = True) -> str:
        """Hash every compaction-policy input affecting chunking/semantics (§3.4).

        Depth > 0 gates (fanin, max depth, cache-friendly) are included only
        for batches carrying depth > 0 rows; leaf-only batches exclude them.
        """
        config = self._config
        payload: Dict[str, Any] = {
            "protocol": "async_compaction_protocol_v1",
            "fresh_tail_count": config.fresh_tail_count,
            "fresh_tail_max_tokens": config.fresh_tail_max_tokens,
            "leaf_chunk_tokens": config.leaf_chunk_tokens,
            "dynamic_leaf_chunk_enabled": config.dynamic_leaf_chunk_enabled,
            "dynamic_leaf_chunk_max": config.dynamic_leaf_chunk_max,
            "context_threshold": config.context_threshold,
            "threshold_tokens": getattr(self, "threshold_tokens", None),
            "ignore_message_patterns": list(getattr(config, "ignore_message_patterns", []) or []),
            "ignore_message_patterns_source": getattr(
                config, "ignore_message_patterns_source", ""
            ),
            "sensitive_patterns_enabled": getattr(config, "sensitive_patterns_enabled", False),
            "sensitive_patterns": sorted(getattr(config, "sensitive_patterns", []) or []),
            "large_output_externalization_enabled": getattr(
                config, "large_output_externalization_enabled", False
            ),
            "large_output_externalization_threshold_chars": getattr(
                config, "large_output_externalization_threshold_chars", 0
            ),
            "large_output_active_replay_stubbing_enabled": getattr(
                config, "large_output_active_replay_stubbing_enabled", False
            ),
            "large_output_active_replay_stub_threshold_tokens": getattr(
                config, "large_output_active_replay_stub_threshold_tokens", 0
            ),
            "large_output_transcript_gc_enabled": getattr(
                config, "large_output_transcript_gc_enabled", False
            ),
            "custom_instructions": getattr(config, "custom_instructions", "") or "",
            "l2_budget_ratio": config.l2_budget_ratio,
            "l3_truncate_tokens": config.l3_truncate_tokens,
            "focus_policy": self._FOCUS_POLICY,
            "focus_derivation": "chunk_plus_continuity",
        }
        if not include_depth0_only:
            payload.update({
                "condensation_fanin": config.condensation_fanin,
                "incremental_max_depth": config.incremental_max_depth,
                "cache_friendly_condensation_enabled": getattr(
                    config, "cache_friendly_condensation_enabled", False
                ),
                "cache_friendly_min_debt_groups": getattr(
                    config, "cache_friendly_min_debt_groups", 0
                ),
            })
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()

    @staticmethod
    def _async_compaction_parse_route(model: Any) -> Optional[Dict[str, str]]:
        """Split a ``provider:model`` / ``provider/model`` route when present."""
        text = str(model or "").strip()
        for separator in (":", "/"):
            if separator in text:
                provider, _, rest = text.partition(separator)
                if provider and rest:
                    return {"provider": provider, "model": rest}
        return None

    def _async_compaction_route_fingerprint(self) -> str:
        """Hash the effective summarizer contract (§3.4). Timeout excluded."""
        model = getattr(self._config, "summary_model", "") or ""
        parsed = self._async_compaction_parse_route(model)
        payload = {
            "protocol": "async_compaction_protocol_v1",
            # Key on the parsed route when the model carries a provider
            # prefix so separator-only spellings fingerprint identically.
            "summary_model": parsed["model"] if parsed else model,
            "summary_fallback_models": list(
                getattr(self._config, "summary_fallback_models", []) or []
            ),
            "parsed_route": parsed,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()

    @staticmethod
    def _async_compaction_identity_hash(row: Dict[str, Any]) -> str:
        """Canonical per-source-row identity hash (§3.4)."""
        def _digest(value: Any) -> str:
            return hashlib.sha256(str(value or "").encode("utf-8")).hexdigest()

        canonical = "|".join([
            str(row.get("store_id", "")),
            str(row.get("session_id", "") or ""),
            str(row.get("conversation_id", "") or ""),
            str(row.get("role", "") or ""),
            _digest(row.get("content")),
            str(row.get("tool_call_id", "") or ""),
            _digest(row.get("tool_calls")),
            str(row.get("tool_name", "") or ""),
            str(row.get("timestamp", "")),
        ])
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @staticmethod
    def _async_compaction_stored_leaf_coverage_hash(leaf_rows) -> Optional[str]:
        """Coverage hash of the identities the leaves were actually summarized from.

        Sorted by store id, matching the live-row hash promotion recomputes.
        Returns None when a leaf row is malformed. This is not the hash stored
        on the batch at insert time: source rows can change in place before a
        chunk is summarized, and the leaf hashes are the contract.
        """
        by_id: Dict[int, str] = {}
        for row in leaf_rows:
            try:
                source_ids = json.loads(row["source_ids"])
                hashes = json.loads(row["source_identity_hashes"])
            except (TypeError, ValueError, KeyError):
                return None
            if (
                not isinstance(source_ids, list)
                or not isinstance(hashes, list)
                or len(source_ids) != len(hashes)
            ):
                return None
            for sid, digest in zip(source_ids, hashes):
                # Dedupe by store id (sorted(set(...)) parity with the live
                # hash); a conflicting digest for the same id is malformed.
                if sid in by_id and by_id[sid] != str(digest):
                    return None
                by_id[int(sid)] = str(digest)
        if not by_id:
            return None
        return hashlib.sha256(
            "\n".join(by_id[sid] for sid in sorted(by_id)).encode("utf-8")
        ).hexdigest()

    def _async_compaction_refresh_coverage_hash(self, conn, batch_id: str) -> None:
        """Rewrite the batch coverage hash from the persisted leaf identities."""
        rows = conn.execute(
            "SELECT source_ids, source_identity_hashes FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 0",
            (batch_id,),
        ).fetchall()
        coverage = self._async_compaction_stored_leaf_coverage_hash(rows)
        if coverage is None:
            return
        conn.execute(
            "UPDATE compaction_batches SET source_coverage_hash = ? WHERE batch_id = ?",
            (coverage, batch_id),
        )

    def _async_compaction_source_rows(self, conn, store_ids: List[int]) -> List[Dict[str, Any]]:
        if not store_ids:
            return []
        placeholders = ",".join("?" * len(store_ids))
        rows = conn.execute(
            f"SELECT store_id, session_id, conversation_id, role, content, "
            f"tool_call_id, tool_calls, tool_name, timestamp "
            f"FROM messages WHERE store_id IN ({placeholders})",
            list(store_ids),
        ).fetchall()
        by_id = {row[0]: row for row in rows}
        return [
            {
                "store_id": row[0], "session_id": row[1], "conversation_id": row[2],
                "role": row[3], "content": row[4], "tool_call_id": row[5],
                "tool_calls": row[6], "tool_name": row[7], "timestamp": row[8],
            }
            for store_id in sorted(store_ids)
            if (row := by_id.get(store_id)) is not None
        ]

    @staticmethod
    def _async_compaction_batch_summary(row) -> BatchSummary:
        return BatchSummary(
            batch_id=row["batch_id"],
            state=row["state"],
            conversation_id=row["conversation_id"],
            session_id=row["session_id"],
            frontier_start_store_id=row["frontier_start_store_id"],
            frontier_end_store_id=row["frontier_end_store_id"],
            expected_leaf_count=row["expected_leaf_count"],
            prepared_leaf_count=row["prepared_leaf_count"],
            source_ids=[],
        )

    def prepare_background_compaction_once(
        self, messages, *, eligible: Optional[List[Tuple[Dict[str, Any], int]]] = None
    ) -> Optional[BatchSummary]:
        """Prepare one leaf batch in the background, or return ``None``.

        The ABC-1 guard lives here: disabled, bypassed, ignored, and
        stateless sessions return ``None`` and touch nothing. Enabled
        sessions claim (or resume) one batch and persist each completed
        leaf immediately into the pending tables — never canonical state
        (ABC-3, ABC-7). ``eligible`` is a precomputed (message, store_id)
        prefix from the trigger thread; when omitted it is computed here
        from live state (manual callers only).
        """
        if not self._async_compaction_enabled():
            _debug_log("async compaction: prep skipped, feature disabled")
            return None
        if getattr(self, "current_session_ignored", False):
            _debug_log("async compaction: prep skipped, session ignored")
            return None
        if getattr(self, "current_session_stateless", False):
            _debug_log("async compaction: prep skipped, session stateless")
            return None
        bypass_check = getattr(self, "_bypasses_lcm_context_management", None)
        if callable(bypass_check) and bypass_check():
            _debug_log("async compaction: prep skipped, session bypasses LCM context management")
            return None
        if not messages:
            _debug_log("async compaction: prep skipped, no messages")
            return None
        conversation_id = getattr(self, "current_conversation_id", None)
        session_id = getattr(self, "current_session_id", None)
        if not conversation_id or not session_id:
            _debug_log("async compaction: prep skipped, no conversation/session id")
            return None

        private_conn = self._async_compaction_private_conn()
        own_conn = private_conn is not None
        conn = private_conn if own_conn else self._async_compaction_conn()
        if conn is None:
            _debug_log("async compaction: prep skipped, no DB connection")
            return None
        previous_row_factory = None
        pass_batch_id = None
        if not own_conn:
            previous_row_factory = conn.row_factory
            conn.row_factory = sqlite3.Row
        try:
            from .db_bootstrap import ensure_async_compaction_tables

            ensure_async_compaction_tables(conn)
            now = time.time()
            stale_timeout = float(
                getattr(
                    self._config,
                    "async_background_compaction_stale_preparing_timeout_seconds",
                    900,
                )
            )
            backoff = float(
                getattr(
                    self._config,
                    "async_background_compaction_retry_backoff_seconds",
                    300,
                )
            )
            # Reclaim expired preparing claims so a crashed worker's range
            # can be resumed (ABC-8). Live-leased preparing rows are never
            # taken over; the resumable query below excludes them.
            conn.execute(
                "UPDATE compaction_batches SET state = 'pending', updated_at = ? "
                "WHERE conversation_id = ? AND state = 'preparing' "
                "AND lease_expires_at IS NOT NULL AND lease_expires_at < ?",
                (now, conversation_id, now),
            )
            conn.commit()

            # S-4: never spend the worker on a later batch while the
            # earliest unpromoted batch for this conversation is
            # leased-but-idle. Promotion requires the lifecycle
            # frontier to equal the batch start, so later work cannot
            # publish first anyway; wait for its lease to lapse (the
            # expired-reclaim above then flips it to pending).
            earliest = conn.execute(
                "SELECT batch_id, state, lease_expires_at FROM compaction_batches "
                "WHERE conversation_id = ? AND state IN ('pending', 'failed', 'preparing') "
                "ORDER BY frontier_start_store_id ASC, frontier_end_store_id ASC, "
                "created_at ASC LIMIT 1",
                (conversation_id,),
            ).fetchone()
            if (
                earliest is not None
                and earliest["state"] == "preparing"
                and earliest["lease_expires_at"] is not None
                and earliest["lease_expires_at"] >= now
            ):
                _debug_log(
                    "async compaction: earliest batch %s is leased-but-idle; "
                    "not claiming a later batch for conversation %s",
                    earliest["batch_id"], conversation_id,
                )
                return None

            # A batch whose range is already behind the lifecycle frontier,
            # or already intersects a published depth-0 node, can never
            # promote. Leaving it pending makes it the earliest claim forever
            # (live 0785ced4) and blocks a new batch for this session.
            # Retire those before the claim. A range that is merely absent
            # from this snapshot stays pending — eligibility can return.
            canonical_ids = self._async_compaction_canonical_source_ids(conn, session_id)
            frontier_row = conn.execute(
                "SELECT current_frontier_store_id FROM lcm_lifecycle_state "
                "WHERE conversation_id = ? AND current_session_id = ?",
                (conversation_id, session_id),
            ).fetchone()
            lifecycle_frontier = int(frontier_row[0] or 0) if frontier_row else 0
            stale_rows = conn.execute(
                "SELECT * FROM compaction_batches WHERE conversation_id = ? "
                "AND state IN ('pending', 'failed', 'ready') "
                "AND (next_retry_at IS NULL OR next_retry_at <= ?) "
                "ORDER BY frontier_start_store_id ASC, frontier_end_store_id ASC, "
                "created_at ASC",
                (conversation_id, now),
            ).fetchall()
            for stale in stale_rows:
                range_end = int(stale["frontier_end_store_id"])
                declared = self._async_compaction_declared_source_ids(conn, stale)
                if range_end <= lifecycle_frontier:
                    retire_state, retire_reason = "superseded", None
                elif declared & canonical_ids:
                    retire_state, retire_reason = "rejected", "canonical_source_overlap"
                else:
                    continue
                if retire_state == "rejected":
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'rejected', "
                        "rejected_reason = ?, lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state IN ('pending', 'failed', 'ready')",
                        (retire_reason, now, stale["batch_id"]),
                    )
                else:
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'superseded', "
                        "lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state IN ('pending', 'failed', 'ready')",
                        (now, stale["batch_id"]),
                    )
                conn.commit()
                _debug_log(
                    "async compaction: batch %s retired -> %s (%s)",
                    stale["batch_id"], retire_state, retire_reason or "behind lifecycle frontier",
                )

            # Resumable batches honour the retry backoff (§3.5(5)): a
            # pending/failed batch whose next_retry_at is still in the
            # future is not retried yet. Preparing rows are excluded here;
            # expired ones were reclaimed above. Frontier order, not
            # creation order, so the earliest unpromoted range goes first.
            resumable = conn.execute(
                "SELECT * FROM compaction_batches WHERE conversation_id = ? "
                "AND state IN ('pending', 'failed') "
                "AND (next_retry_at IS NULL OR next_retry_at <= ?) "
                "ORDER BY frontier_start_store_id ASC, frontier_end_store_id ASC, "
                "created_at ASC LIMIT 1",
                (conversation_id, now),
            ).fetchone()

            if resumable is not None:
                batch_id = resumable["batch_id"]
                _debug_log(
                    "async compaction: resumable batch %s (state=%s, prepared %s/%s, "
                    "failure_count=%s, next_retry_at=%s) for conversation %s",
                    batch_id, resumable["state"], resumable["prepared_leaf_count"],
                    resumable["expected_leaf_count"], resumable["failure_count"],
                    resumable["next_retry_at"], conversation_id,
                )
                # Atomic claim (ABC-8): the conditional update wins only if
                # the batch is still claimable and its backoff has elapsed.
                cursor = conn.execute(
                    "UPDATE compaction_batches SET state = 'preparing', "
                    "lease_expires_at = ?, updated_at = ? WHERE batch_id = ? "
                    "AND state IN ('pending', 'failed') "
                    "AND (next_retry_at IS NULL OR next_retry_at <= ?)",
                    (now + stale_timeout, now, batch_id, now),
                )
                conn.commit()
                if cursor.rowcount != 1:
                    _debug_log("async compaction: claim lost for batch %s (rowcount=%s); another worker owns it", batch_id, cursor.rowcount)
                    return None
                batch_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                # Resume: recompute chunking over the stored range using the
                # stored leaf chunk size, bounded to [start, end] (ABC-6),
                # then skip covered ranges.
                if eligible is not None:
                    eligible = [
                        pair for pair in eligible
                        if int(batch_row["frontier_start_store_id"]) <= pair[1]
                        <= int(batch_row["frontier_end_store_id"])
                    ] or None
                else:
                    eligible = self._async_compaction_eligible_prefix(
                        messages,
                        prep_frontier=int(batch_row["frontier_start_store_id"]) - 1,
                        upper_bound=int(batch_row["frontier_end_store_id"]),
                    )
                if canonical_ids and eligible:
                    eligible = [
                        pair for pair in eligible if pair[1] not in canonical_ids
                    ] or None
                if eligible is None:
                    # A fully covered batch whose messages are absent from
                    # this snapshot is ready, not a permanent pending blocker.
                    leaf_ids = self._async_compaction_covered_leaf_ids(conn, batch_id)
                    if (
                        self._async_compaction_leaf_cover_count(conn, batch_row) > 0
                        and not (set(leaf_ids) & set(canonical_ids))
                    ):
                        leaf_count = self._async_compaction_depth0_leaf_count(conn, batch_id)
                        self._async_compaction_refresh_coverage_hash(conn, batch_id)
                        conn.execute(
                            "UPDATE compaction_batches SET state = 'ready', "
                            "prepared_leaf_count = ?, lease_expires_at = NULL, "
                            "updated_at = ? WHERE batch_id = ? AND state = 'preparing'",
                            (leaf_count, now, batch_id),
                        )
                        conn.commit()
                        _debug_log(
                            "async compaction: batch %s covered with no eligible "
                            "prefix -> ready",
                            batch_id,
                        )
                        return self._async_compaction_batch_summary(
                            conn.execute(
                                "SELECT * FROM compaction_batches WHERE batch_id = ?",
                                (batch_id,),
                            ).fetchone()
                        )
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'pending', "
                        "lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state = 'preparing'",
                        (now, batch_id),
                    )
                    conn.commit()
                    _debug_log(
                        "async compaction: batch %s claim released "
                        "(no eligible prefix on resume) -> pending", batch_id,
                    )
                    return self._async_compaction_batch_summary(batch_row)
                chunks = self._async_compaction_split_chunks(
                    eligible, int(batch_row["leaf_chunk_tokens"])
                )
                self._async_compaction_drop_contained_leaves(conn, batch_id)
                batch_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                covered_ids = self._async_compaction_covered_leaf_ids(conn, batch_id)
                pending_chunks = self._async_compaction_uncovered_units(chunks, covered_ids)
                leaf_count = self._async_compaction_depth0_leaf_count(conn, batch_id)
                if (
                    not pending_chunks
                    and leaf_count >= int(batch_row["expected_leaf_count"])
                    and covered_ids
                    and min(covered_ids) == int(batch_row["frontier_start_store_id"])
                    and max(covered_ids) == int(batch_row["frontier_end_store_id"])
                ):
                    # All recomputed chunks are covered. Reconcile the
                    # denormalized counter with reality: resume re-chunking
                    # may have persisted extra (split) leaves, so equality
                    # with expected_leaf_count is not required.
                    self._async_compaction_refresh_coverage_hash(conn, batch_id)
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'ready', "
                        "prepared_leaf_count = ?, lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state = 'preparing'",
                        (leaf_count, now, batch_id),
                    )
                    conn.commit()
                    return self._async_compaction_batch_summary(
                        conn.execute(
                            "SELECT * FROM compaction_batches WHERE batch_id = ?",
                            (batch_id,),
                        ).fetchone()
                    )
            else:
                # ABC-6 monotonic prep frontier: never re-summarize a
                # range covered by an active batch or already compacted.
                # Applied to precomputed eligibility too, which may be
                # stale by the time the worker runs.
                frontier = 0
                frontier_row = conn.execute(
                    "SELECT current_frontier_store_id FROM lcm_lifecycle_state "
                    "WHERE conversation_id = ? AND current_session_id = ?",
                    (conversation_id, session_id),
                ).fetchone()
                if frontier_row:
                    frontier = max(frontier, int(frontier_row[0]))
                active_end = conn.execute(
                    "SELECT MAX(frontier_end_store_id) FROM compaction_batches "
                    "WHERE conversation_id = ? "
                    "AND state IN ('pending', 'preparing', 'ready', 'promoting', 'failed')",
                    (conversation_id,),
                ).fetchone()
                if active_end and active_end[0] is not None:
                    frontier = max(frontier, int(active_end[0]))
                if eligible is not None:
                    eligible = [pair for pair in eligible if pair[1] > frontier] or None
                else:
                    eligible = self._async_compaction_eligible_prefix(
                        messages, prep_frontier=frontier
                    )
                # Drop store ids already published. A batch that includes
                # them is rejected wholesale at promotion (canonical_source_overlap)
                # after the summarizer has already been paid.
                if canonical_ids and eligible:
                    eligible = [pair for pair in eligible if pair[1] not in canonical_ids] or None
                if not eligible:
                    _debug_log("async compaction: no eligible prefix for conversation %s; nothing to prepare", conversation_id)
                    return None
                working_chunk = self._working_leaf_chunk_tokens(
                    count_messages_tokens([msg for msg, _sid in eligible])
                )
                chunks = self._async_compaction_split_chunks(eligible, working_chunk)
                if not chunks:
                    _debug_log("async compaction: eligible prefix produced no chunks for conversation %s", conversation_id)
                    return None
                max_leaves = int(
                    getattr(self._config, "async_background_compaction_max_leaves_per_batch", 8) or 0
                )
                if max_leaves > 0 and len(chunks) > max_leaves:
                    chunks = chunks[:max_leaves]
                    eligible = [pair for chunk in chunks for pair in chunk]
                    _debug_log(
                        "async compaction: capped new batch at %d leaf chunk(s) for conversation %s",
                        max_leaves, conversation_id,
                    )
                source_rows = self._async_compaction_source_rows(
                    conn, [sid for _msg, sid in eligible]
                )
                identity_by_id = {
                    row["store_id"]: self._async_compaction_identity_hash(row)
                    for row in source_rows
                }
                # Same canonicalization as the stored-leaf and live hashes:
                # identity hashes ordered by sorted(set(source_ids)).
                coverage_hash = hashlib.sha256(
                    "\n".join(
                        identity_by_id[sid] for sid in sorted(set(identity_by_id))
                    ).encode("utf-8")
                ).hexdigest()
                focus_topic = self._derive_auto_focus_topic(
                    [msg for msg, _sid in eligible]
                )
                derivation = {
                    "focus_policy": self._FOCUS_POLICY,
                    "derivation": "chunk_plus_continuity",
                    "derived_from_store_ids": [sid for _msg, sid in eligible],
                }
                batch_id = uuid.uuid4().hex
                # Atomic claim (ABC-8): the max_batches backpressure check
                # and the batch insert share one write transaction.
                try:
                    conn.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError:
                    return None
                try:
                    active = conn.execute(
                        "SELECT COUNT(*) FROM compaction_batches WHERE conversation_id = ? "
                        "AND state IN ('pending', 'preparing', 'ready', 'promoting')",
                        (conversation_id,),
                    ).fetchone()[0]
                    if active >= int(
                        getattr(self._config, "async_background_compaction_max_batches", 2)
                    ):
                        _debug_log("async compaction: max_batches backpressure for conversation %s (active=%d)", conversation_id, active)
                        conn.rollback()
                        return None
                    conn.execute(
                        """
                        INSERT INTO compaction_batches (
                          batch_id, conversation_id, session_id, state,
                          frontier_start_store_id, frontier_end_store_id,
                          fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
                          policy_fingerprint, summary_route_fingerprint,
                          source_coverage_hash, expected_leaf_count, prepared_leaf_count,
                          focus_topic, focus_derivation, lease_expires_at,
                          created_at, updated_at
                        ) VALUES (?, ?, ?, 'preparing', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_id, conversation_id, session_id,
                            min(sid for _msg, sid in eligible),
                            max(sid for _msg, sid in eligible),
                            self._config.fresh_tail_count,
                            self._config.fresh_tail_max_tokens,
                            working_chunk,
                            self._async_compaction_policy_fingerprint(),
                            self._async_compaction_route_fingerprint(),
                            coverage_hash,
                            len(chunks),
                            focus_topic,
                            json.dumps(derivation),
                            now + stale_timeout,
                            now, now,
                        ),
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                batch_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                pending_chunks = chunks
            # F-1 (Appendix F): bound each chunk's wall-clock budget so a
            # slow summarizer yields the single worker to backoff instead
            # of burning three full primary+fallback chains. Default: one
            # summary_timeout_ms.
            _chunk_budget_configured = getattr(
                self._config, "async_background_compaction_chunk_budget_seconds", 0
            )
            chunk_budget_seconds = (
                float(_chunk_budget_configured)
                if _chunk_budget_configured and float(_chunk_budget_configured) > 0
                else self._config.summary_timeout_ms / 1000
            )
            _debug_log(
                "async compaction: preparing batch %s (%s..%s, expected %s leaves, "
                "prepared %s, %d chunk(s) this pass, chunk budget %.0fs)",
                batch_id, batch_row["frontier_start_store_id"], batch_row["frontier_end_store_id"],
                batch_row["expected_leaf_count"], batch_row["prepared_leaf_count"], len(pending_chunks),
                chunk_budget_seconds,
            )
            focus_topic = batch_row["focus_topic"]
            previous_pending_id = None
            previous_summary_text = ""
            failure_count = int(batch_row["failure_count"] or 0)
            last_error = None
            next_retry_at = None
            pass_batch_id = batch_id
            self._async_compaction_mark_pass(batch_id)
            for chunk in pending_chunks:
                # Shutdown cancellation (ABC-17): stop between chunks and
                # hand the batch back as pending for a later pass.
                if _ASYNC_COMPACTION_SCHEDULER.is_cancelled(
                    getattr(self, "_async_compaction_owner", self)
                ):
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'pending', "
                        "lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state = 'preparing'",
                        (time.time(), batch_id),
                    )
                    conn.commit()
                    _debug_log("async compaction: batch %s handed back as pending (owner cancelled)", batch_id)
                    break
                # Refresh the claim lease so a long prep is not reclaimed
                # mid-flight (ABC-8).
                conn.execute(
                    "UPDATE compaction_batches SET lease_expires_at = ?, updated_at = ? "
                    "WHERE batch_id = ? AND state = 'preparing'",
                    (time.time() + stale_timeout, time.time(), batch_id),
                )
                conn.commit()
                # ABC-14: yield immediately when the shared guard or
                # circuit says no — pause with backoff, not a failure.
                spend_guard = getattr(self, "_summary_spend_guard", None)
                circuit_breaker = getattr(self, "_summary_circuit_breaker", None)
                if (spend_guard is not None and not spend_guard.allows()) or (
                    circuit_breaker is not None
                    and not circuit_breaker.allows(self._config.summary_model)
                ):
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'pending', "
                        "next_retry_at = ?, lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state = 'preparing'",
                        (time.time() + backoff, time.time(), batch_id),
                    )
                    conn.commit()
                    _debug_log(
                        "async compaction: batch %s paused by guard/circuit (spend_guard=%s, circuit=%s); "
                        "pending, retry in %.0fs",
                        batch_id, spend_guard.allows() if spend_guard is not None else "n/a",
                        circuit_breaker.allows(self._config.summary_model) if circuit_breaker is not None else "n/a",
                        backoff,
                    )
                    break
                chunk_messages = [msg for msg, _sid in chunk]
                chunk_store_ids = sorted(sid for _msg, sid in chunk)
                # Continuity (ABC-15): the previous pending leaf travels
                # with this chunk as focus context, never as canonical state.
                chunk_focus = focus_topic
                if previous_summary_text:
                    chunk_focus = (
                        f"{focus_topic}\nContinuity: {previous_summary_text[:500]}"
                        if focus_topic
                        else f"Continuity: {previous_summary_text[:500]}"
                    )
                # Side work (U-AB-7, section 3.9): best-effort extraction and
                # assertion scheduling per chunk, reusing the foreground
                # paths. Failure here never blocks preparation.
                try:
                    if self._config.extraction_enabled:
                        self._run_pre_compaction_extraction(chunk_messages)
                    if bool(getattr(self._config, "assertion_extraction_enabled", False)):
                        self._schedule_pre_compaction_assertions(chunk_messages)
                except Exception:
                    logger.exception("async background compaction side work failed; continuing prep")
                self._async_compaction_mark_inflight(batch_id)
                try:
                    _attempted, _source_tokens, summary_text, _level, _attempts = (
                        self._summarize_leaf_chunk_with_rescue(
                            chunk_messages,
                            focus_topic=chunk_focus,
                            deadline=time.monotonic() + chunk_budget_seconds,
                            store_id_map={id(msg): sid for msg, sid in chunk},
                        )
                    )
                except Exception as exc:
                    # §3.5(5): one failure stops this pass; the batch
                    # returns to pending with backoff (or failed at 3
                    # consecutive failures). Never continue past a failure.
                    failure_count = int(batch_row["failure_count"] or 0) + 1
                    last_error = str(exc)[:200]
                    next_retry_at = time.time() + backoff
                    existing_streak = batch_row["failure_streak_started_at"]
                    streak_started = float(existing_streak) if existing_streak else time.time()
                    budget = float(
                        getattr(
                            self._config,
                            "async_background_compaction_failure_budget_seconds",
                            1800,
                        )
                        or 0
                    )
                    over_budget = budget > 0 and (time.time() - streak_started) >= budget
                    new_state = "failed" if failure_count >= 3 or over_budget else "pending"
                    conn.execute(
                        "UPDATE compaction_batches SET state = ?, failure_count = ?, "
                        "last_error = ?, next_retry_at = ?, failure_streak_started_at = ?, "
                        "lease_expires_at = NULL, updated_at = ? WHERE batch_id = ?",
                        (
                            new_state,
                            failure_count,
                            last_error,
                            next_retry_at,
                            streak_started,
                            time.time(),
                            batch_id,
                        ),
                    )
                    conn.commit()
                    _debug_log(
                        "async compaction: batch %s chunk failed (failure_count=%d -> %s, "
                        "retry in %.0fs): %s",
                        batch_id, failure_count, new_state, backoff, last_error,
                    )
                    break
                finally:
                    self._async_compaction_unmark_inflight(batch_id)

                source_rows = self._async_compaction_source_rows(conn, chunk_store_ids)
                identity_hashes = [
                    self._async_compaction_identity_hash(row) for row in source_rows
                ]
                pending_id = uuid.uuid4().hex
                conn.execute(
                    """
                    INSERT INTO pending_summary_nodes (
                      pending_id, batch_id, conversation_id, session_id, depth,
                      summary, token_count, source_token_count, source_ids,
                      source_identity_hashes, source_range_start_store_id,
                      source_range_end_store_id, previous_pending_ids, created_at
                    ) VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        pending_id, batch_id, conversation_id, session_id,
                        summary_text,
                        count_tokens(summary_text),
                        count_messages_tokens(chunk_messages),
                        json.dumps(chunk_store_ids),
                        json.dumps(identity_hashes),
                        min(chunk_store_ids), max(chunk_store_ids),
                        json.dumps([previous_pending_id] if previous_pending_id else []),
                        time.time(),
                    ),
                )
                prepared = int(batch_row["prepared_leaf_count"] or 0) + 1
                conn.execute(
                    "UPDATE compaction_batches SET prepared_leaf_count = ?, "
                    "failure_count = 0, last_error = NULL, next_retry_at = NULL, "
                    "failure_streak_started_at = NULL, updated_at = ? WHERE batch_id = ?",
                    (prepared, time.time(), batch_id),
                )
                conn.commit()
                _debug_log("async compaction: batch %s leaf %d/%s persisted (store_ids %s..%s)",
                           batch_id, prepared, batch_row["expected_leaf_count"],
                           min(chunk_store_ids), max(chunk_store_ids))
                batch_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                previous_pending_id = pending_id
                previous_summary_text = summary_text

            final_row = conn.execute(
                "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            # Reconcile the denormalized counter with the persisted depth-0
            # leaves: sub-run splits from resume re-chunking legitimately
            # persist more leaves than the original expected count.
            actual_leaf_count = self._async_compaction_depth0_leaf_count(conn, batch_id)
            if int(final_row["prepared_leaf_count"] or 0) != actual_leaf_count:
                conn.execute(
                    "UPDATE compaction_batches SET prepared_leaf_count = ?, "
                    "updated_at = ? WHERE batch_id = ?",
                    (actual_leaf_count, time.time(), batch_id),
                )
                conn.commit()
                final_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
            if final_row["state"] == "preparing" and int(final_row["prepared_leaf_count"]) >= int(final_row["expected_leaf_count"]):
                # Leaves complete: try sealed (complete-fanin) parent prep.
                # Parents are bonus work — a failure leaves the batch
                # leaf-only ready.
                if self._async_compaction_prepare_sealed_parents(
                    conn, batch_id, focus_topic=final_row["focus_topic"],
                    chunk_budget_seconds=chunk_budget_seconds,
                ):
                    conn.execute(
                        "UPDATE compaction_batches SET policy_fingerprint = ?, updated_at = ? "
                        "WHERE batch_id = ?",
                        (
                            self._async_compaction_policy_fingerprint(include_depth0_only=False),
                            time.time(),
                            batch_id,
                        ),
                    )
                    conn.commit()
                self._async_compaction_refresh_coverage_hash(conn, batch_id)
                conn.execute(
                    "UPDATE compaction_batches SET state = 'ready', lease_expires_at = NULL, "
                    "updated_at = ? WHERE batch_id = ? AND state = 'preparing'",
                    (time.time(), batch_id),
                )
                conn.commit()
                _debug_log("async compaction: batch %s complete (%s/%s leaves) -> ready", batch_id, final_row["prepared_leaf_count"], final_row["expected_leaf_count"])
                final_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
            elif final_row["state"] == "preparing":
                _debug_log("async compaction: batch %s pass ended incomplete (%s/%s leaves) -> pending", batch_id, final_row["prepared_leaf_count"], final_row["expected_leaf_count"])
                conn.execute(
                    "UPDATE compaction_batches SET state = 'pending', lease_expires_at = NULL, "
                    "updated_at = ? WHERE batch_id = ? AND state = 'preparing'",
                    (time.time(), batch_id),
                )
                conn.commit()
                final_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
            summary = self._async_compaction_batch_summary(final_row)
            summary.source_ids = sorted(
                {sid for chunk in chunks for _msg, sid in chunk}
            )
            return summary
        except Exception:
            logger.exception("async background compaction preparation failed")
            # Never strand a claimed batch in 'preparing': hand it back so
            # the next pass (or bind recovery) can resume it promptly.
            try:
                if "batch_id" in locals() and "conn" in locals():
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'pending', "
                        "lease_expires_at = NULL, updated_at = ? "
                        "WHERE batch_id = ? AND state = 'preparing'",
                        (time.time(), batch_id),
                    )
                    conn.commit()
            except Exception:
                pass
            return None
        finally:
            if pass_batch_id is not None:
                self._async_compaction_unmark_pass(pass_batch_id)
            # Arm a retry timer before releasing the connection so a
            # batch left waiting on a backoff is retried when the
            # backoff elapses, even with no further triggers.
            try:
                self._arm_async_compaction_retry_timer(
                    conn, conversation_id, session_id
                )
            except Exception:
                pass
            if not own_conn:
                conn.row_factory = previous_row_factory
            if own_conn and private_conn is not None:
                private_conn.close()

    @staticmethod
    def _async_compaction_child_identity(pending_id: str, summary: str) -> str:
        """Identity hash binding a depth > 0 pending row to one child row."""
        return hashlib.sha256(
            f"{pending_id}|{hashlib.sha256((summary or '').encode('utf-8')).hexdigest()}".encode("utf-8")
        ).hexdigest()

    def _async_compaction_prepare_sealed_parents(
        self, conn, batch_id: str, *, focus_topic, chunk_budget_seconds: float = 0
    ) -> bool:
        """Pre-condense complete (sealed) fanin groups into pending parents.

        A group is sealed only when it holds exactly ``condensation_fanin``
        same-batch rows at one depth; partial groups wait (ABC-19). Cache
        friendly suppression is honoured via the foreground gate. Parent
        summarization failure leaves the batch leaf-only ready.
        """
        config = self._config
        fanin = max(1, int(config.condensation_fanin))
        if fanin < 2 or int(config.incremental_max_depth) == 0:
            return False
        # ABC-14: never condense on a tripped shared guard/circuit; the
        # batch stays leaf-only ready.
        spend_guard = getattr(self, "_summary_spend_guard", None)
        circuit_breaker = getattr(self, "_summary_circuit_breaker", None)
        if (spend_guard is not None and not spend_guard.allows()) or (
            circuit_breaker is not None
            and not circuit_breaker.allows(config.summary_model)
        ):
            return False
        upper = int(config.incremental_max_depth) if int(config.incremental_max_depth) > 0 else 1
        added_any = False
        for depth in range(upper):
            rows = conn.execute(
                "SELECT * FROM pending_summary_nodes WHERE batch_id = ? AND depth = ? "
                "ORDER BY source_range_start_store_id, source_range_end_store_id",
                (batch_id, depth),
            ).fetchall()
            # Rows already consumed as children of a parent at depth+1 are
            # no longer uncondensed.
            parent_children = set()
            for (source_ids_json,) in conn.execute(
                "SELECT source_ids FROM pending_summary_nodes WHERE batch_id = ? AND depth = ?",
                (batch_id, depth + 1),
            ).fetchall():
                try:
                    parent_children.update(json.loads(source_ids_json))
                except (TypeError, ValueError):
                    continue
            uncondensed = [row for row in rows if row["pending_id"] not in parent_children]
            if len(uncondensed) < fanin:
                continue
            allow, _reason = self._should_allow_follow_on_condensation(
                uncondensed_count=len(uncondensed),
                leaf_compacted_this_turn=True,
                force_overflow=False,
            )
            if not allow:
                continue
            for start in range(0, len(uncondensed) - fanin + 1, fanin):
                group = uncondensed[start:start + fanin]
                try:
                    from . import engine as _engine_module

                    combined_text = "\n\n---\n\n".join(row["summary"] for row in group)
                    source_tokens = sum(int(row["token_count"]) for row in group)
                    parent_budget = (
                        float(chunk_budget_seconds)
                        if chunk_budget_seconds and float(chunk_budget_seconds) > 0
                        else config.summary_timeout_ms / 1000
                    )
                    self._async_compaction_mark_inflight(batch_id)
                    try:
                        summary_text, _level = _engine_module.summarize_with_escalation(
                            text=combined_text,
                            source_tokens=source_tokens,
                            token_budget=max(1000, int(source_tokens * 0.40)),
                            depth=depth + 1,
                            model=config.summary_model,
                            fallback_models=config.summary_fallback_models,
                            circuit_breaker=self._summary_circuit_breaker,
                            spend_guard=self._summary_spend_guard,
                            timeout=parent_budget,
                            deadline=time.monotonic() + parent_budget,
                            l2_budget_ratio=config.l2_budget_ratio,
                            l3_truncate_tokens=config.l3_truncate_tokens,
                            focus_topic=focus_topic or "",
                            custom_instructions=config.custom_instructions,
                            source_provenance={
                                "source_type": "pending_summary_nodes",
                                "pending_ids": [row["pending_id"] for row in group],
                                "source_depth": depth,
                            },
                        )
                    except Exception:
                        logger.exception("sealed parent preparation failed; batch stays leaf-only")
                        return added_any
                    finally:
                        self._async_compaction_unmark_inflight(batch_id)
                except Exception:
                    logger.exception("sealed parent preparation failed; batch stays leaf-only")
                    return added_any
                child_ids = [row["pending_id"] for row in group]
                conn.execute(
                    """
                    INSERT INTO pending_summary_nodes (
                      pending_id, batch_id, conversation_id, session_id, depth,
                      summary, token_count, source_token_count, source_ids,
                      source_identity_hashes, source_range_start_store_id,
                      source_range_end_store_id, previous_pending_ids, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        uuid.uuid4().hex, batch_id,
                        getattr(self, "current_conversation_id", ""),
                        getattr(self, "current_session_id", ""),
                        depth + 1,
                        summary_text,
                        count_tokens(summary_text),
                        source_tokens,
                        json.dumps(child_ids),
                        json.dumps(
                            [
                                self._async_compaction_child_identity(row["pending_id"], row["summary"])
                                for row in group
                            ]
                        ),
                        min(int(row["source_range_start_store_id"]) for row in group),
                        max(int(row["source_range_end_store_id"]) for row in group),
                        json.dumps(child_ids),
                        time.time(),
                    ),
                )
                conn.commit()
                added_any = True
        return added_any

    def _async_compaction_eligible_prefix(
        self, messages, *, prep_frontier: int = 0, upper_bound: Optional[int] = None,
        store_id_map: Optional[Dict[int, int]] = None,
    ):
        """Messages outside the fresh tail, mapped to store ids, past the frontier.

        Returns ``None`` when the eligibility gate fails or no mapped
        eligible message remains (spec section 3.5 step 2). ``upper_bound``
        caps the range (resume only); ``store_id_map`` skips the live-store
        id mapping when the caller precomputed it in the trigger thread.
        """
        eligible, _reason = self._leaf_compaction_candidate_status(messages)
        if not eligible:
            return None
        fresh_tail_start = self._fresh_tail_start(messages)
        anchor = self._leading_anchor_count(messages)
        if fresh_tail_start <= anchor:
            return None
        id_map = (
            store_id_map
            if store_id_map is not None
            else self._get_store_id_map_for_messages(messages[anchor:])
        )
        pairs = []
        for msg in messages[anchor:fresh_tail_start]:
            store_id = id_map.get(id(msg))
            if store_id is None:
                continue
            if getattr(self, "_compiled_ignore_message_patterns", None) and self._matches_ignore_message_patterns(msg):
                continue
            if store_id <= prep_frontier:
                continue
            if upper_bound is not None and store_id > upper_bound:
                continue
            pairs.append((msg, store_id))
        return pairs or None

    @staticmethod
    def _async_compaction_depth0_leaf_count(conn, batch_id: str) -> int:
        row = conn.execute(
            "SELECT COUNT(*) FROM pending_summary_nodes WHERE batch_id = ? AND depth = 0",
            (batch_id,),
        ).fetchone()
        return int(row[0]) if row else 0

    def _async_compaction_declared_source_ids(self, conn, batch_row) -> set:
        """Ids this batch stored or said it would summarize.

        A canonical store id that only falls inside the numeric span, and
        is in neither set, is a hole. It must not retire the batch.
        """
        declared: set[int] = set()
        try:
            declared.update(
                int(sid)
                for sid in self._async_compaction_covered_leaf_ids(conn, batch_row["batch_id"])
            )
        except (TypeError, ValueError):
            pass
        raw = batch_row["focus_derivation"] if batch_row is not None else None
        if raw:
            try:
                payload = json.loads(raw)
                declared.update(
                    int(sid) for sid in (payload.get("derived_from_store_ids") or [])
                )
            except (TypeError, ValueError, AttributeError):
                pass
        return declared

    @staticmethod
    def _async_compaction_canonical_source_ids(conn, session_id: str):
        """Store ids already published as depth-0 canonical nodes for this session.

        Promotion rejects a batch when any leaf source id is in this set.
        Prep uses it to avoid summarizing that range again.
        """
        found: set[int] = set()
        try:
            rows = conn.execute(
                "SELECT source_ids FROM summary_nodes WHERE session_id = ? AND depth = 0",
                (session_id,),
            ).fetchall()
        except Exception:
            return found
        for row in rows:
            raw = row["source_ids"] if hasattr(row, "keys") else row[0]
            try:
                found.update(int(sid) for sid in json.loads(raw))
            except (TypeError, ValueError):
                continue
        return found

    @staticmethod
    def _async_compaction_covered_leaf_ids(conn, batch_id: str):
        covered = set()
        for (source_ids_json,) in conn.execute(
            "SELECT source_ids FROM pending_summary_nodes WHERE batch_id = ? AND depth = 0",
            (batch_id,),
        ).fetchall():
            try:
                covered.update(json.loads(source_ids_json))
            except (TypeError, ValueError):
                continue
        return covered

    @staticmethod
    def _async_compaction_uncovered_units(chunks, covered_ids):
        """Split recomputed chunks into units of not-yet-covered source ids.

        Exact-tuple matching stranded batches when resume re-chunking
        shifted a boundary: a covered range reappearing as a different
        tuple was re-summarized, inflating prepared_leaf_count past
        expected_leaf_count and duplicating source ids. Coverage by
        source id is the stable identity — fully covered chunks are
        skipped and partially covered chunks contribute only their
        uncovered runs, so a resume never duplicates a source id.
        """
        units = []
        for chunk in chunks:
            run = []
            for pair in chunk:
                if pair[1] in covered_ids:
                    if run:
                        units.append(run)
                        run = []
                else:
                    run.append(pair)
            if run:
                units.append(run)
        return units

    @staticmethod
    def _async_compaction_split_chunks(eligible, working_chunk_tokens: int):
        chunks = []
        remaining = list(eligible)
        while remaining:
            selected = []
            used = 0
            for pair in remaining:
                msg_tokens = count_message_tokens(pair[0])
                if used + msg_tokens > working_chunk_tokens and selected:
                    break
                selected.append(pair)
                used += msg_tokens
            if not selected:
                break
            chunks.append(selected)
            remaining = remaining[len(selected):]
        return chunks

    # -- promotion (U-AB-4) ---------------------------------------------------

    def reject_prepared_compaction(self, batch_id: str, *, reason: str) -> bool:
        """Mark a ready/pending batch rejected without touching canonical state."""
        conn = self._async_compaction_conn()
        if conn is None:
            return False
        try:
            cursor = conn.execute(
                "UPDATE compaction_batches SET state = 'rejected', "
                "rejected_reason = ?, updated_at = ? WHERE batch_id = ? "
                "AND state IN ('pending', 'preparing', 'ready', 'promoting')",
                (reason, time.time(), batch_id),
            )
            conn.commit()
            return cursor.rowcount == 1
        except Exception:
            return False

    def _async_compaction_promotion_connection(self):
        """Private connection over the store DB.

        The lifecycle frontier lives in the same database file as
        ``summary_nodes`` (``LifecycleStateStore`` is constructed with the
        store path), so one private connection spans the whole promotion
        transaction (ABC-10). Returns ``(conn, own_conn)``; ``conn`` is
        ``None`` when no file-backed database exists.
        """
        private_conn = self._async_compaction_private_conn()
        if private_conn is not None:
            return private_conn, True
        conn = self._async_compaction_conn()
        if conn is None:
            return None, False
        return conn, False

    def promote_prepared_compaction(
        self, batch_id: str, messages
    ) -> PromotionResult:
        """Atomically publish one ready batch, or reject it and fall back.

        Implements ABC-9..ABC-13: a pre-transaction ``promoting`` claim
        write, then exactly one ``BEGIN IMMEDIATE`` transaction (store DB
        plus the attached state DB) that validates, inserts canonical
        nodes, advances the lifecycle frontier, and transitions batch
        states. Any validation failure marks the batch ``rejected`` inside
        a transaction that inserts no canonical nodes.
        """
        conversation_id = getattr(self, "current_conversation_id", None)
        session_id = getattr(self, "current_session_id", None)
        if not conversation_id or not session_id:
            return PromotionResult(False, batch_id, "batch_not_ready")

        conn, own_conn = self._async_compaction_promotion_connection()
        if conn is None:
            return PromotionResult(False, batch_id, "promotion_busy")
        previous_row_factory = None
        if not own_conn:
            previous_row_factory = conn.row_factory
            conn.row_factory = sqlite3.Row
        try:
            # ABC-1: a disabled flag must not even create the feature
            # tables, so the enabled check precedes table creation.
            if not self._async_compaction_enabled():
                return PromotionResult(False, batch_id, "feature_disabled")
            from .db_bootstrap import ensure_async_compaction_tables

            ensure_async_compaction_tables(conn)
            batch = conn.execute(
                "SELECT * FROM compaction_batches WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
            if batch is None:
                return PromotionResult(False, batch_id, "batch_not_found")
            if batch["state"] == "promoted":
                # Already published (e.g. by compress() promotion): the
                # canonical nodes cover the sources, so re-promotion is an
                # overlap, not a fresh claim (ABC-13).
                return PromotionResult(False, batch_id, "canonical_source_overlap")
            if batch["state"] != "ready" or batch["conversation_id"] != conversation_id \
                    or batch["session_id"] != session_id:
                return PromotionResult(False, batch_id, "batch_not_ready")

            # Pre-transaction claim: the sole write outside the publish
            # transaction (ABC-10). A crash here leaves a recoverable
            # promoting row and publishes nothing.
            cursor = conn.execute(
                "UPDATE compaction_batches SET state = 'promoting', updated_at = ? "
                "WHERE batch_id = ? AND state = 'ready' AND conversation_id = ? "
                "AND session_id = ?",
                (time.time(), batch_id, conversation_id, session_id),
            )
            conn.commit()
            if cursor.rowcount != 1:
                return PromotionResult(False, batch_id, "batch_not_ready")

            try:
                conn.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError:
                # Lock contention aborts promotion; foreground falls back
                # to the synchronous path (OI-AB-6).
                conn.execute(
                    "UPDATE compaction_batches SET state = 'ready', updated_at = ? "
                    "WHERE batch_id = ? AND state = 'promoting'",
                    (time.time(), batch_id),
                )
                conn.commit()
                return PromotionResult(False, batch_id, "promotion_busy")

            def reject(reason: str) -> PromotionResult:
                conn.execute(
                    "UPDATE compaction_batches SET state = 'rejected', "
                    "rejected_reason = ?, updated_at = ? WHERE batch_id = ?",
                    (reason, time.time(), batch_id),
                )
                conn.commit()
                return PromotionResult(False, batch_id, reason)

            try:
                # Re-check inside the write transaction: the batch must
                # still hold the promoting claim taken above.
                claimed = conn.execute(
                    "SELECT state FROM compaction_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                if claimed is None or claimed[0] != "promoting":
                    conn.rollback()
                    return PromotionResult(False, batch_id, "batch_not_ready")
                pending_rows = conn.execute(
                    "SELECT * FROM pending_summary_nodes WHERE batch_id = ? "
                    "ORDER BY source_range_start_store_id, source_range_end_store_id",
                    (batch_id,),
                ).fetchall()
                has_depth_gt_0 = any(row["depth"] > 0 for row in pending_rows)

                if self._async_compaction_policy_fingerprint(
                    include_depth0_only=not has_depth_gt_0
                ) != batch["policy_fingerprint"]:
                    return reject("policy_fingerprint_mismatch")
                if self._async_compaction_route_fingerprint() != batch["summary_route_fingerprint"]:
                    return reject("summary_route_fingerprint_mismatch")

                frontier_row = conn.execute(
                    "SELECT current_frontier_store_id FROM lcm_lifecycle_state "
                    "WHERE conversation_id = ? AND current_session_id = ?",
                    (conversation_id, session_id),
                ).fetchone()
                current_frontier = int(frontier_row[0]) if frontier_row else 0
                # The frontier must sit strictly before the batch range: the
                # leading anchor is never compacted, so a first batch may
                # start at store_id 2 while the frontier is still 0. A
                # foreground pass that already consumed part of the range
                # advances the frontier into/through it (ABC-13).
                if current_frontier >= int(batch["frontier_start_store_id"]):
                    return reject("frontier_mismatch")

                if messages:
                    fresh_tail_start = self._fresh_tail_start(list(messages))
                    tail_ids = []
                    if fresh_tail_start < len(messages):
                        id_map = self._get_store_id_map_for_messages(
                            list(messages)[fresh_tail_start:]
                        )
                        tail_ids = sorted(
                            sid for sid in id_map.values()
                        )
                    if tail_ids and int(batch["frontier_end_store_id"]) >= min(tail_ids):
                        return reject("fresh_tail_boundary_moved")
                else:
                    return reject("fresh_tail_boundary_moved")

                leaf_rows = [row for row in pending_rows if row["depth"] == 0]
                all_source_ids: List[int] = []
                for row in leaf_rows:
                    all_source_ids.extend(json.loads(row["source_ids"]))
                if sorted(all_source_ids) != all_source_ids or len(set(all_source_ids)) != len(all_source_ids):
                    return reject("pending_coverage_gap")
                # Leaf count is not an equality invariant: resume
                # re-chunking may legitimately persist extra split leaves.
                # Require at least the expected number so a missing leaf
                # rejects; uniqueness, range span, and the identity-hash
                # checks below are the coverage safety net.
                if not leaf_rows or min(all_source_ids) != int(batch["frontier_start_store_id"]) \
                        or max(all_source_ids) != int(batch["frontier_end_store_id"]) \
                        or len(leaf_rows) < int(batch["expected_leaf_count"]):
                    return reject("pending_coverage_gap")

                # Depth > 0 rows must reference existing same-batch rows and
                # carry matching child identities (ABC-11(8)).
                pending_by_id = {row["pending_id"]: row for row in pending_rows}
                for row in pending_rows:
                    if row["depth"] == 0:
                        continue
                    child_ids = json.loads(row["source_ids"])
                    if any(child_id not in pending_by_id for child_id in child_ids):
                        return reject("pending_coverage_gap")
                    expected_hashes = [
                        self._async_compaction_child_identity(
                            child_id, pending_by_id[child_id]["summary"]
                        )
                        for child_id in child_ids
                    ]
                    if json.loads(row["source_identity_hashes"]) != expected_hashes:
                        return reject("source_identity_mismatch")

                source_rows = self._async_compaction_source_rows(conn, sorted(set(all_source_ids)))
                if len(source_rows) != len(set(all_source_ids)):
                    return reject("source_identity_mismatch")
                identity_by_id = {
                    row["store_id"]: self._async_compaction_identity_hash(row)
                    for row in source_rows
                }
                live_coverage = hashlib.sha256(
                    "\n".join(
                        identity_by_id[sid] for sid in sorted(set(all_source_ids))
                    ).encode("utf-8")
                ).hexdigest()
                # Compare against the leaf hashes captured at summarize time,
                # not source_coverage_hash from batch insert. The column is
                # refreshed when the batch becomes ready, but a batch already
                # marked ready (or resumed after an in-place source edit) must
                # still promote when every stored leaf hash matches the live row.
                stored_coverage = self._async_compaction_stored_leaf_coverage_hash(leaf_rows)
                if stored_coverage is None or stored_coverage != live_coverage:
                    return reject("source_identity_mismatch")
                for row in leaf_rows:
                    expected_hashes = json.loads(row["source_identity_hashes"])
                    actual_hashes = [
                        identity_by_id.get(sid) for sid in json.loads(row["source_ids"])
                    ]
                    if expected_hashes != actual_hashes or any(h is None for h in actual_hashes):
                        return reject("source_identity_mismatch")

                canonical_sources = self._async_compaction_canonical_source_ids(conn, session_id)
                if canonical_sources & set(all_source_ids):
                    return reject("canonical_source_overlap")

                timestamps = {row["store_id"]: row["timestamp"] for row in source_rows}
                # Insert children before parents (depth order) and remap
                # parent source_ids from pending ids to canonical node ids.
                pending_to_node: Dict[str, int] = {}
                for row in sorted(
                    pending_rows,
                    key=lambda r: (
                        int(r["depth"]),
                        int(r["source_range_start_store_id"]),
                        int(r["source_range_end_store_id"]),
                    ),
                ):
                    if row["depth"] == 0:
                        chunk_ids = sorted(json.loads(row["source_ids"]))
                        leaf_store_ids = chunk_ids
                    else:
                        chunk_ids = [
                            pending_to_node[child_id]
                            for child_id in json.loads(row["source_ids"])
                        ]
                        leaf_store_ids = []
                        stack = list(json.loads(row["source_ids"]))
                        while stack:
                            child = pending_by_id[stack.pop()]
                            if child["depth"] == 0:
                                leaf_store_ids.extend(json.loads(child["source_ids"]))
                            else:
                                stack.extend(json.loads(child["source_ids"]))
                    chunk_timestamps = [
                        timestamps[sid] for sid in leaf_store_ids if sid in timestamps
                    ]
                    cursor = conn.execute(
                        "INSERT INTO summary_nodes "
                        "(session_id, depth, summary, token_count, source_token_count, "
                        "source_ids, source_type, created_at, earliest_at, latest_at, "
                        "expand_hint) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            session_id,
                            int(row["depth"]),
                            row["summary"],
                            count_tokens(row["summary"]),
                            int(row["source_token_count"]),
                            json.dumps(chunk_ids),
                            "messages" if row["depth"] == 0 else "nodes",
                            time.time(),
                            min(chunk_timestamps) if chunk_timestamps else None,
                            max(chunk_timestamps) if chunk_timestamps else None,
                            self._extract_expand_hint(row["summary"]),
                        ),
                    )
                    pending_to_node[row["pending_id"]] = cursor.lastrowid
                conn.execute(
                    "UPDATE lcm_lifecycle_state "
                    "SET current_frontier_store_id = MAX(current_frontier_store_id, ?), "
                    "updated_at = ? WHERE conversation_id = ? AND current_session_id = ?",
                    (int(batch["frontier_end_store_id"]), time.time(), conversation_id, session_id),
                )
                conn.execute(
                    "UPDATE compaction_batches SET state = 'promoted', "
                    "promoted_at = ?, updated_at = ? WHERE batch_id = ?",
                    (time.time(), time.time(), batch_id),
                )
                # Supersede only strictly older pending/ready batches in
                # this conversation — a newer ready batch must survive
                # promotion of an older one.
                conn.execute(
                    "UPDATE compaction_batches SET state = 'superseded', updated_at = ? "
                    "WHERE conversation_id = ? AND batch_id != ? "
                    "AND state IN ('pending', 'ready') "
                    "AND frontier_start_store_id < ?",
                    (time.time(), conversation_id, batch_id, int(batch["frontier_start_store_id"])),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                # The claim write already ran; restore ready so the batch
                # remains promotable and diagnostics stay truthful.
                try:
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'ready', updated_at = ? "
                        "WHERE batch_id = ? AND state = 'promoting'",
                        (time.time(), batch_id),
                    )
                    conn.commit()
                except Exception:
                    pass
                raise

            self._last_compacted_store_id = max(
                int(getattr(self, "_last_compacted_store_id", 0) or 0),
                int(batch["frontier_end_store_id"]),
            )
            return PromotionResult(
                promoted=True,
                batch_id=batch_id,
                reason="",
                promoted_leaf_count=sum(1 for row in pending_rows if row["depth"] == 0),
                promoted_node_count=len(pending_rows),
            )
        finally:
            if not own_conn:
                conn.row_factory = previous_row_factory
            if own_conn:
                conn.close()

    def _attempt_async_compaction_promotion(self, messages) -> Optional[str]:
        """compress() hook: promote one ready batch before synchronous work.

        Returns a reason when this turn must not start a synchronous leaf.
        ``None`` means there is nothing to decline (disabled, nothing ready,
        promoted, or an unexpected error that still falls back).
        """
        if not self._async_compaction_enabled():
            _debug_log("async compaction: promotion skipped, feature disabled")
            return
        conversation_id = getattr(self, "current_conversation_id", None)
        session_id = getattr(self, "current_session_id", None)
        if not conversation_id or not session_id:
            _debug_log("async compaction: promotion skipped, no conversation/session id")
            return
        conn = self._async_compaction_conn()
        if conn is None or not self._async_compaction_tables_exist(conn):
            _debug_log("async compaction: promotion skipped, no DB connection/tables")
            return
        try:
            row = conn.execute(
                "SELECT batch_id FROM compaction_batches WHERE conversation_id = ? "
                "AND session_id = ? AND state = 'ready' "
                "ORDER BY frontier_start_store_id ASC, frontier_end_store_id ASC, "
                "created_at ASC LIMIT 1",
                (conversation_id, session_id),
            ).fetchone()
        except Exception:
            _debug_log("async compaction: promotion lookup failed", exc_info=True)
            return
        if not row:
            _debug_log("async compaction: promotion skipped, no ready batch for conversation %s", conversation_id)
            return
        _debug_log("async compaction: attempting promotion of ready batch %s", row[0])
        try:
            result = self.promote_prepared_compaction(row[0], messages)
            _debug_log("async compaction: promotion of batch %s -> promoted=%s reason=%r",
                       row[0], getattr(result, "promoted", None), getattr(result, "reason", None))
            if getattr(result, "promoted", False):
                return None
            reason = getattr(result, "reason", None) or None
            if reason in ("canonical_source_overlap", "promotion_busy"):
                return reason
            return None
        except Exception:
            logger.exception("async background compaction promotion failed; falling back")

    # -- scheduler, triggers, retention (U-AB-5) ------------------------------

    def _async_compaction_worker_enabled(self) -> bool:
        return bool(
            getattr(self._config, "async_background_compaction_worker_enabled", False)
        )

    def _arm_async_compaction_retry_timer(self, conn, conversation_id, session_id) -> None:
        """Re-arm a prep pass for the earliest future retry, if any.

        Called from ``prepare_background_compaction_once``'s finally so
        every exit path that leaves a batch ``pending``/``failed`` with
        a future ``next_retry_at`` (guard pause, failure, not-yet-due)
        gets a timer instead of waiting for the next turn or session
        bind — the trigger-starvation hang. No-op when no batch is
        waiting on a backoff.
        """
        try:
            row = conn.execute(
                "SELECT MIN(next_retry_at) FROM compaction_batches "
                "WHERE conversation_id = ? AND state IN ('pending', 'failed') "
                "AND next_retry_at IS NOT NULL AND next_retry_at > ?",
                (conversation_id, time.time()),
            ).fetchone()
            if not row or row[0] is None:
                _debug_log("async compaction: retry arming: no pending/failed batch waiting on a backoff for conversation %s", conversation_id)
                return
            delay = float(row[0]) - time.time()
            if delay <= 0:
                return

            def _retry() -> None:
                try:
                    messages = self._store.get_session_messages_after(
                        session_id, after_store_id=0
                    )
                except Exception:
                    logger.exception("async background compaction retry fetch failed")
                    return
                if messages:
                    self.prepare_background_compaction_once(messages)

            _ASYNC_COMPACTION_SCHEDULER.schedule_delayed(
                (conversation_id, session_id),
                _retry,
                delay,
                owner=getattr(self, "_async_compaction_owner", self),
            )
            _debug_log("async compaction: retry timer armed for conversation %s (earliest next_retry_at %.0fs from now)",
                       conversation_id, delay)
        except Exception:
            logger.exception("async background compaction retry arming failed")

    def _schedule_async_compaction(self, snapshot) -> None:
        """Enqueue one prep pass; never summarize inline (OI-AB-1).

        Eligibility and the store-id mapping are computed here, in the
        trigger thread, so the worker only touches private connections
        and the immutable snapshot (ABC-16).
        """
        if not self._async_compaction_enabled() or not self._async_compaction_worker_enabled():
            _debug_log("async compaction: schedule skipped (enabled=%s, worker_enabled=%s)",
                       self._async_compaction_enabled(), self._async_compaction_worker_enabled())
            return
        if getattr(self, "current_session_ignored", False):
            _debug_log("async compaction: schedule skipped, session ignored")
            return
        if getattr(self, "current_session_stateless", False):
            _debug_log("async compaction: schedule skipped, session stateless")
            return
        bypass_check = getattr(self, "_bypasses_lcm_context_management", None)
        if callable(bypass_check) and bypass_check():
            _debug_log("async compaction: schedule skipped, session bypasses LCM context management")
            return
        conversation_id = getattr(self, "current_conversation_id", None)
        session_id = getattr(self, "current_session_id", None)
        if not conversation_id or not session_id:
            _debug_log("async compaction: schedule skipped, no conversation/session id")
            return
        messages = snapshot
        if messages is None:
            messages = self._store.get_session_messages_after(
                session_id, after_store_id=0
            )
        if not messages:
            _debug_log("async compaction: schedule skipped, no messages for session %s", session_id)
            return
        eligible = self._async_compaction_eligible_prefix(messages)
        if eligible is None:
            _debug_log("async compaction: schedule skipped, no eligible prefix for conversation %s", conversation_id)
            return
        _debug_log("async compaction: scheduling prep pass for conversation %s (%d eligible messages)",
                   conversation_id, len(eligible))
        snapshot_copy = list(messages)

        def _job() -> None:
            try:
                self.prepare_background_compaction_once(
                    snapshot_copy, eligible=eligible
                )
            finally:
                self._prune_async_compaction_retention()

        _ASYNC_COMPACTION_SCHEDULER.configure_max_workers(
            int(getattr(self._config, "async_background_compaction_max_concurrent", 1))
        )
        _ASYNC_COMPACTION_SCHEDULER.schedule(
            (conversation_id, session_id),
            _job,
            owner=getattr(self, "_async_compaction_owner", self),
        )

    def drain_async_compaction(self, timeout: float | None = None) -> bool:
        """Wait for prep jobs scheduled by this engine (mirrors drain_rollup_maintenance)."""
        return _ASYNC_COMPACTION_SCHEDULER.drain_owner(
            getattr(self, "_async_compaction_owner", self), timeout=timeout
        )

    def _cancel_async_compaction_jobs(self) -> None:
        _ASYNC_COMPACTION_SCHEDULER.cancel_owner(
            getattr(self, "_async_compaction_owner", self)
        )

    def _prune_async_compaction_retention(self) -> None:
        """Prune terminal batches per OI-AB-7; never touch live batches."""
        try:
            private_conn = self._async_compaction_private_conn()
            own_conn = private_conn is not None
            conn = private_conn if own_conn else self._async_compaction_conn()
            if conn is None:
                return
            try:
                from .db_bootstrap import ensure_async_compaction_tables

                ensure_async_compaction_tables(conn)
                now = time.time()
                cutoff = now - 24 * 3600
                stale = conn.execute(
                    "SELECT batch_id FROM compaction_batches "
                    "WHERE state IN ('superseded', 'failed') AND created_at < ?",
                    (cutoff,),
                ).fetchall()
                for (batch_id,) in stale:
                    conn.execute(
                        "DELETE FROM pending_summary_nodes WHERE batch_id = ?", (batch_id,)
                    )
                    conn.execute(
                        "DELETE FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                    )
                conversations = conn.execute(
                    "SELECT DISTINCT conversation_id FROM compaction_batches "
                    "WHERE state IN ('promoted', 'rejected', 'failed', 'superseded')"
                ).fetchall()
                for (conversation_id,) in conversations:
                    excess = conn.execute(
                        "SELECT batch_id FROM compaction_batches WHERE conversation_id = ? "
                        "AND state IN ('promoted', 'rejected', 'failed', 'superseded') "
                        "ORDER BY created_at DESC LIMIT -1 OFFSET 50",
                        (conversation_id,),
                    ).fetchall()
                    for (batch_id,) in excess:
                        conn.execute(
                            "DELETE FROM pending_summary_nodes WHERE batch_id = ?", (batch_id,)
                        )
                        conn.execute(
                            "DELETE FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                        )
                conn.commit()
            finally:
                if own_conn and private_conn is not None:
                    private_conn.close()
        except Exception:
            logger.exception("async background compaction retention prune failed")

    # -- recovery (U-AB-3 bind hook; spec section 3.6) -----------------------

    def _recover_async_compaction_on_bind(self) -> None:
        """Reclaim stale async batches after a restart; never touches canonical state."""
        if not self._async_compaction_enabled():
            return
        try:
            private_conn = self._async_compaction_private_conn()
            own_conn = private_conn is not None
            conn = private_conn if own_conn else self._async_compaction_conn()
            if conn is None:
                return
            try:
                from .db_bootstrap import ensure_async_compaction_tables

                ensure_async_compaction_tables(conn)
                now = time.time()
                # S-3: reclaim every preparing batch, including unexpired
                # leases. Bind runs on a fresh process (restart/session
                # start), which by definition holds no lease; the owner
                # of an unexpired lease died with the previous process,
                # and waiting for lease expiry only idles the batch.
                # This is safe under the process-wide single-owner cap
                # (ABC-8): worker threads in this process claim only
                # via prepare_background_compaction_once, and the
                # scheduler runs one job per key. The preparer-side
                # reclaim below stays expired-only so a live worker
                # thread is never stolen from mid-pass. Persisted
                # leaves are kept; batches resume from them.
                # Skip batches this process is actively summarizing:
                # a live worker thread mid-chunk keeps its claim until
                # the chunk completes; every other preparing row's
                # owner is gone.
                # Skip batches this process still owns. In-flight covers the
                # summarizer call; pass-owned covers the gap between chunks,
                # where a bind on another session would otherwise demote a
                # live preparing row and freeze its lease.
                live_batch_ids = self._async_compaction_live_batch_ids()
                if live_batch_ids:
                    placeholders = ",".join("?" * len(live_batch_ids))
                    reclaimed = conn.execute(
                        "UPDATE compaction_batches SET state = 'pending', updated_at = ? "
                        f"WHERE state = 'preparing' AND batch_id NOT IN ({placeholders})",
                        (now, *live_batch_ids),
                    ).rowcount
                else:
                    reclaimed = conn.execute(
                        "UPDATE compaction_batches SET state = 'pending', updated_at = ? "
                        "WHERE state = 'preparing'",
                        (now,),
                    ).rowcount
                # No promotion path has run yet, so a promoting row cannot
                # have committed a canonical effect; return it to ready
                # for revalidation at promotion (U-AB-4).
                restored = conn.execute(
                    "UPDATE compaction_batches SET state = 'ready', updated_at = ? "
                    "WHERE state = 'promoting'",
                    (now,),
                ).rowcount
                conn.commit()
                _debug_log("async compaction: bind recovery reclaimed %d stale preparing, restored %d promoting -> ready",
                           reclaimed, restored)
            finally:
                if own_conn and private_conn is not None:
                    private_conn.close()
        except Exception:
            logger.exception("async background compaction recovery failed")
