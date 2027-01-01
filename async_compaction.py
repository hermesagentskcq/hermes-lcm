"""Async/background compaction (opt-in) — engine mixin.

Implements the design in ``docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md``.
This module owns the diagnostics surface (U-AB-2): ``get_async_compaction_status``
and the doctor anomaly scan. Preparation (U-AB-3), promotion (U-AB-4) and the
worker scheduler (U-AB-5) land in later units; ``prepare_background_compaction_once``
carries the ABC-1 disabled guard until the preparer exists.

Diagnostics reads are strictly read-only: they never create the feature
tables, so a disabled install stays at ``schema_version`` 5 with zero
async debt (ABC-1, ABC-2).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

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
    }


class AsyncCompactionMixin:
    """Diagnostics + disabled-guard surface for async/background compaction."""

    # -- helpers -----------------------------------------------------------

    def _async_compaction_enabled(self) -> bool:
        return bool(getattr(self._config, "async_background_compaction_enabled", False))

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

            return status
        except Exception:
            return async_compaction_zero_counts(
                enabled=self._async_compaction_enabled(),
                worker_enabled=False,
            )

    def async_compaction_doctor_anomalies(self) -> List[str]:
        """Async health anomalies for lcm_doctor (spec section 3.8, OI-AB-8).

        Warn-only by construction: callers must never turn these into a
        ``fail``. The live-fingerprint mismatch check lands with promotion
        (U-AB-4), which owns fingerprint computation.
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
                "WHERE state = 'preparing' AND created_at < ?",
                (now - timeout,),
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

    # -- preparer entry point (U-AB-3 lands the implementation) -------------

    def prepare_background_compaction_once(
        self, messages, **kwargs
    ) -> Optional[BatchSummary]:
        """Prepare one leaf batch in the background, or return ``None``.

        The ABC-1 guard lives here: disabled, bypassed, ignored, and
        stateless sessions return ``None`` and touch nothing. The enabled
        path is implemented by U-AB-3.
        """
        if not self._async_compaction_enabled():
            return None
        if getattr(self, "current_session_ignored", False):
            return None
        if getattr(self, "current_session_stateless", False):
            return None
        bypass_check = getattr(self, "_bypasses_lcm_context_management", None)
        if callable(bypass_check) and bypass_check():
            return None
        raise NotImplementedError(
            "background compaction preparer is implemented in U-AB-3"
        )
