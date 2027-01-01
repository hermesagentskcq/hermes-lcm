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

import hashlib
import json
import logging
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .tokens import count_message_tokens, count_messages_tokens

logger = logging.getLogger(__name__)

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

    def _async_compaction_route_fingerprint(self) -> str:
        """Hash the effective summarizer contract (§3.4). Timeout excluded."""
        payload = {
            "protocol": "async_compaction_protocol_v1",
            "summary_model": getattr(self._config, "summary_model", "") or "",
            "summary_fallback_models": list(
                getattr(self._config, "summary_fallback_models", []) or []
            ),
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
        self, messages, *, leave_state: Optional[str] = None
    ) -> Optional[BatchSummary]:
        """Prepare one leaf batch in the background, or return ``None``.

        The ABC-1 guard lives here: disabled, bypassed, ignored, and
        stateless sessions return ``None`` and touch nothing. Enabled
        sessions claim (or resume) one batch and persist each completed
        leaf immediately into the pending tables — never canonical state
        (ABC-3, ABC-7).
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
        if not messages:
            return None
        conversation_id = getattr(self, "current_conversation_id", None)
        session_id = getattr(self, "current_session_id", None)
        if not conversation_id or not session_id:
            return None

        private_conn = self._async_compaction_private_conn()
        own_conn = private_conn is not None
        conn = private_conn if own_conn else self._async_compaction_conn()
        if conn is None:
            return None
        previous_row_factory = None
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
            # can be resumed (ABC-8).
            conn.execute(
                "UPDATE compaction_batches SET state = 'pending', updated_at = ? "
                "WHERE conversation_id = ? AND state = 'preparing' "
                "AND lease_expires_at IS NOT NULL AND lease_expires_at < ?",
                (now, conversation_id, now),
            )
            conn.commit()

            resumable = conn.execute(
                "SELECT * FROM compaction_batches WHERE conversation_id = ? "
                "AND state IN ('pending', 'preparing') "
                "ORDER BY created_at ASC LIMIT 1",
                (conversation_id,),
            ).fetchone()

            if resumable is not None:
                batch_row = resumable
                batch_id = batch_row["batch_id"]
                # Resume: recompute chunking over the stored range using the
                # stored leaf chunk size, then skip covered ranges.
                eligible = self._async_compaction_eligible_prefix(
                    messages, prep_frontier=batch_row["frontier_start_store_id"] - 1
                )
                if eligible is None:
                    return self._async_compaction_batch_summary(batch_row)
                chunks = self._async_compaction_split_chunks(
                    eligible, int(batch_row["leaf_chunk_tokens"])
                )
                covered = {
                    tuple(json.loads(row[0]))
                    for row in conn.execute(
                        "SELECT source_ids FROM pending_summary_nodes WHERE batch_id = ?",
                        (batch_id,),
                    ).fetchall()
                }
                pending_chunks = [
                    chunk for chunk in chunks
                    if tuple(sid for _msg, sid in chunk) not in covered
                ]
                if not pending_chunks and batch_row["prepared_leaf_count"] >= batch_row["expected_leaf_count"]:
                    conn.execute(
                        "UPDATE compaction_batches SET state = 'ready', updated_at = ? WHERE batch_id = ?",
                        (now, batch_id),
                    )
                    conn.commit()
                    return self._async_compaction_batch_summary(
                        conn.execute(
                            "SELECT * FROM compaction_batches WHERE batch_id = ?",
                            (batch_id,),
                        ).fetchone()
                    )
            else:
                eligible = self._async_compaction_eligible_prefix(messages)
                if eligible is None:
                    return None
                working_chunk = self._working_leaf_chunk_tokens(
                    count_messages_tokens([msg for msg, _sid in eligible])
                )
                chunks = self._async_compaction_split_chunks(eligible, working_chunk)
                if not chunks:
                    return None
                active = conn.execute(
                    "SELECT COUNT(*) FROM compaction_batches WHERE conversation_id = ? "
                    "AND state IN ('pending', 'preparing', 'ready', 'promoting')",
                    (conversation_id,),
                ).fetchone()[0]
                if active >= int(
                    getattr(self._config, "async_background_compaction_max_batches", 2)
                ):
                    return None
                source_rows = self._async_compaction_source_rows(
                    conn, [sid for _msg, sid in eligible]
                )
                identity_hashes = [
                    self._async_compaction_identity_hash(row) for row in source_rows
                ]
                coverage_hash = hashlib.sha256(
                    "\n".join(identity_hashes).encode("utf-8")
                ).hexdigest()
                focus_topic = self._derive_auto_focus_topic(
                    [msg for msg, _sid in eligible]
                )
                derivation = {
                    "focus_policy": self._FOCUS_POLICY,
                    "derivation": "chunk_plus_continuity",
                    "derived_from_store_ids": [sid for _msg, sid in eligible[:1]],
                }
                batch_id = uuid.uuid4().hex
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
                batch_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                pending_chunks = chunks

            if leave_state == "preparing":
                # Test hook: claim only, with an already-expired lease so a
                # later bind recovery can reclaim the row as pending.
                conn.execute(
                    "UPDATE compaction_batches SET lease_expires_at = ? WHERE batch_id = ?",
                    (now - 1, batch_id),
                )
                conn.commit()
                return self._async_compaction_batch_summary(
                    conn.execute(
                        "SELECT * FROM compaction_batches WHERE batch_id = ?",
                        (batch_id,),
                    ).fetchone()
                )

            focus_topic = batch_row["focus_topic"]
            previous_pending_id = None
            failure_count = int(batch_row["failure_count"] or 0)
            last_error = None
            next_retry_at = None
            for chunk in pending_chunks:
                chunk_messages = [msg for msg, _sid in chunk]
                chunk_store_ids = sorted(sid for _msg, sid in chunk)
                previous_map = getattr(self, "_current_compress_store_ids_by_message_id", None)
                self._current_compress_store_ids_by_message_id = {
                    id(msg): sid for msg, sid in chunk
                }
                try:
                    _attempted, _source_tokens, summary_text, _level, _attempts = (
                        self._summarize_leaf_chunk_with_rescue(
                            chunk_messages, focus_topic=focus_topic
                        )
                    )
                except Exception as exc:
                    failure_count += 1
                    last_error = str(exc)[:200]
                    next_retry_at = time.time() + backoff
                    conn.execute(
                        "UPDATE compaction_batches SET failure_count = ?, "
                        "last_error = ?, next_retry_at = ?, updated_at = ? WHERE batch_id = ?",
                        (failure_count, last_error, next_retry_at, time.time(), batch_id),
                    )
                    conn.commit()
                    if failure_count >= 3:
                        conn.execute(
                            "UPDATE compaction_batches SET state = 'failed', updated_at = ? "
                            "WHERE batch_id = ?",
                            (time.time(), batch_id),
                        )
                        conn.commit()
                        break
                    continue
                finally:
                    self._current_compress_store_ids_by_message_id = previous_map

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
                        count_messages_tokens(chunk_messages),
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
                    "updated_at = ? WHERE batch_id = ?",
                    (prepared, time.time(), batch_id),
                )
                conn.commit()
                batch_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                previous_pending_id = pending_id

            final_row = conn.execute(
                "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
            if final_row["state"] != "failed" and int(final_row["prepared_leaf_count"]) >= int(final_row["expected_leaf_count"]):
                conn.execute(
                    "UPDATE compaction_batches SET state = 'ready', updated_at = ? WHERE batch_id = ?",
                    (time.time(), batch_id),
                )
                conn.commit()
                final_row = conn.execute(
                    "SELECT * FROM compaction_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
            elif final_row["state"] == "preparing":
                conn.execute(
                    "UPDATE compaction_batches SET state = 'pending', updated_at = ? WHERE batch_id = ?",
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
            return None
        finally:
            if not own_conn:
                conn.row_factory = previous_row_factory
            if own_conn and private_conn is not None:
                private_conn.close()

    def _async_compaction_eligible_prefix(self, messages, *, prep_frontier: int = 0):
        """Messages outside the fresh tail, mapped to store ids, past the frontier.

        Returns ``None`` when the eligibility gate fails or no mapped
        eligible message remains (spec section 3.5 step 2).
        """
        eligible, _reason = self._leaf_compaction_candidate_status(messages)
        if not eligible:
            return None
        fresh_tail_start = self._fresh_tail_start(messages)
        anchor = self._leading_anchor_count(messages)
        if fresh_tail_start <= anchor:
            return None
        id_map = self._get_store_id_map_for_messages(messages[anchor:])
        pairs = []
        for msg in messages[anchor:fresh_tail_start]:
            store_id = id_map.get(id(msg))
            if store_id is None:
                continue
            if getattr(self, "_compiled_ignore_message_patterns", None) and self._matches_ignore_message_patterns(msg):
                continue
            if store_id <= prep_frontier:
                continue
            pairs.append((msg, store_id))
        return pairs or None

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
                conn.execute(
                    "UPDATE compaction_batches SET state = 'pending', updated_at = ? "
                    "WHERE state = 'preparing' AND lease_expires_at IS NOT NULL "
                    "AND lease_expires_at < ?",
                    (now, now),
                )
                # No promotion path has run yet, so a promoting row cannot
                # have committed a canonical effect; return it to ready
                # for revalidation at promotion (U-AB-4).
                conn.execute(
                    "UPDATE compaction_batches SET state = 'ready', updated_at = ? "
                    "WHERE state = 'promoting'",
                    (now,),
                )
                conn.commit()
            finally:
                if own_conn and private_conn is not None:
                    private_conn.close()
        except Exception:
            logger.exception("async background compaction recovery failed")
