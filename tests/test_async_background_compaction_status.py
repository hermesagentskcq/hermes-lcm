"""U-AB-2: async diagnostics — get_status section, get_async_compaction_status, doctor.

Covers spec section 3.8 and OI-AB-8. Status reads are read-only: they must
never create the feature tables.
"""

from __future__ import annotations

import json
import time


from hermes_lcm.async_compaction import BatchSummary, PromotionResult
from hermes_lcm.config import LCMConfig
from hermes_lcm.db_bootstrap import ensure_async_compaction_tables
from hermes_lcm.engine import LCMEngine

ZERO_COUNTS = {
    "enabled": False,
    "worker_enabled": False,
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
    "foreground_blocks_total": 0,
}


def _make_engine(tmp_path, *, enabled: bool, name: str = "diag"):
    config = LCMConfig(
        database_path=str(tmp_path / f"{name}.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
        context_threshold=0.10,
    )
    config.async_background_compaction_enabled = enabled
    config.async_background_compaction_worker_enabled = enabled
    engine = LCMEngine(config=config)
    engine.on_session_start(
        f"{name}-session",
        conversation_id=f"{name}-conversation",
        platform="test",
        context_length=1_000,
    )
    return engine


def _seed_batch(conn, batch_id, state, *, created_at=None, last_error=None, rejected_reason=None,
                policy_fingerprint="policy", summary_route_fingerprint="route"):
    now = time.time() if created_at is None else created_at
    conn.execute(
        """
        INSERT INTO compaction_batches (
          batch_id, conversation_id, session_id, state,
          frontier_start_store_id, frontier_end_store_id,
          fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
          policy_fingerprint, summary_route_fingerprint, source_coverage_hash,
          expected_leaf_count, prepared_leaf_count,
          created_at, updated_at, last_error, rejected_reason
        ) VALUES (?, ?, ?, ?, 1, 10, 2, 0, 20, ?, ?, 'coverage',
                  2, 2, ?, ?, ?, ?)
        """,
        (batch_id, "diag-conversation", "diag-session", state,
         policy_fingerprint, summary_route_fingerprint, now, now, last_error, rejected_reason),
    )


def _seed_pending(conn, pending_id, batch_id, *, start=1, end=5):
    conn.execute(
        """
        INSERT INTO pending_summary_nodes (
          pending_id, batch_id, conversation_id, session_id, depth, summary,
          token_count, source_token_count, source_ids, source_identity_hashes,
          source_range_start_store_id, source_range_end_store_id,
          created_at
        ) VALUES (?, ?, 'diag-conversation', 'diag-session', 0, 'pending summary',
                  10, 20, '[1, 2]', '["h1", "h2"]', ?, ?, ?)
        """,
        (pending_id, batch_id, start, end, time.time()),
    )


def _tables(engine):
    return {
        row[0]
        for row in engine._store.connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
    }


def test_disabled_status_is_zero_counts_and_read_only(tmp_path):
    engine = _make_engine(tmp_path, enabled=False)
    try:
        status = json.loads(engine.handle_tool_call("lcm_status", {}))
        assert status["async_compaction"] == ZERO_COUNTS
        assert engine.get_async_compaction_status() == ZERO_COUNTS
        assert "compaction_batches" not in _tables(engine)
    finally:
        engine.shutdown()


def test_enabled_status_without_tables_is_zero_counts(tmp_path):
    engine = _make_engine(tmp_path, enabled=True)
    try:
        # Bind recovery creates the feature tables on the enabled path
        # (ABC-2); status itself stays read-only and reports zero counts.
        assert "compaction_batches" in _tables(engine)
        status = engine.get_async_compaction_status()
        assert status["enabled"] is True
        assert status["worker_enabled"] is True
        assert status["pending_batches"] == 0
        assert status["prepared_batches"] == 0
    finally:
        engine.shutdown()


def test_status_counts_reflect_seeded_batch_states(tmp_path):
    engine = _make_engine(tmp_path, enabled=True)
    try:
        conn = engine._store.connection
        ensure_async_compaction_tables(conn)
        old = time.time() - 120
        _seed_batch(conn, "b-pending", "pending", created_at=old)
        _seed_batch(conn, "b-preparing", "preparing", created_at=old)
        _seed_batch(conn, "b-ready", "ready", created_at=old)
        _seed_batch(conn, "b-promoted", "promoted")
        _seed_batch(conn, "b-rejected", "rejected", rejected_reason="policy_fingerprint_mismatch")
        _seed_batch(conn, "b-failed", "failed", last_error="summary spend backoff open")
        _seed_batch(conn, "b-superseded", "superseded")
        _seed_pending(conn, "p-1", "b-ready")
        _seed_pending(conn, "p-2", "b-ready", start=6, end=10)
        conn.commit()

        status = engine.get_async_compaction_status()
        assert status["pending_batches"] == 1
        assert status["preparing_batches"] == 1
        assert status["prepared_batches"] == 1
        assert status["promoted_batches"] == 1
        assert status["rejected_batches"] == 1
        assert status["failed_batches"] == 1
        assert status["superseded_batches"] == 1
        assert status["pending_summaries"] == 2
        assert status["last_rejected_reason"] == "policy_fingerprint_mismatch"
        assert status["last_error"] == "summary spend backoff open"
        assert status["oldest_pending_age_seconds"] is not None
        assert status["oldest_pending_age_seconds"] >= 120
    finally:
        engine.shutdown()


def test_doctor_reports_pass_when_disabled(tmp_path):
    engine = _make_engine(tmp_path, enabled=False)
    try:
        doctor = json.loads(engine.handle_tool_call("lcm_doctor", {}))
        checks = {c["check"]: c for c in doctor["checks"] if c["check"].startswith("async_compaction")}
        assert checks, "expected an async_compaction doctor check"
        assert all(c["status"] == "pass" for c in checks.values())
        assert checks["async_compaction"]["detail"]["enabled"] is False
    finally:
        engine.shutdown()


def test_doctor_warns_on_stale_preparing_batch(tmp_path):
    engine = _make_engine(tmp_path, enabled=True)
    try:
        conn = engine._store.connection
        ensure_async_compaction_tables(conn)
        engine._config.async_background_compaction_stale_preparing_timeout_seconds = 60
        _seed_batch(conn, "b-stale", "preparing", created_at=time.time() - 3600)
        conn.commit()
        doctor = json.loads(engine.handle_tool_call("lcm_doctor", {}))
        checks = [c for c in doctor["checks"] if c["check"].startswith("async_compaction")]
        assert checks
        assert all(c["status"] in {"pass", "warn"} for c in checks)
        assert any(c["status"] == "warn" for c in checks)
        assert any("prepared_batches" in c["detail"] for c in checks)
    finally:
        engine.shutdown()


def test_doctor_passes_when_enabled_and_healthy(tmp_path):
    engine = _make_engine(tmp_path, enabled=True)
    try:
        conn = engine._store.connection
        ensure_async_compaction_tables(conn)
        # A healthy ready batch carries live fingerprints (3.8).
        _seed_batch(
            conn, "b-ready", "ready",
            policy_fingerprint=engine._async_compaction_policy_fingerprint(),
            summary_route_fingerprint=engine._async_compaction_route_fingerprint(),
        )
        conn.commit()
        doctor = json.loads(engine.handle_tool_call("lcm_doctor", {}))
        checks = [c for c in doctor["checks"] if c["check"].startswith("async_compaction")]
        assert checks and all(c["status"] == "pass" for c in checks)
        assert checks[0]["detail"]["prepared_batches"] == 1
    finally:
        engine.shutdown()


def test_async_compaction_public_api_dataclasses():
    batch = BatchSummary(
        batch_id="b1",
        state="ready",
        conversation_id="conv",
        session_id="sess",
        frontier_start_store_id=1,
        frontier_end_store_id=10,
        expected_leaf_count=2,
        prepared_leaf_count=2,
    )
    assert batch.state == "ready"
    result = PromotionResult(promoted=True, batch_id="b1", reason="")
    assert result.promoted_leaf_count == 0
    assert result.promoted_node_count == 0


def test_prepare_stub_returns_none_when_disabled(tmp_path):
    engine = _make_engine(tmp_path, enabled=False)
    try:
        assert engine.prepare_background_compaction_once([]) is None
    finally:
        engine.shutdown()
