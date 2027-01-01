"""U-AB-3: manual leaf preparer — claim/lease, resume, continuity, backoff.

Covers ABC-3, ABC-6, ABC-7, ABC-14, ABC-15, OI-AB-2, OI-AB-3.
"""

from __future__ import annotations

import json
import time

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="prep", **config_overrides):
    defaults = {
        "database_path": str(tmp_path / f"{name}.db"),
        "fresh_tail_count": 2,
        "leaf_chunk_tokens": 20,
        "context_threshold": 0.10,
    }
    defaults.update(config_overrides)
    config = LCMConfig(**defaults)
    config.async_background_compaction_enabled = True
    config.async_background_compaction_worker_enabled = False
    engine = LCMEngine(config=config)
    engine.on_session_start(
        f"{name}-session",
        conversation_id=f"{name}-conversation",
        platform="test",
        context_length=1_000,
    )
    return engine


def _messages(count=10, *, prefix="message"):
    messages = [{"role": "system", "content": "system prompt"}]
    for idx in range(count):
        messages.append(
            {
                "role": "user" if idx % 2 == 0 else "assistant",
                "content": f"{prefix} {idx} " + ("x " * 12),
            }
        )
    return messages


@pytest.fixture
def healthy_summarizer(monkeypatch):
    calls = []

    def fake(**kwargs):
        calls.append(kwargs)
        return (f"prepared summary {len(calls)}", 0)

    monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", fake)
    return calls


def test_prepare_marks_ready_without_touching_canonical_state(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        assert batch.state == "ready"
        assert batch.expected_leaf_count >= 2
        assert batch.prepared_leaf_count == batch.expected_leaf_count
        assert batch.source_ids == sorted(batch.source_ids)
        assert batch.frontier_start_store_id < batch.frontier_end_store_id
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
        assert engine.get_async_compaction_status()["prepared_batches"] == 1
        assert len(healthy_summarizer) == batch.expected_leaf_count
    finally:
        engine.shutdown()


def test_prepare_persists_pending_rows_and_focus_derivation(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        conn = engine._store.connection
        rows = conn.execute(
            "SELECT * FROM pending_summary_nodes WHERE batch_id = ? ORDER BY source_range_start_store_id",
            (batch.batch_id,),
        ).fetchall()
        assert len(rows) == batch.expected_leaf_count
        assert all(row[4] == 0 for row in rows)  # depth 0, leaf-only
        batch_row = conn.execute(
            "SELECT focus_topic, focus_derivation FROM compaction_batches WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()
        assert batch_row[0]  # focus derived at prep time
        derivation = json.loads(batch_row[1])
        assert derivation["focus_policy"] == "prep_time_auto"
    finally:
        engine.shutdown()


def test_prepare_returns_none_when_no_eligible_backlog(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, fresh_tail_count=50)
    try:
        messages = _messages()
        engine.ingest(messages)
        assert engine.prepare_background_compaction_once(messages) is None
        assert healthy_summarizer == []
    finally:
        engine.shutdown()


def test_prepare_resume_does_not_re_summarize_completed_leaves(tmp_path, monkeypatch):
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_retry_backoff_seconds=0,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        calls = {"ok": 0, "failed_once": False, "failed": False}

        def flaky(**kwargs):
            if not calls["failed_once"]:
                calls["failed_once"] = True
                calls["ok"] += 1
                return ("first leaf summary", 0)
            if not calls["failed"]:
                # Fail exactly the second leaf once, then succeed thereafter.
                calls["failed"] = True
                raise RuntimeError("summary spend backoff open")
            calls["ok"] += 1
            return (f"leaf summary {calls['ok']}", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", flaky)
        # §3.5(5): the failure stops the pass; the batch returns to
        # pending with one leaf persisted.
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "pending"
        assert first.prepared_leaf_count == 1

        second = engine.prepare_background_compaction_once(messages)
        assert second.batch_id == first.batch_id
        assert second.state == "ready"
        assert second.prepared_leaf_count == second.expected_leaf_count
        # Every leaf summarized exactly once across both calls.
        assert calls["ok"] == second.expected_leaf_count
    finally:
        engine.shutdown()


def test_prepare_claim_with_expired_lease_is_reclaimable(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path)
    try:
        from hermes_lcm.db_bootstrap import ensure_async_compaction_tables

        messages = _messages()
        engine.ingest(messages)
        conn = engine._store.connection
        ensure_async_compaction_tables(conn)
        eligible = engine._async_compaction_eligible_prefix(messages)
        assert eligible
        conn.execute(
            """
            INSERT INTO compaction_batches (
              batch_id, conversation_id, session_id, state,
              frontier_start_store_id, frontier_end_store_id,
              fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
              policy_fingerprint, summary_route_fingerprint,
              source_coverage_hash, expected_leaf_count, prepared_leaf_count,
              lease_expires_at, created_at, updated_at
            ) VALUES (?, ?, ?, 'preparing', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
            """,
            (
                "expired-lease-batch", engine.current_conversation_id,
                engine.current_session_id,
                min(sid for _m, sid in eligible), max(sid for _m, sid in eligible),
                engine._config.fresh_tail_count, engine._config.fresh_tail_max_tokens,
                20, "fp", "rf", "cov", len(engine._async_compaction_split_chunks(eligible, 20)),
                time.time() - 1, time.time(), time.time(),
            ),
        )
        conn.commit()
        assert healthy_summarizer == []

        # The expired lease is reclaimed and the claimed range completes.
        resumed = engine.prepare_background_compaction_once(messages)
        assert resumed.batch_id == "expired-lease-batch"
        assert resumed.state == "ready"
    finally:
        engine.shutdown()


def test_summary_failure_backoff_marks_failed(tmp_path, monkeypatch):
    engine = _engine(
        tmp_path,
        async_background_compaction_retry_backoff_seconds=0,
    )
    try:
        messages = _messages()
        engine.ingest(messages)

        def boom(**kwargs):
            raise RuntimeError("summary spend backoff open")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        # §3.5(5): three consecutive failures mark the batch failed.
        batch = None
        for _ in range(3):
            batch = engine.prepare_background_compaction_once(messages)

        assert batch.state == "failed"
        assert engine.get_async_compaction_status()["failed_batches"] == 1
        row = engine._store.connection.execute(
            "SELECT failure_count, last_error, next_retry_at FROM compaction_batches WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()
        assert row[0] >= 3
        assert "backoff" in row[1]
        assert row[2] > time.time() - 60
    finally:
        engine.shutdown()


def test_prepare_respects_max_batches_backpressure(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, async_background_compaction_max_batches=1)
    try:
        messages = _messages()
        engine.ingest(messages)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "ready"

        more = _messages(10, prefix="later")
        engine.ingest(more)
        assert engine.prepare_background_compaction_once(messages + more) is None
    finally:
        engine.shutdown()


def test_prepare_stores_fingerprints_from_live_config(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        first = engine.prepare_background_compaction_once(messages)
        row = engine._store.connection.execute(
            "SELECT policy_fingerprint, summary_route_fingerprint FROM compaction_batches WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()
        assert row[0] and row[1]

        engine._config.fresh_tail_count = 6
        engine._config.summary_model = "different-summary-model"
        more = _messages(10, prefix="later")
        engine.ingest(more)
        second = engine.prepare_background_compaction_once(messages + more)
        assert second is not None
        assert second.batch_id != first.batch_id
        row2 = engine._store.connection.execute(
            "SELECT policy_fingerprint, summary_route_fingerprint FROM compaction_batches WHERE batch_id = ?",
            (second.batch_id,),
        ).fetchone()
        assert row2[0] != row[0]
        assert row2[1] != row[1]
    finally:
        engine.shutdown()


def test_prepare_never_writes_canonical_state_on_failure(tmp_path, monkeypatch):
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)

        def boom(**kwargs):
            raise RuntimeError("summary spend backoff open")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        engine.prepare_background_compaction_once(messages)

        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
        status = engine.get_status()
        assert status["lifecycle"]["current_frontier_store_id"] == 0
    finally:
        engine.shutdown()
