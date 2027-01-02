"""U-AB-4: atomic promotion — single-transaction publish, reject + fallback.

Covers ABC-9..ABC-13, OI-AB-5, OI-AB-6.
"""

from __future__ import annotations

import json

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="promote"):
    config = LCMConfig(
        database_path=str(tmp_path / f"{name}.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
        context_threshold=0.10,
    )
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
def prepared(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )
    engine = _engine(tmp_path)
    messages = _messages()
    engine.ingest(messages)
    batch = engine.prepare_background_compaction_once(messages)
    assert batch.state == "ready"
    yield engine, messages, batch
    engine.shutdown()


def test_promote_unknown_batch_returns_not_found(prepared):
    engine, messages, _batch = prepared
    result = engine.promote_prepared_compaction("no-such-batch", messages)
    assert result.promoted is False
    assert result.reason == "batch_not_found"


def test_promote_rejects_when_feature_disabled(prepared):
    engine, messages, batch = prepared
    engine._config.async_background_compaction_enabled = False
    result = engine.promote_prepared_compaction(batch.batch_id, messages)
    assert result.promoted is False
    assert result.reason == "feature_disabled"
    assert engine._dag.get_session_node_count(engine.current_session_id) == 0


def test_promote_rejects_pending_coverage_gap(prepared):
    engine, messages, batch = prepared
    conn = engine._store.connection
    conn.execute(
        "DELETE FROM pending_summary_nodes WHERE pending_id = ("
        "SELECT pending_id FROM pending_summary_nodes WHERE batch_id = ? "
        "ORDER BY source_range_start_store_id LIMIT 1)",
        (batch.batch_id,),
    )
    conn.commit()
    result = engine.promote_prepared_compaction(batch.batch_id, messages)
    assert result.promoted is False
    assert result.reason == "pending_coverage_gap"
    assert engine._dag.get_session_node_count(engine.current_session_id) == 0


def test_promote_rejects_canonical_source_overlap(prepared):
    engine, messages, batch = prepared
    conn = engine._store.connection
    conn.execute(
        "INSERT INTO summary_nodes (session_id, depth, summary, token_count, "
        "source_token_count, source_ids, source_type, created_at, earliest_at, "
        "latest_at, expand_hint) VALUES (?, 0, 'existing summary', 3, 20, ?, "
        "'messages', ?, NULL, NULL, '')",
        (
            engine.current_session_id,
            json.dumps([batch.source_ids[0]]),
            0.0,
        ),
    )
    conn.commit()
    result = engine.promote_prepared_compaction(batch.batch_id, messages)
    assert result.promoted is False
    assert result.reason == "canonical_source_overlap"
    assert engine._dag.get_session_node_count(engine.current_session_id) == 1


def test_promote_ignores_depth_gt0_ids_that_collide_with_store_ids(prepared):
    engine, messages, batch = prepared
    conn = engine._store.connection
    conn.execute(
        "INSERT INTO summary_nodes (session_id, depth, summary, token_count, "
        "source_token_count, source_ids, source_type, created_at, earliest_at, "
        "latest_at, expand_hint) VALUES (?, 1, 'parent node id collision', 3, 20, ?, "
        "'nodes', ?, NULL, NULL, '')",
        (
            engine.current_session_id,
            json.dumps([batch.source_ids[0]]),
            0.0,
        ),
    )
    conn.commit()
    result = engine.promote_prepared_compaction(batch.batch_id, messages)
    assert result.promoted is True, result.reason


def test_reject_prepared_compaction_marks_rejected(prepared):
    engine, _messages_list, batch = prepared
    assert engine.reject_prepared_compaction(batch.batch_id, reason="policy_fingerprint_mismatch") is True
    status = engine.get_async_compaction_status()
    assert status["rejected_batches"] == 1
    assert status["prepared_batches"] == 0
    assert status["last_rejected_reason"] == "policy_fingerprint_mismatch"


def test_promote_supersedes_older_ready_batches(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        first = engine.prepare_background_compaction_once(messages)
        more = _messages(10, prefix="later")
        engine.ingest(more)
        second = engine.prepare_background_compaction_once(messages + more)
        assert first.state == "ready" and second.state == "ready"

        result = engine.promote_prepared_compaction(second.batch_id, messages + more)
        assert result.promoted is True
        status = engine.get_async_compaction_status()
        assert status["promoted_batches"] == 1
        assert status["superseded_batches"] == 1
    finally:
        engine.shutdown()


def test_compress_promotes_ready_batch_before_synchronous_work(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("foreground summary", 0),
    )
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"

        compacted = engine.compress(messages, current_tokens=engine.threshold_tokens + 1)

        assert engine._dag.get_session_node_count(engine.current_session_id) >= batch.expected_leaf_count
        assert engine.get_async_compaction_status()["promoted_batches"] == 1
        assert compacted != messages
    finally:
        engine.shutdown()
