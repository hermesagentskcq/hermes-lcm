"""U-AB-6: sealed condensation prep + same-transaction leaf/parent promotion.

Covers ABC-19, OI-AB-4.
"""

from __future__ import annotations

import json

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="sealed", **overrides):
    defaults = {
        "database_path": str(tmp_path / f"{name}.db"),
        "fresh_tail_count": 2,
        "leaf_chunk_tokens": 20,
        "context_threshold": 0.10,
    }
    defaults.update(overrides)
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
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: (f"summary d{kwargs.get('depth', 0)}", 0),
    )


def test_sealed_groups_get_depth_one_parents(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, condensation_fanin=2)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        rows = engine._store.connection.execute(
            "SELECT depth, COUNT(*) FROM pending_summary_nodes WHERE batch_id = ? GROUP BY depth",
            (batch.batch_id,),
        ).fetchall()
        depths = dict(rows)
        assert depths.get(0, 0) == batch.expected_leaf_count
        assert depths.get(1, 0) == batch.expected_leaf_count // 2
    finally:
        engine.shutdown()


def test_partial_fanin_group_waits_for_more_leaves(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, condensation_fanin=3)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        parents = engine._store.connection.execute(
            "SELECT COUNT(*) FROM pending_summary_nodes WHERE batch_id = ? AND depth = 1",
            (batch.batch_id,),
        ).fetchone()[0]
        assert parents == batch.expected_leaf_count // 3
        assert parents * 3 < batch.expected_leaf_count or batch.expected_leaf_count % 3 == 0
    finally:
        engine.shutdown()


def test_sealed_parents_promote_atomically_with_leaves(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, condensation_fanin=2)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        old_frontier = engine.get_status()["lifecycle"]["current_frontier_store_id"]

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is True
        assert result.promoted_node_count > result.promoted_leaf_count
        nodes = engine._dag.get_session_nodes(engine.current_session_id)
        depths = {node.depth for node in nodes}
        assert 0 in depths and 1 in depths
        # Parents reference canonical child node ids, not pending ids.
        parent = next(node for node in nodes if node.depth == 1)
        child_ids = {node.node_id for node in nodes if node.depth == 0}
        assert set(parent.source_ids) <= child_ids
        lifecycle = engine.get_status()["lifecycle"]
        assert lifecycle["current_frontier_store_id"] > old_frontier
        assert lifecycle["current_frontier_store_id"] == batch.frontier_end_store_id
    finally:
        engine.shutdown()


def test_cache_friendly_suppression_skips_parent_prep(tmp_path, healthy_summarizer):
    engine = _engine(
        tmp_path,
        condensation_fanin=2,
        cache_friendly_condensation_enabled=True,
        cache_friendly_min_debt_groups=100,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        parents = engine._store.connection.execute(
            "SELECT COUNT(*) FROM pending_summary_nodes WHERE batch_id = ? AND depth = 1",
            (batch.batch_id,),
        ).fetchone()[0]
        assert parents == 0
    finally:
        engine.shutdown()


def test_promotion_rejects_parent_with_missing_child(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, condensation_fanin=2)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        conn = engine._store.connection
        conn.execute(
            "DELETE FROM pending_summary_nodes WHERE batch_id = ? AND depth = 0 "
            "AND pending_id IN (SELECT pending_id FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 0 ORDER BY source_range_start_store_id LIMIT 1)",
            (batch.batch_id, batch.batch_id),
        )
        conn.commit()
        result = engine.promote_prepared_compaction(batch.batch_id, messages)
        assert result.promoted is False
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


def test_parent_pending_rows_reference_same_batch_leaves(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, condensation_fanin=2)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        leaf_ids = {
            row[0]
            for row in engine._store.connection.execute(
                "SELECT pending_id FROM pending_summary_nodes WHERE batch_id = ? AND depth = 0",
                (batch.batch_id,),
            ).fetchall()
        }
        parent_rows = engine._store.connection.execute(
            "SELECT source_ids, source_identity_hashes FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 1",
            (batch.batch_id,),
        ).fetchall()
        assert parent_rows
        for source_ids_json, hashes_json in parent_rows:
            source_ids = json.loads(source_ids_json)
            assert set(source_ids) <= leaf_ids
            assert len(json.loads(hashes_json)) == len(source_ids)
    finally:
        engine.shutdown()


def test_sealed_parent_calls_carry_chunk_deadline(tmp_path, monkeypatch):
    seen = []

    def _summarize(**kwargs):
        seen.append((kwargs.get("depth"), kwargs.get("deadline")))
        return (f"summary d{kwargs.get('depth', 0)}", 0)

    monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", _summarize)
    engine = _engine(tmp_path, name="deadline", condensation_fanin=2)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        parent_deadlines = [deadline for depth, deadline in seen if depth and depth > 0]
        assert parent_deadlines
        assert all(deadline is not None for deadline in parent_deadlines)
    finally:
        engine.shutdown()
