"""Resume re-chunking must not strand batches (live 0785ced4: prepared 6/5).

Covers the coverage-by-source-id resume, prepared>=expected readiness,
claim hand-back when eligibility vanishes on resume, and promotion
tolerating extra split leaves while still rejecting missing coverage.
"""

from __future__ import annotations

import json
import time
import uuid

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="rechunk", **config_overrides):
    defaults = {
        "database_path": str(tmp_path / f"{name}.db"),
        "fresh_tail_count": 2,
        "leaf_chunk_tokens": 20,
        "context_threshold": 0.10,
        "incremental_max_depth": 0,
        "async_background_compaction_retry_backoff_seconds": 0,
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
    # Short messages: several fit in the 20-token leaf chunk budget, so
    # chunks hold multiple store ids and boundary shifts are observable.
    messages = [{"role": "system", "content": "system prompt"}]
    for idx in range(count):
        messages.append(
            {
                "role": "user" if idx % 2 == 0 else "assistant",
                "content": f"{prefix} {idx}",
            }
        )
    return messages


def _insert_leaf(engine, batch_id, store_ids, *, summary="manual leaf"):
    """Persist a depth-0 leaf with identity hashes matching live rows."""
    conn = engine._store.connection
    source_rows = engine._async_compaction_source_rows(conn, sorted(store_ids))
    hashes = [engine._async_compaction_identity_hash(row) for row in source_rows]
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
            uuid.uuid4().hex,
            batch_id,
            engine.current_conversation_id,
            engine.current_session_id,
            summary,
            1,
            1,
            json.dumps(sorted(store_ids)),
            json.dumps(hashes),
            min(store_ids),
            max(store_ids),
            json.dumps([]),
            time.time(),
        ),
    )
    conn.commit()


def _sync_prepared_count(engine, batch_id):
    conn = engine._store.connection
    count = engine._async_compaction_depth0_leaf_count(conn, batch_id)
    conn.execute(
        "UPDATE compaction_batches SET prepared_leaf_count = ?, updated_at = ? "
        "WHERE batch_id = ?",
        (count, time.time(), batch_id),
    )
    conn.commit()
    return count


def _batch_row(engine, batch_id):
    return engine._store.connection.execute(
        "SELECT state, prepared_leaf_count, expected_leaf_count, lease_expires_at "
        "FROM compaction_batches WHERE batch_id = ?",
        (batch_id,),
    ).fetchone()


def _first_pass_pending(tmp_path, monkeypatch):
    """One leaf persisted, second leaf fails -> batch pending, prepared=1."""
    engine = _engine(tmp_path)
    messages = _messages()
    engine.ingest(messages)
    calls = {"n": 0}

    def flaky(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return ("first leaf summary", 0)
        raise RuntimeError("summary spend backoff open")

    monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", flaky)
    first = engine.prepare_background_compaction_once(messages)
    assert first.state == "pending"
    assert first.prepared_leaf_count == 1
    return engine, messages, first


def test_uncovered_units_splits_partial_overlap():
    chunks = [[("m", 1), ("m", 2), ("m", 3)], [("m", 4), ("m", 5)]]
    assert LCMEngine._async_compaction_uncovered_units(chunks, {1, 2, 4}) == [
        [("m", 3)],
        [("m", 5)],
    ]
    assert LCMEngine._async_compaction_uncovered_units(chunks, {1, 2, 3, 4, 5}) == []
    assert LCMEngine._async_compaction_uncovered_units(chunks, set()) == chunks


def test_resume_with_extra_split_leaf_becomes_ready_and_promotes(tmp_path, monkeypatch):
    """Reproduces prepared 6/5: an extra split leaf must not strand the batch."""
    engine, messages, first = _first_pass_pending(tmp_path, monkeypatch)
    try:
        conn = engine._store.connection
        row = conn.execute(
            "SELECT frontier_start_store_id, frontier_end_store_id, leaf_chunk_tokens, "
            "expected_leaf_count FROM compaction_batches WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()
        eligible = engine._async_compaction_eligible_prefix(messages)
        chunks = engine._async_compaction_split_chunks(eligible, int(row[2]))
        assert len(chunks) == int(row[3]) >= 2

        # First chunk already persisted by the failed pass. Cover the rest
        # manually, splitting the first remaining chunk in two so the
        # depth-0 leaf count exceeds expected_leaf_count (the 6/5 shape).
        for chunk in chunks[1:]:
            ids = sorted(sid for _msg, sid in chunk)
            if chunk is chunks[1] and len(ids) >= 2:
                _insert_leaf(engine, first.batch_id, ids[:1])
                _insert_leaf(engine, first.batch_id, ids[1:])
            else:
                _insert_leaf(engine, first.batch_id, ids)
        prepared = _sync_prepared_count(engine, first.batch_id)
        assert prepared == int(row[3]) + 1

        def healthy(**kwargs):
            raise AssertionError("no summarizer call expected on a fully covered resume")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", healthy)
        second = engine.prepare_background_compaction_once(messages)
        assert second.batch_id == first.batch_id
        assert second.state == "ready"
        assert second.prepared_leaf_count == prepared

        result = engine.promote_prepared_compaction(first.batch_id, messages)
        assert result.promoted is True, result.reason
        assert engine._dag.get_session_node_count(engine.current_session_id) >= prepared
    finally:
        engine.shutdown()


def test_resume_partial_overlap_completes_without_duplicating_ids(tmp_path, monkeypatch):
    """A prior pass with a shifted boundary must not re-summarize covered ids."""
    engine, messages, first = _first_pass_pending(tmp_path, monkeypatch)
    try:
        conn = engine._store.connection
        row = conn.execute(
            "SELECT leaf_chunk_tokens, expected_leaf_count FROM compaction_batches "
            "WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()
        eligible = engine._async_compaction_eligible_prefix(messages)
        chunks = engine._async_compaction_split_chunks(eligible, int(row[0]))
        assert len(chunks) == int(row[1]) >= 2

        # Simulate an earlier pass that summarized only the head of the
        # second chunk under a different boundary.
        head = sorted(sid for _msg, sid in chunks[1])[:1]
        _insert_leaf(engine, first.batch_id, head, summary="head leaf")
        _sync_prepared_count(engine, first.batch_id)

        calls = {"n": 0}

        def healthy(**kwargs):
            calls["n"] += 1
            return (f"leaf summary {calls['n']}", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", healthy)
        second = engine.prepare_background_compaction_once(messages)
        assert second.state == "ready"
        assert second.prepared_leaf_count == second.expected_leaf_count + 1

        rows = conn.execute(
            "SELECT source_ids FROM pending_summary_nodes WHERE batch_id = ? AND depth = 0",
            (first.batch_id,),
        ).fetchall()
        all_ids = [sid for (raw,) in rows for sid in json.loads(raw)]
        assert len(all_ids) == len(set(all_ids)), "duplicate source ids persisted"
        assert set(all_ids) == {sid for _msg, sid in eligible}
        # One call per uncovered unit: remaining chunks minus the covered head.
        assert calls["n"] == len(rows) - 2  # minus first-pass leaf and manual head
    finally:
        engine.shutdown()


def test_resume_without_eligible_prefix_hands_claim_back(tmp_path, monkeypatch):
    engine, messages, first = _first_pass_pending(tmp_path, monkeypatch)
    try:
        monkeypatch.setattr(
            engine, "_async_compaction_eligible_prefix", lambda *args, **kwargs: None
        )
        result = engine.prepare_background_compaction_once(messages)
        assert result is not None
        assert result.batch_id == first.batch_id
        state, _prepared, _expected, lease = _batch_row(engine, first.batch_id)
        assert state == "pending"
        assert lease is None
    finally:
        engine.shutdown()


def _set_lifecycle_frontier(engine, store_id: int) -> None:
    conn = engine._store.connection
    updated = conn.execute(
        "UPDATE lcm_lifecycle_state SET current_frontier_store_id = ? "
        "WHERE conversation_id = ? AND current_session_id = ?",
        (store_id, engine.current_conversation_id, engine.current_session_id),
    )
    if updated.rowcount != 1:
        conn.execute(
            "INSERT INTO lcm_lifecycle_state "
            "(conversation_id, current_session_id, current_frontier_store_id, updated_at) "
            "VALUES (?, ?, ?, ?)",
            (engine.current_conversation_id, engine.current_session_id, store_id, time.time()),
        )
    conn.commit()


def _insert_canonical(engine, store_ids) -> None:
    conn = engine._store.connection
    conn.execute(
        "INSERT INTO summary_nodes (session_id, depth, summary, token_count, "
        "source_token_count, source_ids, source_type, created_at, earliest_at, "
        "latest_at, expand_hint) VALUES (?, 0, 'already published', 3, 20, ?, "
        "'messages', ?, NULL, NULL, '')",
        (engine.current_session_id, json.dumps(list(store_ids)), time.time()),
    )
    conn.commit()


def test_resume_behind_lifecycle_frontier_is_superseded(tmp_path, monkeypatch):
    """A pending batch at or behind the lifecycle frontier must not be reclaimed forever."""
    engine, messages, first = _first_pass_pending(tmp_path, monkeypatch)
    try:
        conn = engine._store.connection
        end = conn.execute(
            "SELECT frontier_end_store_id FROM compaction_batches WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()[0]
        _set_lifecycle_frontier(engine, int(end))

        def boom(**kwargs):
            raise AssertionError("summarizer must not run for a retired range")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        result = engine.prepare_background_compaction_once(messages)
        state = conn.execute(
            "SELECT state FROM compaction_batches WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()[0]
        assert state == "superseded"
        assert result is None or result.batch_id != first.batch_id
    finally:
        engine.shutdown()


def test_resume_overlapping_canonical_sources_is_rejected_without_summary(tmp_path, monkeypatch):
    engine, messages, first = _first_pass_pending(tmp_path, monkeypatch)
    try:
        conn = engine._store.connection
        start, end = conn.execute(
            "SELECT frontier_start_store_id, frontier_end_store_id FROM compaction_batches "
            "WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()
        covered = list(range(int(start), int(end) + 1))
        _insert_canonical(engine, covered)

        def boom(**kwargs):
            raise AssertionError("summarizer must not run for an overlapping range")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        result = engine.prepare_background_compaction_once(messages)
        state, reason = conn.execute(
            "SELECT state, rejected_reason FROM compaction_batches WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()
        assert state == "rejected"
        assert reason == "canonical_source_overlap"
        assert result is None or result.batch_id != first.batch_id
    finally:
        engine.shutdown()


def test_new_batch_skips_store_ids_already_canonical(tmp_path, monkeypatch):
    engine = _engine(tmp_path, name="skipcan")
    messages = _messages()
    engine.ingest(messages)
    try:
        eligible = engine._async_compaction_eligible_prefix(messages)
        assert eligible and len(eligible) >= 2
        covered = eligible[0][1]
        _insert_canonical(engine, [covered])
        calls = {"n": 0}

        def healthy(**kwargs):
            calls["n"] += 1
            return (f"leaf {calls['n']}", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", healthy)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch is not None
        assert covered not in batch.source_ids
        assert batch.frontier_start_store_id != covered
        assert calls["n"] >= 1
    finally:
        engine.shutdown()


def test_numeric_span_hole_does_not_retire_ready_batch(tmp_path, monkeypatch):
    """A canonical id between min and max that the batch never claimed is a hole."""
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("leaf", 0),
    )
    engine = _engine(tmp_path, name="hole")
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        conn = engine._store.connection
        leaves = conn.execute(
            "SELECT pending_id, source_ids FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 0",
            (batch.batch_id,),
        ).fetchall()
        hole = None
        for pending_id, raw in leaves:
            ids = json.loads(raw)
            if len(ids) < 2:
                continue
            hole = ids[1]
            if hole in (batch.frontier_start_store_id, batch.frontier_end_store_id):
                hole = None
                continue
            conn.execute(
                "UPDATE pending_summary_nodes SET source_ids = ? WHERE pending_id = ?",
                (json.dumps([sid for sid in ids if sid != hole]), pending_id),
            )
            break
        assert hole is not None
        derived = json.loads(
            conn.execute(
                "SELECT focus_derivation FROM compaction_batches WHERE batch_id = ?",
                (batch.batch_id,),
            ).fetchone()[0]
        )
        derived["derived_from_store_ids"] = [
            sid for sid in derived.get("derived_from_store_ids") or [] if sid != hole
        ]
        conn.execute(
            "UPDATE compaction_batches SET focus_derivation = ? WHERE batch_id = ?",
            (json.dumps(derived), batch.batch_id),
        )
        _insert_canonical(engine, [hole])
        conn.execute(
            "UPDATE compaction_batches SET state = 'pending' WHERE batch_id = ?",
            (batch.batch_id,),
        )
        conn.commit()

        def boom(**kwargs):
            raise AssertionError("a hole must not be summarized or force a new pass")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        engine.prepare_background_compaction_once(messages)
        state, reason = conn.execute(
            "SELECT state, rejected_reason FROM compaction_batches WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()
        assert state == "ready"
        assert reason is None
    finally:
        engine.shutdown()


def test_covered_batch_without_eligible_prefix_becomes_ready(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("leaf", 0),
    )
    engine = _engine(tmp_path, name="covered")
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        conn = engine._store.connection
        conn.execute(
            "UPDATE compaction_batches SET state = 'pending', lease_expires_at = ? "
            "WHERE batch_id = ?",
            (time.time() + 30, batch.batch_id),
        )
        conn.commit()
        monkeypatch.setattr(
            engine, "_async_compaction_eligible_prefix", lambda *args, **kwargs: None
        )

        def boom(**kwargs):
            raise AssertionError("covered batch must not be summarized again")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        result = engine.prepare_background_compaction_once(messages)
        assert result is not None
        assert result.batch_id == batch.batch_id
        assert result.state == "ready"
        _state, _prepared, _expected, lease = _batch_row(engine, batch.batch_id)
        assert lease is None
    finally:
        engine.shutdown()


def test_new_batch_is_capped_at_max_leaves(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("leaf", 0),
    )
    engine = _engine(
        tmp_path,
        name="cap",
        leaf_chunk_tokens=5,
        async_background_compaction_max_leaves_per_batch=1,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        eligible = engine._async_compaction_eligible_prefix(messages)
        assert eligible and len(eligible) >= 2
        batch = engine.prepare_background_compaction_once(messages)
        assert batch is not None
        assert batch.expected_leaf_count == 1
        assert batch.frontier_end_store_id < max(sid for _msg, sid in eligible)
    finally:
        engine.shutdown()


def test_failure_budget_fails_batch_before_three_consecutive(tmp_path, monkeypatch):
    engine = _engine(
        tmp_path,
        name="budget",
        async_background_compaction_failure_budget_seconds=1,
    )
    try:
        messages = _messages()
        engine.ingest(messages)

        def fail(**kwargs):
            raise RuntimeError("summarizer down")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", fail)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "pending"
        conn = engine._store.connection
        conn.execute(
            "UPDATE compaction_batches SET failure_streak_started_at = ? WHERE batch_id = ?",
            (time.time() - 30, first.batch_id),
        )
        conn.commit()
        second = engine.prepare_background_compaction_once(messages)
        state, _prepared, failure_count, lease = conn.execute(
            "SELECT state, prepared_leaf_count, failure_count, lease_expires_at "
            "FROM compaction_batches WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchone()
        assert state == "failed"
        assert failure_count < 3
        assert lease is None
        assert second.state == "failed"
    finally:
        engine.shutdown()


def test_leaf_token_count_is_summary_size_not_raw_chunk(tmp_path, monkeypatch):
    from hermes_lcm.tokens import count_tokens

    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("short", 0),
    )
    engine = _engine(tmp_path, name="tokens")
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        row = engine._store.connection.execute(
            "SELECT summary, token_count, source_token_count FROM pending_summary_nodes "
            "WHERE batch_id = ? AND depth = 0 LIMIT 1",
            (batch.batch_id,),
        ).fetchone()
        assert row[1] == count_tokens(row[0])
        assert row[2] > row[1]
    finally:
        engine.shutdown()
