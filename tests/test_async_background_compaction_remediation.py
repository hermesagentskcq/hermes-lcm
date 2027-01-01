"""Remediation: defects found by the final review pass against the spec.

Covers ABC-6 (monotonic prep frontier), ABC-7 (== readiness), ABC-8
(atomic claims), ABC-11/12 (scoped supersede, in-transaction re-check),
ABC-14 (guard/circuit pause, retry/backoff), ABC-16 (worker isolation),
ABC-17 (shutdown cancel, max_concurrent), ABC-1 (disabled inertness),
and section 3.8 (doctor fingerprint anomaly).
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="rem", worker_enabled=False, **config_overrides):
    defaults = {
        "database_path": str(tmp_path / f"{name}.db"),
        "fresh_tail_count": 2,
        "leaf_chunk_tokens": 20,
        "context_threshold": 0.10,
    }
    defaults.update(config_overrides)
    config = LCMConfig(**defaults)
    config.async_background_compaction_enabled = True
    config.async_background_compaction_worker_enabled = worker_enabled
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


def _batch_row(engine, batch_id):
    row = engine._store.connection.execute(
        "SELECT state, failure_count, last_error, next_retry_at "
        "FROM compaction_batches WHERE batch_id = ?",
        (batch_id,),
    ).fetchone()
    return {
        "state": row[0],
        "failure_count": row[1],
        "last_error": row[2],
        "next_retry_at": row[3],
    }


# -- ABC-6: monotonic prep frontier ------------------------------------------


def test_second_prepare_does_not_reprepare_ready_batch(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "ready"

        more = _messages(10, prefix="later")
        engine.ingest(more)
        second = engine.prepare_background_compaction_once(messages + more)

        assert second is not None
        assert second.batch_id != first.batch_id
        # The new batch must start strictly beyond the ready batch's range.
        assert second.frontier_start_store_id > first.frontier_end_store_id
        assert len(healthy_summarizer) == (
            first.expected_leaf_count + second.expected_leaf_count
        )
    finally:
        engine.shutdown()


def test_resume_bounded_to_batch_frontier_end(tmp_path, monkeypatch):
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_retry_backoff_seconds=0,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        state = {"failed": False}

        def flaky(**kwargs):
            if not state["failed"]:
                state["failed"] = True
                raise RuntimeError("transient failure")
            return ("leaf summary", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", flaky)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "pending"
        assert first.prepared_leaf_count == 0
        expected = first.expected_leaf_count

        # Grow the eligible prefix before resuming.
        more = _messages(8, prefix="grown")
        engine.ingest(more)

        second = engine.prepare_background_compaction_once(messages + more)
        assert second.batch_id == first.batch_id
        assert second.state == "ready"
        assert second.prepared_leaf_count == expected
        rows = engine._store.connection.execute(
            "SELECT source_ids FROM pending_summary_nodes WHERE batch_id = ?",
            (first.batch_id,),
        ).fetchall()
        for (source_ids,) in rows:
            assert max(json.loads(source_ids)) <= first.frontier_end_store_id
        # The bounded batch must actually promote.
        result = engine.promote_prepared_compaction(first.batch_id, messages + more)
        assert result.promoted is True
    finally:
        engine.shutdown()


# -- ABC-14 / 3.5(5): backoff, failed retry, guard/circuit pause --------------


def test_next_retry_at_blocks_resume_until_backoff_elapses(tmp_path, monkeypatch):
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_retry_backoff_seconds=3600,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        calls = {"n": 0}

        def flaky(**kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient failure")
            return ("leaf summary", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", flaky)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "pending"
        assert calls["n"] == 1
        row = _batch_row(engine, first.batch_id)
        assert row["next_retry_at"] > time.time()

        # Backoff has not elapsed: no summarizer work, batch untouched.
        second = engine.prepare_background_compaction_once(messages)
        assert calls["n"] == 1
        assert second is None or second.state == "pending"

        # Expire the backoff; resume completes the batch.
        engine._store.connection.execute(
            "UPDATE compaction_batches SET next_retry_at = ? WHERE batch_id = ?",
            (time.time() - 1, first.batch_id),
        )
        engine._store.connection.commit()
        third = engine.prepare_background_compaction_once(messages)
        assert third.batch_id == first.batch_id
        assert third.state == "ready"
    finally:
        engine.shutdown()


def test_failed_batch_retried_after_backoff_when_guard_permits(tmp_path, monkeypatch):
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_retry_backoff_seconds=0,
    )
    try:
        messages = _messages()
        engine.ingest(messages)

        def boom(**kwargs):
            raise RuntimeError("summary spend backoff open")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        batch = None
        for _ in range(3):
            batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "failed"
        assert _batch_row(engine, batch.batch_id)["failure_count"] >= 3

        monkeypatch.setattr(
            "hermes_lcm.engine.summarize_with_escalation",
            lambda **kwargs: ("recovered summary", 0),
        )
        retried = engine.prepare_background_compaction_once(messages)
        assert retried.batch_id == batch.batch_id
        assert retried.state == "ready"
    finally:
        engine.shutdown()


def test_spend_guard_pause_leaves_batch_pending_without_failure(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        engine._summary_spend_guard._backoff_until = time.monotonic() + 600

        batch = engine.prepare_background_compaction_once(messages)

        assert healthy_summarizer == []
        assert batch is not None
        assert batch.state == "pending"
        assert batch.prepared_leaf_count == 0
        row = _batch_row(engine, batch.batch_id)
        assert row["failure_count"] == 0
        assert row["next_retry_at"] > time.time()
    finally:
        engine.shutdown()


def test_circuit_open_pause_leaves_batch_pending(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        engine._summary_circuit_breaker._open_until[
            engine._summary_circuit_breaker._key(engine._config.summary_model)
        ] = time.monotonic() + 600

        batch = engine.prepare_background_compaction_once(messages)

        assert healthy_summarizer == []
        assert batch is not None
        assert batch.state == "pending"
        assert batch.prepared_leaf_count == 0
    finally:
        engine.shutdown()


# -- ABC-8: atomic claims -----------------------------------------------------


def test_live_lease_preparing_batch_is_not_reclaimed(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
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
                "leased-batch", engine.current_conversation_id, engine.current_session_id,
                min(sid for _m, sid in eligible), max(sid for _m, sid in eligible),
                engine._config.fresh_tail_count, engine._config.fresh_tail_max_tokens,
                20, "fp", "rf", "cov", 1, time.time() + 900, time.time(), time.time(),
            ),
        )
        conn.commit()

        assert engine.prepare_background_compaction_once(messages) is None
        assert healthy_summarizer == []
        row = conn.execute(
            "SELECT state FROM compaction_batches WHERE batch_id = 'leased-batch'"
        ).fetchone()
        assert row[0] == "preparing"
    finally:
        engine.shutdown()


# -- ABC-17: shutdown cancels active prep; max_concurrent ---------------------


def test_shutdown_cancels_active_prep_and_returns_batch_to_pending(tmp_path, monkeypatch):
    engine = _engine(tmp_path, worker_enabled=True, incremental_max_depth=0)
    db_path = engine._config.database_path
    started = threading.Event()

    def slow(**kwargs):
        started.set()
        time.sleep(0.4)
        return ("slow summary", 0)

    monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", slow)
    engine.ingest(_messages())
    assert started.wait(timeout=10)

    engine.shutdown()

    # Cancellation takes effect between chunks: poll until the worker
    # hands the batch back as pending (or the current chunk finishes).
    deadline = time.time() + 5
    rows = []
    while time.time() < deadline:
        conn = sqlite3.connect(db_path)
        try:
            rows = conn.execute("SELECT state FROM compaction_batches").fetchall()
        finally:
            conn.close()
        if rows and all(state == "pending" for (state,) in rows):
            break
        time.sleep(0.1)
    assert rows, "expected a claimed batch from the worker"
    assert all(state == "pending" for (state,) in rows), rows


def test_scheduler_respects_configured_max_concurrent():
    from hermes_lcm.async_compaction import _AsyncCompactionScheduler

    scheduler = _AsyncCompactionScheduler()
    scheduler.configure_max_workers(2)
    lock = threading.Lock()
    active = {"now": 0, "max": 0}
    done = threading.Event()
    finished = {"n": 0}

    def job():
        with lock:
            active["now"] += 1
            active["max"] = max(active["max"], active["now"])
        time.sleep(0.25)
        with lock:
            active["now"] -= 1
            finished["n"] += 1
            if finished["n"] == 2:
                done.set()

    scheduler.schedule(("c1", "s1"), job, owner=object())
    scheduler.schedule(("c2", "s2"), job, owner=object())
    assert done.wait(timeout=10)
    assert active["max"] == 2


# -- ABC-11/12: scoped supersede; ABC-1: disabled promote ---------------------


def test_promoting_older_batch_keeps_newer_ready_batch(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "ready"

        more = _messages(10, prefix="later")
        engine.ingest(more)
        second = engine.prepare_background_compaction_once(messages + more)
        assert second.state == "ready"
        assert second.frontier_start_store_id > first.frontier_end_store_id

        result = engine.promote_prepared_compaction(first.batch_id, messages + more)
        assert result.promoted is True
        assert _batch_row(engine, second.batch_id)["state"] == "ready"

        result2 = engine.promote_prepared_compaction(second.batch_id, messages + more)
        assert result2.promoted is True
    finally:
        engine.shutdown()


def test_disabled_promote_does_not_create_async_tables(tmp_path):
    config = LCMConfig(
        database_path=str(tmp_path / "disabled.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
    )
    engine = LCMEngine(config=config)
    engine.on_session_start(
        "dis-session", conversation_id="dis-conversation",
        platform="test", context_length=1_000,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        result = engine.promote_prepared_compaction("no-such-batch", messages)
        assert result.promoted is False
        tables = {
            row[0]
            for row in engine._store.connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "compaction_batches" not in tables
        assert "pending_summary_nodes" not in tables
    finally:
        engine.shutdown()


def test_frontier_advance_rejects_promotion(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"

        engine._store.connection.execute(
            "UPDATE lcm_lifecycle_state SET current_frontier_store_id = ? "
            "WHERE conversation_id = ? AND current_session_id = ?",
            (
                batch.frontier_start_store_id,
                engine.current_conversation_id,
                engine.current_session_id,
            ),
        )
        engine._store.connection.commit()

        result = engine.promote_prepared_compaction(batch.batch_id, messages)
        assert result.promoted is False
        assert result.reason == "frontier_mismatch"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


# -- 3.8 doctor ---------------------------------------------------------------


def test_failed_batch_in_backoff_blocks_duplicate_range(tmp_path, monkeypatch):
    """A failed batch still in backoff must not be re-prepared as a new batch."""
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_retry_backoff_seconds=0,
    )
    try:
        messages = _messages()
        engine.ingest(messages)

        def boom(**kwargs):
            raise RuntimeError("summary spend backoff open")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", boom)
        batch = None
        for _ in range(3):
            batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "failed"
        # Put the failed batch back into a long backoff.
        engine._store.connection.execute(
            "UPDATE compaction_batches SET next_retry_at = ? WHERE batch_id = ?",
            (time.time() + 3600, batch.batch_id),
        )
        engine._store.connection.commit()
        assert _batch_row(engine, batch.batch_id)["next_retry_at"] > time.time()

        # Healthy summarizer now, but the failed batch is still in backoff:
        # no resumable claim and no duplicate batch over its range.
        monkeypatch.setattr(
            "hermes_lcm.engine.summarize_with_escalation",
            lambda **kwargs: ("recovered summary", 0),
        )
        assert engine.prepare_background_compaction_once(messages) is None
        rows = engine._store.connection.execute(
            "SELECT COUNT(*) FROM compaction_batches"
        ).fetchone()
        assert rows[0] == 1
    finally:
        engine.shutdown()


def test_doctor_flags_ready_batch_fingerprint_mismatch(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        messages = _messages()
        engine.ingest(messages)
        assert engine.prepare_background_compaction_once(messages).state == "ready"

        engine._config.fresh_tail_count = 6
        anomalies = engine.async_compaction_doctor_anomalies()
        assert any("fingerprint" in anomaly for anomaly in anomalies), anomalies
    finally:
        engine.shutdown()


def test_doctor_flags_stale_preparing_by_lease(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, incremental_max_depth=0)
    try:
        from hermes_lcm.db_bootstrap import ensure_async_compaction_tables

        conn = engine._store.connection
        ensure_async_compaction_tables(conn)
        conn.execute(
            """
            INSERT INTO compaction_batches (
              batch_id, conversation_id, session_id, state,
              frontier_start_store_id, frontier_end_store_id,
              fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
              policy_fingerprint, summary_route_fingerprint,
              source_coverage_hash, expected_leaf_count, prepared_leaf_count,
              lease_expires_at, created_at, updated_at
            ) VALUES (?, ?, ?, 'preparing', 2, 5, 2, 0, 20, 'fp', 'rf', 'cov', 1, 0, ?, ?, ?)
            """,
            (
                "stale-batch", engine.current_conversation_id, engine.current_session_id,
                time.time() - 1, time.time() - 100, time.time(),
            ),
        )
        conn.commit()
        anomalies = engine.async_compaction_doctor_anomalies()
        assert any("preparing" in anomaly for anomaly in anomalies), anomalies
    finally:
        engine.shutdown()


# -- 3.4 route fingerprint ----------------------------------------------------


def test_route_fingerprint_normalizes_provider_separator(tmp_path):
    engine = _engine(tmp_path)
    try:
        engine._config.summary_model = "openai:gpt-4o"
        colon_fp = engine._async_compaction_route_fingerprint()
        engine._config.summary_model = "openai/gpt-4o"
        slash_fp = engine._async_compaction_route_fingerprint()
        assert colon_fp == slash_fp
        engine._config.summary_model = "anthropic:gpt-4o"
        assert engine._async_compaction_route_fingerprint() != colon_fp
    finally:
        engine.shutdown()
