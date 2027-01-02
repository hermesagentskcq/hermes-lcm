"""U-AB-5: worker scheduler — bind/ingest triggers, drain, shutdown, retention.

Covers ABC-8, ABC-17, OI-AB-1, OI-AB-7.
"""

from __future__ import annotations

import contextvars
import time

import pytest

from hermes_lcm.async_compaction import _AsyncCompactionScheduler
from hermes_lcm.config import LCMConfig
from hermes_lcm.db_bootstrap import ensure_async_compaction_tables
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, worker_enabled, name="sched"):
    config = LCMConfig(
        database_path=str(tmp_path / f"{name}.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
        context_threshold=0.10,
    )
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
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )


def test_worker_disabled_ingest_schedules_nothing(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, worker_enabled=False)
    try:
        engine.ingest(_messages())
        assert engine.drain_async_compaction(timeout=2) is True
        assert engine.get_async_compaction_status()["prepared_batches"] == 0
    finally:
        engine.shutdown()


def test_worker_enabled_ingest_prepares_off_path(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, worker_enabled=True)
    try:
        engine.ingest(_messages())
        assert engine.drain_async_compaction(timeout=10) is True
        assert engine.get_async_compaction_status()["prepared_batches"] == 1
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


def test_worker_deduplicates_rapid_triggers(tmp_path, healthy_summarizer):
    engine = _engine(tmp_path, worker_enabled=True)
    try:
        messages = _messages()
        engine.ingest(messages)
        engine.ingest(messages)
        engine.ingest(messages)
        assert engine.drain_async_compaction(timeout=10) is True
        status = engine.get_async_compaction_status()
        assert status["prepared_batches"] == 1
        assert status["pending_batches"] + status["preparing_batches"] == 0
    finally:
        engine.shutdown()


def test_retention_prunes_old_terminal_batches_only(tmp_path):
    engine = _engine(tmp_path, worker_enabled=False)
    try:
        conn = engine._store.connection
        ensure_async_compaction_tables(conn)
        now = time.time()
        for idx in range(55):
            conn.execute(
                """
                INSERT INTO compaction_batches (
                  batch_id, conversation_id, session_id, state,
                  frontier_start_store_id, frontier_end_store_id,
                  fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
                  policy_fingerprint, summary_route_fingerprint,
                  source_coverage_hash, expected_leaf_count,
                  created_at, updated_at
                ) VALUES (?, 'sched-conversation', 'sched-session', 'superseded',
                          1, 10, 2, 0, 20, 'p', 'r', 'c', 1, ?, ?)
                """,
                (f"old-{idx}", now - 100_000 + idx, now - 100_000 + idx),
            )
        # 55 recent superseded batches: the newest-50 cap keeps 50.
        for idx in range(55):
            conn.execute(
                """
                INSERT INTO compaction_batches (
                  batch_id, conversation_id, session_id, state,
                  frontier_start_store_id, frontier_end_store_id,
                  fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
                  policy_fingerprint, summary_route_fingerprint,
                  source_coverage_hash, expected_leaf_count, created_at, updated_at
                ) VALUES (?, 'sched-conversation', 'sched-session', 'superseded',
                          1, 10, 2, 0, 20, 'p', 'r', 'c', 1, ?, ?)
                """,
                (f"recent-{idx}", now - 55 + idx, now - 55 + idx),
            )
        # Old failed batch: pruned by age. Recent pending batch: never pruned.
        conn.execute(
            """
            INSERT INTO compaction_batches (
              batch_id, conversation_id, session_id, state,
              frontier_start_store_id, frontier_end_store_id,
              fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
              policy_fingerprint, summary_route_fingerprint,
              source_coverage_hash, expected_leaf_count, created_at, updated_at
            ) VALUES ('old-failed', 'sched-conversation', 'sched-session', 'failed',
                      1, 10, 2, 0, 20, 'p', 'r', 'c', 1, ?, ?)
            """,
            (now - 100_000, now - 100_000),
        )
        conn.execute(
            """
            INSERT INTO compaction_batches (
              batch_id, conversation_id, session_id, state,
              frontier_start_store_id, frontier_end_store_id,
              fresh_tail_count, fresh_tail_max_tokens, leaf_chunk_tokens,
              policy_fingerprint, summary_route_fingerprint,
              source_coverage_hash, expected_leaf_count, created_at, updated_at
            ) VALUES ('fresh-pending', 'sched-conversation', 'sched-session', 'pending',
                      1, 10, 2, 0, 20, 'p', 'r', 'c', 1, ?, ?)
            """,
            (now - 100_000, now - 100_000),
        )
        conn.commit()

        engine._prune_async_compaction_retention()

        remaining = {
            row[0]
            for row in conn.execute(
                "SELECT batch_id FROM compaction_batches WHERE conversation_id = 'sched-conversation'"
            ).fetchall()
        }
        assert "old-failed" not in remaining
        assert "fresh-pending" in remaining
        assert len(remaining) == 51  # newest 50 recent terminal + pending
        assert "recent-0" not in remaining
        assert "recent-54" in remaining
    finally:
        engine.shutdown()


def test_scheduler_propagates_caller_context_to_worker():
    """Profile secret scope is a contextvar; bare worker threads start with
    an empty context, so jobs must run under the context captured at
    schedule() time (regression: UnscopedSecretError in background prep)."""
    scope = contextvars.ContextVar("test_secret_scope", default=None)
    scheduler = _AsyncCompactionScheduler()
    seen = []

    def job():
        seen.append(scope.get())

    token = scope.set("coder-profile-scope")
    try:
        assert scheduler.schedule(("db", "conv"), job, owner="engine-1") is True
    finally:
        scope.reset(token)

    deadline = time.monotonic() + 5
    while not seen and time.monotonic() < deadline:
        time.sleep(0.02)
    assert seen == ["coder-profile-scope"]


def test_schedule_delayed_fires_under_caller_context():
    """A retry armed while idle must fire after its delay under the
    context captured at arm time (not the timer thread's empty one)."""
    scope = contextvars.ContextVar("test_delayed_scope", default=None)
    scheduler = _AsyncCompactionScheduler()
    seen = []

    def job():
        seen.append(scope.get())

    token = scope.set("armed-scope")
    try:
        assert scheduler.schedule_delayed(("db", "conv"), job, 0.1, owner="engine-1") is True
    finally:
        scope.reset(token)

    deadline = time.monotonic() + 5
    while not seen and time.monotonic() < deadline:
        time.sleep(0.02)
    assert seen == ["armed-scope"]


def test_schedule_delayed_rearm_replaces_timer():
    """Re-arming a key cancels the earlier timer; only the latest fires."""
    scheduler = _AsyncCompactionScheduler()
    fired = []
    scheduler.schedule_delayed(("db", "conv"), lambda: fired.append("first"), 0.2)
    scheduler.schedule_delayed(("db", "conv"), lambda: fired.append("second"), 0.2)
    deadline = time.monotonic() + 3
    while len(fired) < 1 and time.monotonic() < deadline:
        time.sleep(0.02)
    time.sleep(0.3)  # allow any duplicate fire to land
    assert fired == ["second"]


def test_cancel_owner_cancels_delayed_retry():
    """Session shutdown must drop armed retry timers, not just queued jobs."""
    scheduler = _AsyncCompactionScheduler()
    fired = []
    scheduler.schedule_delayed(("db", "conv"), lambda: fired.append(True), 0.1, owner="engine-1")
    scheduler.cancel_owner("engine-1")
    time.sleep(0.4)
    assert fired == []


def test_debug_flag_surfaces_scheduler_decisions(caplog):
    """With LCM_ASYNC_BACKGROUND_COMPACTION_DEBUG_LOGGING on, schedule and
    retry-timer decisions appear in the log; the flag alone (no host
    DEBUG level) must be enough."""
    import logging

    from hermes_lcm import async_compaction as ac

    ac._set_debug_logging(True)
    try:
        assert any(
            getattr(h, "_hermes_lcm_async_debug", False) for h in ac.logger.handlers
        ), "debug flag must attach a dedicated DEBUG handler (root handler is INFO)"
        scheduler = _AsyncCompactionScheduler()
        done = []
        caplog.clear()
        scheduler.schedule_delayed(("db", "conv"), lambda: done.append(True), 0.1)
        deadline = time.monotonic() + 5
        while not done and time.monotonic() < deadline:
            time.sleep(0.02)
        assert done == [True]
        messages = [r.getMessage() for r in caplog.records]
        assert any("retry timer armed" in m for m in messages), messages
        assert any("retry timer fired" in m for m in messages), messages
        assert any("enqueued key" in m for m in messages), messages
    finally:
        ac._set_debug_logging(False)


def test_config_parses_debug_logging_flag(monkeypatch, tmp_path):
    monkeypatch.setenv("LCM_ASYNC_BACKGROUND_COMPACTION_DEBUG_LOGGING", "true")
    cfg = LCMConfig.from_env()
    assert cfg.async_background_compaction_debug_logging is True
    monkeypatch.setenv("LCM_ASYNC_BACKGROUND_COMPACTION_DEBUG_LOGGING", "false")
    assert LCMConfig.from_env().async_background_compaction_debug_logging is False


def test_serialize_messages_tolerates_null_tool_calls(tmp_path):
    """Stored rows deserialize with tool_calls=None (NULL column); the
    summarizer's serializer must not iterate None (live regression:
    every async prep chunk failed with 'NoneType' object is not iterable)."""
    engine = _engine(tmp_path, worker_enabled=False)
    try:
        out = engine._serialize_messages([
            {"role": "user", "content": "hello", "tool_calls": None},
            {"role": "assistant", "content": "hi back", "tool_calls": None},
        ])
        assert "[USER]: hello" in out and "[ASSISTANT]: hi back" in out
    finally:
        engine.shutdown()
