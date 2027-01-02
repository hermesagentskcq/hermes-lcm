"""Acceptance tests for opt-in async/background compaction.

Originally written as strict-xfail design-spike tests; implemented by
U-AB-1..U-AB-6 (see docs/ASYNC_BACKGROUND_COMPACTION_SPEC.md section 6).
"""

from __future__ import annotations

import json
import time

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


@pytest.fixture(autouse=True)
def _healthy_summarizer(monkeypatch):
    """Deterministic success for promotion-path tests.

    Tests that exercise failure/backoff install their own
    ``summarize_with_escalation`` patch, which overrides this one.
    Without it, the real escalation path opens the shared circuit
    breaker after two provider failures and prep correctly pauses
    (ABC-14) instead of completing via L3 fallback.
    """
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )

def _engine(tmp_path, *, session_id="async-session", conversation_id="async-conversation"):
    config = LCMConfig(
        database_path=str(tmp_path / f"{session_id}.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
        context_threshold=0.10,
    )
    # Future config fields. They are dynamic here so these RED tests can be
    # written before the dataclass grows the real fields.
    config.async_background_compaction_enabled = True
    config.async_background_compaction_worker_enabled = False
    engine = LCMEngine(config=config)
    engine.on_session_start(
        session_id,
        conversation_id=conversation_id,
        platform="test",
        context_length=1_000,
    )
    return engine


def _messages(count=10, *, prefix="message"):
    messages = [{"role": "system", "content": "system prompt"}]
    for idx in range(count):
        role = "user" if idx % 2 == 0 else "assistant"
        messages.append(
            {
                "role": role,
                "content": f"{prefix} {idx} " + ("x " * 12),
            }
        )
    return messages


def test_default_disabled_async_compaction_is_inert(tmp_path):
    """Given default config, background prep is disabled and reports zero async debt."""
    config = LCMConfig(
        database_path=str(tmp_path / "disabled.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
        context_threshold=0.10,
    )
    engine = LCMEngine(config=config)
    engine.on_session_start(
        "disabled-session",
        conversation_id="disabled-conversation",
        platform="test",
        context_length=1_000,
    )
    try:
        messages = _messages()
        engine.ingest(messages)

        result = engine.prepare_background_compaction_once(messages)

        assert result is None or result.state == "disabled"
        status = json.loads(engine.handle_tool_call("lcm_status", {}))
        assert status["async_compaction"]["enabled"] is False
        assert status["async_compaction"]["pending_batches"] == 0
        assert status["async_compaction"]["prepared_batches"] == 0
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


def test_pending_summaries_are_invisible_until_atomic_promotion(tmp_path):
    """Given prepared pending leaves, active context/readers ignore them until promotion."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)

        batch = engine.prepare_background_compaction_once(messages)

        assert batch.state == "ready"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
        status = json.loads(engine.handle_tool_call("lcm_status", {}))
        assert status["async_compaction"]["prepared_batches"] == 1
        assert status["dag"]["total_nodes"] == 0
        grep = json.loads(engine.handle_tool_call("lcm_grep", {"query": "message"}))
        assert all(result.get("kind") != "pending_summary" for result in grep.get("results", []))
    finally:
        engine.shutdown()


def test_atomic_promotion_rejects_stale_source_identity(tmp_path):
    """Given source rows changed after prep, promotion rejects without canonical mutation."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        first_source_id = batch.source_ids[0]
        engine._store._conn.execute(
            "UPDATE messages SET content = content || ' reconciled late' WHERE store_id = ?",
            (first_source_id,),
        )
        engine._store._conn.commit()

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is False
        assert result.reason == "source_identity_mismatch"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
        assert engine.get_async_compaction_status()["rejected_batches"] == 1
    finally:
        engine.shutdown()


def test_atomic_promotion_rejects_live_config_change(tmp_path):
    """Given live config changes after prep, live policy wins over stale persisted metadata."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        engine._config.fresh_tail_count = 6

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is False
        assert result.reason == "policy_fingerprint_mismatch"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


def test_atomic_promotion_rejects_summary_route_change(tmp_path):
    """Given summary model changes after prep, promotion rejects stale route output."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        engine._config.summary_model = "different-summary-model"

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is False
        assert result.reason == "summary_route_fingerprint_mismatch"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


def test_atomic_promotion_rejects_live_threshold_policy_change(tmp_path):
    """Given threshold changes after prep, live config beats persisted batch policy."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        engine._config.context_threshold = 0.75

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is False
        assert result.reason == "policy_fingerprint_mismatch"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
    finally:
        engine.shutdown()


def test_foreground_compaction_race_supersedes_pending_batch(tmp_path, monkeypatch):
    """Given a ready batch, compress() promotes it before synchronous work.

    The race resolves inside compress(): promotion publishes first and the
    synchronous pass continues on the remaining backlog. A later explicit
    re-promotion of the same batch is refused as canonical overlap.
    """
    engine = _engine(tmp_path)
    try:
        monkeypatch.setattr(
            "hermes_lcm.engine.summarize_with_escalation",
            lambda **kwargs: ("foreground summary", 0),
        )
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)

        compacted = engine.compress(messages, current_tokens=engine.threshold_tokens + 1)
        result = engine.promote_prepared_compaction(batch.batch_id, compacted)

        assert engine._dag.get_session_node_count(engine.current_session_id) >= 1
        assert result.promoted is False
        assert result.reason == "canonical_source_overlap"
        async_status = engine.get_async_compaction_status()
        assert async_status["promoted_batches"] == 1
    finally:
        engine.shutdown()


def test_summary_failure_backoff_does_not_wedge_foreground_compaction(tmp_path, monkeypatch):
    """Given background summary failure, backoff is visible but foreground can still compact."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)

        # §3.5(5): one failure returns the batch to pending with backoff;
        # three consecutive failures mark it failed. Drive three attempts
        # with the backoff zeroed so each is claimable immediately.
        engine._config.async_background_compaction_retry_backoff_seconds = 0
        monkeypatch.setattr(
            "hermes_lcm.engine.summarize_with_escalation",
            lambda **kwargs: (_ for _ in ()).throw(RuntimeError("summary spend backoff open")),
        )
        batch = None
        for _ in range(3):
            batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "failed"
        assert engine.get_async_compaction_status()["failed_batches"] == 1

        monkeypatch.setattr(
            "hermes_lcm.engine.summarize_with_escalation",
            lambda **kwargs: ("foreground recovery summary", 0),
        )
        compacted = engine.compress(messages, current_tokens=engine.threshold_tokens + 1)

        assert compacted != messages
        assert engine._last_compression_status == "compacted"
    finally:
        engine.shutdown()


def test_restart_recovers_or_discards_pending_batches_safely(tmp_path, monkeypatch):
    """Given pending/preparing rows at shutdown, restart never treats them as canonical."""
    db_path = tmp_path / "restart.db"
    config = LCMConfig(database_path=str(db_path), fresh_tail_count=2, leaf_chunk_tokens=20)
    config.async_background_compaction_enabled = True

    engine = LCMEngine(config=config)
    engine.on_session_start("restart-session", conversation_id="restart-conversation", context_length=1_000)
    messages = _messages()
    try:
        engine.ingest(messages)
        # Force one failing prep pass so a real pending batch exists
        # without any test hook.
        monkeypatch.setattr(
            "hermes_lcm.engine.summarize_with_escalation",
            lambda **kwargs: (_ for _ in ()).throw(RuntimeError("boom")),
        )
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "pending"
    finally:
        engine.shutdown()

    restarted = LCMEngine(config=config)
    try:
        restarted.on_session_start("restart-session", conversation_id="restart-conversation", context_length=1_000)
        status = restarted.get_async_compaction_status()

        assert restarted._dag.get_session_node_count(restarted.current_session_id) == 0
        assert status["preparing_batches"] == 0
        assert status["pending_batches"] + status["rejected_batches"] + status["failed_batches"] >= 1
    finally:
        restarted.shutdown()


def test_successful_atomic_promotion_is_all_or_nothing(tmp_path):
    """Given a valid ready batch, node insert/frontier advance/batch state commit together."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        old_frontier = engine.get_status()["lifecycle"]["current_frontier_store_id"]

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is True
        assert result.promoted_leaf_count == batch.expected_leaf_count
        # Leaves plus any sealed depth-1 parents, all in one transaction.
        assert engine._dag.get_session_node_count(engine.current_session_id) == result.promoted_node_count
        assert result.promoted_node_count >= batch.expected_leaf_count
        lifecycle = engine.get_status()["lifecycle"]
        assert lifecycle["current_frontier_store_id"] > old_frontier
        assert lifecycle["current_frontier_store_id"] == batch.frontier_end_store_id
        assert engine.get_async_compaction_status()["promoted_batches"] == 1
    finally:
        engine.shutdown()


def test_atomic_promotion_rolls_back_partial_publish_failure(tmp_path, monkeypatch):
    """Given a mid-promotion failure, no canonical node/frontier/batch half-state remains."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        old_frontier = engine.get_status()["lifecycle"]["current_frontier_store_id"]
        # Inject a mid-publish failure by making count_tokens raise on the
        # second canonical insert, after the first node is inserted.
        real_count_tokens = __import__("hermes_lcm.async_compaction", fromlist=["count_tokens"]).count_tokens
        calls = {"n": 0}

        def flaky_count_tokens(text, *args, **kwargs):
            calls["n"] += 1
            if calls["n"] > 1:
                raise RuntimeError("injected async promotion failure")
            return real_count_tokens(text, *args, **kwargs)

        monkeypatch.setattr("hermes_lcm.async_compaction.count_tokens", flaky_count_tokens)
        with pytest.raises(RuntimeError, match="injected async promotion failure"):
            engine.promote_prepared_compaction(batch.batch_id, messages)

        lifecycle = engine.get_status()["lifecycle"]
        assert lifecycle["current_frontier_store_id"] == old_frontier
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
        async_status = engine.get_async_compaction_status()
        assert async_status["promoted_batches"] == 0
        assert async_status["prepared_batches"] == 1
    finally:
        engine.shutdown()


def test_status_and_doctor_report_async_compaction_counts(tmp_path):
    """Given mixed async states, status and doctor expose pending/prepared/promoted/rejected counts."""
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        ready = engine.prepare_background_compaction_once(messages)
        engine.reject_prepared_compaction(ready.batch_id, reason="policy_fingerprint_mismatch")
        engine.prepare_background_compaction_once(messages)

        status = json.loads(engine.handle_tool_call("lcm_status", {}))
        doctor = json.loads(engine.handle_tool_call("lcm_doctor", {}))

        assert status["async_compaction"]["prepared_batches"] == 1
        assert status["async_compaction"]["rejected_batches"] == 1
        async_checks = [check for check in doctor["checks"] if check["check"].startswith("async_compaction")]
        assert async_checks
        assert any("prepared_batches" in check["detail"] for check in async_checks)
    finally:
        engine.shutdown()


def test_promotion_ignores_stale_insert_time_coverage_hash(tmp_path):
    """A ready batch promotes when leaf hashes match, even if the insert-time column does not.

    source_coverage_hash is taken when the batch is inserted. Leaf identity
    hashes are taken later, when each chunk is summarized. An in-place source
    edit between those two points must not discard a summary that still
    matches the live row.
    """
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"

        engine._store._conn.execute(
            "UPDATE compaction_batches SET source_coverage_hash = ? WHERE batch_id = ?",
            ("stale-insert-time-hash", batch.batch_id),
        )
        engine._store._conn.commit()

        result = engine.promote_prepared_compaction(batch.batch_id, messages)

        assert result.promoted is True
        assert engine._dag.get_session_node_count(engine.current_session_id) >= 1
    finally:
        engine.shutdown()


def test_foreground_compression_does_not_summarize_while_worker_is_preparing(tmp_path, monkeypatch):
    """A prep pass inside a summarizer call owns the route; compress() must not call it too.

    S-2: blocking keys on the in-flight marker, not on the lease. The
    batch is marked preparing with a live lease AND marked in-flight,
    mirroring a worker actually inside a summarizer call.
    """
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        engine._store._conn.execute(
            "UPDATE compaction_batches SET state = 'preparing', lease_expires_at = ? "
            "WHERE batch_id = ?",
            (time.time() + 900, batch.batch_id),
        )
        engine._store._conn.commit()
        engine._async_compaction_mark_inflight(batch.batch_id)

        calls = {"n": 0}

        def _summarize(**kwargs):
            calls["n"] += 1
            return ("foreground summary", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", _summarize)
        compacted = engine.compress(messages, current_tokens=engine.threshold_tokens + 1)

        assert calls["n"] == 0
        assert compacted == messages or engine._last_compression_status == "noop"
        assert engine._last_compression_noop_reason == "async compaction worker is summarizing"
        assert engine._dag.get_session_node_count(engine.current_session_id) == 0
        assert engine.get_async_compaction_status()["foreground_blocks_total"] >= 1
    finally:
        engine._async_compaction_unmark_inflight(batch.batch_id)
        engine.shutdown()


def test_foreground_compression_proceeds_when_prep_is_leased_but_idle(tmp_path, monkeypatch):
    """S-2: a live lease alone (leased-but-idle between chunks) must not block.

    The batch is preparing with an unexpired lease but no in-flight
    marker, so compress() may summarize; the noop reason must not be
    the async-worker block.
    """
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        engine._store._conn.execute(
            "UPDATE compaction_batches SET state = 'preparing', lease_expires_at = ? "
            "WHERE batch_id = ?",
            (time.time() + 900, batch.batch_id),
        )
        engine._store._conn.commit()

        assert engine._async_compaction_foreground_summary_blocked() is False
        engine.compress(messages, current_tokens=engine.threshold_tokens + 1)
        assert engine._last_compression_noop_reason != "async compaction worker is summarizing"
    finally:
        engine.shutdown()


def test_foreground_compression_blocked_by_another_sessions_inflight(tmp_path, monkeypatch):
    """The summarizer is process-wide. Another session must not start a leaf call."""
    first = _engine(tmp_path, session_id="inflight-a", conversation_id="inflight-a")
    second = _engine(tmp_path, session_id="inflight-b", conversation_id="inflight-b")
    try:
        messages = _messages()
        second.ingest(messages)
        first._async_compaction_mark_inflight("other-session-batch")
        calls = {"n": 0}

        def _summarize(**_kwargs):
            calls["n"] += 1
            return ("foreground summary", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", _summarize)
        second.compress(messages, current_tokens=second.threshold_tokens + 1)
        assert calls["n"] == 0
        assert second._last_compression_noop_reason == "async compaction worker is summarizing"
    finally:
        first._async_compaction_unmark_inflight("other-session-batch")
        first.shutdown()
        second.shutdown()


def test_foreground_blocked_for_whole_prepare_pass(tmp_path, monkeypatch):
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        engine._async_compaction_mark_pass("live-pass")
        calls = {"n": 0}

        def _summarize(**_kwargs):
            calls["n"] += 1
            return ("foreground summary", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", _summarize)
        assert engine._async_compaction_foreground_summary_blocked() is True
        engine.compress(messages, current_tokens=engine.threshold_tokens + 1)
        assert calls["n"] == 0
        assert engine._last_compression_noop_reason == "async compaction worker is summarizing"
    finally:
        engine._async_compaction_unmark_pass("live-pass")
        engine.shutdown()


def test_overlap_rejection_skips_synchronous_summary(tmp_path, monkeypatch):
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        conn = engine._store.connection
        conn.execute(
            "INSERT INTO summary_nodes (session_id, depth, summary, token_count, "
            "source_token_count, source_ids, source_type, created_at, earliest_at, "
            "latest_at, expand_hint) VALUES (?, 0, 'already published', 3, 20, ?, "
            "'messages', ?, NULL, NULL, '')",
            (engine.current_session_id, json.dumps([batch.source_ids[0]]), time.time()),
        )
        conn.commit()
        calls = {"n": 0}

        def _summarize(**_kwargs):
            calls["n"] += 1
            return ("should not run", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", _summarize)
        engine.compress(messages, current_tokens=engine.threshold_tokens + 1)
        assert calls["n"] == 0
        assert (
            engine._last_compression_noop_reason
            == "async compaction promotion declined synchronous summary"
        )
    finally:
        engine.shutdown()


def test_retry_timer_rearms_when_queue_is_full():
    import contextvars

    from hermes_lcm.async_compaction import _AsyncCompactionScheduler

    sched = _AsyncCompactionScheduler(max_pending_jobs=1)
    key = ("conversation", "session")
    job = lambda: None
    timer_holder = {}

    class _Timer:
        def cancel(self):
            timer_holder["cancelled"] = True

    sched._delayed[key] = (_Timer(), job, contextvars.Context(), None)
    sched._enqueue_locked = lambda *args, **kwargs: False
    try:
        sched._fire_delayed(key)
        assert key in sched._delayed
        assert sched._delayed[key][0] is not _Timer
    finally:
        entry = sched._delayed.pop(key, None)
        if entry is not None:
            entry[0].cancel()
