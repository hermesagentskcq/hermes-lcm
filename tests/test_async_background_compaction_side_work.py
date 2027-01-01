"""U-AB-7: side-work migration — extraction/assertions scheduled per chunk.

Covers spec section 3.9. Side work is best-effort: it runs without
promotion, and its failure never blocks preparation.
"""

from __future__ import annotations

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="sidework", **overrides):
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


def test_preparer_schedules_extraction_and_assertions_per_chunk(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )
    engine = _engine(
        tmp_path, extraction_enabled=True, assertion_extraction_enabled=True
    )
    calls = {"extraction": 0, "assertions": 0}
    monkeypatch.setattr(
        engine, "_run_pre_compaction_extraction",
        lambda messages, **kwargs: calls.__setitem__("extraction", calls["extraction"] + 1),
    )
    monkeypatch.setattr(
        engine, "_schedule_pre_compaction_assertions",
        lambda messages: calls.__setitem__("assertions", calls["assertions"] + 1) or True,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        assert calls["extraction"] == batch.expected_leaf_count
        assert calls["assertions"] == batch.expected_leaf_count
    finally:
        engine.shutdown()


def test_side_work_failure_never_blocks_preparation(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )
    engine = _engine(
        tmp_path, extraction_enabled=True, assertion_extraction_enabled=True
    )

    def boom(*args, **kwargs):
        raise RuntimeError("side work exploded")

    monkeypatch.setattr(engine, "_run_pre_compaction_extraction", boom)
    monkeypatch.setattr(engine, "_schedule_pre_compaction_assertions", boom)
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        assert batch.prepared_leaf_count == batch.expected_leaf_count
    finally:
        engine.shutdown()


def test_side_work_not_scheduled_when_disabled(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )
    engine = _engine(tmp_path)
    calls = {"extraction": 0, "assertions": 0}
    monkeypatch.setattr(
        engine, "_run_pre_compaction_extraction",
        lambda messages, **kwargs: calls.__setitem__("extraction", calls["extraction"] + 1),
    )
    monkeypatch.setattr(
        engine, "_schedule_pre_compaction_assertions",
        lambda messages: calls.__setitem__("assertions", calls["assertions"] + 1) or True,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        assert calls == {"extraction": 0, "assertions": 0}
    finally:
        engine.shutdown()
