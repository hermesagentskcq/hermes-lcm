"""Appendix F: chunk wall-clock budget, primary-route skip on rescue,
and stall surfacing.

F-1: the preparer bounds each chunk with a deadline derived from
``async_background_compaction_chunk_budget_seconds`` (defaulting to
``summary_timeout_ms``) so one slow chunk cannot occupy the single
worker through three full primary+fallback chains.
F-2: a rescue attempt after a retry-worthy failure does not re-enter
the primary route; escalation also skips L2 when the primary
route's circuit is open.
F-3: a chunk failure is surfaced on the batch row and the claim log
states the chunk budget.
"""

from __future__ import annotations

import logging
import time

import pytest

from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


def _engine(tmp_path, *, name="fseries", **config_overrides):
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
def capturing_summarizer(monkeypatch):
    calls = []

    def fake(**kwargs):
        calls.append(kwargs)
        return ("prepared summary", 0)

    monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", fake)
    return calls


def test_prepare_caps_summarizer_timeout_at_chunk_budget(tmp_path, capturing_summarizer):
    """F-1: an explicit chunk budget bounds the per-attempt timeout."""
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        summary_timeout_ms=600_000,
        async_background_compaction_chunk_budget_seconds=5,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        assert capturing_summarizer
        assert all(call["timeout"] <= 5.0 for call in capturing_summarizer)
        assert all(call["timeout"] > 0 for call in capturing_summarizer)
    finally:
        engine.shutdown()


def test_chunk_budget_defaults_to_summary_timeout(tmp_path, capturing_summarizer):
    """F-1: with no explicit budget, the chunk budget is summary_timeout_ms."""
    engine = _engine(tmp_path, incremental_max_depth=0, summary_timeout_ms=60_000)
    try:
        messages = _messages()
        engine.ingest(messages)
        engine.prepare_background_compaction_once(messages)
        assert capturing_summarizer
        assert all(call["timeout"] <= 60.0 for call in capturing_summarizer)
    finally:
        engine.shutdown()


def test_config_parses_chunk_budget_from_env(monkeypatch):
    monkeypatch.setenv(
        "LCM_ASYNC_BACKGROUND_COMPACTION_CHUNK_BUDGET_SECONDS", "42"
    )
    assert LCMConfig.from_env().async_background_compaction_chunk_budget_seconds == 42
    assert LCMConfig().async_background_compaction_chunk_budget_seconds == 0


def test_rescue_second_attempt_skips_primary_route(tmp_path, monkeypatch):
    """F-2: after a retry-worthy failure, the next rescue attempt skips
    the primary route instead of re-entering it."""
    engine = _engine(tmp_path, leaf_chunk_tokens=5)
    try:
        calls = []

        def flaky(**kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                raise TimeoutError("timed out")
            return ("rescued summary", 0)

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", flaky)
        chunk = _messages(10)
        result = engine._summarize_leaf_chunk_with_rescue(chunk)
        assert result[2] == "rescued summary"
        assert len(calls) == 2
        assert calls[0].get("skip_primary") in (None, False)
        assert calls[1].get("skip_primary") is True
        # The retry uses a strictly smaller chunk.
        assert len(calls[1]["text"]) < len(calls[0]["text"])
    finally:
        engine.shutdown()


def test_rescue_deadline_expired_does_not_retry(tmp_path, monkeypatch):
    """F-1/F-2: once the chunk deadline has passed, the rescue raises
    without re-entering the summarizer."""
    engine = _engine(tmp_path)
    try:
        calls = []

        def fake(**kwargs):
            calls.append(kwargs)
            raise TimeoutError("timed out")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", fake)
        with pytest.raises(TimeoutError):
            engine._summarize_leaf_chunk_with_rescue(
                _messages(4), deadline=time.monotonic() - 1.0
            )
        assert calls == []
    finally:
        engine.shutdown()


def test_escalation_skips_l2_when_primary_circuit_open(monkeypatch):
    """F-2: with the primary route's circuit open, escalation goes
    straight from L1 failure to deterministic L3 instead of re-trying
    the same route at L2."""
    import hermes_lcm.escalation as escalation

    breaker = escalation.SummaryCircuitBreaker(failure_threshold=1, cooldown_seconds=300)
    breaker.record_failure("tiiny-route")
    chain_calls = []

    def fake_chain(prompt, max_tokens, **kwargs):
        chain_calls.append(kwargs)
        return None

    monkeypatch.setattr(escalation, "_invoke_summary_llm_chain", fake_chain)
    summary, level = escalation.summarize_with_escalation(
        text="word " * 400,
        source_tokens=800,
        token_budget=100,
        depth=0,
        model="tiiny-route",
        circuit_breaker=breaker,
    )
    assert level == 3
    # At most one chain attempt (L1, skipped by the open circuit);
    # L2 must not re-enter the open primary route.
    assert len(chain_calls) <= 1
    assert summary


def test_prepare_failure_surfaces_last_error_and_backoff(tmp_path, monkeypatch):
    """F-3: a chunk failure records failure_count/last_error/next_retry_at
    on the batch row, visible to status consumers."""
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_retry_backoff_seconds=120,
    )
    try:
        messages = _messages()
        engine.ingest(messages)

        def failing(**kwargs):
            raise TimeoutError("chunk budget exhausted")

        monkeypatch.setattr("hermes_lcm.engine.summarize_with_escalation", failing)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "pending"
        row = engine._store.connection.execute(
            "SELECT failure_count, last_error, next_retry_at FROM compaction_batches WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()
        assert row[0] == 1
        assert row[1]
        assert row[2] is not None and row[2] > time.time()
        status = engine.get_async_compaction_status()
        assert status["pending_batches"] == 1
    finally:
        engine.shutdown()


def test_claim_log_states_chunk_budget(tmp_path, capturing_summarizer, caplog):
    """F-3: the preparing-batch debug log states the chunk budget."""
    engine = _engine(
        tmp_path,
        incremental_max_depth=0,
        async_background_compaction_chunk_budget_seconds=7,
        async_background_compaction_debug_logging=True,
    )
    try:
        messages = _messages()
        engine.ingest(messages)
        with caplog.at_level(logging.DEBUG, logger="hermes_lcm.async_compaction"):
            engine.prepare_background_compaction_once(messages)
        assert any(
            "chunk budget" in record.getMessage() and "7" in record.getMessage()
            for record in caplog.records
        )
    finally:
        engine.shutdown()


def test_summary_call_publishes_aux_host_deadline(monkeypatch):
    """A full-budget timeout must not fall through to the auxiliary client's main-model fallback."""
    import sys
    import types

    import hermes_lcm.escalation as escalation

    seen = {}

    class _Ctx:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    def fake_deadline(deadline):
        seen["deadline"] = deadline
        return _Ctx()

    def fake_call_llm(**kwargs):
        seen["timeout"] = kwargs.get("timeout")
        seen["now"] = time.monotonic()

        class _Msg:
            content = "ok"

        class _Choice:
            message = _Msg()

        class _Resp:
            choices = [_Choice()]

        return _Resp()

    aux = types.ModuleType("agent.auxiliary_client")
    aux.call_llm = fake_call_llm
    aux.aux_stream_deadline = fake_deadline
    agent = sys.modules.get("agent")
    if agent is None:
        agent = types.ModuleType("agent")
        monkeypatch.setitem(sys.modules, "agent", agent)
    monkeypatch.setitem(sys.modules, "agent.auxiliary_client", aux)
    agent.auxiliary_client = aux

    assert escalation._call_llm_for_summary("hello", 32, timeout=12.5) == "ok"
    assert seen["timeout"] == 12.5
    remaining = seen["deadline"] - seen["now"]
    assert 12.0 < remaining <= 12.5


def test_escalation_skips_l2_when_chunk_deadline_exhausted(monkeypatch):
    import hermes_lcm.escalation as escalation

    calls = []

    def fake_chain(*_args, **kwargs):
        calls.append(kwargs)
        return None

    monkeypatch.setattr(escalation, "_invoke_summary_llm_chain", fake_chain)
    summary, level = escalation.summarize_with_escalation(
        text="word " * 50,
        source_tokens=100,
        token_budget=20,
        deadline=time.monotonic() - 1,
    )
    assert level == 3
    assert summary
    assert len(calls) == 1


def test_summary_chain_does_not_start_next_model_after_deadline(monkeypatch):
    import hermes_lcm.escalation as escalation

    calls = []

    def fake_invoke(*_args, **kwargs):
        calls.append(kwargs.get("model"))
        return None

    monkeypatch.setattr(escalation, "_invoke_summary_llm", fake_invoke)
    assert escalation._invoke_summary_llm_chain(
        "prompt",
        10,
        model="primary",
        fallback_models=["fallback"],
        timeout=30,
        deadline=time.monotonic() - 1,
    ) is None
    assert calls == []
