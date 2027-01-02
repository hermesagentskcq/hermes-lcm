"""Tests for the Appendix E S-series (post-review improvements).

S-0 (leaf-hash promotion / foreground block) is covered by the tests
landed in a44d41a. This file covers S-1 (coverage-hash dedup),
S-3 (bind recovery of owner-dead leases), and S-4 (frontier-ordered
claiming). S-2's foreground behaviour is covered in
test_async_background_compaction_design.py.
"""

from __future__ import annotations

import json
import time

import pytest

from hermes_lcm.async_compaction import AsyncCompactionMixin
from hermes_lcm.config import LCMConfig
from hermes_lcm.engine import LCMEngine


@pytest.fixture(autouse=True)
def _healthy_summarizer(monkeypatch):
    monkeypatch.setattr(
        "hermes_lcm.engine.summarize_with_escalation",
        lambda **kwargs: ("prepared summary", 0),
    )


def _engine(tmp_path, *, session_id="supp-session", conversation_id="supp-conversation"):
    config = LCMConfig(
        database_path=str(tmp_path / f"{session_id}.db"),
        fresh_tail_count=2,
        leaf_chunk_tokens=20,
        context_threshold=0.10,
    )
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


def _leaf_row(source_ids, hashes):
    return {
        "source_ids": json.dumps(source_ids),
        "source_identity_hashes": json.dumps(hashes),
    }


# -- S-1 --------------------------------------------------------------------


def test_stored_leaf_coverage_hash_dedupes_duplicate_store_ids():
    """S-1: duplicate store ids with the same digest hash as the deduped input."""
    hash_fn = AsyncCompactionMixin._async_compaction_stored_leaf_coverage_hash
    deduped = hash_fn([_leaf_row([1, 2], ["h1", "h2"])])
    duplicated = hash_fn(
        [_leaf_row([1, 2], ["h1", "h2"]), _leaf_row([2, 1], ["h2", "h1"])]
    )
    assert deduped is not None
    assert duplicated == deduped


def test_stored_leaf_coverage_hash_rejects_conflicting_duplicate():
    """S-1: the same store id with two different digests is malformed, not deduped."""
    hash_fn = AsyncCompactionMixin._async_compaction_stored_leaf_coverage_hash
    assert hash_fn([_leaf_row([1], ["h1"]), _leaf_row([1], ["different"])]) is None


def test_stored_leaf_coverage_hash_malformed_rows_return_none():
    hash_fn = AsyncCompactionMixin._async_compaction_stored_leaf_coverage_hash
    assert hash_fn([]) is None
    assert hash_fn([{"source_ids": "not-json", "source_identity_hashes": "[]"}]) is None
    assert hash_fn([_leaf_row([1, 2], ["h1"])]) is None  # length mismatch


# -- S-3 --------------------------------------------------------------------


def test_bind_recovery_reclaims_unexpired_preparing_lease(tmp_path):
    """S-3: a fresh process reclaims a preparing lease even before it expires.

    The owner process is gone (simulated by shutting the engine down
    with a live lease); bind recovery must return the batch to
    pending instead of idling it until lease_expires_at.
    """
    db_path = tmp_path / "supp-restart.db"
    config = LCMConfig(
        database_path=str(db_path), fresh_tail_count=2, leaf_chunk_tokens=20
    )
    config.async_background_compaction_enabled = True
    config.async_background_compaction_worker_enabled = False

    engine = LCMEngine(config=config)
    engine.on_session_start("supp-restart", conversation_id="supp-restart-conv", context_length=1_000)
    messages = _messages()
    try:
        engine.ingest(messages)
        batch = engine.prepare_background_compaction_once(messages)
        assert batch.state == "ready"
        prepared = batch.prepared_leaf_count
        engine._store._conn.execute(
            "UPDATE compaction_batches SET state = 'preparing', lease_expires_at = ? "
            "WHERE batch_id = ?",
            (time.time() + 900, batch.batch_id),
        )
        engine._store._conn.commit()
    finally:
        engine.shutdown()

    restarted = LCMEngine(config=config)
    try:
        restarted.on_session_start(
            "supp-restart", conversation_id="supp-restart-conv", context_length=1_000
        )
        status = restarted.get_async_compaction_status()
        assert status["preparing_batches"] == 0
        assert status["pending_batches"] >= 1
        row = restarted._store._conn.execute(
            "SELECT state, prepared_leaf_count FROM compaction_batches WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()
        assert row[0] == "pending"
        assert row[1] == prepared  # persisted leaves preserved for resume
    finally:
        restarted.shutdown()


# -- S-4 --------------------------------------------------------------------


def test_claim_does_not_skip_leased_but_idle_earliest_batch(tmp_path):
    """S-4: a later batch must not be claimed while the earliest is leased-but-idle.

    Seeds a later pending batch (with an *earlier* created_at, to also
    prove frontier order beats creation order), then checks that
    prepare_once waits while the earliest batch holds a live lease
    and resumes the earliest batch once the lease lapses.
    """
    engine = _engine(tmp_path)
    try:
        messages = _messages()
        engine.ingest(messages)
        first = engine.prepare_background_compaction_once(messages)
        assert first.state == "ready"

        # Clone the batch as a later pending batch created earlier.
        conn = engine._store._conn
        columns = [d[0] for d in conn.execute(
            "SELECT * FROM compaction_batches LIMIT 0"
        ).description]
        row = conn.execute(
            "SELECT * FROM compaction_batches WHERE batch_id = ?", (first.batch_id,)
        ).fetchone()
        row_by_col = dict(zip(columns, row))
        values = {
            "batch_id": "later-batch",
            "frontier_start_store_id": int(first.frontier_end_store_id) + 1,
            "frontier_end_store_id": int(first.frontier_end_store_id) + 10,
            "state": "pending",
            "created_at": float(row_by_col["created_at"]) - 100.0,
            "lease_expires_at": None,
            "next_retry_at": None,
        }
        insert_values = {
            col: values.get(col, row_by_col[col]) for col in columns
        }
        conn.execute(
            f"INSERT INTO compaction_batches ({', '.join(columns)}) "
            f"VALUES ({', '.join('?' * len(columns))})",
            [insert_values[col] for col in columns],
        )
        # Earliest batch: leased-but-idle.
        conn.execute(
            "UPDATE compaction_batches SET state = 'preparing', lease_expires_at = ? "
            "WHERE batch_id = ?",
            (time.time() + 900, first.batch_id),
        )
        conn.commit()

        assert engine.prepare_background_compaction_once(messages) is None

        # Lease lapses: the earliest batch is reclaimed and resumed,
        # not the later one (frontier order beats its older created_at).
        conn.execute(
            "UPDATE compaction_batches SET lease_expires_at = ? WHERE batch_id = ?",
            (time.time() - 1, first.batch_id),
        )
        conn.commit()
        resumed = engine.prepare_background_compaction_once(messages)
        assert resumed is not None
        assert resumed.batch_id == first.batch_id
        assert resumed.state == "ready"
    finally:
        engine.shutdown()


def test_bind_recovery_keeps_a_pass_owned_preparing_batch(tmp_path):
    """S-3 must not demote a batch whose prepare pass is still running."""
    engine = _engine(tmp_path, session_id="pass-owned", conversation_id="pass-owned")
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
        engine._async_compaction_mark_pass(batch.batch_id)
        engine._recover_async_compaction_on_bind()
        state = engine._store._conn.execute(
            "SELECT state FROM compaction_batches WHERE batch_id = ?",
            (batch.batch_id,),
        ).fetchone()[0]
        assert state == "preparing"
    finally:
        engine._async_compaction_unmark_pass(batch.batch_id)
        engine.shutdown()
