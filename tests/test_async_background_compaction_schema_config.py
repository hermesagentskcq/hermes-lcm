"""U-AB-1: async/background compaction schema + config (ABC-1, ABC-2, ABC-18)."""

from __future__ import annotations

import sqlite3


from hermes_lcm.config import ENV_FIELD_SPECS, LCMConfig
from hermes_lcm.db_bootstrap import (
    SCHEMA_VERSION,
    ensure_async_compaction_tables,
    get_schema_version,
)
from hermes_lcm.engine import LCMEngine

ASYNC_FIELDS = {
    "async_background_compaction_enabled": ("LCM_ASYNC_BACKGROUND_COMPACTION_ENABLED", bool, False),
    "async_background_compaction_worker_enabled": ("LCM_ASYNC_BACKGROUND_COMPACTION_WORKER_ENABLED", bool, False),
    "async_background_compaction_max_batches": ("LCM_ASYNC_BACKGROUND_COMPACTION_MAX_BATCHES", int, 2),
    "async_background_compaction_max_concurrent": ("LCM_ASYNC_BACKGROUND_COMPACTION_MAX_CONCURRENT", int, 1),
    "async_background_compaction_retry_backoff_seconds": (
        "LCM_ASYNC_BACKGROUND_COMPACTION_RETRY_BACKOFF_SECONDS",
        int,
        300,
    ),
    "async_background_compaction_stale_preparing_timeout_seconds": (
        "LCM_ASYNC_BACKGROUND_COMPACTION_STALE_PREPARING_TIMEOUT_SECONDS",
        int,
        900,
    ),
    "async_background_compaction_max_leaves_per_batch": (
        "LCM_ASYNC_BACKGROUND_COMPACTION_MAX_LEAVES_PER_BATCH",
        int,
        8,
    ),
    "async_background_compaction_failure_budget_seconds": (
        "LCM_ASYNC_BACKGROUND_COMPACTION_FAILURE_BUDGET_SECONDS",
        int,
        1800,
    ),
}


def test_async_compaction_config_defaults():
    config = LCMConfig()
    for name, (_env_key, _py_type, default) in ASYNC_FIELDS.items():
        assert getattr(config, name) == default, name


def test_async_compaction_fields_are_in_env_field_specs():
    specs = {spec.name: spec for spec in ENV_FIELD_SPECS}
    for name, (env_key, py_type, _default) in ASYNC_FIELDS.items():
        assert name in specs, name
        assert specs[name].env_key == env_key, name
        assert specs[name].py_type is py_type, name


def test_async_compaction_env_parsing(monkeypatch):
    for name, (env_key, _py_type, _default) in ASYNC_FIELDS.items():
        monkeypatch.setenv(env_key, "true" if name.endswith("_enabled") else "7")
    config = LCMConfig.from_env()
    assert config.async_background_compaction_enabled is True
    assert config.async_background_compaction_worker_enabled is True
    assert config.async_background_compaction_max_batches == 7
    assert config.async_background_compaction_max_concurrent == 7
    assert config.async_background_compaction_retry_backoff_seconds == 7
    assert config.async_background_compaction_stale_preparing_timeout_seconds == 7
    assert config.async_background_compaction_max_leaves_per_batch == 7
    assert config.async_background_compaction_failure_budget_seconds == 7


def test_ensure_adds_failure_streak_column_on_existing_table():
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(
            """
            CREATE TABLE compaction_batches (
              batch_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, session_id TEXT NOT NULL,
              state TEXT NOT NULL, frontier_start_store_id INTEGER NOT NULL,
              frontier_end_store_id INTEGER NOT NULL, fresh_tail_count INTEGER NOT NULL,
              fresh_tail_max_tokens INTEGER NOT NULL, leaf_chunk_tokens INTEGER NOT NULL,
              policy_fingerprint TEXT NOT NULL, summary_route_fingerprint TEXT NOT NULL,
              source_coverage_hash TEXT NOT NULL, expected_leaf_count INTEGER NOT NULL,
              prepared_leaf_count INTEGER NOT NULL DEFAULT 0, failure_count INTEGER NOT NULL DEFAULT 0,
              focus_topic TEXT, focus_derivation TEXT, next_retry_at REAL, last_error TEXT,
              lease_expires_at REAL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
              promoted_at REAL, rejected_reason TEXT
            );
            """
        )
        ensure_async_compaction_tables(conn)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(compaction_batches)")}
        assert "failure_streak_started_at" in columns
    finally:
        conn.close()


def test_ensure_async_compaction_tables_creates_schema():
    conn = sqlite3.connect(":memory:")
    try:
        ensure_async_compaction_tables(conn)
        ensure_async_compaction_tables(conn)  # idempotent
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "compaction_batches" in tables
        assert "pending_summary_nodes" in tables
        batch_columns = {
            row[1] for row in conn.execute("PRAGMA table_info(compaction_batches)")
        }
        assert {
            "batch_id", "conversation_id", "session_id", "state",
            "frontier_start_store_id", "frontier_end_store_id",
            "fresh_tail_count", "fresh_tail_max_tokens", "leaf_chunk_tokens",
            "policy_fingerprint", "summary_route_fingerprint",
            "source_coverage_hash", "expected_leaf_count", "prepared_leaf_count",
            "failure_count", "failure_streak_started_at", "focus_topic", "focus_derivation",
            "next_retry_at", "last_error", "lease_expires_at",
            "created_at", "updated_at", "promoted_at", "rejected_reason",
        } <= batch_columns
        pending_columns = {
            row[1] for row in conn.execute("PRAGMA table_info(pending_summary_nodes)")
        }
        assert {
            "pending_id", "batch_id", "depth", "summary", "token_count",
            "source_token_count", "source_ids", "source_identity_hashes",
            "source_range_start_store_id", "source_range_end_store_id",
            "previous_pending_ids", "created_at", "earliest_at", "latest_at",
            "expand_hint",
        } <= pending_columns
        indexes = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index'"
            ).fetchall()
        }
        assert "idx_compaction_batches_conv_state" in indexes
        assert "idx_compaction_batches_session_state" in indexes
        assert "idx_compaction_batches_retry" in indexes
        assert "idx_pending_summary_nodes_batch_range" in indexes
    finally:
        conn.close()


def test_disabled_install_creates_no_async_tables_and_keeps_schema_version(tmp_path):
    config = LCMConfig(database_path=str(tmp_path / "disabled.db"))
    engine = LCMEngine(config=config)
    engine.on_session_start(
        "disabled-session",
        conversation_id="disabled-conversation",
        platform="test",
        context_length=1_000,
    )
    try:
        tables = {
            row[0]
            for row in engine._store.connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "compaction_batches" not in tables
        assert "pending_summary_nodes" not in tables
        assert get_schema_version(engine._store.connection) == SCHEMA_VERSION == 5
    finally:
        engine.shutdown()


def test_ensure_async_compaction_tables_does_not_bump_schema_version(tmp_path):
    config = LCMConfig(database_path=str(tmp_path / "enabled.db"))
    engine = LCMEngine(config=config)
    engine.on_session_start(
        "enabled-session",
        conversation_id="enabled-conversation",
        platform="test",
        context_length=1_000,
    )
    try:
        ensure_async_compaction_tables(engine._store.connection)
        assert get_schema_version(engine._store.connection) == SCHEMA_VERSION == 5
    finally:
        engine.shutdown()
