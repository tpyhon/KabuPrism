"""Static checks on sql/schema.sql (no database needed)."""

from __future__ import annotations

import re

from src.storage.supabase_client import SCHEMA_PATH

DDL = SCHEMA_PATH.read_text(encoding="utf-8")


def _table_body(name: str) -> str:
    m = re.search(rf"CREATE TABLE IF NOT EXISTS {name} \((.*?)\n\);", DDL, re.S)
    assert m, f"table {name} missing"
    return m.group(1)


def test_all_tables_present_and_idempotent() -> None:
    for t in ("tickers", "ingest_watermarks", "disclosure_signals", "daily_predictions"):
        _table_body(t)
    assert "CREATE TABLE tickers" not in DDL  # every CREATE uses IF NOT EXISTS
    assert "CREATE INDEX IF NOT EXISTS idx_disclosure_avail" in DDL
    assert "CREATE OR REPLACE FUNCTION cleanup_old_predictions()" in DDL


def test_symbol_is_unique_so_foreign_keys_are_valid() -> None:
    assert re.search(r"symbol VARCHAR\(10\) NOT NULL UNIQUE", _table_body("tickers"))


def test_disclosures_carry_point_in_time_columns() -> None:
    body = _table_body("disclosure_signals")
    assert "published_at TIMESTAMPTZ NOT NULL" in body
    assert "available_from DATE NOT NULL" in body
    assert "chk_available_after_publish" in body


def test_llm_scores_are_bounded() -> None:
    body = _table_body("disclosure_signals")
    for col in ("sentiment_score", "guidance_revision_tone", "pricing_power_score"):
        assert f"CHECK ({col} BETWEEN -2 AND 2)" in body
