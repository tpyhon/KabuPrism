"""Supabase client tests.

Unit tests use a fake pool. Integration tests run only when TEST_DATABASE_URL points
at a disposable PostgreSQL (they create and drop the schema's tables).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from typing import Any

import pytest
from psycopg.types.json import Jsonb

from src.config import MissingSettingError, Settings
from src.storage.supabase_client import SupabaseClient, Watermark, build_upsert_sql

# --- Fakes -----------------------------------------------------------------------


class FakeCursor:
    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn
        self._rows: list[dict[str, Any]] = []

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def executemany(self, query: Any, params: list[tuple[Any, ...]]) -> None:
        self.conn.calls.append(("executemany", query, params))

    def fetchall(self) -> list[dict[str, Any]]:
        return self._rows


class FakeConn:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.calls: list[tuple[str, Any, Any]] = []
        self.rows = rows or []
        self.committed = 0
        self.rolled_back = 0
        self.row_factory: Any = None

    def execute(self, query: Any, params: Any = None) -> FakeCursor:
        self.calls.append(("execute", query, params))
        cur = FakeCursor(self)
        cur._rows = self.rows
        return cur

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        self.committed += 1

    def rollback(self) -> None:
        self.rolled_back += 1


class FakePool:
    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn
        self.closed = False

    @contextmanager
    def connection(self) -> Iterator[FakeConn]:
        yield self.conn

    def close(self) -> None:
        self.closed = True


# --- SQL building ------------------------------------------------------------------


def test_upsert_sql_updates_non_key_columns() -> None:
    q = build_upsert_sql("tickers", ["code", "symbol", "company_name"], ["code"]).as_string()
    assert q == (
        'INSERT INTO "tickers" ("code", "symbol", "company_name") VALUES (%s, %s, %s) '
        'ON CONFLICT ("code") DO UPDATE SET "symbol" = EXCLUDED."symbol", '
        '"company_name" = EXCLUDED."company_name"'
    )


def test_upsert_sql_do_nothing_when_only_keys() -> None:
    q = build_upsert_sql("t", ["a"], ["a"]).as_string()
    assert q.endswith('ON CONFLICT ("a") DO NOTHING')


def test_upsert_sql_quotes_hostile_identifiers() -> None:
    q = build_upsert_sql('t"; DROP TABLE x; --', ["a"], ["a"]).as_string()
    assert 'INSERT INTO "t""; DROP TABLE x; --"' in q


def test_upsert_sql_validates_conflict_columns() -> None:
    with pytest.raises(ValueError, match="conflict columns"):
        build_upsert_sql("t", ["a"], ["b"])
    with pytest.raises(ValueError):
        build_upsert_sql("t", [], [])


# --- Client behaviour ----------------------------------------------------------------


def test_upsert_sends_jsonb_and_commits() -> None:
    conn = FakeConn()
    client = SupabaseClient(FakePool(conn))
    n = client.upsert(
        "disclosure_signals",
        [
            {"doc_id": "S100", "title": "決算短信", "key_catalysts": ["自社株買い"]},
            {"doc_id": "S101", "title": "業績修正", "key_catalysts": None},
        ],
        conflict_columns=["doc_id"],
    )
    assert n == 2
    kind, _, params = conn.calls[0]
    assert kind == "executemany"
    assert isinstance(params[0][2], Jsonb)
    assert params[1][2] is None
    assert conn.committed == 1


def test_upsert_empty_is_noop() -> None:
    conn = FakeConn()
    assert SupabaseClient(FakePool(conn)).upsert("t", [], ["a"]) == 0
    assert conn.calls == []


def test_upsert_rejects_ragged_rows() -> None:
    client = SupabaseClient(FakePool(FakeConn()))
    with pytest.raises(ValueError, match="row 1"):
        client.upsert("t", [{"a": 1, "b": 2}, {"a": 1}], ["a"])


def test_transaction_rolls_back_on_error() -> None:
    conn = FakeConn()
    client = SupabaseClient(FakePool(conn))
    with pytest.raises(RuntimeError), client.transaction():
        raise RuntimeError("boom")
    assert conn.rolled_back == 1
    assert conn.committed == 0


def test_get_watermark_maps_row() -> None:
    row = {
        "source_name": "edinet_docs",
        "last_processed_date": date(2026, 12, 11),
        "last_cursor": None,
        "status": "SUCCESS",
        "updated_at": None,
    }
    client = SupabaseClient(FakePool(FakeConn(rows=[row])))
    assert client.get_watermark("edinet_docs") == Watermark(**row)  # type: ignore[arg-type]


def test_get_watermark_missing() -> None:
    assert SupabaseClient(FakePool(FakeConn())).get_watermark("x") is None


def test_set_watermark_validates_status() -> None:
    client = SupabaseClient(FakePool(FakeConn()))
    with pytest.raises(ValueError):
        client.set_watermark("x", date(2026, 1, 1), "DONE")  # type: ignore[arg-type]


def test_set_watermark_params() -> None:
    conn = FakeConn()
    SupabaseClient(FakePool(conn)).set_watermark(
        "yfinance_daily", date(2026, 12, 11), "PARTIAL", last_cursor="7203"
    )
    _, query, params = conn.calls[0]
    assert "ON CONFLICT (source_name)" in query
    assert params == ["yfinance_daily", date(2026, 12, 11), "7203", "PARTIAL"]


def test_close_closes_pool() -> None:
    pool = FakePool(FakeConn())
    with SupabaseClient(pool):
        pass
    assert pool.closed


def test_from_settings_requires_url() -> None:
    with pytest.raises(MissingSettingError, match="SUPABASE_DB_URL"):
        SupabaseClient.from_settings(Settings(_env_file=None))  # type: ignore[call-arg]


def test_from_settings_disables_prepared_statements(settings: Settings) -> None:
    client = SupabaseClient.from_settings(settings, open_pool=False)
    try:
        assert client._pool.kwargs["prepare_threshold"] is None  # type: ignore[attr-defined]
    finally:
        client.close()


# --- Integration (real PostgreSQL) --------------------------------------------------

TEST_DB = os.environ.get("TEST_DATABASE_URL")


@pytest.fixture
def live_client() -> Iterator[SupabaseClient]:
    if not TEST_DB:
        pytest.skip("TEST_DATABASE_URL not set")
    from pydantic import SecretStr

    client = SupabaseClient.from_settings(
        Settings(_env_file=None, supabase_db_url=SecretStr(TEST_DB))  # type: ignore[call-arg]
    )
    client.execute(
        "DROP TABLE IF EXISTS daily_predictions, disclosure_signals, "
        "ingest_watermarks, tickers CASCADE"
    )
    client.apply_schema()
    yield client
    client.close()


@pytest.mark.integration
def test_live_schema_and_watermark_roundtrip(live_client: SupabaseClient) -> None:
    live_client.apply_schema()  # idempotent
    live_client.set_watermark("edinet_docs", date(2026, 12, 10), "SUCCESS")
    live_client.set_watermark("edinet_docs", date(2026, 12, 11), "PARTIAL", "cur")
    wm = live_client.get_watermark("edinet_docs")
    assert wm is not None
    assert (wm.last_processed_date, wm.status, wm.last_cursor) == (
        date(2026, 12, 11),
        "PARTIAL",
        "cur",
    )


@pytest.mark.integration
def test_live_upsert_and_pit_constraint(live_client: SupabaseClient) -> None:
    live_client.upsert(
        "tickers",
        [{"code": "72030", "symbol": "7203", "company_name": "トヨタ自動車"}],
        ["code"],
    )
    row = {
        "doc_id": "S100",
        "symbol": "7203",
        "source": "TDNET",
        "doc_type": "EARNINGS_SUMMARY",
        "title": "決算短信",
        "published_at": "2026-12-10T15:30:00+09:00",
        "available_from": date(2026, 12, 11),
        "key_catalysts": ["自社株買い"],
    }
    live_client.upsert("disclosure_signals", [row], ["doc_id"])
    live_client.upsert("disclosure_signals", [row], ["doc_id"])
    got = live_client.fetch_all("SELECT key_catalysts FROM disclosure_signals")
    assert got == [{"key_catalysts": ["自社株買い"]}]

    bad = {**row, "doc_id": "S101", "available_from": date(2026, 12, 9)}
    with pytest.raises(Exception, match="chk_available_after_publish"):
        live_client.upsert("disclosure_signals", [bad], ["doc_id"])
