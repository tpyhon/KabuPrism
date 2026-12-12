"""Supabase PostgreSQL access with a psycopg3 connection pool.

Supabase's pooler (Supavisor, transaction mode on port 6543) does not support
server-side prepared statements, so they are disabled with `prepare_threshold=None`.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

from psycopg import Connection, sql
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from src.config import Settings, get_settings, require

WatermarkStatus = Literal["SUCCESS", "PARTIAL", "FAILED"]

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "sql" / "schema.sql"


@dataclass(frozen=True)
class Watermark:
    source_name: str
    last_processed_date: date
    last_cursor: str | None
    status: WatermarkStatus
    updated_at: datetime | None = None


class _Pool(Protocol):
    def connection(self) -> Any: ...
    def close(self) -> None: ...


def _adapt(value: Any) -> Any:
    """Wrap dicts/lists so they are sent as JSONB."""
    if isinstance(value, dict | list):
        return Jsonb(value)
    return value


def build_upsert_sql(
    table: str,
    columns: Sequence[str],
    conflict_columns: Sequence[str],
    update_columns: Sequence[str] | None = None,
) -> sql.Composed:
    """INSERT ... ON CONFLICT (...) DO UPDATE/NOTHING with safely quoted identifiers."""
    if not columns:
        raise ValueError("columns must not be empty")
    missing = set(conflict_columns) - set(columns)
    if missing:
        raise ValueError(f"conflict columns not in columns: {sorted(missing)}")
    if update_columns is None:
        update_columns = [c for c in columns if c not in conflict_columns]

    insert = sql.SQL(
        "INSERT INTO {table} ({cols}) VALUES ({vals}) ON CONFLICT ({conflict}) "
    ).format(
        table=sql.Identifier(table),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        vals=sql.SQL(", ").join(sql.Placeholder() for _ in columns),
        conflict=sql.SQL(", ").join(sql.Identifier(c) for c in conflict_columns),
    )
    if not update_columns:
        return insert + sql.SQL("DO NOTHING")
    sets = sql.SQL(", ").join(
        sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in update_columns
    )
    return insert + sql.SQL("DO UPDATE SET ") + sets


class SupabaseClient:
    def __init__(self, pool: _Pool) -> None:
        self._pool = pool

    @classmethod
    def from_settings(
        cls, settings: Settings | None = None, *, open_pool: bool = True
    ) -> SupabaseClient:
        s = settings or get_settings()
        pool = ConnectionPool(
            conninfo=require(s.supabase_db_url, "SUPABASE_DB_URL"),
            min_size=s.db_pool_min_size,
            max_size=s.db_pool_max_size,
            kwargs={"prepare_threshold": None, "autocommit": False},
            open=open_pool,
        )
        return cls(pool)

    def close(self) -> None:
        self._pool.close()

    def __enter__(self) -> SupabaseClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @contextmanager
    def transaction(self) -> Iterator[Connection[DictRow]]:
        """Yield a connection; commit on success, roll back on error."""
        with self._pool.connection() as conn:
            conn.row_factory = dict_row
            try:
                yield conn
            except BaseException:
                conn.rollback()
                raise
            else:
                conn.commit()

    # --- Generic -------------------------------------------------------------

    def execute(self, query: str | sql.Composable, params: Sequence[Any] | None = None) -> None:
        with self.transaction() as conn:
            conn.execute(query, params)  # type: ignore[arg-type]

    def fetch_all(
        self, query: str | sql.Composable, params: Sequence[Any] | None = None
    ) -> list[dict[str, Any]]:
        with self.transaction() as conn:
            cur = conn.execute(query, params)  # type: ignore[arg-type]
            return [dict(r) for r in cur.fetchall()]

    def upsert(
        self,
        table: str,
        rows: Sequence[Mapping[str, Any]],
        conflict_columns: Sequence[str],
        update_columns: Sequence[str] | None = None,
    ) -> int:
        """Bulk upsert in one transaction. All rows must share the same keys."""
        if not rows:
            return 0
        columns = list(rows[0].keys())
        for i, r in enumerate(rows):
            if list(r.keys()) != columns:
                raise ValueError(f"row {i} has different columns than row 0")
        query = build_upsert_sql(table, columns, conflict_columns, update_columns)
        params = [tuple(_adapt(r[c]) for c in columns) for r in rows]
        with self.transaction() as conn, conn.cursor() as cur:
            cur.executemany(query, params)
        return len(rows)

    def apply_schema(self, path: Path = SCHEMA_PATH) -> None:
        self.execute(path.read_text(encoding="utf-8"))

    # --- Watermarks ----------------------------------------------------------

    def get_watermark(self, source_name: str) -> Watermark | None:
        rows = self.fetch_all(
            "SELECT source_name, last_processed_date, last_cursor, status, updated_at "
            "FROM ingest_watermarks WHERE source_name = %s",
            [source_name],
        )
        if not rows:
            return None
        return Watermark(**rows[0])

    def set_watermark(
        self,
        source_name: str,
        last_processed_date: date,
        status: WatermarkStatus,
        last_cursor: str | None = None,
    ) -> None:
        if status not in ("SUCCESS", "PARTIAL", "FAILED"):
            raise ValueError(f"invalid watermark status: {status}")
        self.execute(
            "INSERT INTO ingest_watermarks "
            "(source_name, last_processed_date, last_cursor, status, updated_at) "
            "VALUES (%s, %s, %s, %s, NOW()) "
            "ON CONFLICT (source_name) DO UPDATE SET "
            "last_processed_date = EXCLUDED.last_processed_date, "
            "last_cursor = EXCLUDED.last_cursor, "
            "status = EXCLUDED.status, "
            "updated_at = NOW()",
            [source_name, last_processed_date, last_cursor, status],
        )

    def cleanup_old_predictions(self) -> None:
        self.execute("SELECT cleanup_old_predictions()")
