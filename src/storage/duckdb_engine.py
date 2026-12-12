"""DuckDB engine: query R2 Parquet over the S3 protocol and do point-in-time joins.

Look-ahead rule (CLAUDE.md): every feature join must enforce
`available_from <= predict_date`. `pit_asof_join` is the one place that builds such joins,
so feature code should go through it instead of writing its own ASOF SQL.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any
from urllib.parse import urlparse

import duckdb
import pandas as pd
import pyarrow as pa

from src.config import Settings, get_settings, require

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_ident(name: str) -> str:
    """Quote a SQL identifier; only plain identifiers are accepted."""
    if not _IDENT.match(name):
        raise ValueError(f"invalid SQL identifier: {name!r}")
    return f'"{name}"'


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_r2_secret_sql(settings: Settings, name: str = "r2") -> str:
    """CREATE SECRET statement that lets DuckDB's httpfs read/write R2 via s3:// URLs."""
    endpoint = require(settings.r2_endpoint_url, "R2_ENDPOINT_URL")
    parsed = urlparse(endpoint)
    host = parsed.netloc or parsed.path  # accept with or without scheme
    host = host.rstrip("/")
    return (
        f"CREATE OR REPLACE SECRET {quote_ident(name)} ("
        "TYPE S3, "
        f"KEY_ID {_sql_str(require(settings.r2_access_key_id, 'R2_ACCESS_KEY_ID'))}, "
        f"SECRET {_sql_str(require(settings.r2_secret_access_key, 'R2_SECRET_ACCESS_KEY'))}, "
        f"ENDPOINT {_sql_str(host)}, "
        f"REGION {_sql_str(settings.r2_region)}, "
        "URL_STYLE 'path', "
        "USE_SSL true)"
    )


def build_pit_asof_sql(
    left: str,
    right: str,
    *,
    by: Sequence[str] = ("symbol",),
    left_date: str = "predict_date",
    right_date: str = "available_from",
    right_columns: Sequence[str] | None = None,
    right_prefix: str = "",
) -> str:
    """Point-in-time ASOF LEFT JOIN.

    For each left row, picks the latest right row (per `by` keys) whose
    `right_date <= left_date`. Rows that only become available later are never matched.
    """
    l_date = quote_ident(left_date)
    r_date = quote_ident(right_date)
    conds = [f"l.{quote_ident(k)} = r.{quote_ident(k)}" for k in by]
    conds.append(f"l.{l_date} >= r.{r_date}")

    if right_columns is None:
        excluded = ", ".join(quote_ident(k) for k in by)
        right_sel = f"r.* EXCLUDE ({excluded})" if by else "r.*"
        if right_prefix:
            raise ValueError("right_prefix requires explicit right_columns")
    else:
        right_sel = ", ".join(
            f"r.{quote_ident(c)} AS {quote_ident(right_prefix + c)}" for c in right_columns
        )

    return (
        f"SELECT l.*, {right_sel} "
        f"FROM {quote_ident(left)} AS l "
        f"ASOF LEFT JOIN {quote_ident(right)} AS r "
        f"ON {' AND '.join(conds)}"
    )


class DuckDBEngine:
    """Owns one DuckDB connection; optionally wired to R2."""

    def __init__(self, database: str = ":memory:") -> None:
        self.con = duckdb.connect(database)
        self._r2_ready = False

    def close(self) -> None:
        self.con.close()

    def __enter__(self) -> DuckDBEngine:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --- R2 ------------------------------------------------------------------

    def configure_r2(self, settings: Settings | None = None) -> None:
        """Load httpfs and register R2 credentials (needs network on first install)."""
        s = settings or get_settings()
        self.con.execute("INSTALL httpfs")
        self.con.execute("LOAD httpfs")
        self.con.execute(build_r2_secret_sql(s))
        self._r2_ready = True

    # --- Query helpers -------------------------------------------------------

    def register(self, name: str, data: pa.Table | pd.DataFrame) -> None:
        quote_ident(name)
        self.con.register(name, data)

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> None:
        self.con.execute(sql, params or [])

    def query_arrow(self, sql: str, params: Sequence[Any] | None = None) -> pa.Table:
        table: pa.Table = self.con.sql(sql, params=params or None).to_arrow_table()
        return table

    def query_df(self, sql: str, params: Sequence[Any] | None = None) -> pd.DataFrame:
        return self.con.execute(sql, params or []).df()

    def create_view_from_parquet(
        self, name: str, path_glob: str, *, hive_partitioning: bool = True
    ) -> None:
        """Expose Parquet files (local path or s3:// glob) as a view."""
        hive = "true" if hive_partitioning else "false"
        self.con.execute(
            f"CREATE OR REPLACE VIEW {quote_ident(name)} AS "
            f"SELECT * FROM read_parquet({_sql_str(path_glob)}, hive_partitioning={hive})"
        )

    def copy_to_parquet(self, sql: str, path: str) -> None:
        """Write a query result to Parquet (local path or s3:// URL) with ZSTD."""
        self.con.execute(f"COPY ({sql}) TO {_sql_str(path)} (FORMAT PARQUET, COMPRESSION ZSTD)")

    def pit_asof_join(
        self,
        left: str,
        right: str,
        *,
        by: Sequence[str] = ("symbol",),
        left_date: str = "predict_date",
        right_date: str = "available_from",
        right_columns: Sequence[str] | None = None,
        right_prefix: str = "",
    ) -> pd.DataFrame:
        sql = build_pit_asof_sql(
            left,
            right,
            by=by,
            left_date=left_date,
            right_date=right_date,
            right_columns=right_columns,
            right_prefix=right_prefix,
        )
        return self.query_df(sql)
