"""Storage layer: Cloudflare R2 (Parquet), DuckDB (analytics) and Supabase (hot metadata)."""

from src.storage.duckdb_engine import DuckDBEngine
from src.storage.r2_client import R2Client, lake_paths
from src.storage.supabase_client import SupabaseClient, Watermark

__all__ = ["DuckDBEngine", "R2Client", "SupabaseClient", "Watermark", "lake_paths"]
