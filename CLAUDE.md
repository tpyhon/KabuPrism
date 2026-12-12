# CLAUDE.md - Project Guidelines for Stock Alpha Pipeline

## Core Architecture Constraints (STRICT)
1. **Zero-Cost Cloud Only:** Never introduce paid services. Storage is strictly split between Cloudflare R2 (Parquet files for bulk time-series) and Supabase PostgreSQL (500MB limit; metadata, LLM signals, and recent predictions only).
2. **No Look-Ahead Bias:** Every ingested dataset MUST compute `available_from` (if `published_at >= 15:30 JST`, set to next Tokyo Stock Exchange business day). All feature joins in DuckDB must strictly enforce `available_from <= predict_date`.
3. **API Rate & Quirks:**
   - EDINET API v2 returns HTTP 200 even on errors; always inspect `json["metadata"]["status"]`.
   - J-Quants Free Tier has a 12-week delay on stock prices; merge recent prices from `yfinance` (`{symbol}.T`).
   - Gemini API calls must use `google-genai` SDK with Pydantic `response_schema` (Structured Outputs) and respect rate limits (`time.sleep(4)` between requests, max 40 docs/day).

## Reference Documentation
- Full system architecture, DB schemas, feature definitions, and GitHub Actions workflows are documented in `docs/ARCHITECTURE.md`. Always consult `docs/ARCHITECTURE.md` before creating new modules or database queries.

## Commands
- Install deps: `uv sync`
- Run tests: `uv run pytest`
- Lint & Typecheck: `uv run ruff check . && uv run mypy src`

## Implementation Order
Implement and verify with pytest in this exact sequence:
1. `sql/schema.sql` and `src/storage/` (R2 Parquet I/O, DuckDB S3 extension setup, Supabase psycopg3 pool)
2. `src/collectors/` (J-Quants, yfinance, EDINET v2 with idempotent watermarks)
3. `src/nlp/gemini_analyzer.py` (Structured JSON extraction for disclosures)
4. `src/features/builder.py` & `tests/test_point_in_time.py`
5. `src/ml/train.py`, `src/ml/predict.py`, and `src/notify/discord_bot.py`