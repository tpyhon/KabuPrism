-- Supabase (PostgreSQL) initial DDL for the hot store.
-- Keep this DB small (500MB free tier): metadata, LLM signals and recent predictions only.
-- Bulk time series live in Cloudflare R2 as Parquet. See docs/ARCHITECTURE.md section 3.
-- Idempotent: safe to run more than once.

-- 1. Ticker master & universe
CREATE TABLE IF NOT EXISTS tickers (
    code VARCHAR(10) PRIMARY KEY,           -- J-Quants 5-digit code (e.g. '72030')
    symbol VARCHAR(10) NOT NULL UNIQUE,     -- 4-digit code (e.g. '7203'); UNIQUE so FKs can point at it
    company_name TEXT NOT NULL,
    sector_33_code VARCHAR(10),
    sector_33_name TEXT,
    market_segment TEXT,                    -- Prime / Standard / Growth
    avg_turnover_20d NUMERIC(18, 2),        -- 20-day average turnover (liquidity filter)
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Ingest watermarks (idempotent, incremental fetch)
CREATE TABLE IF NOT EXISTS ingest_watermarks (
    source_name VARCHAR(50) PRIMARY KEY,    -- 'jquants_fins', 'edinet_docs', 'yfinance_daily'
    last_processed_date DATE NOT NULL,
    last_cursor TEXT,
    status VARCHAR(20) NOT NULL
        CHECK (status IN ('SUCCESS', 'PARTIAL', 'FAILED')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Disclosure events & LLM scores (point-in-time)
CREATE TABLE IF NOT EXISTS disclosure_signals (
    doc_id VARCHAR(32) PRIMARY KEY,         -- EDINET docID or TDnet hash id
    symbol VARCHAR(10) REFERENCES tickers(symbol),
    source VARCHAR(20) NOT NULL CHECK (source IN ('EDINET', 'TDNET')),
    doc_type VARCHAR(50) NOT NULL,          -- 'EARNINGS_SUMMARY' | 'REVISION' | 'YUHO' ...
    title TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,      -- actual publication time
    available_from DATE NOT NULL,           -- first TSE business day the info is tradable
    sentiment_score SMALLINT CHECK (sentiment_score BETWEEN -2 AND 2),
    guidance_revision_tone SMALLINT CHECK (guidance_revision_tone BETWEEN -2 AND 2),
    pricing_power_score SMALLINT CHECK (pricing_power_score BETWEEN -2 AND 2),
    one_off_factor BOOLEAN,
    key_catalysts JSONB,
    risk_diff_summary TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- available_from can never precede the publication date (look-ahead guard)
    CONSTRAINT chk_available_after_publish
        CHECK (available_from >= (published_at AT TIME ZONE 'Asia/Tokyo')::date)
);

CREATE INDEX IF NOT EXISTS idx_disclosure_avail
    ON disclosure_signals (symbol, available_from);

-- 4. Daily predictions & ranking history
CREATE TABLE IF NOT EXISTS daily_predictions (
    predict_date DATE NOT NULL,
    target_horizon_days SMALLINT NOT NULL,
    symbol VARCHAR(10) NOT NULL REFERENCES tickers(symbol),
    pred_alpha NUMERIC(8, 5) NOT NULL,
    pred_up_prob NUMERIC(6, 5) NOT NULL CHECK (pred_up_prob BETWEEN 0 AND 1),
    rank_order INTEGER NOT NULL,
    top_features JSONB,
    model_version VARCHAR(32) NOT NULL,
    PRIMARY KEY (predict_date, target_horizon_days, symbol)
);

-- Keep the DB small: drop prediction logs older than 180 days.
CREATE OR REPLACE FUNCTION cleanup_old_predictions() RETURNS void AS $$
BEGIN
    DELETE FROM daily_predictions WHERE predict_date < CURRENT_DATE - INTERVAL '180 days';
END;
$$ LANGUAGE plpgsql;
