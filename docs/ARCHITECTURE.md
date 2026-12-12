# 公開情報横断・株価変動予測システム 詳細設計書（Zero-Cost Cloud Architecture）

## 1. システム全体アーキテクチャと無料クラウド選定

全銘柄（約4,000社）の過去データやテキストを単一の無料RDBに詰め込むと、容量上限（500MB前後）に即座に到達します。本システムでは、**「大容量の分析用データレイク（Parquet）」と「軽量な運用・配信用RDB（PostgreSQL）」を分離するレイクハウス構成**を採用し、すべてのクラウド基盤を無料枠（Free Tier）内で完結させます。

```text
[外部公開データソース (すべて無料)]
  ├── J-Quants API (Free) ── 財務諸表・銘柄マスタ・過去株価ベース
  ├── yfinance / Stooq ───── 直近12週間〜当日終値・指数(TOPIX/日経/為替)補完
  ├── EDINET API v2 ──────── 有報・半期報・大量保有報告書 (XBRL/CSV)
  ├── TDnet / 適時開示RSS ── 決算短信・業績修正・自社株買い速報
  └── e-Stat / FRED / Trends ── マクロ統計・検索トレンド

          │ (日次バッチ実行: GitHub Actions 無料枠)
          ▼
[ETL & 特徴量パイプライン (Python + DuckDB + Gemini API Free)]
  ├── 1. Ingest: 差分取得・Point-in-Timeタイムスタンプ付与
  ├── 2. NLP/LLM: Gemini 2.5 Flash-Lite (Free Tier) で開示テキストをJSON定量化
  └── 3. Feature Store: DuckDB上でParquet群をAS-OF JOINし特徴量生成

          ├──────────────────────────────┐
          ▼                              ▼
[Cloudflare R2 (10GB無料)]      [Supabase PostgreSQL (500MB無料)]
  ・日足株価履歴 (Parquet)        ・銘柄マスタ / バッチ実行状態管理
  ・財務時系列 (Parquet)          ・LLM抽出済み定性シグナル(直近分)
  ・学習済みLightGBMモデル        ・日次予測ランキング / アラート履歴
  ・特徴量マート (Parquet)                │
                                         ▼
                                [配信・可視化レイヤー (無料)]
                                  ├── Discord / Slack Webhook (日次予測通知)
                                  └── Next.js App on Vercel (予測ビューア)
```

### 技術スタックと無料枠の制約・対策一覧

| レイヤー | 採用技術 | 無料枠の上限（2026年時点） | 制約に対する設計上の対策 |
| :--- | :--- | :--- | :--- |
| **分析・コールドDB** | **Cloudflare R2** + **DuckDB** | ストレージ **10GB/月**、エグレス **完全無料**（S3互換） | 全銘柄の日足・財務・特徴量をZSTD圧縮のParquet形式で保存し、GitHub Actions上のDuckDBからS3プロトコルで直接クエリする。 |
| **運用・ホットDB** | **Supabase** (PostgreSQL) | DB容量 **500MB**、1週間無通信で一時停止 | メタデータ・最新シグナル・予測結果のみを格納（年間50MB未満）。日次バッチが毎日接続するため自動停止も回避できる。 |
| **バッチ実行基盤** | **GitHub Actions** | Publicリポジトリ無制限、Privateは **月2,000分** | 1回の実行を5〜8分以内に最適化（月22営業日×7分＝約154分）。キャッシュ活用で依存インストールを高速化。 |
| **定性テキスト解析** | **Gemini API** (Google AI Studio) | `gemini-2.5-flash-lite` / `flash` の無料枠（RPD/TPM制限） | 全銘柄を毎日解析せず、「当日適時開示が出た銘柄」かつ「売買代金上位ユニバース」に絞ってバッチ処理する。 |
| **予測MLエンジン** | **LightGBM** + **scikit-learn** | OSS（ローカル/Actionsメモリ7GB内で完結） | 週次でウォークフォワード再学習してモデルをR2へ保存し、平日は推論のみ実行して実行時間を短縮。 |
| **通知・UI** | **Discord Webhook** / **Vercel** | 通知無制限無料 / Vercel Hobbyプラン無料 | 平日の引け後（16:30 JST）と寄付前（08:15 JST）に上位銘柄・注目シグナルをWebhookへ自動送信。 |

---

## 2. 外部データソース仕様と取得設計（落とし穴の回避）

無料APIには特有の遅延や仕様上の癖があるため、以下の設計でデータを補完・正規化します。

### 2.1 株価・市場データ（J-Quants Freeの12週間遅延対策）
* **課題:** J-Quants APIのFreeプランは、株価四本値データが**12週間遅延**して配信されます（財務情報・上場銘柄一覧は取得可能）。
* **解決策（ハイブリッド取得）:**
  1. **J-Quants API Free:** 上場銘柄一覧（`/v1/listed/info`）、財務情報（`/v1/fins/statements`）、および12週間以前までの正確な調整済み株価ベースラインを取得。
  2. **yfinance（Yahoo Finance）:** 直近12週間〜当日引け後（15:30以降）の日足OHLCV・調整後終値（`{code}.T`）、およびベンチマーク指数（TOPIX `1306.T`、日経225 `^N225`、ドル円 `JPY=X`、米国10年債利回り `^TNX`）を取得して結合。

### 2.2 開示書類・テキストデータ
* **EDINET API v2（無料・APIキー要）:**
  * 書類一覧API（`GET /api/v2/documents.json`）から有価証券報告書（`docTypeCode=120`）、半期報告書（`160`）、大量保有報告書（`350`）を日次取得。
  * **実装上の注意:** EDINET API v2はエラー時もHTTPステータス `200` を返し、JSONボディ内の `metadata.status` に `"400"` や `"404"` を格納する仕様のため、必ずボディのステータス検証を行うこと。
* **TDnet（適時開示情報閲覧サービス） / 公開RSS:**
  * 当日発表された「決算短信」「業績予想の修正」「配当予想の修正」「自己株式の取得」のタイトルとPDF/HTMLリンクを、15:30〜18:00の間に間隔を空けて（1リクエスト/2秒以上）取得。

---

## 3. データベース詳細設計

### 3.1 Supabase PostgreSQL スキーマ（ホットデータ管理）

容量を500MB以内に保つため、時系列の数値配列は持たず、**状態管理・LLM構造化結果・予測スコア**に特化します。

```sql
-- 1. 銘柄マスタ & ユニバース管理
CREATE TABLE tickers (
    code VARCHAR(10) PRIMARY KEY,           -- 4桁/5桁銘柄コード (例: '72030')
    symbol VARCHAR(10) NOT NULL,            -- 4桁コード (例: '7203')
    company_name TEXT NOT NULL,
    sector_33_code VARCHAR(10),
    sector_33_name TEXT,
    market_segment TEXT,                    -- プライム / スタンダード / グロース
    avg_turnover_20d NUMERIC(18, 2),        -- 20日平均売買代金（流動性フィルタ用）
    is_active BOOLEAN DEFAULT TRUE,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- 2. バッチ取得ウォーターマーク（冪等性・差分取得制御）
CREATE TABLE ingest_watermarks (
    source_name VARCHAR(50) PRIMARY KEY,    -- 'jquants_fins', 'edinet_docs', 'yfinance_daily'
    last_processed_date DATE NOT NULL,
    last_cursor TEXT,
    status VARCHAR(20) NOT NULL,            -- 'SUCCESS' | 'PARTIAL' | 'FAILED'
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- 3. 開示イベント & LLM定性定量化スコア（Point-in-Time管理）
CREATE TABLE disclosure_signals (
    doc_id VARCHAR(32) PRIMARY KEY,         -- EDINET docID または TDnetハッシュID
    symbol VARCHAR(10) REFERENCES tickers(symbol),
    source VARCHAR(20) NOT NULL,            -- 'EDINET' | 'TDNET'
    doc_type VARCHAR(50) NOT NULL,          -- 'EARNINGS_SUMMARY' | 'REVISION' | 'YUHO'
    title TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,      -- 実際の公表日時 (JST)
    available_from DATE NOT NULL,           -- 取引に利用可能となる最初の営業日
    -- LLM (Gemini) による構造化抽出結果
    sentiment_score SMALLINT,               -- -2(非常に弱気) 〜 +2(非常に強気)
    guidance_revision_tone SMALLINT,        -- -2 〜 +2 (会社計画の保守性・強気度)
    pricing_power_score SMALLINT,           -- -2 〜 +2 (価格転嫁の進展度)
    one_off_factor BOOLEAN,                 -- 一過性の特別損益要因が含まれるか
    key_catalysts JSONB,                    -- ["自社株買い", "AIサーバー向け受注増"]
    risk_diff_summary TEXT,                 -- 前期開示からのリスク文言変化要約
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_disclosure_avail ON disclosure_signals(symbol, available_from);

-- 4. 日次予測スコア & ランキング履歴
CREATE TABLE daily_predictions (
    predict_date DATE NOT NULL,             -- 予測基準日（この日の引け後データまで使用）
    target_horizon_days SMALLINT NOT NULL,  -- 予測ホライズン (例: 5営業日, 20営業日)
    symbol VARCHAR(10) REFERENCES tickers(symbol),
    pred_alpha NUMERIC(8, 5) NOT NULL,      -- 予測超過リターン (対TOPIX)
    pred_up_prob NUMERIC(6, 5) NOT NULL,    -- アウトパフォーム確率 (0.0〜1.0)
    rank_order INTEGER NOT NULL,
    top_features JSONB,                     -- SHAP等による寄与度上位特徴量
    model_version VARCHAR(32) NOT NULL,
    PRIMARY KEY (predict_date, target_horizon_days, symbol)
);

-- 容量肥大化防止用: 180日以上前の予測ログを削除するメンテナンス関数
CREATE OR REPLACE FUNCTION cleanup_old_predictions() RETURNS void AS $$
BEGIN
    DELETE FROM daily_predictions WHERE predict_date < CURRENT_DATE - INTERVAL '180 days';
END;
$$ LANGUAGE plpgsql;
```

### 3.2 Cloudflare R2 Parquet設計（コールド／分析用データレイク）

R2バケット（例: `stock-alpha-lake`）内は、DuckDBのパーティションプルーニングが効くディレクトリ構造にします。

```text
s3://stock-alpha-lake/
├── raw/
│   ├── prices_daily/year=2025/data.parquet       # symbol, date, open, high, low, close, adj_close, volume, turnover
│   ├── prices_daily/year=2026/data.parquet
│   ├── financials/part_000.parquet               # symbol, published_at, available_from, period_end, sales, op_profit, net_income, ocf, icf, equity, total_assets, forecast_op_profit...
│   └── macro_daily/macro.parquet                 # date, topix_close, nk225_close, usdjpy, us10y, jgb10y
├── features/
│   └── feature_mart/year=2026/month=12/features.parquet  # Point-in-Time結合済みの全特徴量テーブル
└── models/
    ├── lgbm_alpha_5d_latest.txt                  # 5営業日超過リターン予測モデル
    └── lgbm_alpha_20d_latest.txt                 # 20営業日超過リターン予測モデル
```

---

## 4. 特徴量エンジニアリングと予測モデル設計

### 4.1 Point-in-Time（時点整合）結合ルール
ルックアヘッド・バイアス（未来情報の混入）を防ぐため、すべての情報ソースに **`available_from`（取引可能日）** を定義します。
* **15:30より前**に公表された開示 → `available_from = 当日`
* **15:30以降（引け後）**に公表された開示 → `available_from = 翌営業日`
* DuckDBの `ASOF JOIN` を使用し、基準日 $t$ の予測には `available_from <= t` を満たす最新レコードのみを結合します。

### 4.2 横断特徴量（Cross-Signals）の設計

| カテゴリ | 特徴量名 | 計算ロジック・意味合い |
| :--- | :--- | :--- |
| **財務の質** | `accrual_ratio` | `(営業キャッシュフロー - 純利益) / 総資産`。利益に現金が伴っているか。 |
| **業績モメンタム** | `op_profit_progress_diff` | `今期Q2累計営業利益進捗率 - 過去3年平均Q2進捗率`。上方修正の先行指標。 |
| **会社計画ギャップ** | `guidance_surprise` | `(会社新予想営業利益 - 会社旧予想営業利益) / 時価総額`。 |
| **定性×定量クロス** | `llm_tone_x_accrual` | `LLMセンチメントスコア × accrual_ratio`。強気コメントに裏付けがあるか。 |
| **テクニカル・需給** | `excess_ret_5d / 20d` | 個別銘柄リターン − TOPIXリターン（直近5日・20日の相対強弱）。 |
| **流動性・異常検知** | `volume_zscore_20d` | `(当日出来高 - 20日平均出来高) / 20日標準偏差`。機関投資家の参入検知。 |
| **マクロ感応度** | `usdjpy_corr_60d` | 過去60営業日のドル円変化率と超過リターンのローリング相関係数。 |

### 4.3 目的変数（ターゲット）とモデル構成
* **目的変数（超過リターン $\alpha_{i, t+H}$）:**
  $$\alpha_{i, t+H} = \frac{P_{i, t+H} - P_{i, t}}{P_{i, t}} - \frac{\text{TOPIX}_{t+H} - \text{TOPIX}_{t}}{\text{TOPIX}_{t}}$$
  ※基準日 $t$ の引け後（15:30以降）に発表された情報を使うため、実際の約定価格を想定し、実運用評価では翌営業日始値 $O_{i, t+1}$ 基準のリターンも併記します。
* **アルゴリズム:** **LightGBM**（回帰モデル `regression_l1` でロバストな超過リターンを予測 ＋ 二値分類モデル `binary` で $\alpha > 0$ の確率を予測）。
* **検証手法:** パージ付きウォークフォワード検証（学習期間3年 → パージ期間20営業日 → 検証期間3ヶ月をスライド）。

---

## 5. リポジトリ構成（Claude Code 開発用）

Claude Code がファイル間の依存関係を迷わず把握できるよう、責務を明確に分離したモノレポ構成にします。

```text
stock-alpha-pipeline/
├── CLAUDE.md                        # Claude Code 専用の行動規範・コマンド・設計制約
├── pyproject.toml                   # uv / pip 依存管理 (duckdb, lightgbm, boto3, psycopg, google-genai, yfinance)
├── .github/
│   └── workflows/
│       ├── daily_pipeline.yml       # 平日 17:00 JST 実行（データ取得・LLM解析・推論・通知）
│       └── weekly_retrain.yml       # 毎週土曜 09:00 JST 実行（ウォークフォワード検証・モデル更新）
├── docs/
│   └── ARCHITECTURE.md              # 本設計書
├── sql/
│   └── schema.sql                   # Supabase 初期化DDL
├── src/
│   ├── config.py                    # Pydantic Settingsによる環境変数・ユニバース閾値管理
│   ├── storage/
│   │   ├── r2_client.py             # Cloudflare R2 (boto3) へのParquet読み書き
│   │   ├── duckdb_engine.py         # R2上のParquetに対するASOF JOIN・特徴量SQL実行
│   │   └── supabase_client.py       # psycopg3 によるトランザクション・Upsert処理
│   ├── collectors/
│   │   ├── jquants_collector.py     # J-Quants API Free 認証・財務/マスタ取得
│   │   ├── yfinance_collector.py    # 直近株価・指数・為替の差分取得
│   │   ├── edinet_collector.py      # EDINET API v2 書類一覧・XBRLテキスト抽出
│   │   └── tdnet_collector.py       # 適時開示速報の取得（レート制限遵守）
│   ├── nlp/
│   │   └── gemini_analyzer.py       # Gemini 2.5 Flash-Lite Structured Outputs 解析器
│   ├── features/
│   │   └── builder.py               # 数値・マクロ・LLMスコアの統合特徴量マート生成
│   ├── ml/
│   │   ├── train.py                 # パージ付きウォークフォワード学習・SHAP計算
│   │   └── predict.py               # 最新特徴量からの推論・ランキング生成
│   └── notify/
│       └── discord_bot.py           # 予測上位銘柄・重要開示シグナルのWebhook通知
└── tests/
    ├── test_point_in_time.py        # ルックアヘッドバイアス混入防止の単体テスト
    └── test_gemini_schema.py        # LLM構造化出力のバリデーションテスト
```

---

## 6. GitHub Actions 自動化ワークフロー設計

完全無料で安定稼働させるため、日次パイプラインのYAMLを以下のように定義します。

```yaml
# .github/workflows/daily_pipeline.yml
name: Daily Stock Alpha Pipeline

on:
  schedule:
    # 平日 17:00 JST (UTC 08:00) に実行（東証引け・TDnet夕方の開示反映後）
    - cron: '0 8 * * 1-5'
  workflow_dispatch: # 手動テスト実行用

jobs:
  run-pipeline:
    runs-on: ubuntu-latest
    timeout-minutes: 15

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python & uv
        uses: astral-sh/setup-uv@v4
        with:
          enable-cache: true

      - name: Install dependencies
        run: uv sync --frozen

      - name: Step 1 - Collect Market & Financial Data
        env:
          JQUANTS_MAIL: ${{ secrets.JQUANTS_MAIL }}
          JQUANTS_PASSWORD: ${{ secrets.JQUANTS_PASSWORD }}
          EDINET_API_KEY: ${{ secrets.EDINET_API_KEY }}
          R2_ENDPOINT_URL: ${{ secrets.R2_ENDPOINT_URL }}
          R2_ACCESS_KEY_ID: ${{ secrets.R2_ACCESS_KEY_ID }}
          R2_SECRET_ACCESS_KEY: ${{ secrets.R2_SECRET_ACCESS_KEY }}
          SUPABASE_DB_URL: ${{ secrets.SUPABASE_DB_URL }}
        run: uv run python -m src.collectors.run_all

      - name: Step 2 - Analyze New Disclosures via Gemini Free Tier
        env:
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
          SUPABASE_DB_URL: ${{ secrets.SUPABASE_DB_URL }}
          R2_ENDPOINT_URL: ${{ secrets.R2_ENDPOINT_URL }}
          R2_ACCESS_KEY_ID: ${{ secrets.R2_ACCESS_KEY_ID }}
          R2_SECRET_ACCESS_KEY: ${{ secrets.R2_SECRET_ACCESS_KEY }}
        run: uv run python -m src.nlp.gemini_analyzer --max-docs 40

      - name: Step 3 - Build Point-in-Time Features & Predict
        env:
          R2_ENDPOINT_URL: ${{ secrets.R2_ENDPOINT_URL }}
          R2_ACCESS_KEY_ID: ${{ secrets.R2_ACCESS_KEY_ID }}
          R2_SECRET_ACCESS_KEY: ${{ secrets.R2_SECRET_ACCESS_KEY }}
          SUPABASE_DB_URL: ${{ secrets.SUPABASE_DB_URL }}
          DISCORD_WEBHOOK_URL: ${{ secrets.DISCORD_WEBHOOK_URL }}
        run: |
          uv run python -m src.features.builder
          uv run python -m src.ml.predict
          uv run python -m src.notify.discord_bot
```