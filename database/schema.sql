
-- =====================================================
-- CRYPTOSTREAM - POSTGRESQL DATABASE SCHEMA
-- =====================================================

BEGIN;

-- =====================================================
-- TABLE 1: INGESTION BATCHES
-- =====================================================

CREATE TABLE IF NOT EXISTS batches (

    batch_id UUID PRIMARY KEY,

    batch_type VARCHAR(10) NOT NULL
        CHECK (batch_type IN ('api', 'csv')),

    raw_file_path TEXT NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'pending'
        CHECK (
            status IN (
                'pending',
                'processing',
                'done',
                'failed'
            )
        ),

    total_records INTEGER NOT NULL DEFAULT 0
        CHECK (total_records >= 0),

    successful_records INTEGER NOT NULL DEFAULT 0
        CHECK (successful_records >= 0),

    failed_records INTEGER NOT NULL DEFAULT 0
        CHECK (failed_records >= 0),

    valid_records INTEGER NOT NULL DEFAULT 0
        CHECK (valid_records >= 0),

    rejected_records INTEGER NOT NULL DEFAULT 0
        CHECK (rejected_records >= 0),

    attempt_count INTEGER NOT NULL DEFAULT 0
        CHECK (attempt_count >= 0),

    created_at TIMESTAMPTZ NOT NULL,

    ingestion_completed_at TIMESTAMPTZ,

    processing_started_at TIMESTAMPTZ,

    processing_completed_at TIMESTAMPTZ,

    error_message TEXT,

    CHECK (
        successful_records + failed_records
        = total_records
    )
);


-- =====================================================
-- TABLE 2: NORMALIZED CRYPTOCURRENCY PRICES
-- =====================================================

CREATE TABLE IF NOT EXISTS crypto_prices (

    id BIGSERIAL PRIMARY KEY,

    batch_id UUID NOT NULL
        REFERENCES batches(batch_id),

    source VARCHAR(32) NOT NULL,

    source_type VARCHAR(20) NOT NULL,

    symbol VARCHAR(10) NOT NULL
        CHECK (
            symbol IN (
                'BTC', 'ETH', 'SOL', 'BNB', 'XRP'
            )
        ),

    currency VARCHAR(10) NOT NULL
        CHECK (currency IN ('USD', 'USDT')),

    price NUMERIC(30, 12) NOT NULL
        CHECK (price > 0),

    ask_price NUMERIC(30, 12)
        CHECK (ask_price > 0),

    bid_price NUMERIC(30, 12)
        CHECK (bid_price > 0),

    price_pkr_estimate NUMERIC(30, 12) NOT NULL
        CHECK (price_pkr_estimate > 0),

    volume_24h_quote NUMERIC(38, 12) NOT NULL
        CHECK (volume_24h_quote >= 0),

    change_24h_pct NUMERIC(20, 8) NOT NULL,

    market_cap NUMERIC(38, 12)
        CHECK (market_cap >= 0),

    alert VARCHAR(20) NOT NULL
        CHECK (
            alert IN (
                'NORMAL',
                'MODERATE',
                'SPIKE_ALERT'
            )
        ),

    source_timestamp TIMESTAMPTZ NOT NULL,

    fetched_at TIMESTAMPTZ NOT NULL,

    recorded_at TIMESTAMPTZ NOT NULL,

    stored_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (
        ask_price IS NULL
        OR bid_price IS NULL
        OR ask_price >= bid_price
    ),

    CONSTRAINT unique_price_observation
        UNIQUE (
            symbol,
            source,
            currency,
            recorded_at
        )
);


-- =====================================================
-- TABLE 3: REJECTED RECORDS
-- =====================================================

CREATE TABLE IF NOT EXISTS rejected_records (

    id BIGSERIAL PRIMARY KEY,

    batch_id UUID NOT NULL
        REFERENCES batches(batch_id),

    record_index INTEGER NOT NULL
        CHECK (record_index >= 0),

    source VARCHAR(32),

    symbol VARCHAR(32),

    reason TEXT NOT NULL,

    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT unique_rejected_record
        UNIQUE (batch_id, record_index)
);


-- =====================================================
-- INDEXES FOR EFFICIENT DATA RETRIEVAL
-- =====================================================

CREATE INDEX IF NOT EXISTS idx_prices_symbol_time
ON crypto_prices (
    symbol,
    source_timestamp DESC
);


CREATE INDEX IF NOT EXISTS idx_prices_source_time
ON crypto_prices (
    source,
    source_timestamp DESC
);


CREATE INDEX IF NOT EXISTS idx_prices_batch
ON crypto_prices (batch_id);


CREATE INDEX IF NOT EXISTS idx_batches_status
ON batches (
    status,
    created_at DESC
);


CREATE INDEX IF NOT EXISTS idx_rejected_batch
ON rejected_records (batch_id);


COMMIT;
