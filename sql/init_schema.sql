-- ============================================================================
-- Payment Analytics – PostgreSQL Schema
-- ============================================================================
-- This schema stores the output of the Flink streaming analytics jobs so that
-- Grafana (or any BI tool) can build real‑time dashboards on top of it.
-- ============================================================================

-- 1.  Per‑Merchant Authorisation Rate (latest snapshot)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS merchant_auth_rates (
    id              BIGSERIAL PRIMARY KEY,
    merchant_id     VARCHAR(100) NOT NULL,
    total_attempts  BIGINT NOT NULL DEFAULT 0,
    successful_auths BIGINT NOT NULL DEFAULT 0,
    auth_rate       DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (merchant_id)
);

-- 2.  Per‑Bank Authorisation Rate (latest snapshot)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bank_auth_rates (
    id              BIGSERIAL PRIMARY KEY,
    issuer_bank     VARCHAR(100) NOT NULL,
    total_attempts  BIGINT NOT NULL DEFAULT 0,
    successful_auths BIGINT NOT NULL DEFAULT 0,
    auth_rate       DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (issuer_bank)
);

-- 3.  Decline Analysis (per merchant × bank)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS decline_analysis (
    id              BIGSERIAL PRIMARY KEY,
    merchant_id     VARCHAR(100) NOT NULL,
    issuer_bank     VARCHAR(100) NOT NULL,
    decline_category VARCHAR(10) NOT NULL,   -- 'soft', 'hard', 'unknown'
    soft_declines   BIGINT NOT NULL DEFAULT 0,
    hard_declines   BIGINT NOT NULL DEFAULT 0,
    total_declines  BIGINT NOT NULL DEFAULT 0,
    soft_ratio      DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (merchant_id, issuer_bank)
);

-- 4.  Merchant Window Stats (5‑min tumbling aggregates)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS merchant_window_stats (
    id              BIGSERIAL PRIMARY KEY,
    merchant_id     VARCHAR(100) NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    total_events    INT NOT NULL DEFAULT 0,
    auth_attempts   INT NOT NULL DEFAULT 0,
    approvals       INT NOT NULL DEFAULT 0,
    auth_rate       DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    declines        INT NOT NULL DEFAULT 0,
    soft_declines   INT NOT NULL DEFAULT 0,
    hard_declines   INT NOT NULL DEFAULT 0,
    soft_decline_ratio DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    captures        INT NOT NULL DEFAULT 0,
    reversals       INT NOT NULL DEFAULT 0,
    capture_rate    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    total_amount    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    unique_banks    INT NOT NULL DEFAULT 0,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_merchant_window_merchant
    ON merchant_window_stats (merchant_id, window_start DESC);

-- 5.  Bank Window Stats (5‑min tumbling aggregates)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bank_window_stats (
    id              BIGSERIAL PRIMARY KEY,
    issuer_bank     VARCHAR(100) NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    total_events    INT NOT NULL DEFAULT 0,
    auth_attempts   INT NOT NULL DEFAULT 0,
    approvals       INT NOT NULL DEFAULT 0,
    auth_rate       DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    declines        INT NOT NULL DEFAULT 0,
    soft_declines   INT NOT NULL DEFAULT 0,
    hard_declines   INT NOT NULL DEFAULT 0,
    soft_decline_ratio DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    captures        INT NOT NULL DEFAULT 0,
    reversals       INT NOT NULL DEFAULT 0,
    total_amount    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    unique_merchants INT NOT NULL DEFAULT 0,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bank_window_bank
    ON bank_window_stats (issuer_bank, window_start DESC);

-- 6.  Payment Funnel Analysis (per‑merchant snapshots)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS payment_funnel (
    id              BIGSERIAL PRIMARY KEY,
    merchant_id     VARCHAR(100) NOT NULL,
    authorizations  BIGINT NOT NULL DEFAULT 0,
    captures        BIGINT NOT NULL DEFAULT 0,
    reversals       BIGINT NOT NULL DEFAULT 0,
    auth_to_capture_rate    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    capture_to_reversal_rate DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    overall_conversion       DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (merchant_id)
);

-- 7.  Fraud / Anomaly Alerts
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS anomaly_alerts (
    id              BIGSERIAL PRIMARY KEY,
    alert_type      VARCHAR(50) NOT NULL,    -- velocity_check, bank_anomaly, double_capture
    severity        VARCHAR(10) NOT NULL,    -- LOW, MEDIUM, HIGH, CRITICAL
    merchant_id     VARCHAR(100),
    issuer_bank     VARCHAR(100),
    payment_id      VARCHAR(100),
    message         TEXT NOT NULL,
    details         JSONB,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alerts_severity
    ON anomaly_alerts (severity, detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_type
    ON anomaly_alerts (alert_type, detected_at DESC);