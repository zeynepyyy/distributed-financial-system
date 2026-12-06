-- Initial Financial Database Schema

CREATE TABLE IF NOT EXISTS wallets (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR(64) UNIQUE NOT NULL,
    balance NUMERIC(15, 2) NOT NULL DEFAULT 0.00,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS wallet_transactions (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64) UNIQUE NOT NULL,
    wallet_id BIGINT REFERENCES wallets(id),
    amount NUMERIC(15, 2) NOT NULL,
    type VARCHAR(32) NOT NULL, -- RESERVE, DEDUCT, REFUND, DEPOSIT
    status VARCHAR(32) NOT NULL, -- PENDING, COMPLETED, FAILED, COMPENSATED
    lock_type VARCHAR(32) NOT NULL, -- OPTIMISTIC, PESSIMISTIC, REDIS
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id BIGSERIAL PRIMARY KEY,
    aggregate_type VARCHAR(64) NOT NULL,
    aggregate_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS processed_events (
    idempotency_key VARCHAR(128) PRIMARY KEY,
    payment_id VARCHAR(64) NOT NULL,
    command_type VARCHAR(32) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Indexing for fast lookups
CREATE INDEX IF NOT EXISTS idx_wallets_user_id ON wallets(user_id);
CREATE INDEX IF NOT EXISTS idx_transactions_wallet_id ON wallet_transactions(wallet_id);
CREATE INDEX IF NOT EXISTS idx_outbox_created_at ON outbox_events(created_at);

-- 1. High Contention Test Account (Target of 1,000 concurrent requests)
INSERT INTO wallets (user_id, balance, version)
VALUES ('target-account-high-contention', 1000000.00, 0)
ON CONFLICT (user_id) DO NOTHING;

-- 2. Low Contention Test Accounts (1,000 distributed accounts)
INSERT INTO wallets (user_id, balance, version)
SELECT 
    'user-' || i,
    10000.00,
    0
FROM generate_series(1, 1000) AS i
ON CONFLICT (user_id) DO NOTHING;
