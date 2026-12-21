-- File: src/database/schema.sql
-- Drop unused table
DROP TABLE IF EXISTS price_history;

-- Create orders table (never dropped: it holds the order history)
CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(64) PRIMARY KEY,
    symbol VARCHAR(20),
    side VARCHAR(10),
    quantity DECIMAL,
    price DECIMAL,
    status VARCHAR(20),
    timestamp TIMESTAMP WITH TIME ZONE,
    client_order_id VARCHAR(255)
);
CREATE INDEX IF NOT EXISTS idx_orders_symbol ON orders(symbol);
CREATE INDEX IF NOT EXISTS idx_orders_timestamp ON orders(timestamp);

-- Create trades table
CREATE TABLE IF NOT EXISTS trades (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR(64),
    symbol VARCHAR(20),
    side VARCHAR(10),
    quantity DECIMAL,
    price DECIMAL,
    exit_price DECIMAL,
    stop_loss DECIMAL,
    take_profit DECIMAL,
    timestamp TIMESTAMP WITH TIME ZONE,
    pnl DECIMAL,
    is_trailing BOOLEAN,
    trade_id VARCHAR(64) UNIQUE NOT NULL,
    status VARCHAR(20) DEFAULT 'new'
);
CREATE INDEX IF NOT EXISTS idx_trades_timestamp ON trades(timestamp);
-- strategy: which strategy opened the trade (NULL = before this column existed).
-- closed_at: when the close was booked (the dashboard's equity curve is drawn over it).
ALTER TABLE trades ADD COLUMN IF NOT EXISTS strategy VARCHAR(30);
ALTER TABLE trades ADD COLUMN IF NOT EXISTS closed_at TIMESTAMP WITH TIME ZONE;
CREATE INDEX IF NOT EXISTS idx_trades_trade_id ON trades(trade_id);

-- Migration for existing trades table (add exit_price and trade_id if missing)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'trades' AND column_name = 'exit_price') THEN
        ALTER TABLE trades ADD COLUMN exit_price DECIMAL;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'trades' AND column_name = 'trade_id') THEN
        ALTER TABLE trades ADD COLUMN trade_id VARCHAR(64) UNIQUE;
        UPDATE trades SET trade_id = order_id WHERE trade_id IS NULL;
        ALTER TABLE trades ALTER COLUMN trade_id SET NOT NULL;
    END IF;
END $$;

-- Create price_data table
CREATE TABLE IF NOT EXISTS price_data (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20),
    timestamp BIGINT,
    open DECIMAL,
    high DECIMAL,
    low DECIMAL,
    close DECIMAL,
    volume DECIMAL,
    UNIQUE(symbol, timestamp)
);
CREATE INDEX IF NOT EXISTS idx_price_data_symbol ON price_data(symbol);
CREATE INDEX IF NOT EXISTS idx_price_data_timestamp ON price_data(timestamp);

-- Create metrics table
CREATE TABLE IF NOT EXISTS metrics (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20),
    timestamp BIGINT,
    rsi DECIMAL,
    macd DECIMAL,
    adx DECIMAL,
    ema20 DECIMAL,
    ema50 DECIMAL,
    atr DECIMAL
);
CREATE INDEX IF NOT EXISTS idx_metrics_symbol ON metrics(symbol);
CREATE INDEX IF NOT EXISTS idx_metrics_timestamp ON metrics(timestamp);
-- insert_metrics uses ON CONFLICT (symbol, timestamp): that needs a unique index, without
-- which every metrics insert failed. If old duplicate rows prevent creating it, skip (and say so)
-- rather than deleting data.
DO $$
BEGIN
    CREATE UNIQUE INDEX IF NOT EXISTS uq_metrics_symbol_timestamp ON metrics(symbol, timestamp);
EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'metrics has duplicate (symbol, timestamp) rows - unique index not created';
END $$;

-- Create signals table
CREATE TABLE IF NOT EXISTS signals (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20),
    timestamp BIGINT,
    signal_type VARCHAR(20),
    price DECIMAL,
    created_at TIMESTAMP WITH TIME ZONE,
    confidence_score DECIMAL,
    strategy VARCHAR(50),
    UNIQUE(symbol, timestamp)
);
-- Columns the code writes/reads that older versions of this file lacked (the live DB already
-- has them; IF NOT EXISTS makes this a no-op there).
ALTER TABLE signals ADD COLUMN IF NOT EXISTS status VARCHAR(20);
ALTER TABLE signals ADD COLUMN IF NOT EXISTS quantity DECIMAL;
ALTER TABLE signals ADD COLUMN IF NOT EXISTS strategy_mode VARCHAR(20);
ALTER TABLE signals ADD COLUMN IF NOT EXISTS confidence DOUBLE PRECISION;
CREATE INDEX IF NOT EXISTS idx_signals_symbol ON signals(symbol);
CREATE INDEX IF NOT EXISTS idx_signals_timestamp ON signals(timestamp);

-- Create training_data table
CREATE TABLE IF NOT EXISTS training_data (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(20) NOT NULL,
    timestamp BIGINT NOT NULL,
    prediction FLOAT,
    action VARCHAR(20),
    price FLOAT,
    indicators JSONB,
    market_context JSONB,
    market_direction INTEGER,
    price_change_pct FLOAT,
    prediction_correct BOOLEAN,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    created_at_real TIMESTAMP DEFAULT NOW(),
    updated_at BIGINT,  -- epoch milliseconds: what db_handler/tracker write (matches the existing live DB)
    UNIQUE(symbol, timestamp)
);
CREATE INDEX IF NOT EXISTS idx_training_data_symbol ON training_data(symbol);
CREATE INDEX IF NOT EXISTS idx_training_data_timestamp ON training_data(timestamp);

-- Ajouts pour aligner avec evaluate_signals
ALTER TABLE signals ADD COLUMN IF NOT EXISTS side VARCHAR(10);
ALTER TABLE signals ADD COLUMN IF NOT EXISTS entry_price DECIMAL;
ALTER TABLE signals ADD COLUMN IF NOT EXISTS close_price DECIMAL;
ALTER TABLE signals ADD COLUMN IF NOT EXISTS evaluated BOOLEAN DEFAULT FALSE;
ALTER TABLE signals ADD COLUMN IF NOT EXISTS outcome VARCHAR(10);

-- Mise à jour des données existantes (pour les signaux déjà insérés)
UPDATE signals 
SET entry_price = price,
    side = UPPER(signal_type)
WHERE entry_price IS NULL;

-- Index supplémentaires si nécessaire
CREATE INDEX IF NOT EXISTS idx_signals_evaluated ON signals(evaluated);

-- Drawdown guard state (src/risk/drawdown_guard.py). One row; survives restarts.
CREATE TABLE IF NOT EXISTS risk_guard (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    capital NUMERIC NOT NULL,
    anchor_bot_equity NUMERIC NOT NULL,
    anchor_wallet NUMERIC NOT NULL,
    anchor_time BIGINT NOT NULL,
    net_transfers NUMERIC NOT NULL DEFAULT 0,
    last_transfer_time BIGINT NOT NULL,
    peak_equity NUMERIC NOT NULL,
    bot_equity NUMERIC,
    drawdown NUMERIC,
    tier TEXT NOT NULL DEFAULT 'normal',
    halted BOOLEAN NOT NULL DEFAULT FALSE,
    halted_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Guard history: tier changes, halts, manual resumes (with the operator's reason).
CREATE TABLE IF NOT EXISTS risk_events (
    id SERIAL PRIMARY KEY,
    time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event TEXT NOT NULL,
    detail TEXT
);
