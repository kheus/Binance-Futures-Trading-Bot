-- Tables of the light mode (SQLite). Same columns as schema.sql, without the tables and migrations
-- that only the legacy LSTM strategy needs.
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, quantity REAL, price REAL, status TEXT,
    timestamp TIMESTAMPTZ, client_order_id TEXT);
CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY, order_id TEXT, symbol TEXT, side TEXT, quantity REAL, price REAL, exit_price REAL,
    stop_loss REAL, take_profit REAL, timestamp TIMESTAMPTZ, pnl REAL, is_trailing BOOLEAN,
    trade_id TEXT UNIQUE NOT NULL, status TEXT DEFAULT 'new', strategy TEXT, closed_at TIMESTAMPTZ);
CREATE INDEX IF NOT EXISTS idx_trades_timestamp ON trades(timestamp);
CREATE TABLE IF NOT EXISTS price_data (
    id INTEGER PRIMARY KEY, symbol TEXT, timestamp INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL,
    UNIQUE(symbol, timestamp));
CREATE INDEX IF NOT EXISTS idx_price_data_timestamp ON price_data(timestamp);
CREATE TABLE IF NOT EXISTS metrics (
    id INTEGER PRIMARY KEY, symbol TEXT, timestamp INTEGER, rsi REAL, macd REAL, adx REAL, ema20 REAL, ema50 REAL,
    atr REAL, UNIQUE(symbol, timestamp));
CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY, symbol TEXT, timestamp INTEGER, signal_type TEXT, side TEXT, price REAL, entry_price REAL,
    close_price REAL, quantity REAL, created_at TIMESTAMPTZ, confidence_score REAL, confidence REAL, strategy TEXT,
    strategy_mode TEXT, status TEXT, evaluated BOOLEAN DEFAULT FALSE, outcome TEXT, UNIQUE(symbol, timestamp));
