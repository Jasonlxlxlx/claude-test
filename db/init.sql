-- NQ Futures Database Schema

-- Tick-level data
CREATE TABLE IF NOT EXISTS ticks (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(10)      NOT NULL DEFAULT 'NQ',
    timestamp   TIMESTAMPTZ      NOT NULL,
    price       DOUBLE PRECISION NOT NULL,
    size        INTEGER          NOT NULL DEFAULT 1,
    side        VARCHAR(4),  -- 'bid' | 'ask' | 'trade'
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_ticks_symbol_ts ON ticks (symbol, timestamp DESC);

-- OHLCV bars (1-minute)
CREATE TABLE IF NOT EXISTS bars_1m (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(10)      NOT NULL DEFAULT 'NQ',
    timestamp   TIMESTAMPTZ      NOT NULL,
    open        DOUBLE PRECISION NOT NULL,
    high        DOUBLE PRECISION NOT NULL,
    low         DOUBLE PRECISION NOT NULL,
    close       DOUBLE PRECISION NOT NULL,
    volume      BIGINT           NOT NULL DEFAULT 0,
    vwap        DOUBLE PRECISION,
    trade_count INTEGER          DEFAULT 0,
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, timestamp)
);

CREATE INDEX idx_bars1m_symbol_ts ON bars_1m (symbol, timestamp DESC);

-- OHLCV bars (5-minute)
CREATE TABLE IF NOT EXISTS bars_5m (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(10)      NOT NULL DEFAULT 'NQ',
    timestamp   TIMESTAMPTZ      NOT NULL,
    open        DOUBLE PRECISION NOT NULL,
    high        DOUBLE PRECISION NOT NULL,
    low         DOUBLE PRECISION NOT NULL,
    close       DOUBLE PRECISION NOT NULL,
    volume      BIGINT           NOT NULL DEFAULT 0,
    vwap        DOUBLE PRECISION,
    trade_count INTEGER          DEFAULT 0,
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, timestamp)
);

CREATE INDEX idx_bars5m_symbol_ts ON bars_5m (symbol, timestamp DESC);

-- Computed indicators
CREATE TABLE IF NOT EXISTS indicators (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(10)      NOT NULL DEFAULT 'NQ',
    timestamp   TIMESTAMPTZ      NOT NULL,
    timeframe   VARCHAR(5)       NOT NULL DEFAULT '1m',  -- '1m' | '5m'
    -- Moving Averages
    ema_9       DOUBLE PRECISION,
    ema_21      DOUBLE PRECISION,
    sma_50      DOUBLE PRECISION,
    sma_200     DOUBLE PRECISION,
    -- Momentum
    rsi_14      DOUBLE PRECISION,
    macd        DOUBLE PRECISION,
    macd_signal DOUBLE PRECISION,
    macd_hist   DOUBLE PRECISION,
    -- Volatility
    bb_upper    DOUBLE PRECISION,
    bb_middle   DOUBLE PRECISION,
    bb_lower    DOUBLE PRECISION,
    atr_14      DOUBLE PRECISION,
    -- Volume
    obv         DOUBLE PRECISION,
    vwap_ind    DOUBLE PRECISION,
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    UNIQUE (symbol, timestamp, timeframe)
);

CREATE INDEX idx_indicators_symbol_ts ON indicators (symbol, timestamp DESC, timeframe);

-- Order log (for auto-trading)
CREATE TABLE IF NOT EXISTS orders (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(10)      NOT NULL DEFAULT 'NQ',
    side        VARCHAR(4)       NOT NULL,  -- 'buy' | 'sell'
    order_type  VARCHAR(10)      NOT NULL,  -- 'market' | 'limit' | 'stop'
    quantity    INTEGER          NOT NULL,
    price       DOUBLE PRECISION,
    stop_price  DOUBLE PRECISION,
    status      VARCHAR(20)      NOT NULL DEFAULT 'pending',
    -- 'pending' | 'submitted' | 'filled' | 'partial' | 'cancelled' | 'rejected'
    filled_price    DOUBLE PRECISION,
    filled_quantity INTEGER          DEFAULT 0,
    broker_order_id VARCHAR(100),
    strategy        VARCHAR(50),
    notes           TEXT,
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_orders_status ON orders (status, created_at DESC);

-- Positions
CREATE TABLE IF NOT EXISTS positions (
    id          BIGSERIAL PRIMARY KEY,
    symbol      VARCHAR(10)      NOT NULL DEFAULT 'NQ',
    side        VARCHAR(5)       NOT NULL,  -- 'long' | 'short' | 'flat'
    quantity    INTEGER          NOT NULL DEFAULT 0,
    avg_price   DOUBLE PRECISION NOT NULL DEFAULT 0,
    unrealized_pnl DOUBLE PRECISION DEFAULT 0,
    realized_pnl   DOUBLE PRECISION DEFAULT 0,
    updated_at  TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);
