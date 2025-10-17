#!/bin/bash

set -e

echo "🗄️  Initializing ClickHouse Schema for TradeFlow..."

# Create SQL file
cat > /tmp/clickhouse-schema.sql << 'EOF'
CREATE DATABASE IF NOT EXISTS tradeflow;
USE tradeflow;

CREATE TABLE IF NOT EXISTS trades (
    timestamp DateTime64(3),
    exchange String,
    symbol String,
    price Decimal(18,8),
    quantity Decimal(18,8),
    aggregate_trade_id UInt64,
    trade_time DateTime64(3),
    is_long_trade UInt8
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, exchange, timestamp);

CREATE TABLE IF NOT EXISTS quotes (
    timestamp DateTime64(3),
    exchange String,
    symbol String,
    start_time DateTime64(3),
    close_time DateTime64(3),
    interval String,
    open_price Decimal(18,8),
    close_price Decimal(18,8),
    high_price Decimal(18,8),
    low_price Decimal(18,8),
    base_volume Decimal(18,8),
    quote_volume Decimal(18,8),
    number_of_trades UInt32,
    is_closed UInt8,
    taker_buy_base_volume Decimal(18,8),
    taker_buy_quote_volume Decimal(18,8)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, exchange, interval, timestamp);

CREATE TABLE IF NOT EXISTS orderbook_updates (
    timestamp DateTime64(3),
    exchange String,
    symbol String,
    update_id UInt64,
    transaction_time DateTime64(3),
    best_bid_price Decimal(18,8),
    best_bid_qty Decimal(18,8),
    best_ask_price Decimal(18,8),
    best_ask_qty Decimal(18,8)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, exchange, timestamp);

CREATE TABLE IF NOT EXISTS enriched_trades (
    timestamp DateTime64(3),
    exchange String,
    symbol String,
    price Decimal(18,8),
    quantity Decimal(18,8),
    aggregate_trade_id UInt64,
    trade_time DateTime64(3),
    is_long_trade UInt8,
    vwap_1m Decimal(18,8),
    spread Decimal(18,8),
    volume_bucket String,
    buy_pressure_ratio Decimal(10,4),
    price_momentum Decimal(10,4),
    volatility_score Decimal(10,4),
    anomaly_score Decimal(10,4)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, exchange, timestamp);

CREATE TABLE IF NOT EXISTS candles (
    timestamp DateTime64(3),
    symbol String,
    exchange String,
    period String,
    open Decimal(18,8),
    high Decimal(18,8),
    low Decimal(18,8),
    close Decimal(18,8),
    volume Decimal(18,8),
    trade_count UInt32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, period, timestamp);

CREATE TABLE IF NOT EXISTS tickers (
    timestamp DateTime64(3),
    exchange String,
    symbol String,
    price_change Decimal(18,8),
    price_change_percent Decimal(10,4),
    last_price Decimal(18,8),
    open_price Decimal(18,8),
    high_price Decimal(18,8),
    low_price Decimal(18,8),
    base_volume Decimal(18,8),
    quote_volume Decimal(18,8),
    number_of_trades UInt64
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, exchange, timestamp);

CREATE TABLE IF NOT EXISTS risk_alerts (
    timestamp DateTime64(3),
    rule_id String,
    rule_name String,
    severity Enum('LOW' = 1, 'MEDIUM' = 2, 'HIGH' = 3, 'CRITICAL' = 4),
    symbol String,
    message String,
    context String
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (timestamp, severity);

CREATE TABLE IF NOT EXISTS arbitrage_opportunities (
    timestamp DateTime64(3),
    symbol String,
    exchange_buy String,
    exchange_sell String,
    price_buy Decimal(18,8),
    price_sell Decimal(18,8),
    spread_percent Decimal(10,4),
    potential_profit Decimal(18,8)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (timestamp, spread_percent);

-- VWAP 1-minute: Store components for calculation on query
-- Query: SELECT minute, symbol, exchange, weighted_price_sum / total_volume as vwap FROM vwap_1m
CREATE MATERIALIZED VIEW IF NOT EXISTS vwap_1m
ENGINE = SummingMergeTree()
ORDER BY (symbol, exchange, minute)
AS SELECT
    toStartOfMinute(timestamp) as minute,
    symbol,
    exchange,
    sum(price * quantity) as weighted_price_sum,
    sum(quantity) as total_volume,
    count() as trade_count,
    min(price) as low_price,
    max(price) as high_price
FROM trades
GROUP BY minute, symbol, exchange;

-- VWAP 5-minute: Store components for calculation on query
-- Query: SELECT period, symbol, exchange, weighted_price_sum / total_volume as vwap FROM vwap_5m
CREATE MATERIALIZED VIEW IF NOT EXISTS vwap_5m
ENGINE = SummingMergeTree()
ORDER BY (symbol, exchange, period)
AS SELECT
    toStartOfFiveMinute(timestamp) as period,
    symbol,
    exchange,
    sum(price * quantity) as weighted_price_sum,
    sum(quantity) as total_volume,
    count() as trade_count,
    min(price) as low_price,
    max(price) as high_price
FROM trades
GROUP BY period, symbol, exchange;

-- VWAP 1-hour: Store components for calculation on query
-- Query: SELECT hour, symbol, exchange, weighted_price_sum / total_volume as vwap FROM vwap_1h
CREATE MATERIALIZED VIEW IF NOT EXISTS vwap_1h
ENGINE = SummingMergeTree()
ORDER BY (symbol, exchange, hour)
AS SELECT
    toStartOfHour(timestamp) as hour,
    symbol,
    exchange,
    sum(price * quantity) as weighted_price_sum,
    sum(quantity) as total_volume,
    count() as trade_count,
    min(price) as low_price,
    max(price) as high_price
FROM trades
GROUP BY hour, symbol, exchange;

-- Spread analysis: Store components for calculation on query
-- Query: SELECT minute, symbol, exchange, spread_sum / sample_count as avg_spread FROM spread_analysis
CREATE MATERIALIZED VIEW IF NOT EXISTS spread_analysis
ENGINE = SummingMergeTree()
ORDER BY (symbol, exchange, minute)
AS SELECT
    toStartOfMinute(timestamp) as minute,
    symbol,
    exchange,
    sum(best_ask_price - best_bid_price) as spread_sum,
    sum((best_ask_price - best_bid_price) / best_bid_price * 100) as spread_percent_sum,
    count() as sample_count
FROM orderbook_updates
GROUP BY minute, symbol, exchange;

-- Latest orderbook quotes (best bid/ask snapshot)
-- Renamed from orderbook_depth for clarity - this shows L1 data, not full depth
CREATE MATERIALIZED VIEW IF NOT EXISTS latest_quotes
ENGINE = ReplacingMergeTree(timestamp)
ORDER BY (symbol, exchange)
AS SELECT
    symbol,
    exchange,
    timestamp,
    best_bid_qty,
    best_ask_qty,
    best_bid_price,
    best_ask_price,
    (best_bid_price + best_ask_price) / 2 as mid_price,
    best_ask_price - best_bid_price as spread,
    (best_ask_price - best_bid_price) / best_bid_price * 100 as spread_percent
FROM orderbook_updates;

CREATE MATERIALIZED VIEW IF NOT EXISTS volume_by_exchange
ENGINE = SummingMergeTree()
ORDER BY (hour, exchange, symbol)
AS SELECT
    toStartOfHour(timestamp) as hour,
    exchange, symbol,
    sum(quantity) as total_volume,
    count() as trade_count
FROM trades
GROUP BY hour, exchange, symbol;

-- Price volatility: Store components for stddev calculation on query
-- Query: SELECT hour, symbol, sqrt((price_squared_sum / trade_count) - pow(price_sum / trade_count, 2)) as price_stddev FROM price_volatility
CREATE MATERIALIZED VIEW IF NOT EXISTS price_volatility
ENGINE = SummingMergeTree()
ORDER BY (symbol, hour)
AS SELECT
    toStartOfHour(timestamp) as hour,
    symbol,
    sum(price) as price_sum,
    sum(price * price) as price_squared_sum,
    count() as trade_count,
    min(price) as min_price,
    max(price) as max_price
FROM trades
GROUP BY hour, symbol;

-- ============================================================================
-- CORE ANALYTICS VIEWS
-- ============================================================================

-- Trade size distribution: Categorize trades by notional value for whale detection
-- Buckets: tiny (<$1k), small ($1k-$10k), medium ($10k-$100k), large ($100k-$1M), whale (>$1M)
CREATE MATERIALIZED VIEW IF NOT EXISTS trade_size_distribution
ENGINE = SummingMergeTree()
ORDER BY (symbol, exchange, hour, size_bucket)
AS SELECT
    toStartOfHour(timestamp) as hour,
    symbol,
    exchange,
    multiIf(
        quantity * price < 1000, 'tiny',
        quantity * price < 10000, 'small',
        quantity * price < 100000, 'medium',
        quantity * price < 1000000, 'large',
        'whale'
    ) as size_bucket,
    count() as trade_count,
    sum(quantity) as total_volume,
    sum(quantity * price) as total_notional
FROM trades
GROUP BY hour, symbol, exchange, size_bucket;

-- Order book imbalance: Analyze bid/ask volume imbalance for liquidity and pressure indicators
-- Positive imbalance = more bids (buying pressure), Negative = more asks (selling pressure)
CREATE MATERIALIZED VIEW IF NOT EXISTS orderbook_imbalance
ENGINE = SummingMergeTree()
ORDER BY (symbol, exchange, minute)
AS SELECT
    toStartOfMinute(timestamp) as minute,
    symbol,
    exchange,
    sum(best_bid_qty) as total_bid_volume,
    sum(best_ask_qty) as total_ask_volume,
    sum(best_bid_qty - best_ask_qty) as volume_imbalance_sum,
    count() as sample_count
FROM orderbook_updates
GROUP BY minute, symbol, exchange;

-- Market activity heatmap: 5-minute buckets showing trade activity, buy/sell ratios
-- Useful for visualizing market activity patterns and order flow
CREATE MATERIALIZED VIEW IF NOT EXISTS market_activity_5m
ENGINE = SummingMergeTree()
ORDER BY (period, symbol, exchange)
AS SELECT
    toStartOfFiveMinute(timestamp) as period,
    symbol,
    exchange,
    count() as trade_count,
    sum(quantity) as total_volume,
    sum(quantity * price) as notional_volume,
    countIf(is_long_trade = 1) as buy_count,
    countIf(is_long_trade = 0) as sell_count,
    sumIf(quantity, is_long_trade = 1) as buy_volume,
    sumIf(quantity, is_long_trade = 0) as sell_volume
FROM trades
GROUP BY period, symbol, exchange;

-- Risk alerts summary: Aggregate alerts by hour, severity, symbol for trending and analysis
CREATE MATERIALIZED VIEW IF NOT EXISTS risk_alerts_summary
ENGINE = SummingMergeTree()
ORDER BY (hour, severity, symbol, rule_id)
AS SELECT
    toStartOfHour(timestamp) as hour,
    severity,
    symbol,
    rule_id,
    count() as alert_count
FROM risk_alerts
GROUP BY hour, severity, symbol, rule_id;

-- Arbitrage opportunities summary: Aggregate detected opportunities for analytics
-- Shows frequency and profitability of arbitrage opportunities by symbol
CREATE MATERIALIZED VIEW IF NOT EXISTS arbitrage_stats
ENGINE = SummingMergeTree()
ORDER BY (hour, symbol)
AS SELECT
    toStartOfHour(timestamp) as hour,
    symbol,
    count() as opportunity_count,
    sum(spread_percent) as spread_percent_sum,
    max(spread_percent) as max_spread_percent,
    sum(potential_profit) as total_potential_profit
FROM arbitrage_opportunities
GROUP BY hour, symbol;
EOF

echo "Uploading schema to ClickHouse..."
kubectl cp /tmp/clickhouse-schema.sql tradeflow/clickhouse-0:/tmp/schema.sql

echo "Executing schema..."
kubectl exec -n tradeflow clickhouse-0 -- clickhouse-client --multiquery --queries-file /tmp/schema.sql

echo ""
echo "✅ ClickHouse schema initialized!"
echo ""
echo "📊 Tables:"
kubectl exec -n tradeflow clickhouse-0 -- clickhouse-client --query "SHOW TABLES FROM tradeflow"

rm /tmp/clickhouse-schema.sql
