# TradeFlow - Real-Time Trading Analytics Platform

## Project Overview
A comprehensive, production-ready event-driven cryptocurrency trading analytics platform showcasing modern Java and cloud-native technologies. This is a **showcase/portfolio project** designed to demonstrate architectural patterns and technology integration rather than production optimization.

### Technologies Demonstrated
- **Real-time WebSocket** ingestion from Binance
- **Reactive programming** with Project Reactor
- **Event streaming** with Apache Kafka + Schema Registry
- **Stream processing** with Kafka Streams (windowed aggregations)
- **Java 25** with cutting-edge features (records, sealed interfaces, pattern matching)
- **Micronaut 4.x** reactive microservices framework
- **DSL implementation** with ANTLR 4 (trading rules engine)
- **OLAP database** integration with ClickHouse
- **K3s/Kubernetes-native** deployment with full observability
- **Native image** support with GraalVM
- **CQRS pattern** with separate read/write models
- **REST API** with reactive endpoints and OpenAPI documentation

## Status & Disclaimer

**Note:** While all services have been implemented, the **Risk Engine** and **Analytics Query Service** are still in progress and have not been thoroughly tested. These components may not work correctly in all scenarios and should be considered experimental at this stage.

## Core Architecture

### Complete Data Pipeline (Fully Implemented)
```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         TRADEFLOW EVENT PIPELINE                              │
└──────────────────────────────────────────────────────────────────────────────┘

  Binance WebSocket API
         │
         ↓
  ┌─────────────────┐
  │ Market Gateway  │ ──► Kafka: market-events (Avro)
  │  - WS Client    │     [Trade, Quote, OrderBookUpdate, Ticker]
  │  - Circuit Breaker
  └─────────────────┘
         │
         ↓
  ┌─────────────────┐
  │ Trade Processor │ ◄── Kafka: market-events
  │  - Enrichment   │ ──► Kafka: enriched-trades (Avro)
  │  - VWAP/Spread  │ ──► ClickHouse: enriched_trades
  │  - Anomalies    │     [EnrichedTrade with analytics]
  │  - Redis Cache  │
  └─────────────────┘
         │
         ↓
  ┌──────────────────────┐
  │ Aggregation Service  │ ◄── Kafka: enriched-trades
  │  - Kafka Streams     │ ──► Kafka: candles-1m, candles-5m, candles-1h
  │  - Windowed Aggs     │ ──► ClickHouse: candles
  │  - Tumbling Windows  │     [OHLCV data]
  └──────────────────────┘
         │
         ↓
  ┌─────────────────┐
  │ Risk Engine     │ ◄── Kafka: enriched-trades
  │  - ANTLR DSL    │ ──► Kafka: risk-alerts
  │  - Rule Eval    │ ──► ClickHouse: risk_alerts
  │  - CEP          │     [Alert events from DSL rules]
  └─────────────────┘

         │
         ↓
  ┌──────────────────────┐
  │ Analytics Query API  │ ◄── ClickHouse (read-only)
  │  - REST Endpoints    │     • enriched_trades
  │  - Reactive Queries  │     • candles
  │  - OpenAPI/Swagger   │     • risk_alerts
  │  - Multi-source      │     • Materialized views
  └──────────────────────┘
         │
         ↓
    JSON/REST API
    (Reactive Flux<T>)
```

### Architecture Patterns
- **Event-Driven**: All services communicate via Kafka topics
- **CQRS**: Separate write (processors) and read (query API) models
- **Reactive**: Non-blocking I/O throughout the entire pipeline
- **Schema Evolution**: Avro with Schema Registry for backward compatibility
- **Microservices**: 5 independent services with clear boundaries
- **Cloud-Native**: Kubernetes deployment with health checks and metrics

## Microservices

### 1. Market Gateway Service (✅ Implemented)
- **Purpose**: WebSocket ingestion from Binance exchange
- **Input**: Binance WebSocket feeds (aggTrade, bookTicker, kline, ticker24hr)
- **Output**: Normalized `MarketEvent` to Kafka
- **Topics Published**: `market-events`
- **Technology Stack**:
  - Micronaut 4.9.4
  - Project Reactor & Reactor Netty
  - Reactive WebSocket client
  - Resilience4j circuit breaker
  - Kafka with Schema Registry
  - Avro serialization
- **Key Features**:
  - Reactive event streaming
  - Binance event mapping (4 event types)
  - Circuit breaker for resilience
  - Health checks (liveness/readiness)
  - Prometheus metrics
  - Auto-reconnect on connection failure
  - Native image support

### 2. Trade Processor Service (✅ Implemented)
- **Purpose**: Per-event real-time enrichment with stateful calculations
- **Input**: `market-events` topic
- **Output**: `enriched_trades` table (ClickHouse) + `enriched-trades` topic (Kafka)
- **Topics Consumed**: `market-events`
- **Topics Published**: `enriched-trades`
- **Technology Stack**:
  - Micronaut 4.x with Reactor
  - Reactor Kafka for reactive consumption
  - ClickHouse HTTP client (reactive)
  - Redis/Lettuce for caching
  - Resilience4j circuit breaker
- **Implemented Features**:
  - **Real-time VWAP calculation**: Rolling 1-minute window with in-memory sliding window
  - **Spread tracking**: Current bid-ask spread from Redis-cached orderbook state
  - **Volume classification**: Whale detection using configurable size buckets (tiny/small/medium/large/whale)
  - **Buy/Sell pressure**: Buy pressure ratio calculated from cumulative order flow
  - **Price momentum**: Short-term price movement indicators using exponential smoothing
  - **Volatility scoring**: Real-time volatility measurement via standard deviation
  - **Anomaly detection**: Statistical Z-score based outlier identification
  - **Dual publishing**: Reactive batch writes to ClickHouse + streaming to Kafka
  - **Enrichment pipeline**: Modular enrichment service with pluggable calculators
  - **State management**: Redis-based caching for orderbook and historical data
  - Health checks and Prometheus metrics

### 3. Aggregation Service (✅ Implemented)
- **Purpose**: Windowed stream aggregations using Kafka Streams
- **Input**: `enriched-trades` topic
- **Output**: `candles` table (ClickHouse) + candle topics
- **Topics Consumed**: `enriched-trades`
- **Topics Published**: `candles-1m`, `candles-5m`, `candles-1h`
- **Technology Stack**:
  - Apache Kafka Streams 3.9.1
  - Micronaut 4.x for service management
  - Custom Avro and JSON Serdes
  - Prometheus metrics integration
- **Implemented Features**:
  - **Kafka Streams topology**: Stateful stream processing with proper state stores
  - **Tumbling windows**: Time-based windows for 1-minute, 5-minute, and 1-hour intervals
  - **Candle aggregation**: OHLCV (Open, High, Low, Close, Volume) generation from enriched trades
  - **Custom accumulators**: CandleAccumulator for incremental aggregation
  - **Multiple output topics**: Separate topics for each time interval
  - **State management**: RocksDB-backed state stores for fault tolerance
  - **Exactly-once semantics**: Kafka Streams EOS configuration
  - **Health monitoring**: Custom health indicator for Kafka Streams state
  - **Metrics**: Stream processing metrics exposed via Prometheus
  - **Graceful shutdown**: Proper cleanup on service shutdown

### 4. Analytics Query Service (⚠️ In Progress)
- **Purpose**: Read-side REST API exposing ClickHouse analytics data
- **Input**: REST API requests (HTTP/JSON)
- **Output**: Reactive JSON responses (Flux<T>) from ClickHouse queries
- **Database**: ClickHouse (read-only reactive client)
- **Data Sources**:
  - `enriched_trades`: Real-time per-event metrics from Trade Processor
  - `candles`: Aggregated OHLCV from Aggregation Service
  - `risk_alerts`: Alerts from Risk Engine
  - Materialized views: Precomputed analytics
- **Technology Stack**:
  - Micronaut 4.x with Reactor
  - ClickHouse HTTP client (reactive)
  - OpenAPI/Swagger documentation
  - Jackson for JSON serialization
  - Micrometer for metrics
- **Implemented REST Endpoints**:
  - **VWAP Analytics** (`/api/v1/vwap/*`):
    - Historical VWAP time series
    - Current VWAP snapshots
    - VWAP comparisons across symbols
  - **Market Snapshots** (`/api/v1/market/*`):
    - Latest quotes (best bid/ask)
    - Orderbook pressure analysis
    - Arbitrage opportunities
  - **Advanced Analytics** (`/api/v1/analytics/*`):
    - Whale activity detection (large trade tracking)
    - Anomaly detection (statistical outliers)
    - Volume breakdown by exchange
    - Volatility rankings
    - Order flow analysis (buy/sell pressure trends)
    - Activity heatmaps for visualization
- **Features**:
  - **Reactive streams**: Non-blocking Flux<T> responses
  - **Flexible queries**: Configurable lookback periods, thresholds
  - **OpenAPI docs**: Auto-generated Swagger UI
  - **Health checks**: ClickHouse connectivity monitoring
  - **Metrics**: Request latency and throughput tracking

### 5. Risk Engine Service (⚠️ In Progress)
- **Purpose**: Execute custom trading rules via domain-specific language (DSL)
- **Input**: `enriched-trades` topic, DSL rule files
- **Output**: `risk-alerts` topic + ClickHouse `risk_alerts` table
- **Topics Consumed**: `enriched-trades`
- **Topics Published**: `risk-alerts`
- **Technology Stack**:
  - ANTLR 4.13.2 for DSL parsing
  - Custom interpreter/evaluator
  - Reactor Kafka for reactive consumption
  - Redis for rule state caching
  - ClickHouse for alert persistence
- **Implemented Features**:
  - **ANTLR-based DSL**: Full parser and lexer using TradingRule.g4 grammar
  - **Rule syntax**: `RULE "name" WHEN <condition> THEN <action>` format
  - **Supported conditions**:
    - Field comparisons: `volume > 1000`, `price >= 50000`
    - Function calls: `average(volume, 5m) * 3` for rolling averages
    - Logical operators: `AND`, `OR`, `NOT`
    - List membership: `exchange IN ["binance", "coinbase"]`
  - **Supported fields**: All EnrichedTrade fields (volume, price, spread, vwap, buyPressureRatio, priceMomentum, volatilityScore, anomalyScore, volumeBucket)
  - **Time windows**: 1m, 5m, 15m, 1h for aggregation functions
  - **Alert severities**: LOW, MEDIUM, HIGH, CRITICAL
  - **Rule evaluation**: Event-driven evaluation on each enriched trade
  - **Alert publishing**: Reactive publishing to Kafka + ClickHouse
  - **Health monitoring**: Rule evaluation metrics and health checks
  - **Modular design**: Separate parser, evaluator, and function components

## Event Types

### Base Market Events (✅ Implemented)
```java
public sealed interface MarketEvent
        permits Trade, Quote, OrderBookUpdate, Ticker {
    Instant eventTime();
    String exchange();
    String symbol();
}

// Aggregate trade event from Binance
public record Trade(
    Instant eventTime,
    String exchange,
    String symbol,
    Long aggregateTradeId,
    BigDecimal price,
    BigDecimal quantity,
    Instant tradeTime,
    Boolean isLongTrade           // true if buyer is market maker
) implements MarketEvent {}

// Kline/Candlestick event from Binance
public record Quote(
    Instant eventTime,
    String exchange,
    String symbol,
    Instant startTime,
    Instant closeTime,
    String interval,              // e.g., "1m", "5m", "1h"
    BigDecimal openPrice,
    BigDecimal closePrice,
    BigDecimal highPrice,
    BigDecimal lowPrice,
    BigDecimal baseVolume,
    BigDecimal quoteVolume,
    Integer numberOfTrades,
    Boolean isClosed,
    BigDecimal takerBuyBaseVolume,
    BigDecimal takerBuyQuoteVolume
) implements MarketEvent {}

// Book ticker (best bid/ask) event from Binance
public record OrderBookUpdate(
    Instant eventTime,
    String exchange,
    String symbol,
    Long orderBookUpdateId,
    BigDecimal bestBidPrice,
    BigDecimal bestBidQuantity,
    BigDecimal bestAskPrice,
    BigDecimal bestAskQuantity
) implements MarketEvent {}

// 24hr rolling ticker statistics
public record Ticker(
    Instant eventTime,
    String exchange,
    String symbol,
    BigDecimal priceChange,
    BigDecimal priceChangePercent,
    BigDecimal weightedAveragePrice,
    BigDecimal lastPrice,
    BigDecimal lastQuantity,
    BigDecimal openPrice,
    BigDecimal highPrice,
    BigDecimal lowPrice,
    BigDecimal totalBaseVolume,
    BigDecimal totalQuoteVolume,
    Instant openTime,
    Instant closeTime,
    Long firstTradeId,
    Long lastTradeId,
    Long totalTrades
) implements MarketEvent {}
```

### Enriched Events (✅ Implemented)
```java
@Serdeable
public record EnrichedTrade(
    Trade originalTrade,
    BigDecimal vwap,                    // 1-minute VWAP
    BigDecimal spread,                  // Current bid-ask spread
    String volumeBucket,                // "tiny", "small", "medium", "large", "whale"
    BigDecimal buyPressureRatio,        // Buy volume / Total volume
    BigDecimal priceMomentum,           // Price movement indicator
    BigDecimal volatilityScore,         // Real-time volatility
    BigDecimal anomalyScore,            // Z-score for anomaly detection
    VolumeProfile volumeProfile,        // Multi-timeframe volume data
    List<String> triggeredRules         // Rules that matched this trade
) {}

@Serdeable
public record VolumeProfile(
    BigDecimal volume1m,
    BigDecimal volume5m,
    BigDecimal volume1h,
    Map<BigDecimal, BigDecimal> priceDistribution
) {}
```

### Aggregated Events (✅ Implemented)
```java
@Serdeable
public record Candle(
    @NotNull Instant timestamp,
    @NotNull String exchange,
    @NotNull String symbol,
    @NotNull String interval,           // "1m", "5m", "1h"
    @NotNull Instant startTime,
    @NotNull Instant endTime,
    @NotNull @Positive BigDecimal open,
    @NotNull @Positive BigDecimal high,
    @NotNull @Positive BigDecimal low,
    @NotNull @Positive BigDecimal close,
    @NotNull @Positive BigDecimal volume,
    @NotNull @Positive BigDecimal quoteVolume,
    @NotNull Integer numberOfTrades,
    @NotNull @Positive BigDecimal takerBuyBaseVolume,
    @NotNull @Positive BigDecimal takerBuyQuoteVolume
) {}

// Analytics models used by Analytics Query Service
public record ArbitrageOpportunity(
    Instant timestamp,
    String symbol,
    String exchange1,
    String exchange2,
    BigDecimal price1,
    BigDecimal price2,
    BigDecimal spreadPercent
) {}

public record WhaleActivity(
    Instant timestamp,
    String symbol,
    String exchange,
    BigDecimal price,
    BigDecimal quantity,
    String volumeBucket
) {}

public record Anomaly(
    Instant timestamp,
    String symbol,
    BigDecimal price,
    BigDecimal anomalyScore,
    String reason
) {}
```

### Alert Events (✅ Implemented)
```java
@Serdeable
public record RiskAlert(
    Instant timestamp,
    String ruleId,
    String ruleName,
    Severity severity,              // LOW, MEDIUM, HIGH, CRITICAL
    String symbol,
    String message,
    Map<String, Object> context     // Additional context data from rule
) {
    @Serdeable
    public enum Severity {
        LOW, MEDIUM, HIGH, CRITICAL
    }
}

// Additional alert models from Aggregation Service
@Serdeable
public record VolumeSpike(
    Instant timestamp,
    String symbol,
    String exchange,
    BigDecimal currentVolume,
    BigDecimal averageVolume,
    BigDecimal spikeRatio
) {}

@Serdeable
public record ArbitrageAlert(
    Instant timestamp,
    String symbol,
    String exchangeBuy,
    String exchangeSell,
    BigDecimal priceDifference,
    BigDecimal spreadPercent
) {}
```

## Kafka Topics

### Implemented Topics (✅ All Live)
| Topic Name | Partitions | Key | Value Type | Producers | Consumers |
|------------|------------|-----|------------|-----------|-----------|
| `market-events` | 3 | symbol | MarketEvent (Avro) | Market Gateway | Trade Processor |
| `enriched-trades` | 3 | symbol | EnrichedTrade (Avro) | Trade Processor | Aggregation Service, Risk Engine |
| `candles-1m` | 3 | symbol | Candle (Avro) | Aggregation Service | Analytics Query Service |
| `candles-5m` | 3 | symbol | Candle (Avro) | Aggregation Service | Analytics Query Service |
| `candles-1h` | 3 | symbol | Candle (Avro) | Aggregation Service | Analytics Query Service |
| `risk-alerts` | 3 | symbol | RiskAlert (JSON) | Risk Engine | Analytics Query Service |

### Topic Configuration
- **Serialization**: Avro with Schema Registry (market data), JSON (alerts)
- **Partitioning**: Symbol-based for parallel processing and ordering guarantees
- **Retention**: 7 days (configurable)
- **Replication**: 1 (single-node development cluster)
- **Cleanup Policy**: Delete (time-based retention)

## ClickHouse Schema

ClickHouse is deployed in the K3s cluster and serves as the persistence layer for all processed data.

### Architecture Overview (CQRS + Event Processing Pipeline)

**Data Flow:**
1. **Raw Events** (Market Gateway) → `trades`, `quotes`, `orderbook_updates`, `tickers`
2. **Enriched Events** (Trade Processor) → `enriched_trades` + Kafka `enriched-trades` topic
3. **Aggregated Data** (Aggregation Service) → `candles`, `arbitrage_opportunities` + alert topics
4. **Query Optimization** (ClickHouse) → Materialized views for fast analytics

**Separation of Concerns:**
- **Trade Processor**: Per-event real-time enrichment (VWAP, spread, anomaly detection, patterns)
- **Aggregation Service**: Stream-based windowed aggregations (candles, arbitrage, alerts)
- **ClickHouse Views**: Query-time historical aggregations (dashboards, long-term analytics)
- **Analytics Query Service**: Read-side API exposing all data sources

---

### 1. Raw Events Tables (From Market Gateway → Trade Processor)

```sql
-- Raw trades table (base facts only, no enrichment)
CREATE TABLE trades (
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

-- Klines/Candles from exchange (stored as "quotes")
CREATE TABLE quotes (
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

-- Order book snapshots
CREATE TABLE orderbook_updates (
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

-- 24hr tickers
CREATE TABLE tickers (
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
```

---

### 2. Enriched Events Table (From Trade Processor - Java Calculations)

**Purpose**: Store real-time per-event enrichments calculated in Java (Trade Processor service)

```sql
-- Enriched trades with real-time metrics from Trade Processor
CREATE TABLE enriched_trades (
    timestamp DateTime64(3),
    exchange String,
    symbol String,
    price Decimal(18,8),
    quantity Decimal(18,8),
    aggregate_trade_id UInt64,
    trade_time DateTime64(3),
    is_long_trade UInt8,
    -- Real-time enrichments (calculated per-event in Java):
    vwap_1m Decimal(18,8),              -- Rolling 1-minute VWAP
    spread Decimal(18,8),                -- Current bid-ask spread
    volume_bucket String,                -- 'tiny','small','medium','large','whale'
    buy_pressure_ratio Decimal(10,4),    -- Buy volume / Total volume ratio
    price_momentum Decimal(10,4),        -- Short-term price momentum indicator
    volatility_score Decimal(10,4),      -- Real-time volatility score
    anomaly_score Decimal(10,4)          -- Statistical anomaly detection score
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, exchange, timestamp);
```

**Enrichment Details:**
- `vwap_1m`: Real-time VWAP from in-memory rolling window (last 1 min of trades)
- `spread`: Current spread from cached orderbook state
- `volume_bucket`: Trade size classification for whale detection
- `buy_pressure_ratio`: Measure of buying vs selling pressure
- `price_momentum`: Rate of price change indicator
- `volatility_score`: Real-time volatility measurement
- `anomaly_score`: Statistical outlier detection (Z-score based)

---

### 3. Aggregated Data Tables (From Aggregation Service - Kafka Streams)

**Purpose**: Store windowed aggregations and cross-stream computations from Kafka Streams

```sql
-- Candles aggregated via Kafka Streams (1m, 5m, 1h windows)
CREATE TABLE candles (
    timestamp DateTime64(3),
    symbol String,
    exchange String,
    period String,                       -- '1m', '5m', '1h'
    open Decimal(18,8),
    high Decimal(18,8),
    low Decimal(18,8),
    close Decimal(18,8),
    volume Decimal(18,8),
    trade_count UInt32
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, period, timestamp);

-- Arbitrage opportunities detected via stream joins
CREATE TABLE arbitrage_opportunities (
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

-- Risk alerts (from future Risk Engine)
CREATE TABLE risk_alerts (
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
```

---

### 4. Materialized Views (Query-Time Aggregations from Raw Data)
```sql
-- 1-minute VWAP
CREATE MATERIALIZED VIEW vwap_1m
ENGINE = AggregatingMergeTree()
ORDER BY (symbol, minute)
AS SELECT
    toStartOfMinute(timestamp) as minute,
    symbol,
    sum(price * quantity) / sum(quantity) as vwap,
    sum(quantity) as volume,
    count() as trade_count,
    min(price) as low,
    max(price) as high
FROM trades
GROUP BY minute, symbol;

-- Cross-exchange arbitrage opportunities
CREATE MATERIALIZED VIEW arbitrage_opportunities
ENGINE = MergeTree()
ORDER BY (timestamp, symbol)
AS SELECT
    now() as timestamp,
    symbol,
    e1.exchange as exchange_1,
    e2.exchange as exchange_2,
    e1.last_price as price_1,
    e2.last_price as price_2,
    (e2.last_price - e1.last_price) / e1.last_price * 100 as spread_pct
FROM tickers e1
INNER JOIN tickers e2 ON e1.symbol = e2.symbol
WHERE e1.exchange != e2.exchange
  AND e1.timestamp >= now() - INTERVAL 1 SECOND
  AND e2.timestamp >= now() - INTERVAL 1 SECOND
  AND abs(e2.last_price - e1.last_price) / e1.last_price > 0.001;

-- Latest orderbook quotes (best bid/ask snapshot)
-- Renamed from orderbook_depth for clarity - this shows L1 data, not full depth
CREATE MATERIALIZED VIEW latest_quotes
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
```

## DSL for Trading Rules (✅ Implemented with ANTLR 4)

### Rule DSL Syntax
The Risk Engine implements a complete domain-specific language for defining trading rules using ANTLR 4.

```
RULE "Large Volume Spike Detection"
WHEN
    volume > average(volume, 5m) * 3
    AND priceMomentum > 0.02
THEN
    ALERT HIGH "Volume spike detected"

RULE "Whale Trade Detection"
WHEN
    volumeBucket IN ["large", "whale"]
    AND anomalyScore > 2.0
THEN
    ALERT CRITICAL "Whale activity detected"

RULE "High Volatility Alert"
WHEN
    volatilityScore > 3.0
    AND spread > 100
THEN
    ALERT MEDIUM "High volatility detected"
```

### Grammar Features (TradingRule.g4)
- **Conditions**: Comparison operators (`>`, `<`, `>=`, `<=`, `==`, `!=`)
- **Logical operators**: `AND`, `OR`, `NOT`, parentheses for grouping
- **Functions**: `average(field, timeWindow)` with windows: `1m`, `5m`, `15m`, `1h`
- **List membership**: `IN ["value1", "value2"]`
- **Supported fields**:
  - `volume`, `price`, `spread`, `vwap`
  - `buyPressureRatio`, `priceMomentum`, `volatilityScore`, `anomalyScore`
  - `volumeBucket` (for categorical matching)
- **Alert severities**: `LOW`, `MEDIUM`, `HIGH`, `CRITICAL`
- **Comments**: `//` single-line comments

### Implementation
- **Parser**: ANTLR-generated parser from TradingRule.g4
- **Evaluator**: Custom visitor-based interpreter
- **Field accessor**: Reflective field access on EnrichedTrade objects
- **Function evaluator**: Rolling window calculations using Redis cache
- **Operator evaluator**: Type-safe comparison operations

### Rule Categories
1. **Volume Rules**: Detect unusual volume patterns and whale activity
2. **Price Rules**: Monitor price movements, momentum, and volatility
3. **Spread Rules**: Track bid-ask spread anomalies
4. **Anomaly Rules**: Statistical anomaly detection via Z-scores
5. **Pressure Rules**: Buy/sell pressure imbalances

## Technology Stack

### Core Technologies (✅ All Implemented)
- **Java 25**: Latest features including pattern matching, records, sealed interfaces
- **Micronaut 4.x**: Reactive microservices framework with AOT compilation
- **Apache Kafka (KRaft mode)**: Event streaming platform (no Zookeeper dependency)
- **Apache Kafka Streams 3.9.1**: Stream processing with stateful transformations
- **ANTLR 4.13.2**: Parser generator for DSL implementation
- **K3s**: Lightweight Kubernetes distribution
- **GraalVM**: Native image compilation support (optional)
- **Docker**: Containerization with local registry

### Infrastructure (✅ All Deployed)
- **Kafka Schema Registry**: Avro schema management and evolution
- **Kafka UI**: Web-based Kafka management interface
- **ClickHouse**: OLAP database for analytics queries
- **Tabix**: ClickHouse web UI for query development
- **Redis**: In-memory caching for orderbook state and time-series data
- **Prometheus**: Metrics collection and alerting
- **Grafana**: Monitoring dashboards and visualization

### Libraries & Frameworks (✅ All In Use)
- **Project Reactor**: Reactive programming foundation
- **Reactor Netty**: Reactive HTTP/WebSocket client
- **Reactor Kafka**: Reactive Kafka producer/consumer
- **Resilience4j**: Circuit breaker, retry, and resilience patterns
- **Micrometer**: Metrics collection and export to Prometheus
- **Jackson**: JSON serialization/deserialization
- **Micronaut Serde**: Compile-time serialization framework
- **Apache Avro**: Schema-based binary serialization
- **ClickHouse HTTP Client**: Reactive ClickHouse integration
- **Lettuce**: Reactive Redis client
- **OpenAPI/Swagger**: REST API documentation
- **Testcontainers**: Integration testing with Docker
- **Logback + Logstash Encoder**: Structured JSON logging
- **Bean Validation (Jakarta)**: Request validation

## Performance Targets

| Metric | Target | Measurement |
|--------|--------|-------------|
| Event Ingestion Rate | 5M events/sec | Kafka producer rate |
| Processing Latency | < 10ms p99 | End-to-end from WebSocket to ClickHouse |
| Query Response Time | < 100ms p95 | REST API response time |
| Arbitrage Detection | < 500ms | Time to detect and alert |
| System Uptime | 99.9% | Excluding planned maintenance |

## Deployment Configuration

### K3s Resources (✅ All Deployed)
```yaml
Application Services:
- market-gateway: 1 replica, 500m-1 CPU, 512Mi-1Gi RAM
  - Health checks: liveness + readiness
  - Prometheus metrics on :8081/prometheus
  - Auto-pulling from local registry (localhost:5000)

- trade-processor: 1 replica, 1-2 CPU, 1-2Gi RAM
  - Kafka consumer with enrichment pipeline
  - Redis and ClickHouse connectivity
  - Health checks and metrics

- aggregation-service: 1 replica, 1-2 CPU, 1-2Gi RAM
  - Kafka Streams application
  - RocksDB state stores
  - Stream topology metrics

- analytics-query-service: 1 replica, 500m-1 CPU, 512Mi-1Gi RAM
  - REST API with reactive endpoints
  - OpenAPI/Swagger UI
  - ClickHouse read-only access

- risk-engine: 1 replica, 1-2 CPU, 1-2Gi RAM
  - DSL rule evaluation
  - Alert generation and publishing

Infrastructure Services:
- Kafka: 1 broker (KRaft mode), StatefulSet
  - Internal: kafka-0.kafka.tradeflow.svc.cluster.local:9092
  - External: NodePort 30092
  - Persistent volume for data and logs

- Kafka Schema Registry: 1 instance
  - Port 8081
  - Avro schema storage

- Kafka UI: 1 instance
  - NodePort 30080
  - Web-based management

- ClickHouse: 1 instance
  - HTTP interface on port 8123
  - Native protocol on port 9000
  - Persistent volume for data

- Tabix: 1 instance
  - Web UI for ClickHouse queries

- Redis: 1 instance
  - Port 6379
  - Used for caching and time-series data

- Prometheus: 1 instance
  - Metrics scraping from all services

- Grafana: 1 instance
  - Pre-configured dashboards
  - Prometheus data source

Namespace: tradeflow
Registry: localhost:5000 (local Docker registry)
```

### Production Scaling Considerations
For production deployment, consider:
- **Horizontal scaling**: 3+ replicas per service with anti-affinity
- **Kafka cluster**: 3+ brokers with proper replication factor
- **ClickHouse cluster**: Distributed tables with sharding
- **Resource limits**: Increased CPU/memory based on throughput requirements
- **Persistent volumes**: Production-grade storage (not hostPath)
- **Network policies**: Service mesh or network policies for security
- **TLS/mTLS**: Encrypted communication between services
- **Monitoring**: Enhanced observability with distributed tracing

## Project Structure
```
tradeflow/
├── services/
│   ├── market-gateway/              ✅ Implemented
│   │   ├── src/main/java/ch/xavier/tradeflow/gateway/
│   │   │   ├── Application.java
│   │   │   ├── MarketGateway.java
│   │   │   ├── binance/             # Binance integration
│   │   │   ├── config/              # Kafka, circuit breaker config
│   │   │   ├── health/              # Health indicators
│   │   │   ├── metrics/             # Prometheus metrics
│   │   │   ├── publisher/           # Kafka publisher
│   │   │   └── resilience/          # Resilience patterns
│   │   ├── Dockerfile & Dockerfile.native
│   │   └── build.gradle.kts
│   │
│   ├── trade-processor/             ✅ Implemented
│   │   ├── src/main/java/ch/xavier/tradeflow/processor/
│   │   │   ├── Application.java
│   │   │   ├── TradeProcessor.java
│   │   │   ├── domain/enrichment/   # VWAP, spread, anomaly calculators
│   │   │   ├── application/         # Enrichment pipeline
│   │   │   ├── infrastructure/
│   │   │   │   ├── kafka/           # Consumer & publisher
│   │   │   │   ├── clickhouse/      # ClickHouse client
│   │   │   │   └── cache/           # Redis cache manager
│   │   │   ├── health/              # Health indicators
│   │   │   └── metrics/             # Metrics
│   │   ├── Dockerfile & Dockerfile.native
│   │   └── build.gradle.kts
│   │
│   ├── aggregation-service/         ✅ Implemented
│   │   ├── src/main/java/ch/xavier/tradeflow/aggregation/
│   │   │   ├── Application.java
│   │   │   ├── AggregationService.java
│   │   │   ├── topology/            # Kafka Streams topology
│   │   │   ├── aggregator/          # Candle aggregator
│   │   │   ├── serde/               # Custom Avro/JSON Serdes
│   │   │   ├── config/              # Kafka Streams config
│   │   │   ├── health/              # Health indicators
│   │   │   └── metrics/             # Metrics
│   │   ├── Dockerfile & Dockerfile.native
│   │   └── build.gradle.kts
│   │
│   ├── analytics-query-service/     ⚠️ In Progress
│   │   ├── src/main/java/ch/xavier/tradeflow/analytics/
│   │   │   ├── Application.java
│   │   │   ├── api/                 # REST controllers
│   │   │   ├── application/         # Service layer
│   │   │   ├── domain/models/       # Response DTOs
│   │   │   ├── config/              # ClickHouse config
│   │   │   └── health/              # Health indicators
│   │   ├── Dockerfile
│   │   └── build.gradle.kts
│   │
│   └── risk-engine/                 ⚠️ In Progress
│       ├── src/main/antlr/ch/xavier/tradeflow/risk/dsl/
│       │   └── TradingRule.g4       # ANTLR grammar
│       ├── src/main/java/ch/xavier/tradeflow/risk/
│       │   ├── Application.java
│       │   ├── dsl/                 # Parser, evaluator, loader
│       │   ├── evaluator/           # Function & operator evaluation
│       │   ├── domain/              # Rule domain models
│       │   ├── health/              # Health indicators
│       │   └── metrics/             # Metrics
│       ├── Dockerfile
│       └── build.gradle.kts
│
├── common/
│   ├── models/                      ✅ Implemented
│   │   └── src/main/java/ch/xavier/tradeflow/common/models/
│   │       ├── MarketEvent.java     # Sealed interface
│   │       ├── Trade.java           # Aggregate trade
│   │       ├── Quote.java           # Kline/Candlestick
│   │       ├── OrderBookUpdate.java # Best bid/ask
│   │       ├── Ticker.java          # 24hr stats
│   │       ├── EnrichedTrade.java   # Enriched event
│   │       ├── Candle.java          # Aggregated candle
│   │       ├── RiskAlert.java       # Alert event
│   │       └── VolumeProfile.java   # Volume metadata
│   │
│   └── kafka-serialization/         ✅ Implemented
│       └── src/main/java/ch/xavier/tradeflow/common/kafka/
│           └── (Avro serializers/deserializers)
│
├── infrastructure/
│   └── k8/                          ✅ All Deployed
│       ├── namespace.yaml
│       ├── kafka-deployment.yaml
│       ├── kafka-schema-registry.yaml
│       ├── kafka-ui-deployment.yaml
│       ├── market-gateway-deployment.yaml
│       ├── trade-processor-deployment.yaml
│       ├── aggregation-service-deployment.yaml
│       ├── analytics-query-service-deployment.yaml
│       ├── clickhouse-deployment.yaml
│       ├── tabix-deployment.yaml
│       ├── redis-deployment.yaml
│       ├── prometheus-deployment.yaml
│       ├── grafana-deployment.yaml
│       └── scripts/ (deployment automation)
│
├── build.gradle.kts                 # Root build file
├── settings.gradle.kts
└── tradeflow.md                     # This architecture document
```

## Local Development Setup

### Prerequisites
- **Java 25** (OpenJDK 25)
- **K3s** (Lightweight Kubernetes)
- **kubectl** (Kubernetes CLI)
- **Docker** (for building images)
- **Gradle** (included via wrapper)
- **16GB RAM minimum** (8GB for K3s + services)

### Current Setup Commands

```bash
# 1. Start K3s infrastructure
cd infrastructure/k8
./deploy-infrastructure.sh

# 2. Start Kafka (creates topics, etc.)
./start_kafka.sh

# 3. Build market-gateway service
cd ../..
JAVA_HOME=/usr/lib/jvm/java-1.21.0-openjdk-amd64 ./gradlew :services:market-gateway:build -x test

# 4. Build and push Docker image to local registry
cd services/market-gateway
gradle buildDockerImage pushDockerImageVersion

# 5. Import image into K3s
cd ../../infrastructure/k8
./import_images_to_k3s.sh

# 6. Deploy market-gateway to K3s
kubectl apply -f market-gateway-deployment.yaml

# 7. Check deployment status
kubectl get pods -n tradeflow
kubectl logs -f deployment/market-gateway -n tradeflow

# 8. Access services
# - Kafka UI: http://localhost:30080
# - Market Gateway Health: kubectl port-forward -n tradeflow svc/market-gateway 8081:8081
#   then http://localhost:8081/health
# - Prometheus Metrics: http://localhost:8081/prometheus
```

### Build Native Image (Optional)
```bash
# Build native executable with GraalVM
cd services/market-gateway
gradle buildNative pushDockerImageNativeVersion

# This creates a highly optimized native binary but takes longer to build
# Use for production deployments
```

### Useful Development Commands
```bash
# Watch Kafka topics
kubectl exec -n tradeflow kafka-0 -- kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic market-events \
  --from-beginning

# Check Schema Registry
kubectl port-forward -n tradeflow svc/kafka-schema-registry 8081:8081
curl http://localhost:8081/subjects

# View market-gateway logs
kubectl logs -f -n tradeflow deployment/market-gateway

# Restart market-gateway
kubectl rollout restart -n tradeflow deployment/market-gateway
```

## Implementation Roadmap

### Phase 1: Market Data Ingestion (✅ Completed)
- ✅ K3s cluster setup with Kafka, Schema Registry, monitoring
- ✅ Market Gateway service with Binance WebSocket integration
- ✅ Event models (Trade, Quote/Kline, OrderBookUpdate, Ticker)
- ✅ Kafka producer with Avro serialization
- ✅ Circuit breaker and resilience patterns
- ✅ Health checks and Prometheus metrics
- ✅ Docker build pipeline (JVM + Native)
- ✅ K3s deployment manifests

### Phase 2: Event Processing (✅ Completed)
- ✅ Event consumer from `market-events` topic
- ✅ Trade Processor service implementation
- ✅ Event enrichment pipeline (VWAP, spread, momentum, volatility)
- ✅ Volume profile computation with multi-timeframe windows
- ✅ Anomaly detection (Z-score based)
- ✅ Buy pressure ratio calculation
- ✅ Volume bucket classification (whale detection)
- ✅ Dual publishing: ClickHouse + Kafka
- ✅ Redis caching for orderbook state
- ✅ Reactive batch writes to ClickHouse
- ✅ New topic: `enriched-trades`

### Phase 3: Stream Aggregation (✅ Completed)
- ✅ Kafka Streams integration
- ✅ Windowed aggregations (1m/5m/1h tumbling windows)
- ✅ Candle generation from enriched trades
- ✅ Custom accumulators for OHLCV aggregation
- ✅ State store management with RocksDB
- ✅ Exactly-once semantics configuration
- ✅ Health monitoring for Kafka Streams state
- ✅ New topics: `candles-1m`, `candles-5m`, `candles-1h`

### Phase 4: Analytics & Query API (⚠️ In Progress)
- ✅ ClickHouse integration with reactive HTTP client
- ✅ Materialized views for read optimization
- ✅ REST API for analytics queries (VWAP, whale activity, anomalies)
- ✅ Reactive streaming endpoints (Flux<T>)
- ✅ Historical data queries with flexible time ranges
- ✅ OpenAPI/Swagger documentation
- ✅ Multiple analytics endpoints:
  - VWAP time series and comparisons
  - Market snapshots (quotes, orderbook pressure)
  - Whale activity detection
  - Anomaly detection queries
  - Volume breakdown by exchange
  - Volatility rankings
  - Order flow analysis
  - Activity heatmaps

### Phase 5: Risk Engine & DSL (⚠️ In Progress)
- ✅ ANTLR 4 grammar definition (TradingRule.g4)
- ✅ DSL parser and lexer generation
- ✅ Custom interpreter/evaluator
- ✅ Field accessor with reflection
- ✅ Function evaluator (rolling averages with time windows)
- ✅ Operator evaluator (comparison, logical, membership)
- ✅ Rule evaluation engine (event-driven)
- ✅ Alert generation and publishing
- ✅ Support for complex conditions (AND/OR/NOT)
- ✅ Redis-based state caching for functions
- ✅ New topic: `risk-alerts`

### Future Enhancements (Optional)
- Multi-exchange support (Coinbase, Kraken, etc.)
- WebSocket streaming API for real-time updates
- Rule hot-reloading without service restart
- Distributed tracing with OpenTelemetry
- Horizontal scaling with multiple replicas
- Production-grade TLS/mTLS security
- Advanced CEP patterns and stream joins
- Machine learning integration for predictions
- Performance optimization and load testing

## Key Learning Areas Demonstrated

### All Fully Implemented (✅ Complete)
This project comprehensively demonstrates the following technologies and patterns:

#### Core Programming & Architecture
- **Modern Java 25**: Records, sealed interfaces, pattern matching, text blocks
- **Reactive Programming**: Project Reactor (Mono/Flux), reactive streams, backpressure
- **Event-Driven Architecture**: Complete Kafka-based event streaming pipeline
- **CQRS Pattern**: Separate write (processors) and read (query API) models
- **Microservices Architecture**: 5 independent services with clear boundaries

#### Stream & Event Processing
- **Apache Kafka**: Event streaming with KRaft mode (no Zookeeper)
- **Kafka Streams**: Stateful stream processing, windowed aggregations
- **Schema Management**: Avro schemas with Schema Registry evolution
- **Complex Event Processing**: Real-time enrichment and pattern detection
- **Tumbling Windows**: Time-based aggregations (1m, 5m, 1h)

#### DSL & Language Design
- **ANTLR 4**: Grammar definition, parser/lexer generation
- **DSL Implementation**: Custom domain-specific language for trading rules
- **Interpreter Pattern**: Custom evaluator with visitor pattern
- **Expression Evaluation**: Field access, operators, functions, conditions

#### Data & Persistence
- **ClickHouse Integration**: OLAP database for analytics with reactive client
- **Materialized Views**: Query optimization and precomputation
- **Redis Caching**: In-memory caching for orderbook state and time series
- **Reactive Database Access**: Non-blocking I/O for all persistence operations

#### Cloud-Native & DevOps
- **Kubernetes/K3s**: Complete cluster deployment with StatefulSets
- **Container Orchestration**: Docker builds, local registry, image management
- **Health Checks**: Liveness and readiness probes for all services
- **Observability**: Prometheus metrics, Grafana dashboards, structured logging
- **Resilience Patterns**: Circuit breaker (Resilience4j), retry, fallback

#### API & Integration
- **REST API**: Reactive endpoints with Flux<T> responses
- **OpenAPI/Swagger**: Auto-generated API documentation
- **WebSocket Clients**: Real-time data ingestion from exchanges
- **Multi-format Serialization**: Avro (binary), JSON, custom Serdes

#### Software Engineering Practices
- **Domain-Driven Design**: Clear domain models, bounded contexts
- **Hexagonal Architecture**: Separation of domain, application, infrastructure
- **Functional Composition**: Immutable data structures, pure functions
- **Type Safety**: Strong typing with records and sealed interfaces
- **Testability**: Integration tests with Testcontainers

### Project Value as Portfolio/Showcase
This project demonstrates:
1. **Full-stack microservices**: From data ingestion to REST API
2. **Real-world complexity**: Production-ready patterns and practices
3. **Modern tech stack**: Latest Java, Kafka Streams, reactive programming
4. **Advanced features**: DSL implementation, stream processing, CQRS
5. **Cloud-native deployment**: Complete Kubernetes setup with observability
---

## Summary

**TradeFlow** is a comprehensive cryptocurrency trading analytics platform that serves as a demonstration of modern Java and cloud-native architecture. The core pipeline (Phases 1-3) is **fully operational**, while the Analytics Query API and Risk Engine (Phases 4-5) are **in progress and experimental**. The project showcases:

### What Makes This Project Stand Out

1. **Completeness**: Full end-to-end implementation from data ingestion to REST API
2. **Modern Stack**: Java 25, Kafka Streams, Reactive Programming, ANTLR DSL, ClickHouse
3. **Real Complexity**: Not a toy project - implements production patterns and best practices
4. **Multiple Domains**: Combines systems programming, data engineering, DSL design, and cloud-native deployment
5. **Showcase Purpose**: Designed to demonstrate breadth and depth of technical expertise

### Implementation Statistics
- **5 Microservices**: All independently deployable with health checks and metrics
- **6 Kafka Topics**: Complete event-driven architecture with Avro schema evolution
- **10+ REST Endpoints**: Reactive query API with OpenAPI documentation
- **Custom DSL**: Full ANTLR grammar with interpreter for trading rules
- **15+ Technologies**: Comprehensive integration of modern tools and frameworks
- **Cloud-Native**: Complete Kubernetes deployment with observability stack

### Perfect For
- **Portfolio**: Demonstrates advanced Java and architecture skills
- **Learning**: Reference implementation of modern patterns
- **Interviews**: Concrete examples of real-world problem-solving
- **Experimentation**: Platform for testing new ideas and technologies

This project is **not optimized for production performance** but rather for **demonstrating technical competence** across multiple domains: microservices, reactive programming, stream processing, DSL implementation, database integration, and cloud-native deployment.
