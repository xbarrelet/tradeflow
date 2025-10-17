package ch.xavier.tradeflow.analytics.infrastructure.repository;

import ch.xavier.tradeflow.analytics.domain.models.*;
import ch.xavier.tradeflow.analytics.infrastructure.ClickHouseClient;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;

@Singleton
public class AnalyticsRepository {

    private final ClickHouseClient clickHouseClient;

    public AnalyticsRepository(ClickHouseClient clickHouseClient) {
        this.clickHouseClient = clickHouseClient;
    }

    public Flux<WhaleActivity> findWhaleActivity(String symbol, String interval) {
        String sql = """
                SELECT
                    hour,
                    symbol,
                    exchange,
                    sumIf(trade_count, size_bucket IN ('whale', 'large')) as large_trade_count,
                    sumIf(total_notional, size_bucket IN ('whale', 'large')) as large_volume_usd,
                    sum(total_notional) as total_volume_usd,
                    sumIf(total_notional, size_bucket IN ('whale', 'large')) / sum(total_notional) * 100 as whale_percent
                FROM trade_size_distribution
                WHERE symbol = {symbol:String}
                  AND hour >= now() - INTERVAL {interval:String}
                GROUP BY hour, symbol, exchange
                ORDER BY hour DESC
                LIMIT 100
                """;

        return clickHouseClient.queryWithParams(sql, WhaleActivity.class,
                "symbol", symbol,
                "interval", interval);
    }

    public Flux<Anomaly> findAnomalies(String symbol, Double minZScore, String interval) {
        String sql = """
                SELECT
                    timestamp,
                    symbol,
                    exchange,
                    price,
                    quantity,
                    volume_bucket,
                    anomaly_score as z_score,
                    price_momentum,
                    volatility_score
                FROM enriched_trades
                WHERE symbol = {symbol:String}
                  AND abs(anomaly_score) >= {minZScore:Float64}
                  AND timestamp >= now() - INTERVAL {interval:String}
                ORDER BY abs(anomaly_score) DESC
                LIMIT 50
                """;

        return clickHouseClient.queryWithParams(sql, Anomaly.class,
                "symbol", symbol,
                "minZScore", minZScore,
                "interval", interval);
    }

    public Flux<VolumeBreakdown> findVolumeBreakdown(String symbol, String interval) {
        String sql = """
                SELECT
                    hour,
                    exchange,
                    symbol,
                    total_volume,
                    trade_count,
                    total_volume / sum(total_volume) OVER (PARTITION BY hour, symbol) * 100 as market_share_pct
                FROM volume_by_exchange
                WHERE symbol = {symbol:String}
                  AND hour >= now() - INTERVAL {interval:String}
                ORDER BY hour DESC, total_volume DESC
                LIMIT 100
                """;

        return clickHouseClient.queryWithParams(sql, VolumeBreakdown.class,
                "symbol", symbol,
                "interval", interval);
    }

    public Flux<VolatilityRanking> findVolatilityRankings(Integer top, String interval) {
        String sql = """
                SELECT
                    symbol,
                    avg(volatility_score) as avg_volatility,
                    max(volatility_score) as max_volatility,
                    count() as sample_count
                FROM enriched_trades
                WHERE timestamp >= now() - INTERVAL {interval:String}
                GROUP BY symbol
                HAVING sample_count > 10
                ORDER BY avg_volatility DESC
                LIMIT {top:UInt32}
                """;

        return clickHouseClient.queryWithParams(sql, VolatilityRanking.class,
                "interval", interval,
                "top", top);
    }

    public Flux<OrderFlow> findOrderFlow(String symbol, String interval) {
        String sql = """
                SELECT
                    toStartOfFiveMinute(timestamp) as period,
                    symbol,
                    exchange,
                    avg(buy_pressure_ratio) as avg_buy_pressure,
                    count() as trade_count,
                    multiIf(
                        avg(buy_pressure_ratio) > 0.6, 'Strong Buying',
                        avg(buy_pressure_ratio) < 0.4, 'Strong Selling',
                        'Balanced'
                    ) as flow_type
                FROM enriched_trades
                WHERE symbol = {symbol:String}
                  AND timestamp >= now() - INTERVAL {interval:String}
                GROUP BY period, symbol, exchange
                ORDER BY period DESC
                LIMIT 100
                """;

        return clickHouseClient.queryWithParams(sql, OrderFlow.class,
                "symbol", symbol,
                "interval", interval);
    }

    public Flux<ActivityHeatmap> findActivityHeatmap(String interval) {
        String sql = """
                SELECT
                    period,
                    symbol,
                    exchange,
                    trade_count,
                    total_volume,
                    notional_volume,
                    (buy_volume - sell_volume) / (buy_volume + sell_volume) as net_flow_ratio,
                    multiIf(
                        (buy_volume - sell_volume) / (buy_volume + sell_volume) > 0.1, 'Buy Dominated',
                        (buy_volume - sell_volume) / (buy_volume + sell_volume) < -0.1, 'Sell Dominated',
                        'Balanced'
                    ) as flow_type
                FROM market_activity_5m
                WHERE period >= now() - INTERVAL {interval:String}
                ORDER BY period DESC, notional_volume DESC
                LIMIT 200
                """;

        return clickHouseClient.queryWithParams(sql, ActivityHeatmap.class,
                "interval", interval);
    }
}
