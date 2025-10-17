package ch.xavier.tradeflow.analytics.infrastructure.repository;

import ch.xavier.tradeflow.analytics.domain.models.HistoricalVwap;
import ch.xavier.tradeflow.analytics.domain.models.VwapComparison;
import ch.xavier.tradeflow.analytics.domain.models.VwapData;
import ch.xavier.tradeflow.analytics.infrastructure.ClickHouseClient;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;

import java.util.List;

@Singleton
public class VwapRepository {

    private final ClickHouseClient clickHouseClient;

    public VwapRepository(ClickHouseClient clickHouseClient) {
        this.clickHouseClient = clickHouseClient;
    }

    public Flux<VwapData> findRealtimeVwap(String symbol, String interval, Integer limit) {
        String sql = """
                SELECT
                    timestamp,
                    symbol,
                    exchange,
                    vwap_1m as vwap,
                    price,
                    volume_bucket,
                    anomaly_score
                FROM enriched_trades
                WHERE symbol = {symbol:String}
                  AND timestamp >= now() - INTERVAL {interval:String}
                ORDER BY timestamp DESC
                LIMIT {limit:UInt32}
                """;

        return clickHouseClient.queryWithParams(sql, VwapData.class,
                "symbol", symbol,
                "interval", interval,
                "limit", limit);
    }

    public Flux<HistoricalVwap> findHistoricalVwap(
            String symbol,
            String view,
            String timeColumn,
            String interval,
            Integer limit) {

        String sql = String.format("""
                SELECT
                    %s as timestamp,
                    symbol,
                    exchange,
                    weighted_price_sum / total_volume as vwap,
                    total_volume as volume,
                    trade_count,
                    low_price,
                    high_price,
                    (high_price - low_price) / low_price * 100 as price_range_pct
                FROM %s
                WHERE symbol = {symbol:String}
                  AND %s >= now() - INTERVAL {interval:String}
                ORDER BY %s DESC
                LIMIT {limit:UInt32}
                """, timeColumn, view, timeColumn, timeColumn);

        return clickHouseClient.queryWithParams(sql, HistoricalVwap.class,
                "symbol", symbol,
                "interval", interval,
                "limit", limit);
    }

    public Flux<VwapComparison> compareVwap(List<String> symbols, String lookback) {
        String sql = """
                SELECT
                    symbol,
                    exchange,
                    avg(vwap_1m) as avg_vwap,
                    min(vwap_1m) as min_vwap,
                    max(vwap_1m) as max_vwap,
                    stddevPop(vwap_1m) as vwap_volatility,
                    count() as sample_count
                FROM enriched_trades
                WHERE symbol IN {symbols:Array(String)}
                  AND timestamp >= now() - INTERVAL {interval:String}
                GROUP BY symbol, exchange
                ORDER BY avg_vwap DESC
                """;

        return clickHouseClient.queryWithParams(sql, VwapComparison.class,
                "symbols", symbols,
                "interval", lookback);
    }
}
