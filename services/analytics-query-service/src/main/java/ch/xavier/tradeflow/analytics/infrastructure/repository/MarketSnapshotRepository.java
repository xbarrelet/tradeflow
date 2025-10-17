package ch.xavier.tradeflow.analytics.infrastructure.repository;

import ch.xavier.tradeflow.analytics.domain.models.ArbitrageOpportunity;
import ch.xavier.tradeflow.analytics.domain.models.MarketQuote;
import ch.xavier.tradeflow.analytics.domain.models.OrderbookPressure;
import ch.xavier.tradeflow.analytics.infrastructure.ClickHouseClient;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;

import java.util.List;

@Singleton
public class MarketSnapshotRepository {

    private final ClickHouseClient clickHouseClient;

    public MarketSnapshotRepository(ClickHouseClient clickHouseClient) {
        this.clickHouseClient = clickHouseClient;
    }

    public Flux<MarketQuote> findLatestQuotes(List<String> symbols) {
        String sql;
        if (symbols.isEmpty()) {
            sql = """
                    SELECT
                        symbol,
                        exchange,
                        timestamp,
                        best_bid_price,
                        best_ask_price,
                        mid_price,
                        spread,
                        spread_percent,
                        best_bid_qty,
                        best_ask_qty
                    FROM latest_quotes
                    ORDER BY symbol, exchange
                    """;
            return clickHouseClient.query(sql, MarketQuote.class);
        } else {
            sql = """
                    SELECT
                        symbol,
                        exchange,
                        timestamp,
                        best_bid_price,
                        best_ask_price,
                        mid_price,
                        spread,
                        spread_percent,
                        best_bid_qty,
                        best_ask_qty
                    FROM latest_quotes
                    WHERE symbol IN {symbols:Array(String)}
                    ORDER BY symbol, exchange
                    """;
            return clickHouseClient.queryWithParams(sql, MarketQuote.class, "symbols", symbols);
        }
    }

    public Flux<OrderbookPressure> findOrderbookPressure(String symbol, String interval) {
        String sql = """
                SELECT
                    minute,
                    symbol,
                    exchange,
                    total_bid_volume / sample_count as avg_bid_volume,
                    total_ask_volume / sample_count as avg_ask_volume,
                    volume_imbalance_sum / sample_count as avg_imbalance,
                    (volume_imbalance_sum / sample_count) /
                        ((total_bid_volume + total_ask_volume) / sample_count) as imbalance_ratio,
                    multiIf(
                        (volume_imbalance_sum / sample_count) / ((total_bid_volume + total_ask_volume) / sample_count) > 0.2,
                            'Strong Buy Pressure',
                        (volume_imbalance_sum / sample_count) / ((total_bid_volume + total_ask_volume) / sample_count) < -0.2,
                            'Strong Sell Pressure',
                        'Balanced'
                    ) as pressure_indicator
                FROM orderbook_imbalance
                WHERE symbol = {symbol:String}
                  AND minute >= now() - INTERVAL {interval:String}
                ORDER BY minute DESC
                LIMIT 100
                """;

        return clickHouseClient.queryWithParams(sql, OrderbookPressure.class,
                "symbol", symbol,
                "interval", interval);
    }

    public Flux<ArbitrageOpportunity> findArbitrageOpportunities(
            String symbol,
            Double minSpreadPercent,
            String interval) {

        String sql;
        if (symbol.isEmpty()) {
            sql = """
                    SELECT
                        timestamp,
                        symbol,
                        exchange_buy,
                        exchange_sell,
                        price_buy,
                        price_sell,
                        spread_percent,
                        potential_profit
                    FROM arbitrage_opportunities
                    WHERE timestamp >= now() - INTERVAL {interval:String}
                      AND spread_percent >= {minSpread:Float64}
                    ORDER BY spread_percent DESC
                    LIMIT 50
                    """;
            return clickHouseClient.queryWithParams(sql, ArbitrageOpportunity.class,
                    "interval", interval,
                    "minSpread", minSpreadPercent);
        } else {
            sql = """
                    SELECT
                        timestamp,
                        symbol,
                        exchange_buy,
                        exchange_sell,
                        price_buy,
                        price_sell,
                        spread_percent,
                        potential_profit
                    FROM arbitrage_opportunities
                    WHERE timestamp >= now() - INTERVAL {interval:String}
                      AND spread_percent >= {minSpread:Float64}
                      AND symbol = {symbol:String}
                    ORDER BY spread_percent DESC
                    LIMIT 50
                    """;
            return clickHouseClient.queryWithParams(sql, ArbitrageOpportunity.class,
                    "interval", interval,
                    "minSpread", minSpreadPercent,
                    "symbol", symbol);
        }
    }
}
