package ch.xavier.tradeflow.processor.infrastructure.clickhouse.repository;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import ch.xavier.tradeflow.processor.infrastructure.clickhouse.ClickHouseReactiveClient;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Repository for saving enriched trades to ClickHouse.
 * Currently uses individual inserts; can be optimized with batch writes.
 */
@Singleton
public class TradeRepository {

    private static final Logger LOG = LoggerFactory.getLogger(TradeRepository.class);
    private static final DateTimeFormatter DATETIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    private final ClickHouseReactiveClient clickHouseClient;

    public TradeRepository(ClickHouseReactiveClient clickHouseClient) {
        this.clickHouseClient = clickHouseClient;
    }

    /**
     * Saves an enriched trade to ClickHouse.
     *
     * @param enrichedTrade The enriched trade to save
     * @return Mono that completes when the save is done
     */
    public Mono<Void> save(EnrichedTrade enrichedTrade) {
        return Mono.fromCallable(() -> buildInsertStatement(enrichedTrade))
                .flatMap(clickHouseClient::executeInsert)
                .doOnSuccess(v -> LOG.debug("Saved trade to ClickHouse: {} @ {}",
                        enrichedTrade.originalTrade().symbol(),
                        enrichedTrade.originalTrade().price()))
                .onErrorResume(error -> {
                    LOG.error("Failed to save trade to ClickHouse: {}", enrichedTrade, error);
                    return Mono.empty();
                });
    }

    /**
     * Builds an INSERT statement for an enriched trade.
     * Writes to enriched_trades table with all real-time enrichment fields.
     */
    private String buildInsertStatement(EnrichedTrade enrichedTrade) {
        var trade = enrichedTrade.originalTrade();

        String timestamp = formatInstant(trade.eventTime());
        String tradeTime = formatInstant(trade.tradeTime());

        // Escape string values
        String exchange = escapeString(trade.exchange());
        String symbol = escapeString(trade.symbol());
        String volumeBucket = escapeString(enrichedTrade.volumeBucket());

        // Handle nullable BigDecimal values
        String vwap = formatDecimal(enrichedTrade.vwap());
        String spread = formatDecimal(enrichedTrade.spread());
        String buyPressureRatio = formatDecimal(enrichedTrade.buyPressureRatio());
        String priceMomentum = formatDecimal(enrichedTrade.priceMomentum());
        String volatilityScore = formatDecimal(enrichedTrade.volatilityScore());
        String anomalyScore = formatDecimal(enrichedTrade.anomalyScore());

        return String.format(
                "INSERT INTO enriched_trades (timestamp, exchange, symbol, price, quantity, " +
                        "aggregate_trade_id, trade_time, is_long_trade, vwap_1m, spread, " +
                        "volume_bucket, buy_pressure_ratio, price_momentum, volatility_score, anomaly_score) " +
                        "VALUES ('%s', '%s', '%s', %s, %s, %d, '%s', %d, %s, %s, '%s', %s, %s, %s, %s)",
                timestamp,
                exchange,
                symbol,
                trade.price(),
                trade.quantity(),
                trade.aggregateTradeId(),
                tradeTime,
                trade.isLongTrade() ? 1 : 0,
                vwap,
                spread,
                volumeBucket,
                buyPressureRatio,
                priceMomentum,
                volatilityScore,
                anomalyScore
        );
    }

    private String formatInstant(Instant instant) {
        return DATETIME_FORMATTER.format(instant);
    }

    private String formatDecimal(BigDecimal value) {
        return value != null ? value.toString() : "0";
    }

    private String escapeString(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("'", "\\'");
    }
}
