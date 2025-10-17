package ch.xavier.tradeflow.processor.application;

import ch.xavier.tradeflow.common.models.*;
import ch.xavier.tradeflow.processor.domain.enrichment.*;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;

/**
 * Pipeline for enriching market events with calculated metrics.
 * Uses Java 25 pattern matching to dispatch to appropriate enrichment logic.
 *
 * Enrichment includes:
 * - Real-time VWAP (1-minute rolling window)
 * - Current spread (from orderbook)
 * - Volume bucket classification (whale detection)
 * - Buy pressure ratio (order flow)
 * - Price momentum (short-term movement)
 * - Volatility score (real-time volatility)
 * - Anomaly score (Z-score based outlier detection)
 */
@Singleton
public class EnrichmentPipeline {

    private static final Logger LOG = LoggerFactory.getLogger(EnrichmentPipeline.class);

    private final VwapCalculator vwapCalculator;
    private final SpreadCalculator spreadCalculator;
    private final VolumeProfileCalculator volumeProfileCalculator;
    private final VolumeBucketCalculator volumeBucketCalculator;
    private final BuyPressureCalculator buyPressureCalculator;
    private final PriceMomentumCalculator priceMomentumCalculator;
    private final VolatilityCalculator volatilityCalculator;
    private final AnomalyDetector anomalyDetector;

    public EnrichmentPipeline(
            VwapCalculator vwapCalculator,
            SpreadCalculator spreadCalculator,
            VolumeProfileCalculator volumeProfileCalculator,
            VolumeBucketCalculator volumeBucketCalculator,
            BuyPressureCalculator buyPressureCalculator,
            PriceMomentumCalculator priceMomentumCalculator,
            VolatilityCalculator volatilityCalculator,
            AnomalyDetector anomalyDetector) {
        this.vwapCalculator = vwapCalculator;
        this.spreadCalculator = spreadCalculator;
        this.volumeProfileCalculator = volumeProfileCalculator;
        this.volumeBucketCalculator = volumeBucketCalculator;
        this.buyPressureCalculator = buyPressureCalculator;
        this.priceMomentumCalculator = priceMomentumCalculator;
        this.volatilityCalculator = volatilityCalculator;
        this.anomalyDetector = anomalyDetector;
    }

    /**
     * Enriches a market event based on its type using pattern matching.
     * Currently only Trade events are enriched; other event types are stored for context.
     *
     * @param event The market event to enrich
     * @return Mono emitting the enriched result (currently only for Trade events)
     */
    public Mono<Object> enrich(MarketEvent event) {
        return switch (event) {
            case Trade trade -> enrichTrade(trade);
            case OrderBookUpdate orderBook -> processOrderBookUpdate(orderBook);
            case Quote quote -> processQuote(quote);
            case Ticker ticker -> processTicker(ticker);
        };
    }

    /**
     * Enriches a Trade event with all real-time metrics.
     * Calculates: VWAP, spread, volume bucket, buy pressure, momentum, volatility, anomaly score.
     */
    private Mono<Object> enrichTrade(Trade trade) {
        LOG.debug("Enriching trade: {} {} @ {}", trade.symbol(), trade.quantity(), trade.price());

        // Calculate all enrichments in parallel (async operations)
        return Mono.zip(
                vwapCalculator.calculate(trade),
                spreadCalculator.getLatestSpread(trade.symbol()),
                volumeProfileCalculator.calculate(trade)
        ).map(tuple -> {
            BigDecimal vwap = tuple.getT1();
            BigDecimal spread = tuple.getT2();
            VolumeProfile volumeProfile = tuple.getT3();

            // Calculate synchronous enrichments (stateful, in-memory)
            String volumeBucket = volumeBucketCalculator.calculate(trade);
            BigDecimal buyPressure = buyPressureCalculator.calculate(trade);
            BigDecimal momentum = priceMomentumCalculator.calculate(trade);
            BigDecimal volatility = volatilityCalculator.calculate(trade);
            BigDecimal anomaly = anomalyDetector.calculate(trade);

            LOG.debug("Enrichment complete for {}: bucket={}, buyPressure={}, momentum={}, volatility={}, anomaly={}",
                    trade.symbol(), volumeBucket, buyPressure, momentum, volatility, anomaly);

            return new EnrichedTrade(
                    trade,
                    vwap,
                    spread,
                    volumeBucket,
                    buyPressure,
                    momentum,
                    volatility,
                    anomaly,
                    volumeProfile,
                    null  // No triggered rules yet
            );
        });
    }

    /**
     * Processes OrderBookUpdate to maintain spread calculations.
     */
    private Mono<Object> processOrderBookUpdate(OrderBookUpdate orderBook) {
        return spreadCalculator.calculate(orderBook)
                .doOnSuccess(spread ->
                        LOG.debug("Updated spread for {}: {}", orderBook.symbol(), spread)
                )
                .then(Mono.empty());
    }

    /**
     * Processes Quote (kline/candlestick) events.
     * Returns the quote for further processing (candle aggregation).
     */
    private Mono<Object> processQuote(Quote quote) {
        LOG.debug("Processing quote for {}: interval={}, close={}",
                quote.symbol(), quote.interval(), quote.closePrice());
        return Mono.just(quote);
    }

    /**
     * Processes Ticker (24hr statistics) events.
     * Currently just logs; can be extended for market overview analytics.
     */
    private Mono<Object> processTicker(Ticker ticker) {
        LOG.debug("Processing ticker for {}: 24h change={}%",
                ticker.symbol(), ticker.priceChangePercent());
        return Mono.empty();
    }
}
