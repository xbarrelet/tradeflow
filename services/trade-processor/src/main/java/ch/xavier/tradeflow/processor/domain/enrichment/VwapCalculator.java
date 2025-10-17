package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.Trade;
import ch.xavier.tradeflow.processor.infrastructure.cache.RedisCacheManager;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.context.annotation.Property;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;

/**
 * Calculates Volume-Weighted Average Price (VWAP) over a sliding time window.
 * Uses Redis sorted sets for distributed state management across multiple processor instances.
 */
@Singleton
public class VwapCalculator {

    private static final Logger LOG = LoggerFactory.getLogger(VwapCalculator.class);

    private final RedisCacheManager cache;
    private final ObjectMapper objectMapper;
    private final Duration windowDuration;
    private final int scale = 8;

    public VwapCalculator(
            RedisCacheManager cache,
            ObjectMapper objectMapper,
            @Property(name = "processor.vwap.window.duration", defaultValue = "5m") Duration windowDuration) {
        this.cache = cache;
        this.objectMapper = objectMapper;
        this.windowDuration = windowDuration;
        LOG.info("VwapCalculator initialized with window duration: {} (Redis-backed)", windowDuration);
    }

    /**
     * Calculates VWAP for a trade based on the sliding window of previous trades.
     * Uses Redis sorted set where score = timestamp (seconds) and member = trade data (JSON).
     *
     * @param trade The trade to calculate VWAP for
     * @return Mono emitting the VWAP value
     */
    public Mono<BigDecimal> calculate(Trade trade) {
        String redisKey = "vwap:" + trade.symbol();
        double currentScore = trade.tradeTime().getEpochSecond();
        double cutoffScore = trade.tradeTime().minus(windowDuration).getEpochSecond();

        return Mono.defer(() -> {
            // 1. Remove old trades outside the window
            return cache.zRemoveByScore(redisKey, cutoffScore)
                    // 2. Add current trade to sorted set
                    .then(addTradeToWindow(redisKey, currentScore, trade))
                    // 3. Get all trades in the window and calculate VWAP
                    .then(calculateVwapFromWindow(redisKey, cutoffScore, currentScore));
        }).onErrorResume(error -> {
            LOG.error("Error calculating VWAP for {}, falling back to trade price", trade.symbol(), error);
            return Mono.just(trade.price());
        });
    }

    /**
     * Adds a trade to the Redis sorted set window.
     */
    private Mono<Void> addTradeToWindow(String redisKey, double score, Trade trade) {
        return Mono.fromCallable(() -> {
            TradeWindow window = new TradeWindow(trade.price(), trade.quantity());
            return objectMapper.writeValueAsString(window);
        }).flatMap(json -> cache.zAdd(redisKey, score, json))
        .onErrorResume(JsonProcessingException.class, error -> {
            LOG.error("Failed to serialize trade window", error);
            return Mono.empty();
        });
    }

    /**
     * Retrieves trades from window and calculates VWAP.
     */
    private Mono<BigDecimal> calculateVwapFromWindow(String redisKey, double minScore, double maxScore) {
        return cache.zRangeByScore(redisKey, minScore, maxScore)
                .flatMap(this::deserializeTradeWindow)
                .reduce(
                        new VwapAccumulator(),
                        (accumulator, window) -> {
                            accumulator.addTrade(window.price, window.quantity);
                            return accumulator;
                        }
                )
                .map(VwapAccumulator::calculateVwap)
                .defaultIfEmpty(BigDecimal.ZERO);
    }

    /**
     * Deserializes a trade window from JSON.
     */
    private Mono<TradeWindow> deserializeTradeWindow(String json) {
        return Mono.fromCallable(() -> objectMapper.readValue(json, TradeWindow.class))
                .onErrorResume(JsonProcessingException.class, error -> {
                    LOG.error("Failed to deserialize trade window", error);
                    return Mono.empty();
                });
    }

    /**
     * Internal record for storing trade data in Redis.
     */
    private record TradeWindow(BigDecimal price, BigDecimal quantity) {}

    /**
     * Accumulator for calculating VWAP.
     */
    private class VwapAccumulator {
        private BigDecimal totalPriceQuantity = BigDecimal.ZERO;
        private BigDecimal totalQuantity = BigDecimal.ZERO;

        void addTrade(BigDecimal price, BigDecimal quantity) {
            totalPriceQuantity = totalPriceQuantity.add(price.multiply(quantity));
            totalQuantity = totalQuantity.add(quantity);
        }

        BigDecimal calculateVwap() {
            if (totalQuantity.compareTo(BigDecimal.ZERO) == 0) {
                return BigDecimal.ZERO;
            }
            return totalPriceQuantity.divide(totalQuantity, scale, RoundingMode.HALF_UP);
        }
    }
}
