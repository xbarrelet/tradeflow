package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.Trade;
import ch.xavier.tradeflow.common.models.VolumeProfile;
import ch.xavier.tradeflow.processor.infrastructure.cache.RedisCacheManager;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.context.annotation.Property;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Calculates volume profiles over different time windows (1m, 5m, 1h).
 * Uses Redis sorted sets for distributed state management and sliding window calculations.
 */
@Singleton
public class VolumeProfileCalculator {

    private static final Logger LOG = LoggerFactory.getLogger(VolumeProfileCalculator.class);

    private static final Duration WINDOW_1M = Duration.ofMinutes(1);
    private static final Duration WINDOW_5M = Duration.ofMinutes(5);
    private static final Duration WINDOW_1H = Duration.ofHours(1);

    private final RedisCacheManager cache;
    private final ObjectMapper objectMapper;
    private final int maxWindowSize;

    public VolumeProfileCalculator(
            RedisCacheManager cache,
            ObjectMapper objectMapper,
            @Property(name = "processor.volume.window.size", defaultValue = "500") int maxWindowSize) {
        this.cache = cache;
        this.objectMapper = objectMapper;
        this.maxWindowSize = maxWindowSize;
        LOG.info("VolumeProfileCalculator initialized with max window size: {} (Redis-backed)", maxWindowSize);
    }

    /**
     * Calculates volume profile for a trade across multiple time windows.
     *
     * @param trade The trade to calculate volume profile for
     * @return Mono emitting the volume profile
     */
    public Mono<VolumeProfile> calculate(Trade trade) {
        String redisKey = "volume:" + trade.symbol();
        double currentScore = trade.tradeTime().getEpochSecond();

        return Mono.defer(() -> {
            // 1. Add trade to Redis sorted set
            return addTradeToWindow(redisKey, currentScore, trade)
                    // 2. Calculate volumes for different time windows
                    .then(Mono.zip(
                            calculateVolume(redisKey, trade.tradeTime(), WINDOW_1M),
                            calculateVolume(redisKey, trade.tradeTime(), WINDOW_5M),
                            calculateVolume(redisKey, trade.tradeTime(), WINDOW_1H),
                            calculatePriceDistribution(redisKey, trade.tradeTime(), WINDOW_5M)
                    ))
                    .map(tuple -> new VolumeProfile(
                            tuple.getT1(),  // volume1m
                            tuple.getT2(),  // volume5m
                            tuple.getT3(),  // volume1h
                            tuple.getT4()   // priceDistribution
                    ))
                    // 3. Clean up old trades to prevent unbounded growth
                    .flatMap(profile -> cleanupOldTrades(redisKey, trade.tradeTime())
                            .thenReturn(profile));
        }).onErrorResume(error -> {
            LOG.error("Error calculating volume profile for {}, returning zero profile", trade.symbol(), error);
            return Mono.just(new VolumeProfile(
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    BigDecimal.ZERO,
                    Map.of()
            ));
        });
    }

    /**
     * Adds a trade to the Redis sorted set window.
     */
    private Mono<Void> addTradeToWindow(String redisKey, double score, Trade trade) {
        return Mono.fromCallable(() -> {
            TradeEntry entry = new TradeEntry(trade.price(), trade.quantity());
            return objectMapper.writeValueAsString(entry);
        }).flatMap(json -> cache.zAdd(redisKey, score, json))
        .onErrorResume(JsonProcessingException.class, error -> {
            LOG.error("Failed to serialize trade entry", error);
            return Mono.empty();
        });
    }

    /**
     * Calculates total volume for a specific time window.
     */
    private Mono<BigDecimal> calculateVolume(String redisKey, Instant currentTime, Duration window) {
        double cutoffScore = currentTime.minus(window).getEpochSecond();
        double maxScore = currentTime.getEpochSecond();

        return cache.zRangeByScore(redisKey, cutoffScore, maxScore)
                .flatMap(this::deserializeTradeEntry)
                .map(TradeEntry::quantity)
                .reduce(BigDecimal.ZERO, BigDecimal::add)
                .defaultIfEmpty(BigDecimal.ZERO);
    }

    /**
     * Calculates price distribution (price -> volume) for a specific time window.
     */
    private Mono<Map<BigDecimal, BigDecimal>> calculatePriceDistribution(
            String redisKey, Instant currentTime, Duration window) {
        double cutoffScore = currentTime.minus(window).getEpochSecond();
        double maxScore = currentTime.getEpochSecond();

        return cache.zRangeByScore(redisKey, cutoffScore, maxScore)
                .flatMap(this::deserializeTradeEntry)
                .reduceWith(
                        () -> new HashMap<BigDecimal, BigDecimal>(),
                        (map, entry) -> {
                            map.merge(entry.price, entry.quantity, BigDecimal::add);
                            return map;
                        }
                );
//                .defaultIfEmpty(Map.of());
    }

    /**
     * Removes trades older than the longest window (1 hour) to prevent unbounded growth.
     */
    private Mono<Void> cleanupOldTrades(String redisKey, Instant currentTime) {
        double cutoffScore = currentTime.minus(WINDOW_1H).getEpochSecond();
        return cache.zRemoveByScore(redisKey, cutoffScore)
                .then();
    }

    /**
     * Deserializes a trade entry from JSON.
     */
    private Mono<TradeEntry> deserializeTradeEntry(String json) {
        return Mono.fromCallable(() -> objectMapper.readValue(json, TradeEntry.class))
                .onErrorResume(JsonProcessingException.class, error -> {
                    LOG.error("Failed to deserialize trade entry", error);
                    return Mono.empty();
                });
    }

    /**
     * Internal record for storing trade data in Redis.
     */
    private record TradeEntry(BigDecimal price, BigDecimal quantity) {}
}
