package ch.xavier.tradeflow.processor.domain.enrichment;

import ch.xavier.tradeflow.common.models.OrderBookUpdate;
import ch.xavier.tradeflow.processor.infrastructure.cache.RedisCacheManager;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;

/**
 * Calculates the bid-ask spread from order book updates.
 * Uses Redis for distributed caching of latest spreads across processor instances.
 */
@Singleton
public class SpreadCalculator {

    private static final Logger LOG = LoggerFactory.getLogger(SpreadCalculator.class);

    private static final Duration SPREAD_TTL = Duration.ofMinutes(5);
    private final int scale = 8;

    private final RedisCacheManager cache;

    public SpreadCalculator(RedisCacheManager cache) {
        this.cache = cache;
        LOG.info("SpreadCalculator initialized (Redis-backed)");
    }

    /**
     * Calculates the bid-ask spread from an order book update and caches it.
     *
     * @param orderBook The order book update
     * @return Mono emitting the spread (ask - bid)
     */
    public Mono<BigDecimal> calculate(OrderBookUpdate orderBook) {
        BigDecimal spread = orderBook.bestAskPrice().subtract(orderBook.bestBidPrice());
        String redisKey = "spread:" + orderBook.symbol();

        return cache.set(redisKey, spread.toString(), SPREAD_TTL)
                .thenReturn(spread)
                .doOnSuccess(s -> LOG.debug("Cached spread for {}: {}", orderBook.symbol(), s));
    }

    /**
     * Gets the latest known spread for a symbol from Redis.
     *
     * @param symbol The trading symbol
     * @return Mono emitting the latest spread, or ZERO if not available
     */
    public Mono<BigDecimal> getLatestSpread(String symbol) {
        String redisKey = "spread:" + symbol;

        return cache.get(redisKey)
                .map(BigDecimal::new)
                .doOnNext(spread -> LOG.debug("Retrieved cached spread for {}: {}", symbol, spread))
                .defaultIfEmpty(BigDecimal.ZERO)
                .onErrorResume(error -> {
                    LOG.warn("Error retrieving spread for {}, defaulting to ZERO", symbol, error);
                    return Mono.just(BigDecimal.ZERO);
                });
    }

    /**
     * Calculates the spread as a percentage of the mid-price.
     *
     * @param orderBook The order book update
     * @return Mono emitting the spread percentage
     */
    public Mono<BigDecimal> calculateSpreadPercentage(OrderBookUpdate orderBook) {
        return Mono.fromCallable(() -> {
            BigDecimal spread = orderBook.bestAskPrice().subtract(orderBook.bestBidPrice());
            BigDecimal midPrice = orderBook.bestAskPrice().add(orderBook.bestBidPrice())
                    .divide(BigDecimal.valueOf(2), scale, RoundingMode.HALF_UP);

            if (midPrice.compareTo(BigDecimal.ZERO) == 0) {
                return BigDecimal.ZERO;
            }

            return spread.divide(midPrice, scale, RoundingMode.HALF_UP)
                    .multiply(BigDecimal.valueOf(100));
        });
    }
}
