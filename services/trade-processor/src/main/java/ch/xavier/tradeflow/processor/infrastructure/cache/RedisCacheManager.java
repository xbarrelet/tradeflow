package ch.xavier.tradeflow.processor.infrastructure.cache;

import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.reactive.RedisReactiveCommands;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * Reactive Redis cache manager using Lettuce.
 * Provides basic cache operations for the trade processor.
 *
 * NOTE: Currently not actively used - the calculators use in-memory storage.
 * This class is prepared for future distributed caching when scaling horizontally.
 */
@Singleton
public class RedisCacheManager {

    private static final Logger LOG = LoggerFactory.getLogger(RedisCacheManager.class);

    private final RedisReactiveCommands<String, String> commands;

    public RedisCacheManager(StatefulRedisConnection<String, String> connection) {
        this.commands = connection.reactive();
        LOG.info("RedisCacheManager initialized");
    }

    /**
     * Gets a value from cache.
     *
     * @param key The cache key
     * @return Mono emitting the cached value, or empty if not found
     */
    public Mono<String> get(String key) {
        return commands.get(key)
                .doOnNext(value -> LOG.debug("Cache hit for key: {}", key))
                .doOnSuccess(value -> {
                    if (value == null) {
                        LOG.debug("Cache miss for key: {}", key);
                    }
                });
    }

    /**
     * Sets a value in cache with expiration.
     *
     * @param key The cache key
     * @param value The value to cache
     * @param ttl Time-to-live duration
     * @return Mono that completes when the value is cached
     */
    public Mono<Void> set(String key, String value, Duration ttl) {
        return commands.setex(key, ttl.getSeconds(), value)
                .doOnSuccess(result -> LOG.debug("Cached value for key: {} with TTL: {}", key, ttl))
                .then();
    }

    /**
     * Deletes a value from cache.
     *
     * @param key The cache key
     * @return Mono that completes when the key is deleted
     */
    public Mono<Void> delete(String key) {
        return commands.del(key)
                .doOnSuccess(count -> LOG.debug("Deleted {} keys for pattern: {}", count, key))
                .then();
    }

    /**
     * Adds a value to a sorted set with a score (useful for time-series data).
     *
     * @param key The sorted set key
     * @param score The score (typically timestamp)
     * @param member The member value
     * @return Mono that completes when added
     */
    public Mono<Void> zAdd(String key, double score, String member) {
        return commands.zadd(key, score, member)
                .doOnSuccess(added -> LOG.debug("Added to sorted set {}: score={}, member={}", key, score, member))
                .then();
    }

    /**
     * Gets members from a sorted set within a score range.
     *
     * @param key The sorted set key
     * @param minScore Minimum score (inclusive)
     * @param maxScore Maximum score (inclusive)
     * @return Flux of members in the range
     */
    public reactor.core.publisher.Flux<String> zRangeByScore(String key, double minScore, double maxScore) {
        return commands.zrangebyscore(key, minScore, maxScore)
                .doOnComplete(() -> LOG.debug("Retrieved range from sorted set: {}", key));
    }

    /**
     * Removes members from a sorted set with scores below a threshold.
     * Useful for implementing sliding time windows.
     *
     * @param key The sorted set key
     * @param maxScore Maximum score to remove (exclusive)
     * @return Mono emitting the number of removed members
     */
    public Mono<Long> zRemoveByScore(String key, double maxScore) {
        return commands.zremrangebyscore(key, "-inf", String.valueOf(maxScore))
                .doOnSuccess(count -> LOG.debug("Removed {} old entries from sorted set: {}", count, key));
    }
}
