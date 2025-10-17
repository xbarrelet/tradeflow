package ch.xavier.tradeflow.risk.state;

import io.lettuce.core.api.sync.RedisCommands;
import jakarta.inject.Singleton;

import java.time.Duration;

@Singleton
public class AlertDeduplicator {

    private final RedisCommands<String, String> redis;
    private static final Duration COOLDOWN = Duration.ofMinutes(5);

    public AlertDeduplicator(RedisCommands<String, String> redis) {
        this.redis = redis;
    }

    public boolean isDuplicate(String ruleName, String symbol) {
        String key = "alert:" + ruleName + ":" + symbol;
        Long exists = redis.exists(key);
        return exists != null && exists > 0;
    }

    public void markPublished(String ruleName, String symbol) {
        String key = "alert:" + ruleName + ":" + symbol;
        redis.setex(key, COOLDOWN.toSeconds(), "1");
    }
}
