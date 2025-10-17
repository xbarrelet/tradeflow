package ch.xavier.tradeflow.risk.state;

import ch.xavier.tradeflow.common.models.EnrichedTrade;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.api.sync.RedisCommands;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

@Singleton
public class SlidingWindowManager {
    private static final Logger LOG = LoggerFactory.getLogger(SlidingWindowManager.class);

    private final RedisCommands<String, String> redis;
    private final ObjectMapper objectMapper;

    public SlidingWindowManager(RedisCommands<String, String> redis, ObjectMapper objectMapper) {
        this.redis = redis;
        this.objectMapper = objectMapper;
    }

    public void addTrade(EnrichedTrade trade) {
        String key = "window:" + trade.originalTrade().symbol();
        long timestamp = trade.originalTrade().eventTime().toEpochMilli();

        try {
            String json = objectMapper.writeValueAsString(trade);
            redis.zadd(key, timestamp, json);

            long cutoff = Instant.now().minus(1, ChronoUnit.HOURS).toEpochMilli();
            redis.zremrangebyscore(key, 0, cutoff);

        } catch (JsonProcessingException e) {
            LOG.error("Failed to serialize trade for window", e);
        }
    }

    public List<EnrichedTrade> getWindow(String symbol, Duration window) {
        String key = "window:" + symbol;
        long cutoff = Instant.now().minus(window).toEpochMilli();

        List<String> jsonTrades = redis.zrangebyscore(key, cutoff, Double.MAX_VALUE);

        List<EnrichedTrade> trades = new ArrayList<>();
        for (String json : jsonTrades) {
            try {
                EnrichedTrade trade = objectMapper.readValue(json, EnrichedTrade.class);
                trades.add(trade);
            } catch (JsonProcessingException e) {
                LOG.error("Failed to deserialize trade from window", e);
            }
        }

        return trades;
    }
}
