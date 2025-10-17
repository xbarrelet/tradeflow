package ch.xavier.tradeflow.aggregation.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.annotation.NonNull;

/**
 * Configuration properties for Kafka Streams.
 */
@ConfigurationProperties("kafka.streams")
public record KafkaStreamsConfig(
        @NonNull String bootstrapServers,
        @NonNull String applicationId,
        @NonNull String stateDir,
        int numStreamThreads,
        long commitIntervalMs,
        long cacheSizeBuffering,
        String processingGuarantee
) {
    public KafkaStreamsConfig {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalArgumentException("Bootstrap servers cannot be null or empty");
        }
        if (applicationId == null || applicationId.isBlank()) {
            throw new IllegalArgumentException("Application ID cannot be null or empty");
        }
    }
}
