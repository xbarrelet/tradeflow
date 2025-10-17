package ch.xavier.tradeflow.aggregation.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generic JSON serializer for Kafka Streams using Jackson.
 */
public class JsonSerializer<T> implements Serializer<T> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonSerializer.class);
    private final ObjectMapper objectMapper;

    public JsonSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public byte[] serialize(String topic, T data) {
        if (data == null) {
            return null;
        }

        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (Exception e) {
            LOG.error("Error serializing object to JSON for topic {}: {}", topic, data, e);
            throw new RuntimeException("Failed to serialize to JSON", e);
        }
    }
}
