package ch.xavier.tradeflow.aggregation.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generic JSON deserializer for Kafka Streams using Jackson.
 */
public class JsonDeserializer<T> implements Deserializer<T> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonDeserializer.class);
    private final Class<T> targetType;
    private final ObjectMapper objectMapper;

    public JsonDeserializer(Class<T> targetType, ObjectMapper objectMapper) {
        this.targetType = targetType;
        this.objectMapper = objectMapper;
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }

        try {
            return objectMapper.readValue(data, targetType);
        } catch (Exception e) {
            LOG.error("Error deserializing JSON from topic {}: {}", topic, new String(data), e);
            throw new RuntimeException("Failed to deserialize from JSON", e);
        }
    }
}
