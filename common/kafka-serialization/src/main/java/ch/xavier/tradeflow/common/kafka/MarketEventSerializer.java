package ch.xavier.tradeflow.common.kafka;

import ch.xavier.tradeflow.common.avro.MarketEventWrapper;
import ch.xavier.tradeflow.common.models.MarketEvent;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * Kafka serializer for MarketEvent objects.
 * Uses Avro with Schema Registry for serialization.
 */
public class MarketEventSerializer implements Serializer<MarketEvent> {

    private final KafkaAvroSerializer avroSerializer = new KafkaAvroSerializer();
    private final MarketEventMapper mapper = new MarketEventMapper();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        avroSerializer.configure(configs, isKey);
    }

    @Override
    public byte[] serialize(String topic, MarketEvent data) {
        if (data == null) {
            return null;
        }

        MarketEventWrapper avroWrapper = mapper.toAvro(data);
        return avroSerializer.serialize(topic, avroWrapper);
    }

    @Override
    public void close() {
        avroSerializer.close();
    }
}