package ch.xavier.tradeflow.common.kafka;

import ch.xavier.tradeflow.common.avro.MarketEventWrapper;
import ch.xavier.tradeflow.common.models.MarketEvent;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

/**
 * Kafka deserializer for MarketEvent objects.
 * Uses Avro with Schema Registry for deserialization.
 */
public class MarketEventDeserializer implements Deserializer<MarketEvent> {

    private final KafkaAvroDeserializer avroDeserializer = new KafkaAvroDeserializer();
    private final MarketEventMapper mapper = new MarketEventMapper();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        avroDeserializer.configure(configs, isKey);
    }

    @Override
    public MarketEvent deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }

        MarketEventWrapper avroWrapper = (MarketEventWrapper) avroDeserializer.deserialize(topic, data);
        return mapper.fromAvro(avroWrapper);
    }

    @Override
    public void close() {
        avroDeserializer.close();
    }
}
