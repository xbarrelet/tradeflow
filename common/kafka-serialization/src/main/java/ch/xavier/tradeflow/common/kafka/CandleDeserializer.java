package ch.xavier.tradeflow.common.kafka;

import ch.xavier.tradeflow.common.avro.Candle;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

/**
 * Kafka deserializer for Candle objects.
 * Uses Avro with Schema Registry for deserialization.
 */
public class CandleDeserializer implements Deserializer<ch.xavier.tradeflow.common.models.Candle> {

    private final KafkaAvroDeserializer avroDeserializer = new KafkaAvroDeserializer();
    private final CandleMapper mapper = new CandleMapper();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        avroDeserializer.configure(configs, isKey);
    }

    @Override
    public ch.xavier.tradeflow.common.models.Candle deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }

        Candle avroCandle = (Candle) avroDeserializer.deserialize(topic, data);
        return mapper.fromAvro(avroCandle);
    }

    @Override
    public void close() {
        avroDeserializer.close();
    }
}
