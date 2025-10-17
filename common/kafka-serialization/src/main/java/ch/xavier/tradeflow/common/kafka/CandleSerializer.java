package ch.xavier.tradeflow.common.kafka;

import ch.xavier.tradeflow.common.avro.Candle;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * Kafka serializer for Candle objects.
 * Uses Avro with Schema Registry for serialization.
 */
public class CandleSerializer implements Serializer<ch.xavier.tradeflow.common.models.Candle> {

    private final KafkaAvroSerializer avroSerializer = new KafkaAvroSerializer();
    private final CandleMapper mapper = new CandleMapper();

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        avroSerializer.configure(configs, isKey);
    }

    @Override
    public byte[] serialize(String topic, ch.xavier.tradeflow.common.models.Candle data) {
        if (data == null) {
            return null;
        }

        Candle avroCandle = mapper.toAvro(data);
        return avroSerializer.serialize(topic, avroCandle);
    }

    @Override
    public void close() {
        avroSerializer.close();
    }
}
