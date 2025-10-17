package ch.xavier.tradeflow.aggregation.serde;

import ch.xavier.tradeflow.common.kafka.CandleDeserializer;
import ch.xavier.tradeflow.common.kafka.CandleSerializer;
import ch.xavier.tradeflow.common.kafka.MarketEventDeserializer;
import ch.xavier.tradeflow.common.kafka.MarketEventSerializer;
import ch.xavier.tradeflow.common.models.Candle;
import ch.xavier.tradeflow.common.models.Quote;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * Avro Serdes factory for Kafka Streams.
 * Provides serializers/deserializers for domain objects using Avro with Schema Registry.
 */
public class AvroSerdes {

    /**
     * Creates a Serde for Quote objects using Avro serialization.
     */
    public static Serde<Quote> quoteSerde() {
        return new QuoteSerde();
    }

    /**
     * Creates a Serde for Candle objects using Avro serialization.
     */
    public static Serde<Candle> candleSerde() {
        return Serdes.serdeFrom(
                new CandleSerializer(),
                new CandleDeserializer()
        );
    }

    /**
     * Custom Serde for Quote that wraps MarketEvent serializers.
     * The market.quotes topic contains MarketEvent objects that are all Quote instances.
     */
    private static class QuoteSerde implements Serde<Quote> {
        private final QuoteSerializer serializer = new QuoteSerializer();
        private final QuoteDeserializer deserializer = new QuoteDeserializer();

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            serializer.configure(configs, isKey);
            deserializer.configure(configs, isKey);
        }

        @Override
        public void close() {
            serializer.close();
            deserializer.close();
        }

        @Override
        public Serializer<Quote> serializer() {
            return serializer;
        }

        @Override
        public Deserializer<Quote> deserializer() {
            return deserializer;
        }
    }

    /**
     * Serializer for Quote that uses MarketEventSerializer.
     */
    private static class QuoteSerializer implements Serializer<Quote> {
        private final MarketEventSerializer marketEventSerializer = new MarketEventSerializer();

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            marketEventSerializer.configure(configs, isKey);
        }

        @Override
        public byte[] serialize(String topic, Quote data) {
            return marketEventSerializer.serialize(topic, data);
        }

        @Override
        public void close() {
            marketEventSerializer.close();
        }
    }

    /**
     * Deserializer for Quote that uses MarketEventDeserializer.
     */
    private static class QuoteDeserializer implements Deserializer<Quote> {
        private final MarketEventDeserializer marketEventDeserializer = new MarketEventDeserializer();

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            marketEventDeserializer.configure(configs, isKey);
        }

        @Override
        public Quote deserialize(String topic, byte[] data) {
            if (data == null) {
                return null;
            }
            // market.quotes topic only contains Quote objects
            return (Quote) marketEventDeserializer.deserialize(topic, data);
        }

        @Override
        public void close() {
            marketEventDeserializer.close();
        }
    }
}
