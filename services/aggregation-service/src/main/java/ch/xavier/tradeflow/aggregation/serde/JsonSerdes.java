package ch.xavier.tradeflow.aggregation.serde;

import ch.xavier.tradeflow.aggregation.aggregator.CandleAccumulator;
import ch.xavier.tradeflow.aggregation.models.ArbitrageAlert;
import ch.xavier.tradeflow.aggregation.models.VolumeSpike;
import ch.xavier.tradeflow.common.models.Candle;
import ch.xavier.tradeflow.common.models.Quote;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

/**
 * JSON Serdes factory for Kafka Streams.
 * Provides serializers/deserializers for domain objects using Jackson.
 */
public class JsonSerdes {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    /**
     * Creates a Serde for Quote objects.
     */
    public static Serde<Quote> quoteSerde() {
        return Serdes.serdeFrom(
                new JsonSerializer<>(OBJECT_MAPPER),
                new JsonDeserializer<>(Quote.class, OBJECT_MAPPER)
        );
    }

    /**
     * Creates a Serde for Candle objects.
     */
    public static Serde<Candle> candleSerde() {
        return Serdes.serdeFrom(
                new JsonSerializer<>(OBJECT_MAPPER),
                new JsonDeserializer<>(Candle.class, OBJECT_MAPPER)
        );
    }

    /**
     * Creates a Serde for CandleAccumulator objects (used in state stores).
     */
    public static Serde<CandleAccumulator> candleAccumulatorSerde() {
        return Serdes.serdeFrom(
                new JsonSerializer<>(OBJECT_MAPPER),
                new JsonDeserializer<>(CandleAccumulator.class, OBJECT_MAPPER)
        );
    }

    /**
     * Creates a Serde for VolumeSpike objects.
     */
    public static Serde<VolumeSpike> volumeSpikeSerde() {
        return Serdes.serdeFrom(
                new JsonSerializer<>(OBJECT_MAPPER),
                new JsonDeserializer<>(VolumeSpike.class, OBJECT_MAPPER)
        );
    }

    /**
     * Creates a Serde for ArbitrageAlert objects.
     */
    public static Serde<ArbitrageAlert> arbitrageAlertSerde() {
        return Serdes.serdeFrom(
                new JsonSerializer<>(OBJECT_MAPPER),
                new JsonDeserializer<>(ArbitrageAlert.class, OBJECT_MAPPER)
        );
    }
}
