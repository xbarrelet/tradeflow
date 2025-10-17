package ch.xavier.tradeflow.aggregation.topology;

import ch.xavier.tradeflow.aggregation.aggregator.CandleAccumulator;
import ch.xavier.tradeflow.aggregation.aggregator.CandleAggregator;
import ch.xavier.tradeflow.aggregation.serde.AvroSerdes;
import ch.xavier.tradeflow.aggregation.serde.JsonSerdes;
import ch.xavier.tradeflow.common.models.Candle;
import ch.xavier.tradeflow.common.models.Quote;
import jakarta.inject.Singleton;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Kafka Streams topology for aggregating Quote events into OHLCV candles.
 * Creates time-windowed aggregations for 1-minute candles.
 */
@Singleton
public class CandleAggregationTopology {

    private static final Logger LOG = LoggerFactory.getLogger(CandleAggregationTopology.class);

    private static final String INPUT_TOPIC = "market.quotes";
    private static final String OUTPUT_TOPIC_1M = "market.candles.1m";

    private static final Duration WINDOW_SIZE_1M = Duration.ofMinutes(1);
    private static final Duration GRACE_PERIOD = Duration.ofSeconds(10);

    /**
     * Builds the candle aggregation topology.
     *
     * @param builder The Kafka Streams builder
     */
    public void buildTopology(StreamsBuilder builder) {
        LOG.info("Building candle aggregation topology");

        // Source stream: Quote events keyed by symbol (using Avro deserialization)
        KStream<String, Quote> quotesStream = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), AvroSerdes.quoteSerde())
        );

        // 1-minute candle aggregation
        aggregate1mCandles(quotesStream);

        LOG.info("Candle aggregation topology built successfully");
    }

    /**
     * Creates 1-minute candle aggregations from quote stream.
     */
    private void aggregate1mCandles(KStream<String, Quote> quotesStream) {
        quotesStream
                // Group by symbol (key is already symbol, using Avro serde for values)
                .groupByKey(Grouped.with(Serdes.String(), AvroSerdes.quoteSerde()))

                // Create tumbling time windows of 1 minute
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE_1M))

                // Aggregate quotes into candles (using JSON for internal state store)
                .aggregate(
                        () -> null,  // Initializer: start with null, first quote initializes accumulator
                        new CandleAggregator("1m"),
                        Materialized.with(Serdes.String(), JsonSerdes.candleAccumulatorSerde())
                )

                // Convert windowed key back to regular string key
                .toStream((windowedKey, accumulator) -> windowedKey.key())

                // Filter out null accumulators (shouldn't happen but defensive)
                .filter((key, accumulator) -> accumulator != null)

                // Convert accumulator to final Candle
                .mapValues(CandleAggregator::toCandle)

                // Log candle creation
                .peek((symbol, candle) ->
                        LOG.info("Generated 1m candle for {}: OHLC [{}, {}, {}, {}], volume={}",
                                symbol, candle.open(), candle.high(), candle.low(), candle.close(), candle.volume())
                )

                // Publish to output topic (using Avro serialization)
                .to(OUTPUT_TOPIC_1M, Produced.with(Serdes.String(), AvroSerdes.candleSerde()));
    }
}
