package ch.xavier.tradeflow.common.kafka;

import jakarta.inject.Singleton;

/**
 * Maps between domain Candle models and Avro-generated models.
 */
@Singleton
public class CandleMapper {

    /**
     * Converts a domain Candle to an Avro Candle.
     */
    public ch.xavier.tradeflow.common.avro.Candle toAvro(ch.xavier.tradeflow.common.models.Candle candle) {
        return ch.xavier.tradeflow.common.avro.Candle.newBuilder()
                .setTimestamp(candle.timestamp())
                .setExchange(candle.exchange())
                .setSymbol(candle.symbol())
                .setInterval(candle.interval())
                .setStartTime(candle.startTime())
                .setEndTime(candle.endTime())
                .setOpen(candle.open())
                .setHigh(candle.high())
                .setLow(candle.low())
                .setClose(candle.close())
                .setVolume(candle.volume())
                .setQuoteVolume(candle.quoteVolume())
                .setNumberOfTrades(candle.numberOfTrades())
                .setTakerBuyBaseVolume(candle.takerBuyBaseVolume())
                .setTakerBuyQuoteVolume(candle.takerBuyQuoteVolume())
                .build();
    }

    /**
     * Converts an Avro Candle to a domain Candle.
     */
    public ch.xavier.tradeflow.common.models.Candle fromAvro(ch.xavier.tradeflow.common.avro.Candle avroCandle) {
        return new ch.xavier.tradeflow.common.models.Candle(
                avroCandle.getTimestamp(),
                avroCandle.getExchange().toString(),
                avroCandle.getSymbol().toString(),
                avroCandle.getInterval().toString(),
                avroCandle.getStartTime(),
                avroCandle.getEndTime(),
                avroCandle.getOpen(),
                avroCandle.getHigh(),
                avroCandle.getLow(),
                avroCandle.getClose(),
                avroCandle.getVolume(),
                avroCandle.getQuoteVolume(),
                avroCandle.getNumberOfTrades(),
                avroCandle.getTakerBuyBaseVolume(),
                avroCandle.getTakerBuyQuoteVolume()
        );
    }
}
