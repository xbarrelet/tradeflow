package ch.xavier.tradeflow.common.kafka;

import ch.xavier.tradeflow.common.avro.MarketEventWrapper;
import ch.xavier.tradeflow.common.models.MarketEvent;
import ch.xavier.tradeflow.common.models.OrderBookUpdate;
import ch.xavier.tradeflow.common.models.Quote;
import ch.xavier.tradeflow.common.models.Ticker;
import ch.xavier.tradeflow.common.models.Trade;
import jakarta.inject.Singleton;

import java.time.Instant;

/**
 * Maps between domain MarketEvent models and Avro-generated models.
 */
@Singleton
public class MarketEventMapper {

    /**
     * Converts a domain MarketEvent to an Avro MarketEventWrapper.
     */
    public MarketEventWrapper toAvro(MarketEvent event) {
        return MarketEventWrapper.newBuilder()
                .setEvent(toAvroEvent(event))
                .build();
    }

    /**
     * Converts an Avro MarketEventWrapper to a domain MarketEvent.
     */
    public MarketEvent fromAvro(MarketEventWrapper wrapper) {
        Object avroEvent = wrapper.getEvent();

        return switch (avroEvent) {
            case ch.xavier.tradeflow.common.avro.Trade trade -> fromAvroTrade(trade);
            case ch.xavier.tradeflow.common.avro.Quote quote -> fromAvroQuote(quote);
            case ch.xavier.tradeflow.common.avro.OrderBookUpdate orderBook -> fromAvroOrderBook(orderBook);
            case ch.xavier.tradeflow.common.avro.Ticker ticker -> fromAvroTicker(ticker);
            default -> throw new IllegalArgumentException("Unknown event type: " + avroEvent.getClass());
        };
    }

    private Object toAvroEvent(MarketEvent event) {
        return switch (event) {
            case Trade trade -> toAvroTrade(trade);
            case Quote quote -> toAvroQuote(quote);
            case OrderBookUpdate orderBook -> toAvroOrderBook(orderBook);
            case Ticker ticker -> toAvroTicker(ticker);
        };
    }

    private ch.xavier.tradeflow.common.avro.Trade toAvroTrade(Trade trade) {
        return ch.xavier.tradeflow.common.avro.Trade.newBuilder()
                .setEventTime(trade.eventTime())
                .setExchange(trade.exchange())
                .setSymbol(trade.symbol())
                .setAggregateTradeId(trade.aggregateTradeId())
                .setPrice(trade.price())
                .setQuantity(trade.quantity())
                .setTradeTime(trade.tradeTime())
                .setIsLongTrade(trade.isLongTrade())
                .build();
    }

    private Trade fromAvroTrade(ch.xavier.tradeflow.common.avro.Trade avroTrade) {
        return new Trade(
                avroTrade.getEventTime(),
                avroTrade.getExchange().toString(),
                avroTrade.getSymbol().toString(),
                avroTrade.getAggregateTradeId(),
                avroTrade.getPrice(),
                avroTrade.getQuantity(),
                avroTrade.getTradeTime(),
                avroTrade.getIsLongTrade()
        );
    }

    private ch.xavier.tradeflow.common.avro.Quote toAvroQuote(Quote quote) {
        return ch.xavier.tradeflow.common.avro.Quote.newBuilder()
                .setEventTime(quote.eventTime())
                .setExchange(quote.exchange())
                .setSymbol(quote.symbol())
                .setStartTime(quote.startTime())
                .setCloseTime(quote.closeTime())
                .setInterval(quote.interval())
                .setOpenPrice(quote.openPrice())
                .setClosePrice(quote.closePrice())
                .setHighPrice(quote.highPrice())
                .setLowPrice(quote.lowPrice())
                .setBaseVolume(quote.baseVolume())
                .setQuoteVolume(quote.quoteVolume())
                .setNumberOfTrades(quote.numberOfTrades())
                .setIsClosed(quote.isClosed())
                .setTakerBuyBaseVolume(quote.takerBuyBaseVolume())
                .setTakerBuyQuoteVolume(quote.takerBuyQuoteVolume())
                .build();
    }

    private Quote fromAvroQuote(ch.xavier.tradeflow.common.avro.Quote avroQuote) {
        return new Quote(
                avroQuote.getEventTime(),
                avroQuote.getExchange().toString(),
                avroQuote.getSymbol().toString(),
                avroQuote.getStartTime(),
                avroQuote.getCloseTime(),
                avroQuote.getInterval().toString(),
                avroQuote.getOpenPrice(),
                avroQuote.getClosePrice(),
                avroQuote.getHighPrice(),
                avroQuote.getLowPrice(),
                avroQuote.getBaseVolume(),
                avroQuote.getQuoteVolume(),
                avroQuote.getNumberOfTrades(),
                avroQuote.getIsClosed(),
                avroQuote.getTakerBuyBaseVolume(),
                avroQuote.getTakerBuyQuoteVolume()
        );
    }

    private ch.xavier.tradeflow.common.avro.OrderBookUpdate toAvroOrderBook(OrderBookUpdate orderBook) {
        return ch.xavier.tradeflow.common.avro.OrderBookUpdate.newBuilder()
                .setEventTime(orderBook.eventTime())
                .setExchange(orderBook.exchange())
                .setSymbol(orderBook.symbol())
                .setUpdateId(orderBook.updateId())
                .setTransactionTime(orderBook.transactionTime())
                .setBestBidPrice(orderBook.bestBidPrice())
                .setBestBidQty(orderBook.bestBidQty())
                .setBestAskPrice(orderBook.bestAskPrice())
                .setBestAskQty(orderBook.bestAskQty())
                .build();
    }

    private OrderBookUpdate fromAvroOrderBook(ch.xavier.tradeflow.common.avro.OrderBookUpdate avroOrderBook) {
        return new OrderBookUpdate(
                avroOrderBook.getEventTime(),
                avroOrderBook.getExchange().toString(),
                avroOrderBook.getSymbol().toString(),
                avroOrderBook.getUpdateId(),
                avroOrderBook.getTransactionTime(),
                avroOrderBook.getBestBidPrice(),
                avroOrderBook.getBestBidQty(),
                avroOrderBook.getBestAskPrice(),
                avroOrderBook.getBestAskQty()
        );
    }

    private ch.xavier.tradeflow.common.avro.Ticker toAvroTicker(Ticker ticker) {
        return ch.xavier.tradeflow.common.avro.Ticker.newBuilder()
                .setEventTime(ticker.eventTime())
                .setExchange(ticker.exchange())
                .setSymbol(ticker.symbol())
                .setPriceChange(ticker.priceChange())
                .setPriceChangePercent(ticker.priceChangePercent())
                .setLastPrice(ticker.lastPrice())
                .setOpenPrice(ticker.openPrice())
                .setHighPrice(ticker.highPrice())
                .setLowPrice(ticker.lowPrice())
                .setBaseVolume(ticker.baseVolume())
                .setQuoteVolume(ticker.quoteVolume())
                .setNumberOfTrades(ticker.numberOfTrades())
                .build();
    }

    private Ticker fromAvroTicker(ch.xavier.tradeflow.common.avro.Ticker avroTicker) {
        return new Ticker(
                avroTicker.getEventTime(),
                avroTicker.getExchange().toString(),
                avroTicker.getSymbol().toString(),
                avroTicker.getPriceChange(),
                avroTicker.getPriceChangePercent(),
                avroTicker.getLastPrice(),
                avroTicker.getOpenPrice(),
                avroTicker.getHighPrice(),
                avroTicker.getLowPrice(),
                avroTicker.getBaseVolume(),
                avroTicker.getQuoteVolume(),
                avroTicker.getNumberOfTrades()
        );
    }
}
