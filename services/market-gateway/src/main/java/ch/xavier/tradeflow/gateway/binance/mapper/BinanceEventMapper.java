package ch.xavier.tradeflow.gateway.binance.mapper;

import ch.xavier.tradeflow.common.models.MarketEvent;
import ch.xavier.tradeflow.common.models.OrderBookUpdate;
import ch.xavier.tradeflow.common.models.Quote;
import ch.xavier.tradeflow.common.models.Ticker;
import ch.xavier.tradeflow.common.models.Trade;
import ch.xavier.tradeflow.gateway.binance.dto.Binance24hrTickerEvent;
import ch.xavier.tradeflow.gateway.binance.dto.BinanceAggTradeEvent;
import ch.xavier.tradeflow.gateway.binance.dto.BinanceBookTickerEvent;
import ch.xavier.tradeflow.gateway.binance.dto.BinanceEvent;
import ch.xavier.tradeflow.gateway.binance.dto.BinanceKlineEvent;
import jakarta.inject.Singleton;

import java.time.Instant;

/**
 * Maps Binance WebSocket events to domain models.
 */
@Singleton
public class BinanceEventMapper {

    private static final String EXCHANGE = "BINANCE";

    /**
     * Maps a Binance event to a domain MarketEvent.
     *
     * @param event Binance WebSocket event
     * @return Domain market event
     */
    public MarketEvent toDomain(BinanceEvent event) {
        return switch (event) {
            case BinanceAggTradeEvent trade -> mapTrade(trade);
            case BinanceBookTickerEvent bookTicker -> mapBookTicker(bookTicker);
            case BinanceKlineEvent kline -> mapKline(kline);
            case Binance24hrTickerEvent ticker -> mapTicker(ticker);
        };
    }

    private Trade mapTrade(BinanceAggTradeEvent event) {
        return new Trade(
            Instant.ofEpochMilli(event.eventTime()),
            EXCHANGE,
            event.symbol(),
            event.aggregateTradeId(),
            event.price(),
            event.quantity(),
            Instant.ofEpochMilli(event.tradeTime()),
            !event.isBuyerMaker() // isLongTrade = buyer is taker (not maker)
        );
    }

    private OrderBookUpdate mapBookTicker(BinanceBookTickerEvent event) {
        return new OrderBookUpdate(
            Instant.ofEpochMilli(event.eventTime()),
            EXCHANGE,
            event.symbol(),
            event.updateId(),
            Instant.ofEpochMilli(event.eventTime()), // Use event time as transaction time
            event.bestBidPrice(),
            event.bestBidQty(),
            event.bestAskPrice(),
            event.bestAskQty()
        );
    }

    private Quote mapKline(BinanceKlineEvent event) {
        BinanceKlineEvent.KlineData k = event.kline();
        return new Quote(
            Instant.ofEpochMilli(event.eventTime()),
            EXCHANGE,
            event.symbol(),
            Instant.ofEpochMilli(k.startTime()),
            Instant.ofEpochMilli(k.closeTime()),
            k.interval(),
            k.openPrice(),
            k.closePrice(),
            k.highPrice(),
            k.lowPrice(),
            k.baseAssetVolume(),
            k.quoteAssetVolume(),
            k.numberOfTrades(),
            k.isClosed(),
            k.takerBuyBaseAssetVolume(),
            k.takerBuyQuoteAssetVolume()
        );
    }

    private Ticker mapTicker(Binance24hrTickerEvent event) {
        return new Ticker(
            Instant.ofEpochMilli(event.eventTime()),
            EXCHANGE,
            event.symbol(),
            event.priceChange(),
            event.priceChangePercent(),
            event.lastPrice(),
            event.openPrice(),
            event.highPrice(),
            event.lowPrice(),
            event.totalTradedBaseAssetVolume(),
            event.totalTradedQuoteAssetVolume(),
            event.totalNumberOfTrades().longValue()
        );
    }
}
