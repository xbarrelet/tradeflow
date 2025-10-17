package ch.xavier.tradeflow.gateway.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.annotation.PostConstruct;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Configuration for exchange WebSocket streams.
 */
@ConfigurationProperties("binance")
@Serdeable
public class StreamConfig {

    private static final Logger log = LoggerFactory.getLogger(StreamConfig.class);

    @NotBlank
    private String baseUrl = "wss://stream.binance.com:9443";

    @Valid
    private ReconnectConfig reconnect = new ReconnectConfig();

    @Valid
    private List<SymbolConfig> symbols = new ArrayList<>();

    @PostConstruct
    public void init() {
        log.debug("StreamConfig initialized with {} symbols", symbols.size());
    }

    public String getBaseUrl() {
        return baseUrl;
    }

    public void setBaseUrl(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public ReconnectConfig getReconnect() {
        return reconnect;
    }

    public void setReconnect(ReconnectConfig reconnect) {
        this.reconnect = reconnect;
    }

    public List<SymbolConfig> getSymbols() {
        return symbols;
    }

    public void setSymbols(List<SymbolConfig> symbols) {
        this.symbols = symbols;
    }

    @Serdeable
    public static class ReconnectConfig {
        private int maxAttempts = 10;
        private Duration initialBackoff = Duration.ofSeconds(1);
        private Duration maxBackoff = Duration.ofMinutes(1);
        private double multiplier = 2.0;

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getInitialBackoff() {
            return initialBackoff;
        }

        public void setInitialBackoff(Duration initialBackoff) {
            this.initialBackoff = initialBackoff;
        }

        public Duration getMaxBackoff() {
            return maxBackoff;
        }

        public void setMaxBackoff(Duration maxBackoff) {
            this.maxBackoff = maxBackoff;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }
    }

    @Serdeable
    public static class SymbolConfig {
        @NotBlank
        private String symbol;

        @NotEmpty
        private List<String> streams = new ArrayList<>();

        public String getSymbol() {
            return symbol;
        }

        public void setSymbol(String symbol) {
            this.symbol = symbol;
        }

        public List<String> getStreams() {
            return streams;
        }

        public void setStreams(List<String> streams) {
            this.streams = streams;
        }

        @Override
        public String toString() {
            return "SymbolConfig{symbol='" + symbol + "', streams=" + streams + "}";
        }
    }
}
