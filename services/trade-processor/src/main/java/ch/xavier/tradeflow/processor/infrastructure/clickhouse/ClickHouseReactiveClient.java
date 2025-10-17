package ch.xavier.tradeflow.processor.infrastructure.clickhouse;

import com.clickhouse.client.*;
import com.clickhouse.client.config.ClickHouseClientOption;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

/**
 * Reactive client for ClickHouse database operations.
 * Wraps the synchronous ClickHouse client with reactive operators.
 */
@Singleton
public class ClickHouseReactiveClient {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseReactiveClient.class);

    private final ClickHouseNode server;
    private final ClickHouseClient client;
    private final int connectionTimeout;
    private final int socketTimeout;

    public ClickHouseReactiveClient(ClickHouseConfig config) {
        this.connectionTimeout = config.getConnectionTimeout();
        this.socketTimeout = config.getSocketTimeout();

        this.server = ClickHouseNode.builder()
                .host(extractHost(config.getUrl()))
                .port(ClickHouseProtocol.HTTP, extractPort(config.getUrl()))
                .database(config.getDatabase())
                .credentials(ClickHouseCredentials.fromUserAndPassword(config.getUsername(), config.getPassword()))
                .addOption(ClickHouseClientOption.CONNECTION_TIMEOUT.getKey(), String.valueOf(connectionTimeout))
                .addOption(ClickHouseClientOption.SOCKET_TIMEOUT.getKey(), String.valueOf(socketTimeout))
                .addOption(ClickHouseClientOption.MAX_THREADS_PER_CLIENT.getKey(), String.valueOf(config.getMaxConnections()))
                .build();

        this.client = ClickHouseClient.newInstance(ClickHouseProtocol.HTTP);

        LOG.info("ClickHouseClient initialized for server: {}, connectionTimeout={}ms, socketTimeout={}ms, maxThreads={}",
                server.getBaseUri(), connectionTimeout, socketTimeout, config.getMaxConnections());
    }

    /**
     * Executes a query and returns the response reactively.
     *
     * @param query The SQL query to execute
     * @return Mono emitting the response
     */
    @CircuitBreaker(name = "clickhouse", fallbackMethod = "executeFallback")
    public Mono<ClickHouseResponse> execute(String query) {
        LOG.debug("Executing ClickHouse query: {}", query);
        ClickHouseRequest<?> request = client.read(server)
                .query(query)
                .option(ClickHouseClientOption.CONNECTION_TIMEOUT, connectionTimeout)
                .option(ClickHouseClientOption.SOCKET_TIMEOUT, socketTimeout)
                .option(ClickHouseClientOption.MAX_EXECUTION_TIME, socketTimeout / 1000);
        return Mono.fromFuture(request.execute())
                .doOnSuccess(response -> LOG.debug("Query executed successfully"))
                .doOnError(error -> LOG.error("Error executing query: {}", query, error));
    }

    /**
     * Executes an insert statement.
     *
     * @param insertStatement The INSERT SQL statement
     * @return Mono that completes when the insert is done
     */
    @CircuitBreaker(name = "clickhouse", fallbackMethod = "executeInsertFallback")
    public Mono<Void> executeInsert(String insertStatement) {
        LOG.debug("Executing ClickHouse insert");
        ClickHouseRequest<?> request = client.read(server)
                .query(insertStatement)
                .option(ClickHouseClientOption.CONNECTION_TIMEOUT, connectionTimeout)
                .option(ClickHouseClientOption.SOCKET_TIMEOUT, socketTimeout)
                .option(ClickHouseClientOption.MAX_EXECUTION_TIME, socketTimeout / 1000);
        return Mono.fromFuture(request.execute())
                .then()
                .doOnSuccess(v -> LOG.debug("Insert executed successfully"))
                .doOnError(error -> LOG.error("Error executing insert", error));
    }

    /**
     * Checks if ClickHouse is reachable by executing a simple query.
     */
    public Mono<Boolean> ping() {
        return execute("SELECT 1")
                .map(response -> true)
                .onErrorReturn(false);
    }

    /**
     * Fallback method when circuit breaker is open.
     */
    private Mono<ClickHouseResponse> executeFallback(String query, Exception ex) {
        LOG.warn("Circuit breaker open, query execution skipped: {}", query);
        return Mono.error(new RuntimeException("ClickHouse circuit breaker open", ex));
    }

    /**
     * Fallback method for insert when circuit breaker is open.
     */
    private Mono<Void> executeInsertFallback(String insertStatement, Exception ex) {
        LOG.warn("Circuit breaker open, insert execution skipped");
        return Mono.error(new RuntimeException("ClickHouse circuit breaker open", ex));
    }

    private String extractHost(String url) {
        // Extract host from URL like "http://localhost:30123"
        String hostPart = url.replace("http://", "").replace("https://", "");
        int colonIndex = hostPart.indexOf(':');
        return colonIndex > 0 ? hostPart.substring(0, colonIndex) : hostPart;
    }

    private int extractPort(String url) {
        // Extract port from URL like "http://localhost:30123"
        String hostPart = url.replace("http://", "").replace("https://", "");
        int colonIndex = hostPart.indexOf(':');
        if (colonIndex > 0) {
            String portStr = hostPart.substring(colonIndex + 1);
            int slashIndex = portStr.indexOf('/');
            if (slashIndex > 0) {
                portStr = portStr.substring(0, slashIndex);
            }
            return Integer.parseInt(portStr);
        }
        return 8123; // Default ClickHouse HTTP port
    }

    /**
     * Closes the ClickHouse client on shutdown.
     */
    public void close() {
        LOG.info("Closing ClickHouse client");
        client.close();
    }
}
