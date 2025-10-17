package ch.xavier.tradeflow.analytics.infrastructure;

import ch.xavier.tradeflow.analytics.config.ClickHouseConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.annotation.Client;
import jakarta.inject.Singleton;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.BufferedReader;
import java.io.StringReader;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Singleton
public class ClickHouseClient {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseClient.class);

    private final HttpClient httpClient;
    private final ClickHouseConfig config;
    private final ObjectMapper objectMapper;

    public ClickHouseClient(@Client("${clickhouse.host}:${clickhouse.port}") HttpClient httpClient,
                            ClickHouseConfig config,
                            ObjectMapper objectMapper) {
        this.httpClient = httpClient;
        this.config = config;
        this.objectMapper = objectMapper;
    }

    public Mono<String> query(String sql) {
        LOG.debug("Executing ClickHouse query: {}", sql);

        String url = String.format("/?database=%s&query=%s&default_format=JSONEachRow",
                config.database(),
                URLEncoder.encode(sql, StandardCharsets.UTF_8));

        return Mono.from(httpClient.retrieve(HttpRequest.GET(url)))
                .doOnSuccess(result -> LOG.debug("Query executed successfully, {} bytes", result.length()))
                .doOnError(error -> LOG.error("Query failed: {}", sql, error));
    }

    public <T> Flux<T> query(String sql, Class<T> resultType) {
        return query(sql)
                .flatMapMany(json -> parseJsonLines(json, resultType));
    }

    public <T> Flux<T> queryWithParams(String sql, Class<T> resultType, Object... params) {
        String parameterizedSql = buildParameterizedQuery(sql, params);
        return query(parameterizedSql, resultType);
    }

    private String buildParameterizedQuery(String sqlTemplate, Object... params) {
        if (params.length % 2 != 0) {
            throw new IllegalArgumentException("Parameters must be provided in key-value pairs");
        }

        Map<String, Object> paramMap = new HashMap<>();
        for (int i = 0; i < params.length; i += 2) {
            paramMap.put((String) params[i], params[i + 1]);
        }

        String result = sqlTemplate;
        for (Map.Entry<String, Object> entry : paramMap.entrySet()) {
            String placeholder = "{" + entry.getKey() + ":";
            int start = result.indexOf(placeholder);
            while (start != -1) {
                int end = result.indexOf("}", start);
                String fullPlaceholder = result.substring(start, end + 1);
                String escapedValue = escapeValue(entry.getValue());
                result = result.replace(fullPlaceholder, escapedValue);
                start = result.indexOf(placeholder);
            }
        }
        return result;
    }

    private String escapeValue(Object value) {
        if (value instanceof String) {
            return "'" + ((String) value).replace("'", "\\'") + "'";
        } else if (value instanceof List<?> list) {
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) sb.append(", ");
                sb.append(escapeValue(list.get(i)));
            }
            sb.append("]");
            return sb.toString();
        } else {
            return String.valueOf(value);
        }
    }

    private <T> Flux<T> parseJsonLines(String jsonLines, Class<T> resultType) {
        return Flux.create(sink -> {
            try (BufferedReader reader = new BufferedReader(new StringReader(jsonLines))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!line.trim().isEmpty()) {
                        T object = objectMapper.readValue(line, resultType);
                        sink.next(object);
                    }
                }
                sink.complete();
            } catch (Exception e) {
                sink.error(e);
            }
        });
    }
}
