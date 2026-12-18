package dev.rhp.marketdata.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.rhp.marketdata.common.Quote;
import dev.rhp.marketdata.common.QuoteEvents;
import dev.rhp.marketdata.common.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@Import(QueryServiceIT.Jwts.class)
class QueryServiceIT {

    @TestConfiguration
    static class Jwts {
        @Bean
        JwtDecoder jwtDecoder() {
            return TestJwts.decoder();
        }
    }

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    @ServiceConnection(name = "redis")
    static final GenericContainer<?> redis = new GenericContainer<>("redis:8-alpine").withExposedPorts(6379);

    @Container
    static final SchemaRegistry registry = new SchemaRegistry();

    @DynamicPropertySource
    static void registryUrl(DynamicPropertyRegistry properties) {
        properties.add("SCHEMA_REGISTRY_URL", registry::url);
    }

    @LocalServerPort
    int port;

    @Autowired
    MeterRegistry meters;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    static void createTopic() throws Exception {
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(Topics.VALIDATED, Topics.PARTITIONS, (short) 1))).all().get();
        }
    }

    @Test
    void servesProjectedQuotesAndCandles() throws Exception {
        var now = Instant.now();
        publish(quote("AAPL", "189.10", "189.12", 300, now.minusSeconds(1)), quote("AAPL", "189.20", "189.22", 200, now));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(get("/api/quotes/aapl").body()).contains("\"bid\":189.20"));

        var all = json.readTree(get("/api/quotes").body());
        assertThat(all.valueStream().map(n -> n.get("symbol").asString())).contains("AAPL");

        assertThat(get("/api/quotes/ZZZZ").statusCode()).isEqualTo(404);

        JsonNode candles = json.readTree(get("/api/quotes/AAPL/candles?minutes=5").body());
        assertThat(candles.valueStream().mapToLong(c -> c.get("volume").asLong()).sum()).isEqualTo(500);

        assertThat(get("/api/quotes/AAPL/candles?minutes=0").statusCode()).isEqualTo(400);
        assertThat(get("/api/quotes/AAPL/candles?minutes=241").statusCode()).isEqualTo(400);
    }

    @Test
    void pushesUpdatesOverServerSentEvents() throws Exception {
        var request = HttpRequest.newBuilder(uri("/api/quotes/stream")).header("Accept", "text/event-stream").build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.headers().firstValue("Content-Type")).get().asString().startsWith("text/event-stream");

        try (var lines = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
            CompletableFuture<String> received = CompletableFuture.supplyAsync(() ->
                    lines.lines().filter(l -> l.startsWith("data:") && l.contains("NVDA")).findFirst().orElseThrow());

            // The subscription is registered asynchronously; keep publishing until it is seen.
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500)).until(() -> {
                publish(quote("NVDA", "130.00", "130.05", 50, Instant.now()));
                return received.isDone();
            });
            assertThat(received.get(1, TimeUnit.SECONDS)).contains("\"symbol\":\"NVDA\"");
        }
    }

    @Test
    void rebuildsTheReadModelByReplayingTheEventLog() throws Exception {
        var now = Instant.now();
        publish(quote("TSLA", "250.00", "250.10", 75, now.minusSeconds(2)),
                quote("TSLA", "251.00", "251.10", 25, now.minusSeconds(1)),
                quote("AMZN", "200.00", "200.02", 10, now));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(get("/api/quotes/AMZN").statusCode()).isEqualTo(200));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(get("/api/quotes/TSLA").body()).contains("\"bid\":251.00"));
        var tslaBefore = get("/api/quotes/TSLA").body();
        var candlesBefore = get("/api/quotes/TSLA/candles?minutes=5").body();
        double projectedBefore = meters.counter("quotes.projected").count();

        var rebuild = rebuild(TestJwts.token("ops", "quotes.admin"));
        assertThat(rebuild.statusCode()).isEqualTo(202);

        // Every event in the topic is applied again, and the result is identical.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(meters.counter("quotes.projected").count()).isGreaterThanOrEqualTo(projectedBefore + 3);
            assertThat(get("/api/quotes/TSLA").body()).isEqualTo(tslaBefore);
            assertThat(get("/api/quotes/TSLA/candles?minutes=5").body()).isEqualTo(candlesBefore);
        });
    }

    @Test
    void skipsARecordThatIsNotAValidEventAndKeepsGoing() throws Exception {
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            // Same key, so same partition: the good event is queued behind the bad one.
            producer.send(new ProducerRecord<>(Topics.VALIDATED, "GOOG", "not an Avro event"));
            producer.flush();
        }
        publish(quote("GOOG", "170.00", "170.02", 5, Instant.now()));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(get("/api/quotes/GOOG").statusCode()).isEqualTo(200));
    }

    @Test
    void rebuildNeedsTheAdminScope() throws Exception {
        assertThat(rebuild(null).statusCode()).isEqualTo(401);
        assertThat(rebuild(TestJwts.token("viewer", "quotes.read")).statusCode()).isEqualTo(403);
    }

    private HttpResponse<String> rebuild(String token) throws Exception {
        var request = HttpRequest.newBuilder(uri("/admin/read-model/rebuild")).POST(HttpRequest.BodyPublishers.noBody());
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private Quote quote(String symbol, String bid, String ask, long volume, Instant timestamp) {
        return new Quote(symbol, new BigDecimal(bid), new BigDecimal(ask), volume, timestamp);
    }

    private void publish(Quote... quotes) {
        var config = new HashMap<String, Object>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
        config.putAll(registry.avroProducer());
        try (var producer = new KafkaProducer<String, Object>(config)) {
            for (var q : quotes) {
                producer.send(new ProducerRecord<>(Topics.VALIDATED, q.symbol(), QuoteEvents.toRecord(q)));
            }
            producer.flush();
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }
}
