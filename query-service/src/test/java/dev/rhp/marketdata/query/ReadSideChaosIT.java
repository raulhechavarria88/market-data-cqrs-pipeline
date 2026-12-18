package dev.rhp.marketdata.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.rhp.marketdata.common.Quote;
import dev.rhp.marketdata.common.QuoteEvents;
import dev.rhp.marketdata.common.Topics;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.toxiproxy.ToxiproxyContainer;

/**
 * The read side with Redis behind Toxiproxy, so tests can make Redis slow or take it away while
 * events keep arriving.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@Import(ReadSideChaosIT.Jwts.class)
class ReadSideChaosIT {

    static final Network network = Network.newNetwork();

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    static final SchemaRegistry registry = new SchemaRegistry();

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>("redis:8-alpine")
            .withNetwork(network).withNetworkAliases("redis");

    @Container
    static final ToxiproxyContainer toxiproxy = new ToxiproxyContainer("ghcr.io/shopify/toxiproxy:2.12.0")
            .withNetwork(network);

    static Proxy redisProxy;

    @TestConfiguration
    static class Jwts {
        @Bean
        JwtDecoder jwtDecoder() {
            return TestJwts.decoder();
        }
    }

    @DynamicPropertySource
    static void connections(DynamicPropertyRegistry properties) {
        properties.add("SCHEMA_REGISTRY_URL", registry::url);
        properties.add("spring.data.redis.host", toxiproxy::getHost);
        properties.add("spring.data.redis.port", () -> {
            proxyRedis();
            return toxiproxy.getMappedPort(8666);
        });
    }

    @LocalServerPort
    int port;

    @Autowired
    ReadModel readModel;

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeAll
    static void createTopic() throws Exception {
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(Topics.VALIDATED, Topics.PARTITIONS, (short) 1))).all().get();
        }
    }

    @AfterEach
    void healRedis() throws IOException {
        redisProxy.enable();
        for (var toxic : redisProxy.toxics().getAll()) {
            toxic.remove();
        }
    }

    @Test
    void appliesEveryEventExactlyOnceAcrossARedisOutage() throws Exception {
        var minute = Instant.now().minusSeconds(Instant.now().getEpochSecond() % 60);
        publish("AMZN", 10, minute);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(volume("AMZN")).isEqualTo(10));

        redisProxy.disable();
        publish("AMZN", 10, minute.plusSeconds(10));

        // Reads fail fast while Redis is gone, instead of hanging.
        long start = System.nanoTime();
        var response = get("/api/quotes/AMZN");
        assertThat(response.statusCode()).isGreaterThanOrEqualTo(500);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));

        // Long enough that a fixed number of quick retries would have given up and dropped events.
        Thread.sleep(Duration.ofSeconds(25));
        redisProxy.enable();

        await().atMost(Duration.ofSeconds(60)).ignoreExceptions().untilAsserted(() -> assertThat(volume("AMZN")).isEqualTo(20));
        assertThat(get("/api/quotes/AMZN").statusCode()).isEqualTo(200);
    }

    @Test
    void keepsServingWhileRedisIsSlow() throws Exception {
        publish("MSFT", 1, Instant.now());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(get("/api/quotes/MSFT").statusCode()).isEqualTo(200));

        redisProxy.toxics().latency("slow-redis", ToxicDirection.DOWNSTREAM, 500);

        long start = System.nanoTime();
        var response = get("/api/quotes/MSFT");
        var elapsed = Duration.ofNanos(System.nanoTime() - start);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(elapsed).isGreaterThanOrEqualTo(Duration.ofMillis(500)).isLessThan(Duration.ofSeconds(2));

        // Events published during the slowdown still land.
        publish("MSFT", 3, Instant.now());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(volume("MSFT")).isEqualTo(4));
    }

    private long volume(String symbol) {
        return readModel.candles(symbol, Instant.EPOCH).stream().mapToLong(Candle::volume).sum();
    }

    /** Publishes {@code count} quotes of volume 1, one millisecond apart. */
    private static void publish(String symbol, int count, Instant from) {
        var config = new HashMap<String, Object>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
        config.putAll(registry.avroProducer());
        try (var producer = new KafkaProducer<String, Object>(config)) {
            for (int i = 0; i < count; i++) {
                var quote = new Quote(symbol, new BigDecimal("100.00"), new BigDecimal("100.02"), 1, from.plusMillis(i));
                producer.send(new ProducerRecord<>(Topics.VALIDATED, symbol, QuoteEvents.toRecord(quote)));
            }
            producer.flush();
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static synchronized void proxyRedis() {
        if (redisProxy == null) {
            try {
                redisProxy = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort())
                        .createProxy("redis", "0.0.0.0:8666", "redis:6379");
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
