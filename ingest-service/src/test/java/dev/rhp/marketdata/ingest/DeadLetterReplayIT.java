package dev.rhp.marketdata.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.rhp.marketdata.common.QuoteEvents;
import dev.rhp.marketdata.common.Topics;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@Import(DeadLetterReplayIT.Jwts.class)
class DeadLetterReplayIT {

    private static final String ADMIN = TestJwts.token("ops", "quotes.admin");

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    static final SchemaRegistry registry = new SchemaRegistry();

    @DynamicPropertySource
    static void registryUrl(DynamicPropertyRegistry properties) {
        properties.add("SCHEMA_REGISTRY_URL", registry::url);
    }

    @TestConfiguration
    static class Jwts {
        @Bean
        JwtDecoder jwtDecoder() {
            return TestJwts.decoder();
        }
    }

    @LocalServerPort
    int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void listsFixesAndReplaysADeadLetter() throws Exception {
        var crossed = raw("AMZN", "201.00", "200.00");
        send(crossed);

        JsonNode letter = await().atMost(Duration.ofSeconds(30)).until(
                () -> find(crossed), node -> node != null);
        assertThat(letter.at("/letter/reason").asString()).isEqualTo("crossed quote (bid > ask)");
        assertThat(letter.get("key").asString()).isEqualTo("AMZN");
        var id = letter.get("id").asString();

        var one = call("GET", "/admin/dead-letters/" + id, null, ADMIN);
        assertThat(one.statusCode()).isEqualTo(200);
        assertThat(json.readTree(one.body()).at("/letter/payload").asString()).isEqualTo(crossed);

        var fixed = raw("AMZN", "200.00", "201.00");
        var replay = call("POST", "/admin/dead-letters/" + id + "/replay", fixed, ADMIN);
        assertThat(replay.statusCode()).isEqualTo(202);
        assertThat(replay.body()).contains("\"payload\":\"corrected\"");

        var validated = consume(Topics.VALIDATED, r -> "AMZN".equals(r.key()));
        assertThat(QuoteEvents.fromRecord((GenericRecord) validated.value()).bid()).isEqualByComparingTo("200.00");
    }

    @Test
    void replayingAnUnfixedRecordSendsItBackToTheDeadLetterTopic() throws Exception {
        var badTime = """
                {"symbol":"MSFT","bid":"1","ask":"2","volume":"3","timestamp":"soon"}""";
        send(badTime);
        JsonNode letter = await().atMost(Duration.ofSeconds(30)).until(() -> find(badTime), node -> node != null);

        var replay = call("POST", "/admin/dead-letters/" + letter.get("id").asString() + "/replay", null, ADMIN);
        assertThat(replay.statusCode()).isEqualTo(202);
        assertThat(replay.body()).contains("\"payload\":\"original\"");

        // Rejected again, so it shows up twice now.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var list = json.readTree(call("GET", "/admin/dead-letters?limit=500", null, ADMIN).body());
            assertThat(list.valueStream().filter(n -> n.at("/letter/payload").asString().equals(badTime))).hasSize(2);
        });
    }

    @Test
    void rejectsUnknownOrMalformedIds() throws Exception {
        assertThat(call("GET", "/admin/dead-letters/0-999999", null, ADMIN).statusCode()).isEqualTo(404);
        assertThat(call("GET", "/admin/dead-letters/7-0", null, ADMIN).statusCode()).isEqualTo(404);
        assertThat(call("GET", "/admin/dead-letters/latest", null, ADMIN).statusCode()).isEqualTo(400);
        assertThat(call("GET", "/admin/dead-letters?limit=0", null, ADMIN).statusCode()).isEqualTo(400);
    }

    @Test
    void needsTheAdminScope() throws Exception {
        assertThat(call("GET", "/admin/dead-letters", null, null).statusCode()).isEqualTo(401);
        assertThat(call("GET", "/admin/dead-letters", null, TestJwts.token("viewer", "quotes.read")).statusCode())
                .isEqualTo(403);
        assertThat(call("GET", "/actuator/health", null, null).statusCode()).isEqualTo(200);
    }

    private JsonNode find(String payload) throws Exception {
        var list = json.readTree(call("GET", "/admin/dead-letters?limit=500", null, ADMIN).body());
        return list.valueStream().filter(n -> n.at("/letter/payload").asString().equals(payload)).findFirst().orElse(null);
    }

    private HttpResponse<String> call(String method, String path, String body, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String raw(String symbol, String bid, String ask) {
        return """
                {"symbol":"%s","bid":"%s","ask":"%s","volume":"10","timestamp":"2026-12-17T14:30:00Z"}"""
                .formatted(symbol, bid, ask);
    }

    private static void send(String payload) {
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            producer.send(new ProducerRecord<>(Topics.RAW, payload.contains("AMZN") ? "AMZN" : "MSFT", payload));
            producer.flush();
        }
    }

    private static ConsumerRecord<String, Object> consume(String topic,
                                                          Predicate<ConsumerRecord<String, Object>> match) {
        var config = new HashMap<String, Object>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        config.putAll(registry.avroConsumer());
        var seen = new ArrayList<ConsumerRecord<String, Object>>();
        try (var consumer = new KafkaConsumer<String, Object>(config)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (match.test(record)) {
                        return record;
                    }
                    seen.add(record);
                }
            }
        }
        throw new AssertionError("No matching record on " + topic + "; saw " + seen.size());
    }
}
