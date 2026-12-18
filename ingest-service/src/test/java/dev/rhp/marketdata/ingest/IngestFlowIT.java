package dev.rhp.marketdata.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.rhp.marketdata.common.QuoteEvents;
import dev.rhp.marketdata.common.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@AutoConfigureTracing
@Testcontainers
class IngestFlowIT {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    static final SchemaRegistry registry = new SchemaRegistry();

    @DynamicPropertySource
    static void registryUrl(DynamicPropertyRegistry properties) {
        properties.add("SCHEMA_REGISTRY_URL", registry::url);
    }

    @Autowired
    MeterRegistry meters;

    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void routesValidQuotesToTheEventTopicAndEverythingElseToTheDeadLetterTopic() {
        var good1 = raw("AAPL", "189.10", "189.12", "300");
        var crossed = raw("MSFT", "421.00", "420.00", "10");
        var notJson = "this is not json";
        var missingField = "{\"symbol\":\"NVDA\",\"bid\":\"1\",\"ask\":\"2\"}";
        var good2 = raw("TSLA", "250.00", "250.10", "75");

        send(List.of(good1, crossed, notJson, missingField, good2));

        var validated = poll(Topics.VALIDATED, 2);
        assertThat(validated).extracting(ConsumerRecord::key).containsExactlyInAnyOrder("AAPL", "TSLA");
        var aapl = validated.stream().filter(r -> r.key().equals("AAPL")).findFirst().orElseThrow();
        var quote = QuoteEvents.fromRecord((GenericRecord) aapl.value());
        assertThat(quote.bid()).isEqualByComparingTo("189.10");
        assertThat(quote.volume()).isEqualTo(300);

        var dead = poll(Topics.DEAD_LETTER, 3).stream().map(r -> json.readTree((String) r.value())).toList();
        assertThat(dead).extracting(n -> n.get("reason").asString())
                .containsExactlyInAnyOrder("crossed quote (bid > ask)", "malformed JSON", "missing field");
        assertThat(dead).extracting(n -> n.get("payload").asString())
                .containsExactlyInAnyOrder(crossed, notJson, missingField);
        assertThat(dead).allSatisfy(n -> assertThat(n.get("rejectedAt").asString()).isNotBlank());

        assertThat(meters.counter("quotes.accepted").count()).isGreaterThanOrEqualTo(2);
        assertThat(meters.counter("quotes.rejected").count()).isGreaterThanOrEqualTo(3);
    }

    @Test
    void continuesTheTraceFromTheRawRecordToTheValidatedEvent() {
        var traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            var record = new ProducerRecord<>(Topics.RAW, "GOOG", raw("GOOG", "170.00", "170.02", "5"));
            record.headers().add("traceparent",
                    ("00-" + traceId + "-00f067aa0ba902b7-01").getBytes(StandardCharsets.UTF_8));
            producer.send(record);
            producer.flush();
        }

        var traced = await().atMost(Duration.ofSeconds(30)).until(
                () -> poll(Topics.VALIDATED, r -> "GOOG".equals(r.key())), r -> r != null);

        var traceparent = new String(traced.headers().lastHeader("traceparent").value(), StandardCharsets.UTF_8);
        assertThat(traceparent).startsWith("00-" + traceId + "-");
    }

    /** Validated events are Avro; everything else is text. */
    private static Map<String, Object> consumerConfig(String topic) {
        var config = new HashMap<String, Object>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        if (topic.equals(Topics.VALIDATED)) {
            config.putAll(registry.avroConsumer());
        }
        return config;
    }

    private static String raw(String symbol, String bid, String ask, String volume) {
        return """
                {"symbol":"%s","bid":"%s","ask":"%s","volume":"%s","timestamp":"2026-12-11T14:30:00Z"}"""
                .formatted(symbol, bid, ask, volume);
    }

    private static void send(List<String> payloads) {
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            payloads.forEach(p -> producer.send(new ProducerRecord<>(Topics.RAW, "k", p)));
            producer.flush();
        }
    }

    /** Returns the first committed record on a topic that matches, or null if none has arrived. */
    private static ConsumerRecord<String, Object> poll(String topic, Predicate<ConsumerRecord<String, Object>> match) {
        var config = consumerConfig(topic);
        try (var consumer = new KafkaConsumer<String, Object>(config)) {
            consumer.subscribe(List.of(topic));
            for (int i = 0; i < 6; i++) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (match.test(record)) {
                        return record;
                    }
                }
            }
        }
        return null;
    }

    /** Reads committed records from the start of a topic until {@code expected} have arrived. */
    private static List<ConsumerRecord<String, Object>> poll(String topic, int expected) {
        var config = consumerConfig(topic);
        var records = new ArrayList<ConsumerRecord<String, Object>>();
        try (var consumer = new KafkaConsumer<String, Object>(config)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (records.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
            }
        }
        assertThat(records).as("records on %s", topic).hasSize(expected);
        return records;
    }
}
