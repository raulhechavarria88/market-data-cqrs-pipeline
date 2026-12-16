package dev.rhp.marketdata.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import dev.rhp.marketdata.common.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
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
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
class IngestFlowIT {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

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
        JsonNode quote = json.readTree(aapl.value());
        assertThat(quote.get("bid").decimalValue()).isEqualByComparingTo("189.10");
        assertThat(quote.get("volume").asLong()).isEqualTo(300);

        var dead = poll(Topics.DEAD_LETTER, 3).stream().map(r -> json.readTree(r.value())).toList();
        assertThat(dead).extracting(n -> n.get("reason").asString())
                .containsExactlyInAnyOrder("crossed quote (bid > ask)", "malformed JSON", "missing field");
        assertThat(dead).extracting(n -> n.get("payload").asString())
                .containsExactlyInAnyOrder(crossed, notJson, missingField);
        assertThat(dead).allSatisfy(n -> assertThat(n.get("rejectedAt").asString()).isNotBlank());

        assertThat(meters.counter("quotes.accepted").count()).isGreaterThanOrEqualTo(2);
        assertThat(meters.counter("quotes.rejected").count()).isGreaterThanOrEqualTo(3);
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

    /** Reads committed records from the start of a topic until {@code expected} have arrived. */
    private static List<ConsumerRecord<String, String>> poll(String topic, int expected) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        var records = new ArrayList<ConsumerRecord<String, String>>();
        try (var consumer = new KafkaConsumer<String, String>(config)) {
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
