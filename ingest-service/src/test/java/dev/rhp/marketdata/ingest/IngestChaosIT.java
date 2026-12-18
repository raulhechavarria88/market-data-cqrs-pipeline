package dev.rhp.marketdata.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import dev.rhp.marketdata.common.QuoteEvents;
import dev.rhp.marketdata.common.Topics;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Freezes the Kafka broker while quotes are flowing. Because the ingest service validates and
 * publishes in transactions, every quote must come out exactly once: nothing lost, nothing
 * doubled, even though in-flight transactions time out and are retried.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Testcontainers
class IngestChaosIT {

    private static final int QUOTES = 600;

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    static final SchemaRegistry registry = new SchemaRegistry();

    @DynamicPropertySource
    static void registryUrl(DynamicPropertyRegistry properties) {
        properties.add("SCHEMA_REGISTRY_URL", registry::url);
    }

    @Test
    void everyQuoteComesOutExactlyOnceAfterTheBrokerFreezes() throws Exception {
        var docker = DockerClientFactory.instance().client();
        var broker = kafka.getContainerId();

        var sender = Thread.ofVirtual().start(IngestChaosIT::sendQuotes);
        Thread.sleep(Duration.ofSeconds(2));
        docker.pauseContainerCmd(broker).exec();
        try {
            Thread.sleep(Duration.ofSeconds(10));
        } finally {
            docker.unpauseContainerCmd(broker).exec();
        }
        sender.join(Duration.ofSeconds(120));

        // Each quote carries a unique volume, so duplicates and gaps are easy to see.
        var counts = readValidatedVolumes();
        assertThat(counts).hasSize(QUOTES);
        assertThat(counts.values()).containsOnly(1L);
    }

    /** One quote every 10 ms; the producer buffers through the freeze and catches up after. */
    private static void sendQuotes() {
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            for (int volume = 1; volume <= QUOTES; volume++) {
                var payload = """
                        {"symbol":"NVDA","bid":"130.00","ask":"130.02","volume":"%d","timestamp":"2026-12-17T14:30:00Z"}"""
                        .formatted(volume);
                producer.send(new ProducerRecord<>(Topics.RAW, "NVDA", payload));
                Thread.sleep(10);
            }
            producer.flush();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Reads committed events until no more arrive for a few seconds; counts each volume. */
    private static Map<Long, Long> readValidatedVolumes() {
        var config = new HashMap<String, Object>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        config.putAll(registry.avroConsumer());
        var volumes = new ArrayList<Long>();
        try (var consumer = new KafkaConsumer<String, Object>(config)) {
            consumer.subscribe(List.of(Topics.VALIDATED));
            long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
            int quietPolls = 0;
            while (System.nanoTime() < deadline && (volumes.size() < QUOTES || quietPolls < 10)) {
                var records = consumer.poll(Duration.ofMillis(500));
                quietPolls = records.isEmpty() ? quietPolls + 1 : 0;
                records.forEach(r -> volumes.add(QuoteEvents.fromRecord((GenericRecord) r.value()).volume()));
            }
        }
        return volumes.stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
    }
}
