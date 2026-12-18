package dev.rhp.marketdata.ingest;

import dev.rhp.marketdata.common.DeadLetter;
import dev.rhp.marketdata.common.Topics;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads the dead-letter topic on demand and sends records back to {@code quotes.raw}, where they
 * go through validation again. Nothing is deleted: the topic stays the audit trail, and every
 * replayed record carries a header naming the dead letter it came from.
 */
@Component
class DeadLetters {

    static final String REPLAY_HEADER = "dead-letter-replay-of";

    private static final Duration POLL = Duration.ofMillis(200);
    private static final int MAX_EMPTY_POLLS = 5;

    private final ConsumerFactory<String, String> consumers;
    private final KafkaTemplate<String, Object> kafka;
    private final JsonMapper json;

    DeadLetters(ConsumerFactory<String, String> consumers, KafkaTemplate<String, Object> kafka, JsonMapper json) {
        this.consumers = consumers;
        this.kafka = kafka;
        this.json = json;
    }

    /** A dead letter with its position in the topic, which is also its id. */
    record Entry(String id, int partition, long offset, String key, DeadLetter letter) {}

    /** The most recent dead letters across all partitions, newest first. */
    List<Entry> latest(int limit) {
        try (Consumer<String, String> consumer = browser()) {
            var partitions = partitions(consumer);
            consumer.assign(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            Map<TopicPartition, Long> starts = consumer.beginningOffsets(partitions);
            for (var partition : partitions) {
                consumer.seek(partition, Math.max(starts.get(partition), ends.get(partition) - limit));
            }
            var entries = new ArrayList<Entry>();
            int emptyPolls = 0;
            while (!reachedEnd(consumer, ends) && emptyPolls < MAX_EMPTY_POLLS) {
                var records = consumer.poll(POLL);
                emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
                records.forEach(r -> entries.add(entry(r)));
            }
            return entries.stream()
                    .sorted(Comparator.comparing((Entry e) -> e.letter().rejectedAt()).reversed())
                    .limit(limit)
                    .toList();
        }
    }

    Optional<Entry> find(int partition, long offset) {
        try (Consumer<String, String> consumer = browser()) {
            var tp = new TopicPartition(Topics.DEAD_LETTER, partition);
            if (!partitions(consumer).contains(tp)) {
                return Optional.empty();
            }
            consumer.assign(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            if (offset < consumer.beginningOffsets(List.of(tp)).get(tp) || offset >= end) {
                return Optional.empty();
            }
            consumer.seek(tp, offset);
            for (int i = 0; i < MAX_EMPTY_POLLS; i++) {
                for (var record : consumer.poll(POLL)) {
                    // Offsets can be skipped (transaction markers), so the next record may be later.
                    return record.offset() == offset ? Optional.of(entry(record)) : Optional.empty();
                }
            }
            return Optional.empty();
        }
    }

    /**
     * Sends a dead letter back through validation: the corrected payload when one is given,
     * otherwise the original. Returns the raw record's position as "partition-offset".
     */
    String replay(Entry entry, String correctedPayload) {
        var payload = correctedPayload != null ? correctedPayload : entry.letter().payload();
        var record = new ProducerRecord<String, Object>(Topics.RAW, entry.key(), payload);
        record.headers().add(REPLAY_HEADER, entry.id().getBytes(StandardCharsets.UTF_8));
        // The template is transactional, so a send outside a listener needs its own transaction.
        var result = kafka.executeInTransaction(ops -> ops.send(record)).join();
        var metadata = result.getRecordMetadata();
        return metadata.partition() + "-" + metadata.offset();
    }

    private Entry entry(ConsumerRecord<String, String> record) {
        return new Entry(record.partition() + "-" + record.offset(), record.partition(), record.offset(),
                record.key(), json.readValue(record.value(), DeadLetter.class));
    }

    private Consumer<String, String> browser() {
        var overrides = new Properties();
        // Browsing must never move a consumer group's offsets.
        overrides.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        overrides.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        return consumers.createConsumer("ingest-dead-letter-browser", "dlq-browser", null, overrides);
    }

    private static List<TopicPartition> partitions(Consumer<String, String> consumer) {
        return consumer.partitionsFor(Topics.DEAD_LETTER).stream()
                .map(p -> new TopicPartition(Topics.DEAD_LETTER, p.partition()))
                .collect(Collectors.toList());
    }

    private static boolean reachedEnd(Consumer<String, String> consumer, Map<TopicPartition, Long> ends) {
        return ends.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }
}
