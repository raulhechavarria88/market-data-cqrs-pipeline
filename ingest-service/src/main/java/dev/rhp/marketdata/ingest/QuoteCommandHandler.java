package dev.rhp.marketdata.ingest;

import dev.rhp.marketdata.common.DeadLetter;
import dev.rhp.marketdata.common.QuoteValidator;
import dev.rhp.marketdata.common.RawQuote;
import dev.rhp.marketdata.common.Topics;
import dev.rhp.marketdata.common.ValidationResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Write side of the CQRS split. Consumes raw broker records in batches, validates them with
 * streams, publishes valid quotes as events and sends rejects to a dead-letter topic.
 *
 * <p>The listener runs inside a Kafka transaction: the published events and the consumed offsets
 * commit together, so a crash mid-batch never leaves half a batch published.
 */
@Component
class QuoteCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(QuoteCommandHandler.class);

    private final QuoteValidator validator;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final Clock clock;
    private final Counter accepted;
    private final Counter rejected;

    QuoteCommandHandler(QuoteValidator validator, KafkaTemplate<String, String> kafka,
                        JsonMapper json, Clock clock, MeterRegistry meters) {
        this.validator = validator;
        this.kafka = kafka;
        this.json = json;
        this.clock = clock;
        this.accepted = Counter.builder("quotes.accepted").description("Raw quotes that passed validation").register(meters);
        this.rejected = Counter.builder("quotes.rejected").description("Raw quotes sent to the dead-letter topic").register(meters);
    }

    @KafkaListener(id = "ingest", topics = Topics.RAW, batch = "true")
    void onBatch(List<ConsumerRecord<String, String>> records) {
        var outcomes = records.stream().map(this::handle).toList();
        long valid = outcomes.stream().filter(Boolean::booleanValue).count();
        accepted.increment(valid);
        rejected.increment(outcomes.size() - valid);
        log.debug("batch size={} accepted={} rejected={}", outcomes.size(), valid, outcomes.size() - valid);
    }

    /** Publishes one record to the validated or dead-letter topic. Returns true when it was valid. */
    private boolean handle(ConsumerRecord<String, String> record) {
        RawQuote raw;
        try {
            raw = json.readValue(record.value(), RawQuote.class);
        } catch (JacksonException e) {
            deadLetter(record, "malformed JSON");
            return false;
        }
        return switch (validator.validate(raw)) {
            case ValidationResult.Valid(var quote) -> {
                kafka.send(Topics.VALIDATED, quote.symbol(), json.writeValueAsString(quote));
                yield true;
            }
            case ValidationResult.Invalid(var ignored, var reason) -> {
                deadLetter(record, reason);
                yield false;
            }
        };
    }

    private void deadLetter(ConsumerRecord<String, String> record, String reason) {
        var letter = new DeadLetter(record.value(), reason, Instant.now(clock));
        kafka.send(Topics.DEAD_LETTER, record.key(), json.writeValueAsString(letter));
    }
}
