package dev.rhp.marketdata.ingest;

import dev.rhp.marketdata.common.DeadLetter;
import dev.rhp.marketdata.common.QuoteEvents;
import dev.rhp.marketdata.common.QuoteValidator;
import dev.rhp.marketdata.common.RawQuote;
import dev.rhp.marketdata.common.Topics;
import dev.rhp.marketdata.common.ValidationResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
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
    private final KafkaTemplate<String, Object> kafka;
    private final JsonMapper json;
    private final Clock clock;
    private final Tracer tracer;
    private final Propagator propagator;
    private final Counter accepted;
    private final Counter rejected;

    QuoteCommandHandler(QuoteValidator validator, KafkaTemplate<String, Object> kafka, JsonMapper json,
                        Clock clock, MeterRegistry meters, Tracer tracer, Propagator propagator) {
        this.validator = validator;
        this.kafka = kafka;
        this.json = json;
        this.clock = clock;
        this.tracer = tracer;
        this.propagator = propagator;
        this.accepted = Counter.builder("quotes.accepted").description("Raw quotes that passed validation").register(meters);
        this.rejected = Counter.builder("quotes.rejected").description("Raw quotes sent to the dead-letter topic").register(meters);
    }

    @KafkaListener(id = "ingest", topics = Topics.RAW, batch = "true")
    void onBatch(List<ConsumerRecord<String, String>> records) {
        var outcomes = records.stream().map(this::handleTraced).toList();
        long valid = outcomes.stream().filter(Boolean::booleanValue).count();
        accepted.increment(valid);
        rejected.increment(outcomes.size() - valid);
        log.debug("batch size={} accepted={} rejected={}", outcomes.size(), valid, outcomes.size() - valid);
    }

    /**
     * Batch listeners get no per-record tracing from Spring Kafka, so each record gets its own span,
     * continuing the trace from the record's headers. The send inside it carries the trace onward.
     */
    private boolean handleTraced(ConsumerRecord<String, String> record) {
        Span span = propagator.extract(record.headers(), QuoteCommandHandler::header)
                .name("quotes.raw process")
                .kind(Span.Kind.CONSUMER)
                .tag("messaging.system", "kafka")
                .tag("messaging.destination.name", record.topic())
                .tag("messaging.kafka.offset", record.offset())
                .start();
        try (var scope = tracer.withSpan(span)) {
            boolean valid = handle(record);
            span.tag("quote.valid", valid);
            return valid;
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }

    private static String header(Headers headers, String key) {
        Header header = headers.lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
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
                kafka.send(Topics.VALIDATED, quote.symbol(), QuoteEvents.toRecord(quote));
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
