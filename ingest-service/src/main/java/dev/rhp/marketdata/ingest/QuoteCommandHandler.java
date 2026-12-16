package dev.rhp.marketdata.ingest;

import dev.rhp.marketdata.common.QuoteValidator;
import dev.rhp.marketdata.common.RawQuote;
import dev.rhp.marketdata.common.Topics;
import dev.rhp.marketdata.common.ValidationResult;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Write side of the CQRS split. Consumes raw broker records in batches, validates them with
 * streams, publishes valid quotes as events and sends rejects to a dead-letter topic.
 */
@Component
class QuoteCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(QuoteCommandHandler.class);

    private final QuoteValidator validator;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final MeterRegistry meters;

    QuoteCommandHandler(QuoteValidator validator, KafkaTemplate<String, String> kafka,
                        JsonMapper json, MeterRegistry meters) {
        this.validator = validator;
        this.kafka = kafka;
        this.json = json;
        this.meters = meters;
    }

    @KafkaListener(topics = Topics.RAW, groupId = "ingest", batch = "true")
    void onBatch(List<ConsumerRecord<String, String>> records) {
        Map<Boolean, List<ValidationResult>> split = validator.validateAll(records.stream().map(this::parse));

        split.get(true).forEach(r -> {
            var quote = ((ValidationResult.Valid) r).quote();
            kafka.send(Topics.VALIDATED, quote.symbol(), json.writeValueAsString(quote));
        });
        split.get(false).forEach(r -> {
            var invalid = (ValidationResult.Invalid) r;
            kafka.send(Topics.DEAD_LETTER, json.writeValueAsString(invalid));
        });

        meters.counter("quotes.accepted").increment(split.get(true).size());
        meters.counter("quotes.rejected").increment(split.get(false).size());
        log.debug("batch size={} accepted={} rejected={}", records.size(),
                split.get(true).size(), split.get(false).size());
    }

    private RawQuote parse(ConsumerRecord<String, String> record) {
        try {
            return json.readValue(record.value(), RawQuote.class);
        } catch (RuntimeException e) {
            // Not even JSON: keep the payload so it still lands in the dead-letter topic.
            return new RawQuote(null, null, null, null, record.value());
        }
    }
}
