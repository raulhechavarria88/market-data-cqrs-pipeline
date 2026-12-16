package dev.rhp.marketdata.query;

import dev.rhp.marketdata.common.Quote;
import dev.rhp.marketdata.common.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Read side of the CQRS split. Projects validated quote events into the Redis read model.
 * Delivery is at least once; the read model ignores events at offsets it has already applied.
 */
@Component
class QuoteProjection {

    static final String LISTENER_ID = "query-projection";

    private final ReadModel readModel;
    private final JsonMapper json;
    private final Clock clock;
    private final Counter applied;
    private final Counter duplicates;
    private final Timer freshness;

    QuoteProjection(ReadModel readModel, JsonMapper json, Clock clock, MeterRegistry meters) {
        this.readModel = readModel;
        this.json = json;
        this.clock = clock;
        this.applied = Counter.builder("quotes.projected").description("Events applied to the read model").register(meters);
        this.duplicates = Counter.builder("quotes.projected.duplicates")
                .description("Redelivered events the read model skipped").register(meters);
        this.freshness = Timer.builder("quotes.projection.freshness")
                .description("Time from quote timestamp to the read model being updated")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meters);
    }

    @KafkaListener(id = LISTENER_ID, topics = Topics.VALIDATED)
    void on(ConsumerRecord<String, String> record) {
        var quote = json.readValue(record.value(), Quote.class);
        if (readModel.apply(record.partition(), record.offset(), quote) == ReadModel.Applied.DUPLICATE) {
            duplicates.increment();
            return;
        }
        applied.increment();
        var age = Duration.between(quote.timestamp(), clock.instant());
        if (!age.isNegative()) {
            freshness.record(age);
        }
    }
}
