package dev.rhp.marketdata.feed;

import dev.rhp.marketdata.common.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.SplittableRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Publishes generated quotes to {@code quotes.raw}, keyed by symbol, at a fixed rate. */
@Component
class SimulatedBrokerFeed {

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final QuoteGenerator generator;
    private final Counter published;

    SimulatedBrokerFeed(KafkaTemplate<String, String> kafka, JsonMapper json, MeterRegistry meters,
                        @Value("${feed.bad-record-rate:0.02}") double badRecordRate) {
        this.kafka = kafka;
        this.json = json;
        // SplittableRandom lives in java.base; RandomGenerator.getDefault() needs the jdk.random
        // module, which slim runtime images can leave out.
        this.generator = new QuoteGenerator(new SplittableRandom(), Clock.systemUTC(), badRecordRate);
        this.published = Counter.builder("quotes.published").description("Raw quotes sent to Kafka").register(meters);
    }

    // Scheduled tasks for one method never overlap, so the generator is only used from one thread.
    @Scheduled(fixedRateString = "${feed.interval-ms:100}")
    void publish() {
        var raw = generator.next();
        kafka.send(Topics.RAW, raw.symbol(), json.writeValueAsString(raw));
        published.increment();
    }
}
