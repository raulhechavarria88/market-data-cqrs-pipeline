package dev.rhp.marketdata.feed;

import dev.rhp.marketdata.common.RawQuote;
import dev.rhp.marketdata.common.Topics;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publishes a random walk of quotes to {@code quotes.raw}. A configurable share of records is
 * deliberately broken so the ingest side has something to reject.
 */
@Component
class SimulatedBrokerFeed {

    private static final List<String> SYMBOLS = List.of("AAPL", "MSFT", "NVDA", "AMZN", "TSLA", "GOOG");

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final double badRecordRate;
    private final Map<String, BigDecimal> lastMid = new ConcurrentHashMap<>();

    SimulatedBrokerFeed(KafkaTemplate<String, String> kafka, JsonMapper json,
                        @Value("${feed.bad-record-rate:0.02}") double badRecordRate) {
        this.kafka = kafka;
        this.json = json;
        this.badRecordRate = badRecordRate;
    }

    @Scheduled(fixedRateString = "${feed.interval-ms:100}")
    void publishTick() {
        var random = ThreadLocalRandom.current();
        var symbol = SYMBOLS.get(random.nextInt(SYMBOLS.size()));
        var raw = random.nextDouble() < badRecordRate ? broken(symbol) : next(symbol);
        kafka.send(Topics.RAW, symbol, json.writeValueAsString(raw));
    }

    private RawQuote next(String symbol) {
        var random = ThreadLocalRandom.current();
        var mid = lastMid.merge(symbol, BigDecimal.valueOf(100 + random.nextInt(300)),
                (old, ignored) -> old.multiply(BigDecimal.valueOf(1 + random.nextGaussian() * 0.0005))
                        .setScale(2, RoundingMode.HALF_UP));
        var spread = BigDecimal.valueOf(0.01 + random.nextInt(5) / 100.0);
        return new RawQuote(symbol, mid.subtract(spread).toPlainString(), mid.add(spread).toPlainString(),
                String.valueOf(random.nextInt(1, 1_000)), Instant.now().toString());
    }

    private RawQuote broken(String symbol) {
        var good = next(symbol);
        return switch (ThreadLocalRandom.current().nextInt(4)) {
            case 0 -> new RawQuote(symbol, "N/A", good.ask(), good.volume(), good.timestamp());
            case 1 -> new RawQuote(symbol, good.ask(), good.bid(), good.volume(), good.timestamp()); // crossed
            case 2 -> new RawQuote("bad sym", good.bid(), good.ask(), good.volume(), good.timestamp());
            default -> new RawQuote(symbol, good.bid(), good.ask(), "-5", "not-a-time");
        };
    }
}
