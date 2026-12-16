package dev.rhp.marketdata.query;

import dev.rhp.marketdata.common.Quote;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import tools.jackson.databind.json.JsonMapper;

/**
 * The Redis read model: latest quote per symbol and one-minute candles. All writes go through a
 * Lua script so each event is applied atomically and exactly once per partition offset.
 */
public class ReadModel {

    public static final String UPDATES_CHANNEL = "quotes:updates";

    // The {quotes} hash tag puts every key in one cluster slot, so the multi-key script also
    // works against Redis Cluster.
    static final String OFFSETS_KEY = "{quotes}:projection-offsets";
    static final String LATEST_KEY = "{quotes}:latest";
    static final String EVENT_TIME_KEY = "{quotes}:latest-event-time";
    static final String CANDLES_PREFIX = "{quotes}:candles:";

    /** Outcome of applying one event. */
    public enum Applied { DUPLICATE, LATEST_UPDATED, CANDLES_ONLY }

    private static final RedisScript<Long> APPLY =
            RedisScript.of(new ClassPathResource("scripts/apply-quote.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final JsonMapper json;
    private final Duration candleRetention;

    public ReadModel(StringRedisTemplate redis, JsonMapper json, Duration candleRetention) {
        this.redis = redis;
        this.json = json;
        this.candleRetention = candleRetention;
    }

    public Applied apply(int partition, long offset, Quote quote) {
        long eventMs = quote.timestamp().toEpochMilli();
        long minute = Math.floorDiv(quote.timestamp().getEpochSecond(), 60) * 60;
        Long result = redis.execute(APPLY,
                List.of(OFFSETS_KEY, LATEST_KEY, EVENT_TIME_KEY, CANDLES_PREFIX + quote.symbol()),
                String.valueOf(partition), String.valueOf(offset), quote.symbol(), json.writeValueAsString(quote),
                String.valueOf(eventMs), String.valueOf(minute), quote.mid().toPlainString(),
                String.valueOf(quote.volume()), String.valueOf(candleRetention.toMinutes()), UPDATES_CHANNEL);
        return switch (result == null ? -1 : result.intValue()) {
            case 0 -> Applied.DUPLICATE;
            case 1 -> Applied.LATEST_UPDATED;
            case 2 -> Applied.CANDLES_ONLY;
            default -> throw new IllegalStateException("Unexpected script result " + result);
        };
    }

    public List<Quote> latest() {
        return redis.<String, String>opsForHash().values(LATEST_KEY).stream()
                .map(v -> json.readValue(v, Quote.class))
                .sorted(Comparator.comparing(Quote::symbol))
                .toList();
    }

    public Optional<Quote> latest(String symbol) {
        String value = redis.<String, String>opsForHash().get(LATEST_KEY, symbol);
        return Optional.ofNullable(value).map(v -> json.readValue(v, Quote.class));
    }

    /** Candles for a symbol that started at or after {@code since}, oldest first. */
    public List<Candle> candles(String symbol, Instant since) {
        Map<String, String> entries = redis.<String, String>opsForHash().entries(CANDLES_PREFIX + symbol);
        return entries.entrySet().stream()
                .map(e -> Candle.parse(e.getKey(), e.getValue()))
                .filter(c -> !c.start().isBefore(since))
                .sorted(Comparator.comparing(Candle::start))
                .toList();
    }

    /** Deletes the whole read model, including the applied offsets, so it can be rebuilt by replay. */
    public void clear() {
        var keys = new ArrayList<>(List.of(OFFSETS_KEY, LATEST_KEY, EVENT_TIME_KEY));
        try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(CANDLES_PREFIX + "*").count(500).build())) {
            cursor.forEachRemaining(keys::add);
        }
        redis.delete(Set.copyOf(keys));
    }
}
