package dev.rhp.marketdata.query;

import dev.rhp.marketdata.common.Quote;
import dev.rhp.marketdata.common.Topics;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Read side of the CQRS split. Projects validated quote events into a Redis read model:
 * a hash of the latest quote per symbol. The read model can be rebuilt by replaying the topic.
 */
@Component
class QuoteProjection {

    static final String LATEST_KEY = "quotes:latest";

    private final StringRedisTemplate redis;
    private final JsonMapper json;

    QuoteProjection(StringRedisTemplate redis, JsonMapper json) {
        this.redis = redis;
        this.json = json;
    }

    @KafkaListener(topics = Topics.VALIDATED, groupId = "query-projection")
    void on(String payload) {
        var quote = json.readValue(payload, Quote.class);
        redis.opsForHash().put(LATEST_KEY, quote.symbol(), payload);
        // TODO(milestone 3): per-minute OHLC candles in a sorted set per symbol.
    }
}
