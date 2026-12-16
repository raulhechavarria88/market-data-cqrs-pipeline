package dev.rhp.marketdata.query;

import dev.rhp.marketdata.common.Quote;
import java.util.Comparator;
import java.util.List;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

/** Query API. Reads only from the Redis read model, never from the write side. */
@RestController
@RequestMapping("/api/quotes")
class QuoteQueryController {

    private final StringRedisTemplate redis;
    private final JsonMapper json;

    QuoteQueryController(StringRedisTemplate redis, JsonMapper json) {
        this.redis = redis;
        this.json = json;
    }

    @GetMapping
    List<Quote> latest() {
        return redis.<String, String>opsForHash().values(QuoteProjection.LATEST_KEY).stream()
                .map(v -> json.readValue(v, Quote.class))
                .sorted(Comparator.comparing(Quote::symbol))
                .toList();
    }

    @GetMapping("/{symbol}")
    ResponseEntity<Quote> bySymbol(@PathVariable String symbol) {
        String value = redis.<String, String>opsForHash().get(QuoteProjection.LATEST_KEY, symbol.toUpperCase());
        return value == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(json.readValue(value, Quote.class));
    }
}
