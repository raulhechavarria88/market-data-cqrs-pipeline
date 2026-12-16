package dev.rhp.marketdata.query;

import dev.rhp.marketdata.common.Quote;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Query API. Reads only from the Redis read model, never from the write side. */
@RestController
@RequestMapping("/api/quotes")
class QuoteQueryController {

    static final int MAX_CANDLE_MINUTES = 240;

    private final ReadModel readModel;
    private final Clock clock;

    QuoteQueryController(ReadModel readModel, Clock clock) {
        this.readModel = readModel;
        this.clock = clock;
    }

    @GetMapping
    List<Quote> latest() {
        return readModel.latest();
    }

    @GetMapping("/{symbol}")
    ResponseEntity<Quote> bySymbol(@PathVariable String symbol) {
        return ResponseEntity.of(readModel.latest(symbol.toUpperCase(Locale.ROOT)));
    }

    @GetMapping("/{symbol}/candles")
    List<Candle> candles(@PathVariable String symbol, @RequestParam(defaultValue = "30") int minutes) {
        if (minutes < 1 || minutes > MAX_CANDLE_MINUTES) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "minutes must be between 1 and " + MAX_CANDLE_MINUTES);
        }
        // Include the minute in progress: start from the top of the minute, N-1 minutes back.
        var now = clock.instant();
        var currentMinute = now.minusSeconds(now.getEpochSecond() % 60).minusNanos(now.getNano());
        return readModel.candles(symbol.toUpperCase(Locale.ROOT), currentMinute.minus(Duration.ofMinutes(minutes - 1)));
    }
}
