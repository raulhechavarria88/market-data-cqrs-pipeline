package dev.rhp.marketdata.query;

import java.math.BigDecimal;
import java.time.Instant;

/** One-minute OHLC candle of mid prices for a symbol. */
public record Candle(Instant start, BigDecimal open, BigDecimal high, BigDecimal low, BigDecimal close, long volume) {

    static Candle parse(String minute, String encoded) {
        var parts = encoded.split("\\|");
        return new Candle(Instant.ofEpochSecond(Long.parseLong(minute)),
                new BigDecimal(parts[0]), new BigDecimal(parts[1]), new BigDecimal(parts[2]),
                new BigDecimal(parts[3]), Long.parseLong(parts[4]));
    }
}
