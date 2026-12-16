package dev.rhp.marketdata.feed;

import dev.rhp.marketdata.common.RawQuote;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.random.RandomGenerator;

/**
 * Produces a random walk of quotes per symbol, with a configurable share of deliberately broken
 * records. Not thread-safe: call it from one thread.
 */
class QuoteGenerator {

    static final List<String> SYMBOLS = List.of("AAPL", "MSFT", "NVDA", "AMZN", "TSLA", "GOOG");

    private static final BigDecimal MIN_PRICE = new BigDecimal("1.00");

    private final RandomGenerator random;
    private final Clock clock;
    private final double badRecordRate;
    private final Map<String, BigDecimal> mids = new HashMap<>();

    QuoteGenerator(RandomGenerator random, Clock clock, double badRecordRate) {
        if (badRecordRate < 0 || badRecordRate > 1) {
            throw new IllegalArgumentException("badRecordRate must be between 0 and 1");
        }
        this.random = random;
        this.clock = clock;
        this.badRecordRate = badRecordRate;
    }

    RawQuote next() {
        var symbol = SYMBOLS.get(random.nextInt(SYMBOLS.size()));
        var quote = valid(symbol);
        return random.nextDouble() < badRecordRate ? broken(quote) : quote;
    }

    private RawQuote valid(String symbol) {
        var mid = mids.compute(symbol, (s, previous) -> previous == null
                ? BigDecimal.valueOf(50 + random.nextInt(450)).setScale(2, RoundingMode.UNNECESSARY)
                : step(previous));
        var halfSpread = BigDecimal.valueOf(1 + random.nextInt(5), 2);
        return new RawQuote(symbol, mid.subtract(halfSpread).toPlainString(), mid.add(halfSpread).toPlainString(),
                String.valueOf(random.nextInt(1, 1_000)), clock.instant().toString());
    }

    /** Moves the price by a small Gaussian step (about 5 basis points), never below a floor. */
    private BigDecimal step(BigDecimal mid) {
        var next = mid.multiply(BigDecimal.valueOf(1 + random.nextGaussian() * 0.0005)).setScale(2, RoundingMode.HALF_UP);
        return next.max(MIN_PRICE);
    }

    private RawQuote broken(RawQuote good) {
        return switch (random.nextInt(4)) {
            case 0 -> new RawQuote(good.symbol(), "N/A", good.ask(), good.volume(), good.timestamp());
            case 1 -> new RawQuote(good.symbol(), good.ask(), good.bid(), good.volume(), good.timestamp()); // crossed
            case 2 -> new RawQuote(good.symbol().toLowerCase(), good.bid(), good.ask(), good.volume(), good.timestamp());
            default -> new RawQuote(good.symbol(), good.bid(), good.ask(), good.volume(), "not-a-time");
        };
    }
}
