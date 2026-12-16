package dev.rhp.marketdata.feed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.rhp.marketdata.common.QuoteValidator;
import dev.rhp.marketdata.common.RawQuote;
import dev.rhp.marketdata.common.ValidationResult;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class QuoteGeneratorTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-11T14:30:00Z"), ZoneOffset.UTC);

    private final QuoteValidator validator = new QuoteValidator();

    @Test
    void withNoBadRecordsEveryQuotePassesValidation() {
        var generator = new QuoteGenerator(new Random(42), CLOCK, 0.0);

        var results = generate(generator, 10_000).map(validator::validate).toList();

        assertThat(results).allMatch(r -> r instanceof ValidationResult.Valid);
    }

    @Test
    void withOnlyBadRecordsEveryQuoteFailsValidation() {
        var generator = new QuoteGenerator(new Random(42), CLOCK, 1.0);

        var results = generate(generator, 1_000).map(validator::validate).toList();

        assertThat(results).allMatch(r -> r instanceof ValidationResult.Invalid);
    }

    @Test
    void producesRoughlyTheConfiguredShareOfBadRecords() {
        var generator = new QuoteGenerator(new Random(7), CLOCK, 0.10);

        long invalid = generate(generator, 20_000).map(validator::validate)
                .filter(r -> r instanceof ValidationResult.Invalid).count();

        assertThat(invalid / 20_000.0).isBetween(0.09, 0.11);
    }

    @Test
    void coversEverySymbolAndUsesTheClock() {
        var generator = new QuoteGenerator(new Random(1), CLOCK, 0.0);

        List<RawQuote> quotes = generate(generator, 1_000).toList();

        assertThat(quotes).extracting(RawQuote::symbol).containsAll(QuoteGenerator.SYMBOLS);
        assertThat(quotes).extracting(RawQuote::timestamp).containsOnly("2026-12-11T14:30:00Z");
    }

    @Test
    void rejectsAnOutOfRangeRate() {
        assertThatIllegalArgumentException().isThrownBy(() -> new QuoteGenerator(new Random(), CLOCK, 1.5));
    }

    private static Stream<RawQuote> generate(QuoteGenerator generator, int count) {
        return Stream.generate(generator::next).limit(count);
    }
}
