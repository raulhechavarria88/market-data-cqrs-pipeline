package dev.rhp.marketdata.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class QuoteValidatorTest {

    private final QuoteValidator validator = new QuoteValidator();
    private static final String TS = "2026-12-11T14:30:00Z";

    @Test
    void acceptsAWellFormedQuote() {
        var result = validator.validate(new RawQuote("AAPL", "189.10", "189.12", "300", TS));
        assertThat(result).isInstanceOf(ValidationResult.Valid.class);
    }

    @Test
    void rejectsACrossedQuote() {
        var result = validator.validate(new RawQuote("AAPL", "190.00", "189.00", "300", TS));
        assertThat(result).isEqualTo(new ValidationResult.Invalid(
                new RawQuote("AAPL", "190.00", "189.00", "300", TS), "crossed quote (bid > ask)"));
    }

    @Test
    void badRecordsDoNotStopTheBatch() {
        var batch = Stream.of(
                new RawQuote("AAPL", "189.10", "189.12", "300", TS),
                new RawQuote("MSFT", "not-a-number", "420.00", "10", TS),
                new RawQuote(null, "1", "2", "3", TS),
                new RawQuote("NVDA", "130.00", "130.05", "50", "yesterday"),
                new RawQuote("TSLA", "250.00", "250.10", "75", TS));

        var split = validator.validateAll(batch);

        assertThat(split.get(true)).hasSize(2);
        assertThat(split.get(false)).hasSize(3);
    }
}
