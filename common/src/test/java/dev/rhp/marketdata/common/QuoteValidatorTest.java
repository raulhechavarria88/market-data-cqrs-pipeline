package dev.rhp.marketdata.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class QuoteValidatorTest {

    private static final String TS = "2026-12-11T14:30:00Z";

    private final QuoteValidator validator = new QuoteValidator();

    @Test
    void acceptsAWellFormedQuote() {
        var result = validator.validate(new RawQuote("AAPL", "189.10", "189.12", "300", TS));

        assertThat(result).isEqualTo(new ValidationResult.Valid(new Quote(
                "AAPL", new BigDecimal("189.10"), new BigDecimal("189.12"), 300, Instant.parse(TS))));
    }

    @Test
    void acceptsALockedQuoteWhereBidEqualsAsk() {
        assertThat(validator.validate(new RawQuote("MSFT", "420.00", "420.00", "0", TS)))
                .isInstanceOf(ValidationResult.Valid.class);
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("invalidRecords")
    void rejectsWithAReason(RawQuote raw, String reason) {
        assertThat(validator.validate(raw)).isEqualTo(new ValidationResult.Invalid(raw, reason));
    }

    static Stream<Arguments> invalidRecords() {
        return Stream.of(
                Arguments.of(new RawQuote(null, "1", "2", "3", TS), "missing field"),
                Arguments.of(new RawQuote("AAPL", "1", "2", "3", null), "missing field"),
                Arguments.of(new RawQuote("aapl", "1", "2", "3", TS), "bad symbol"),
                Arguments.of(new RawQuote("TOOLONG", "1", "2", "3", TS), "bad symbol"),
                Arguments.of(new RawQuote("AAPL", "N/A", "2", "3", TS), "unparseable number"),
                Arguments.of(new RawQuote("AAPL", "1", "2", "1.5", TS), "unparseable number"),
                Arguments.of(new RawQuote("AAPL", "1", "2", "3", "yesterday"), "unparseable timestamp"),
                Arguments.of(new RawQuote("AAPL", "0", "2", "3", TS), "non-positive price"),
                Arguments.of(new RawQuote("AAPL", "1", "-2", "3", TS), "non-positive price"),
                Arguments.of(new RawQuote("AAPL", "1.0000001", "2", "3", TS), "too many decimal places"),
                Arguments.of(new RawQuote("AAPL", "190.00", "189.00", "3", TS), "crossed quote (bid > ask)"),
                Arguments.of(new RawQuote("AAPL", "1", "2", "-5", TS), "negative volume"));
    }

    @Test
    void acceptsSixDecimalPlacesAndTrailingZerosBeyondThem() {
        assertThat(validator.validate(new RawQuote("AAPL", "1.123456", "2.12345600", "3", TS)))
                .isInstanceOf(ValidationResult.Valid.class);
    }

    @Test
    void rejectsANullRecord() {
        assertThat(validator.validate(null)).isEqualTo(new ValidationResult.Invalid(null, "null record"));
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

    @Test
    void midIsTheAverageOfBidAndAsk() {
        var quote = new Quote("AAPL", new BigDecimal("189.11"), new BigDecimal("189.12"), 1, Instant.parse(TS));

        assertThat(quote.mid()).isEqualByComparingTo("189.115");
    }
}
