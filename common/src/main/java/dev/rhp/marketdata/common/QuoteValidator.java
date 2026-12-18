package dev.rhp.marketdata.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Validates raw broker records. A bad record becomes a {@link ValidationResult.Invalid} with a
 * reason instead of an exception, so one bad record never stops the batch it arrived in.
 */
public final class QuoteValidator {

    private static final Pattern SYMBOL = Pattern.compile("[A-Z]{1,5}");

    public ValidationResult validate(RawQuote raw) {
        if (raw == null) {
            return new ValidationResult.Invalid(null, "null record");
        }
        if (raw.symbol() == null || raw.bid() == null || raw.ask() == null
                || raw.volume() == null || raw.timestamp() == null) {
            return new ValidationResult.Invalid(raw, "missing field");
        }
        if (!SYMBOL.matcher(raw.symbol()).matches()) {
            return new ValidationResult.Invalid(raw, "bad symbol");
        }

        BigDecimal bid;
        BigDecimal ask;
        long volume;
        Instant timestamp;
        try {
            bid = new BigDecimal(raw.bid());
            ask = new BigDecimal(raw.ask());
            volume = Long.parseLong(raw.volume());
        } catch (NumberFormatException e) {
            return new ValidationResult.Invalid(raw, "unparseable number");
        }
        try {
            timestamp = Instant.parse(raw.timestamp());
        } catch (DateTimeParseException e) {
            return new ValidationResult.Invalid(raw, "unparseable timestamp");
        }

        if (bid.signum() <= 0 || ask.signum() <= 0) {
            return new ValidationResult.Invalid(raw, "non-positive price");
        }
        if (bid.stripTrailingZeros().scale() > QuoteEvents.PRICE_SCALE
                || ask.stripTrailingZeros().scale() > QuoteEvents.PRICE_SCALE) {
            return new ValidationResult.Invalid(raw, "too many decimal places");
        }
        if (bid.compareTo(ask) > 0) {
            return new ValidationResult.Invalid(raw, "crossed quote (bid > ask)");
        }
        if (volume < 0) {
            return new ValidationResult.Invalid(raw, "negative volume");
        }
        return new ValidationResult.Valid(new Quote(raw.symbol(), bid, ask, volume, timestamp));
    }

    /** Validates a batch and splits it into valid ({@code true}) and invalid ({@code false}) results. */
    public Map<Boolean, List<ValidationResult>> validateAll(Stream<RawQuote> batch) {
        return batch.map(this::validate)
                .collect(Collectors.partitioningBy(r -> r instanceof ValidationResult.Valid));
    }
}
