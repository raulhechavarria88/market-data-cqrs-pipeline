package dev.rhp.marketdata.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Validates raw broker records with streams. A bad record becomes an {@link ValidationResult.Invalid}
 * instead of an exception, so one bad record never stops the batch.
 */
public final class QuoteValidator {

    private static final Pattern SYMBOL = Pattern.compile("[A-Z]{1,5}");

    public ValidationResult validate(RawQuote raw) {
        try {
            if (raw == null) {
                return new ValidationResult.Invalid(null, "null record");
            }
            if (raw.symbol() == null || !SYMBOL.matcher(raw.symbol()).matches()) {
                return new ValidationResult.Invalid(raw, "bad symbol");
            }
            var bid = new BigDecimal(raw.bid());
            var ask = new BigDecimal(raw.ask());
            var volume = Long.parseLong(raw.volume());
            var ts = Instant.parse(raw.timestamp());
            if (bid.signum() <= 0 || ask.signum() <= 0) {
                return new ValidationResult.Invalid(raw, "non-positive price");
            }
            if (bid.compareTo(ask) > 0) {
                return new ValidationResult.Invalid(raw, "crossed quote (bid > ask)");
            }
            if (volume < 0) {
                return new ValidationResult.Invalid(raw, "negative volume");
            }
            return new ValidationResult.Valid(new Quote(raw.symbol(), bid, ask, volume, ts));
        } catch (RuntimeException e) {
            // NumberFormatException, DateTimeParseException, NullPointerException on missing fields
            return new ValidationResult.Invalid(raw, "unparseable: " + e.getClass().getSimpleName());
        }
    }

    /** Splits a batch into valid (true) and invalid (false) results. */
    public Map<Boolean, List<ValidationResult>> validateAll(Stream<RawQuote> batch) {
        return batch.map(this::validate)
                .collect(Collectors.partitioningBy(r -> r instanceof ValidationResult.Valid));
    }
}
