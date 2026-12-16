package dev.rhp.marketdata.common;

/** Outcome of validating one raw record. Sealed, so callers must handle both cases. */
public sealed interface ValidationResult {

    record Valid(Quote quote) implements ValidationResult {}

    record Invalid(RawQuote raw, String reason) implements ValidationResult {}
}
