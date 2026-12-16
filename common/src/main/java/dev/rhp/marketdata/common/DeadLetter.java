package dev.rhp.marketdata.common;

import java.time.Instant;

/**
 * A record the ingest side refused, as published to {@link Topics#DEAD_LETTER}. The original
 * payload is kept verbatim so it can be inspected or replayed after a fix.
 */
public record DeadLetter(String payload, String reason, Instant rejectedAt) {}
