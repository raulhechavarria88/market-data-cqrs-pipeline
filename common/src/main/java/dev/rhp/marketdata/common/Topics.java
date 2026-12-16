package dev.rhp.marketdata.common;

/** Kafka topic names shared by every service. */
public final class Topics {
    public static final String RAW = "quotes.raw";
    public static final String VALIDATED = "quotes.validated";
    public static final String DEAD_LETTER = "quotes.dlq";

    /** Partitions for the keyed quote topics. */
    public static final int PARTITIONS = 3;

    private Topics() {}
}
