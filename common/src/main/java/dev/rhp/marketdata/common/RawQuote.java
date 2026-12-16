package dev.rhp.marketdata.common;

/**
 * A record exactly as the broker feed sends it. Every field is a string because the feed
 * is not trusted: values can be missing, malformed, or out of range.
 */
public record RawQuote(String symbol, String bid, String ask, String volume, String timestamp) {}
