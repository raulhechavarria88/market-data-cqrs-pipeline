package dev.rhp.marketdata.common;

import java.math.BigDecimal;
import java.time.Instant;

/** A validated quote. This is the event the write side publishes and the read side projects. */
public record Quote(String symbol, BigDecimal bid, BigDecimal ask, long volume, Instant timestamp) {

    public BigDecimal mid() {
        return bid.add(ask).divide(BigDecimal.TWO);
    }
}
