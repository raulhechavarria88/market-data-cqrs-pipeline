package dev.rhp.marketdata.common;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * Converts between {@link Quote} and the Avro {@code QuoteValidated} event, the contract between
 * the write and read sides.
 */
public final class QuoteEvents {

    /** Prices carry at most this many decimal places on the wire. */
    public static final int PRICE_SCALE = 6;

    public static final Schema SCHEMA = load();

    private static final Conversions.DecimalConversion DECIMALS = new Conversions.DecimalConversion();
    private static final Schema PRICE = SCHEMA.getField("bid").schema();

    private QuoteEvents() {}

    public static GenericRecord toRecord(Quote quote) {
        var record = new GenericData.Record(SCHEMA);
        record.put("symbol", quote.symbol());
        record.put("bid", encode(quote.bid()));
        record.put("ask", encode(quote.ask()));
        record.put("volume", quote.volume());
        record.put("timestamp", ChronoUnit.NANOS.between(Instant.EPOCH, quote.timestamp()));
        return record;
    }

    public static Quote fromRecord(GenericRecord record) {
        long nanos = (Long) record.get("timestamp");
        return new Quote(
                record.get("symbol").toString(),
                decode(record.get("bid")),
                decode(record.get("ask")),
                (Long) record.get("volume"),
                Instant.EPOCH.plusNanos(nanos));
    }

    private static ByteBuffer encode(BigDecimal price) {
        // The validator guarantees no more than PRICE_SCALE decimals, so this never rounds.
        return DECIMALS.toBytes(price.setScale(PRICE_SCALE, RoundingMode.UNNECESSARY), PRICE, PRICE.getLogicalType());
    }

    /** Undoes the fixed wire scale, keeping at least two decimals as prices are usually shown. */
    private static BigDecimal decode(Object bytes) {
        var value = DECIMALS.fromBytes(((ByteBuffer) bytes).duplicate(), PRICE, LogicalTypes.decimal(18, PRICE_SCALE));
        var stripped = value.stripTrailingZeros();
        return stripped.scale() < 2 ? stripped.setScale(2, RoundingMode.UNNECESSARY) : stripped;
    }

    private static Schema load() {
        try (InputStream in = QuoteEvents.class.getResourceAsStream("/avro/quote-validated.avsc")) {
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
