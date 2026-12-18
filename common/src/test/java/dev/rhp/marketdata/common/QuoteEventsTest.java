package dev.rhp.marketdata.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.time.Instant;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class QuoteEventsTest {

    @Test
    void roundTripsThroughAvroBinary() throws Exception {
        var quote = new Quote("AAPL", new BigDecimal("189.10"), new BigDecimal("189.125"), 300,
                Instant.parse("2026-12-17T14:30:00.123456789Z"));

        var out = new ByteArrayOutputStream();
        var encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(QuoteEvents.SCHEMA).write(QuoteEvents.toRecord(quote), encoder);
        encoder.flush();
        var decoded = new GenericDatumReader<GenericRecord>(QuoteEvents.SCHEMA)
                .read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null));

        assertThat(QuoteEvents.fromRecord(decoded)).isEqualTo(quote);
    }

    @ParameterizedTest
    @CsvSource({"189.10, 189.10", "189.1, 189.10", "189, 189.00", "0.000001, 0.000001", "100.115, 100.115"})
    void keepsAtLeastTwoDecimals(String in, String expected) {
        var quote = new Quote("AAPL", new BigDecimal(in), new BigDecimal(in), 1, Instant.EPOCH);

        var bid = QuoteEvents.fromRecord(QuoteEvents.toRecord(quote)).bid();

        assertThat(bid.toPlainString()).isEqualTo(expected);
    }
}
