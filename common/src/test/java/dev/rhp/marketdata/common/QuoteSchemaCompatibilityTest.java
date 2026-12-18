package dev.rhp.marketdata.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Guards the event contract in CI. Every published version of the schema lives in
 * {@code src/test/resources/avro/history}; the current schema must stay FULL compatible with all
 * of them: new consumers read old events and old consumers read new events. When the schema
 * changes, add the new version to the history in the same commit.
 */
class QuoteSchemaCompatibilityTest {

    private static final Path HISTORY = Path.of("src/test/resources/avro/history");

    static Stream<Path> publishedVersions() throws IOException {
        return Files.list(HISTORY).filter(p -> p.toString().endsWith(".avsc")).sorted();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("publishedVersions")
    void currentSchemaReadsEventsWrittenWithThisVersion(Path published) throws IOException {
        var old = new Schema.Parser().parse(published.toFile());

        var result = SchemaCompatibility.checkReaderWriterCompatibility(QuoteEvents.SCHEMA, old);

        assertThat(result.getType()).as(result.getDescription()).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("publishedVersions")
    void thisVersionReadsEventsWrittenWithTheCurrentSchema(Path published) throws IOException {
        var old = new Schema.Parser().parse(published.toFile());

        var result = SchemaCompatibility.checkReaderWriterCompatibility(old, QuoteEvents.SCHEMA);

        assertThat(result.getType()).as(result.getDescription()).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
    }

    @Test
    void theLatestPublishedVersionIsTheCurrentSchema() throws IOException {
        try (var versions = publishedVersions()) {
            var latest = versions.reduce((a, b) -> b).orElseThrow();
            assertThat(new Schema.Parser().parse(latest.toFile())).isEqualTo(QuoteEvents.SCHEMA);
        }
    }
}
