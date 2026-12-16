package dev.rhp.marketdata.query;

import static org.assertj.core.api.Assertions.assertThat;

import dev.rhp.marketdata.common.Quote;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
class ReadModelIT {

    @Container
    static final GenericContainer<?> redisContainer = new GenericContainer<>("redis:8-alpine").withExposedPorts(6379);

    static LettuceConnectionFactory connections;
    static StringRedisTemplate redis;

    ReadModel readModel;

    @BeforeAll
    static void connect() {
        connections = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(redisContainer.getHost(), redisContainer.getMappedPort(6379)));
        connections.afterPropertiesSet();
        connections.start();
        redis = new StringRedisTemplate(connections);
    }

    @AfterAll
    static void disconnect() {
        connections.destroy();
    }

    @BeforeEach
    void reset() {
        redis.getConnectionFactory().getConnection().serverCommands().flushAll();
        readModel = new ReadModel(redis, JsonMapper.builder().build(), Duration.ofMinutes(10));
    }

    @Test
    void storesTheLatestQuotePerSymbol() {
        readModel.apply(0, 0, quote("AAPL", "100.00", "100.02", 10, "2026-12-11T14:30:00Z"));
        readModel.apply(0, 1, quote("AAPL", "100.10", "100.12", 20, "2026-12-11T14:30:01Z"));
        readModel.apply(1, 0, quote("MSFT", "400.00", "400.04", 5, "2026-12-11T14:30:01Z"));

        assertThat(readModel.latest()).extracting(Quote::symbol).containsExactly("AAPL", "MSFT");
        assertThat(readModel.latest("AAPL")).get().extracting(Quote::bid).isEqualTo(new BigDecimal("100.10"));
        assertThat(readModel.latest("NVDA")).isEmpty();
    }

    @Test
    void skipsEventsAtOffsetsAlreadyApplied() {
        var q = quote("AAPL", "100.00", "100.02", 10, "2026-12-11T14:30:00Z");

        assertThat(readModel.apply(0, 7, q)).isEqualTo(ReadModel.Applied.LATEST_UPDATED);
        assertThat(readModel.apply(0, 7, q)).isEqualTo(ReadModel.Applied.DUPLICATE);
        assertThat(readModel.apply(0, 3, q)).isEqualTo(ReadModel.Applied.DUPLICATE);

        assertThat(readModel.candles("AAPL", Instant.EPOCH)).singleElement()
                .extracting(Candle::volume).isEqualTo(10L);
    }

    @Test
    void offsetsAreTrackedPerPartition() {
        readModel.apply(0, 5, quote("AAPL", "100.00", "100.02", 10, "2026-12-11T14:30:00Z"));

        assertThat(readModel.apply(1, 5, quote("MSFT", "400.00", "400.02", 1, "2026-12-11T14:30:00Z")))
                .isEqualTo(ReadModel.Applied.LATEST_UPDATED);
    }

    @Test
    void anOlderEventDoesNotReplaceTheLatestQuote() {
        readModel.apply(0, 0, quote("AAPL", "101.00", "101.02", 10, "2026-12-11T14:30:05Z"));

        var result = readModel.apply(0, 1, quote("AAPL", "99.00", "99.02", 10, "2026-12-11T14:30:01Z"));

        assertThat(result).isEqualTo(ReadModel.Applied.CANDLES_ONLY);
        assertThat(readModel.latest("AAPL")).get().extracting(Quote::bid).isEqualTo(new BigDecimal("101.00"));
    }

    @Test
    void aggregatesMidPricesIntoOneMinuteCandles() {
        readModel.apply(0, 0, quote("AAPL", "100.00", "100.02", 10, "2026-12-11T14:30:00Z")); // mid 100.01
        readModel.apply(0, 1, quote("AAPL", "102.00", "102.02", 20, "2026-12-11T14:30:20Z")); // mid 102.01
        readModel.apply(0, 2, quote("AAPL", "99.00", "99.02", 30, "2026-12-11T14:30:40Z"));   // mid 99.01
        readModel.apply(0, 3, quote("AAPL", "101.00", "101.02", 40, "2026-12-11T14:30:59.999Z")); // mid 101.01
        readModel.apply(0, 4, quote("AAPL", "103.00", "103.02", 5, "2026-12-11T14:31:00Z"));  // next minute

        var candles = readModel.candles("AAPL", Instant.EPOCH);

        assertThat(candles).hasSize(2);
        var first = candles.getFirst();
        assertThat(first.start()).isEqualTo(Instant.parse("2026-12-11T14:30:00Z"));
        assertThat(first.open()).isEqualByComparingTo("100.01");
        assertThat(first.high()).isEqualByComparingTo("102.01");
        assertThat(first.low()).isEqualByComparingTo("99.01");
        assertThat(first.close()).isEqualByComparingTo("101.01");
        assertThat(first.volume()).isEqualTo(100);
        assertThat(candles.get(1).open()).isEqualByComparingTo("103.01");
        assertThat(candles.get(1).volume()).isEqualTo(5);
    }

    @Test
    void aLateEventUpdatesHighAndLowButNotTheClose() {
        readModel.apply(0, 0, quote("AAPL", "100.00", "100.02", 1, "2026-12-11T14:30:30Z")); // mid 100.01
        readModel.apply(0, 1, quote("AAPL", "90.00", "90.02", 1, "2026-12-11T14:30:10Z"));   // late, mid 90.01

        var candle = readModel.candles("AAPL", Instant.EPOCH).getFirst();

        assertThat(candle.low()).isEqualByComparingTo("90.01");
        assertThat(candle.close()).isEqualByComparingTo("100.01");
    }

    @Test
    void dropsCandlesOutsideTheRetentionWindow() {
        readModel.apply(0, 0, quote("AAPL", "100.00", "100.02", 1, "2026-12-11T14:00:00Z"));
        readModel.apply(0, 1, quote("AAPL", "100.00", "100.02", 1, "2026-12-11T14:05:00Z"));
        readModel.apply(0, 2, quote("AAPL", "100.00", "100.02", 1, "2026-12-11T14:10:00Z"));

        assertThat(readModel.candles("AAPL", Instant.EPOCH)).extracting(Candle::start).containsExactly(
                Instant.parse("2026-12-11T14:05:00Z"), Instant.parse("2026-12-11T14:10:00Z"));
    }

    @Test
    void filtersCandlesBySince() {
        readModel.apply(0, 0, quote("AAPL", "100.00", "100.02", 1, "2026-12-11T14:00:00Z"));
        readModel.apply(0, 1, quote("AAPL", "100.00", "100.02", 1, "2026-12-11T14:01:00Z"));

        assertThat(readModel.candles("AAPL", Instant.parse("2026-12-11T14:01:00Z"))).hasSize(1);
    }

    @Test
    void clearRemovesEverythingIncludingAppliedOffsets() {
        var q = quote("AAPL", "100.00", "100.02", 10, "2026-12-11T14:30:00Z");
        readModel.apply(0, 0, q);

        readModel.clear();

        assertThat(readModel.latest()).isEmpty();
        assertThat(readModel.candles("AAPL", Instant.EPOCH)).isEmpty();
        assertThat(readModel.apply(0, 0, q)).isEqualTo(ReadModel.Applied.LATEST_UPDATED);
    }

    private static Quote quote(String symbol, String bid, String ask, long volume, String timestamp) {
        return new Quote(symbol, new BigDecimal(bid), new BigDecimal(ask), volume, Instant.parse(timestamp));
    }
}
