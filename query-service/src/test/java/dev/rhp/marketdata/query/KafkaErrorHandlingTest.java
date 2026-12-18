package dev.rhp.marketdata.query;

import static org.assertj.core.api.Assertions.assertThat;

import io.lettuce.core.RedisException;
import java.net.SocketException;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.util.backoff.BackOffExecution;

class KafkaErrorHandlingTest {

    @Test
    void treatsRedisConnectionFailuresAndTimeoutsAsOutages() {
        assertThat(KafkaErrorHandling.isReadModelOutage(
                new ListenerExecutionFailedException("listener failed", new RedisConnectionFailureException("down")))).isTrue();
        assertThat(KafkaErrorHandling.isReadModelOutage(
                new ListenerExecutionFailedException("listener failed", new QueryTimeoutException("slow")))).isTrue();
    }

    @Test
    void treatsADroppedConnectionReportedAsAGenericRedisErrorAsAnOutage() {
        // What Lettuce actually throws when the connection is reset mid-command.
        var reset = new RedisSystemException("Redis exception",
                new RedisException(new SocketException("Connection reset")));

        assertThat(KafkaErrorHandling.isReadModelOutage(new ListenerExecutionFailedException("listener failed", reset)))
                .isTrue();
    }

    @Test
    void treatsAnythingElseAsABadEvent() {
        assertThat(KafkaErrorHandling.isReadModelOutage(
                new ListenerExecutionFailedException("listener failed", new IllegalStateException("bug")))).isFalse();
    }

    @Test
    void retriesOutagesWithoutLimitButOtherFailuresOnlyTwice() {
        var outage = KafkaErrorHandling.OUTAGE.start();
        for (int i = 0; i < 1_000; i++) {
            assertThat(outage.nextBackOff()).isBetween(500L, 10_000L);
        }
        var other = KafkaErrorHandling.OTHER.start();
        assertThat(other.nextBackOff()).isEqualTo(1_000L);
        assertThat(other.nextBackOff()).isEqualTo(1_000L);
        assertThat(other.nextBackOff()).isEqualTo(BackOffExecution.STOP);
    }
}
