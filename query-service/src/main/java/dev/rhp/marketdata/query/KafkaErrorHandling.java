package dev.rhp.marketdata.query;

import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisConnectionException;
import java.io.IOException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Decides what the projection does when applying an event fails.
 *
 * <p>When Redis is down or slow, the event is fine and only the read model is unavailable, so the
 * projection waits and retries for as long as the outage lasts; skipping would lose the event.
 * Any other failure is retried twice and then logged and skipped, so one bad event cannot block
 * its partition. (Events that cannot even be decoded never get here: the deserializer drops them.)
 */
@Configuration
class KafkaErrorHandling {

    static final BackOff OUTAGE = outageBackOff();
    static final BackOff OTHER = new FixedBackOff(1_000, 2);

    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        var handler = new DefaultErrorHandler(OTHER);
        handler.setBackOffFunction((record, exception) -> isReadModelOutage(exception) ? OUTAGE : OTHER);
        return handler;
    }

    /**
     * True when the failure is Redis being unreachable or slow. Lettuce reports a dropped
     * connection as a plain {@code RedisSystemException}, so the cause chain is checked too.
     */
    static boolean isReadModelOutage(Throwable exception) {
        for (Throwable t = exception; t != null; t = t.getCause()) {
            if (t instanceof DataAccessResourceFailureException
                    || t instanceof TransientDataAccessException
                    || t instanceof RedisConnectionException
                    || t instanceof RedisCommandTimeoutException
                    || t instanceof IOException) {
                return true;
            }
        }
        return false;
    }

    private static BackOff outageBackOff() {
        var backOff = new ExponentialBackOff(500, 2.0);
        backOff.setMaxInterval(10_000);
        // No limit on attempts or elapsed time: wait out the outage.
        return backOff;
    }
}
