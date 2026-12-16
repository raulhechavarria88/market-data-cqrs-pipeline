package dev.rhp.marketdata.query;

import java.io.IOException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Pushes quote updates to browsers with Server-Sent Events.
 *
 * <p>Updates come from the read model's Redis channel rather than from this instance's Kafka
 * consumer: each instance only consumes some partitions, but every instance sees every update.
 */
@RestController
class QuoteStreamController implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(QuoteStreamController.class);
    private static final Duration EMITTER_TIMEOUT = Duration.ofMinutes(30);

    private final Set<SseEmitter> emitters = ConcurrentHashMap.newKeySet();

    @GetMapping(path = "/api/quotes/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter stream() {
        var emitter = new SseEmitter(EMITTER_TIMEOUT.toMillis());
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(emitter::complete);
        emitter.onError(e -> emitters.remove(emitter));
        return emitter;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        broadcast(SseEmitter.event().name("quote").data(new String(message.getBody()), MediaType.APPLICATION_JSON));
    }

    /** Keeps idle connections open through proxies that close silent streams. */
    @Scheduled(fixedRate = 15_000)
    void heartbeat() {
        broadcast(SseEmitter.event().comment("heartbeat"));
    }

    int subscribers() {
        return emitters.size();
    }

    private void broadcast(SseEmitter.SseEventBuilder event) {
        for (var emitter : emitters) {
            try {
                emitter.send(event);
            } catch (IOException | IllegalStateException e) {
                // The client went away. The servlet container completes the emitter itself.
                log.debug("Dropping SSE subscriber: {}", e.getMessage());
                emitters.remove(emitter);
            }
        }
    }
}
