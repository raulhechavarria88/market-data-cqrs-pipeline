package dev.rhp.marketdata.gateway;

import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/** Served when the circuit breaker in front of the query service is open. */
@RestController
class FallbackController {

    @RequestMapping("/fallback/quotes")
    Mono<ResponseEntity<Map<String, String>>> quotesUnavailable() {
        return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(Map.of("status", "degraded", "message", "Quotes are temporarily unavailable")));
    }
}
