package dev.rhp.marketdata.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Runs the gateway against a stub query service whose behaviour each test controls. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "resilience4j.circuitbreaker.instances.quotes.wait-duration-in-open-state=1h",
            "resilience4j.bulkhead.instances.quotes.max-concurrent-calls=5"
        })
class GatewayCircuitBreakerTest {

    /** What the stub does with the next /api/quotes request. */
    enum Mode { OK, FAIL, SLOW, BUSY }

    static final AtomicReference<Mode> mode = new AtomicReference<>(Mode.OK);
    static final HttpServer stub = startStub();

    @DynamicPropertySource
    static void routeToStub(DynamicPropertyRegistry registry) {
        registry.add("QUERY_SERVICE_URL", () -> "http://localhost:" + stub.getAddress().getPort());
    }

    @LocalServerPort
    int port;

    @Autowired
    CircuitBreakerRegistry breakers;

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void reset() {
        mode.set(Mode.OK);
        breakers.circuitBreaker("quotes").reset();
    }

    @AfterAll
    static void stopStub() {
        stub.stop(0);
    }

    @Test
    void proxiesQueriesToTheQueryService() throws Exception {
        var response = get("/api/quotes/AAPL");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("[{\"symbol\":\"AAPL\"}]");
    }

    @Test
    void opensAfterRepeatedServerErrorsAndServesTheFallback() throws Exception {
        mode.set(Mode.FAIL);

        var statuses = new ArrayList<Integer>();
        for (int i = 0; i < 10; i++) {
            statuses.add(get("/api/quotes").statusCode());
        }

        assertThat(statuses).containsOnly(503);
        assertThat(breakers.circuitBreaker("quotes").getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // While open, calls fail fast without reaching the stub, even if it has recovered.
        mode.set(Mode.OK);
        var response = get("/api/quotes");
        assertThat(response.statusCode()).isEqualTo(503);
        assertThat(response.body()).contains("\"status\":\"degraded\"");
    }

    @Test
    void timesOutSlowCallsWithTheFallback() throws Exception {
        mode.set(Mode.SLOW);

        long start = System.nanoTime();
        var response = get("/api/quotes");
        var elapsed = Duration.ofNanos(System.nanoTime() - start);

        assertThat(response.statusCode()).isEqualTo(503);
        assertThat(response.body()).contains("degraded");
        assertThat(elapsed).isLessThan(Duration.ofSeconds(4));
    }

    @Test
    void shedsExcessConcurrentCallsWithoutOpeningTheCircuit() throws Exception {
        mode.set(Mode.BUSY);

        List<CompletableFuture<HttpResponse<String>>> calls = IntStream.range(0, 30)
                .mapToObj(i -> http.sendAsync(HttpRequest.newBuilder(uri("/api/quotes")).build(),
                        HttpResponse.BodyHandlers.ofString()))
                .toList();
        var statuses = calls.stream().map(CompletableFuture::join).map(HttpResponse::statusCode).toList();

        assertThat(statuses).contains(200, 503);
        assertThat(breakers.circuitBreaker("quotes").getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        mode.set(Mode.OK);
        assertThat(get("/api/quotes").statusCode()).isEqualTo(200);
    }

    @Test
    void keepsServerSentEventStreamsOpenPastTheTimeLimit() throws Exception {
        var response = http.send(HttpRequest.newBuilder(uri("/api/quotes/stream")).build(),
                HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);

        try (var lines = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
            // The stub sends one event now and one after 3 seconds, past the 2 second time limit.
            assertThat(lines.readLine()).isEqualTo("data: first");
            lines.readLine();
            assertThat(lines.readLine()).isEqualTo("data: second");
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private static HttpServer startStub() {
        try {
            var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.createContext("/api/quotes/stream", GatewayCircuitBreakerTest::stream);
            server.createContext("/api/quotes", GatewayCircuitBreakerTest::quotes);
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void quotes(HttpExchange exchange) throws IOException {
        switch (mode.get()) {
            case FAIL -> respond(exchange, 500, "boom");
            case SLOW -> {
                sleep(Duration.ofSeconds(5));
                respond(exchange, 200, "[]");
            }
            case BUSY -> {
                sleep(Duration.ofMillis(500));
                respond(exchange, 200, "[]");
            }
            case OK -> respond(exchange, 200, "[{\"symbol\":\"AAPL\"}]");
        }
    }

    private static void stream(HttpExchange exchange) throws IOException {
        exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write("data: first\n\n".getBytes(StandardCharsets.UTF_8));
            body.flush();
            sleep(Duration.ofSeconds(3));
            body.write("data: second\n\n".getBytes(StandardCharsets.UTF_8));
            body.flush();
        }
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        var bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
