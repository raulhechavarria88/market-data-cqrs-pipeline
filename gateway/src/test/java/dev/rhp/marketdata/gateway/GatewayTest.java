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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Runs the gateway against a stub query service whose behaviour each test controls. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "resilience4j.circuitbreaker.instances.quotes.wait-duration-in-open-state=1h",
            "resilience4j.bulkhead.instances.quotes.max-concurrent-calls=5",
            "RATE_LIMIT_PER_SECOND=1",
            "RATE_LIMIT_BURST=40"
        })
@Testcontainers
@Import(GatewayTest.Jwts.class)
class GatewayTest {

    /** What the stub does with the next /api/quotes request. */
    enum Mode { OK, FAIL, SLOW, BUSY }

    @Container
    @ServiceConnection(name = "redis")
    static final GenericContainer<?> redis = new GenericContainer<>("redis:8-alpine").withExposedPorts(6379);

    static final AtomicReference<Mode> mode = new AtomicReference<>(Mode.OK);
    static final HttpServer stub = startStub();
    static final AtomicInteger clients = new AtomicInteger();

    @TestConfiguration
    static class Jwts {
        @Bean
        ReactiveJwtDecoder jwtDecoder() {
            return TestJwts.decoder();
        }
    }

    @DynamicPropertySource
    static void routeToStub(DynamicPropertyRegistry registry) {
        registry.add("QUERY_SERVICE_URL", () -> "http://localhost:" + stub.getAddress().getPort());
        registry.add("INGEST_SERVICE_URL", () -> "http://localhost:" + stub.getAddress().getPort());
    }

    @LocalServerPort
    int port;

    @Autowired
    CircuitBreakerRegistry breakers;

    private final HttpClient http = HttpClient.newHttpClient();

    /** Each test calls from its own client address, so rate limits never leak between tests. */
    private String clientIp;

    @BeforeEach
    void reset() {
        mode.set(Mode.OK);
        breakers.circuitBreaker("quotes").reset();
        clientIp = "10.0.0." + clients.incrementAndGet();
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
                .mapToObj(i -> http.sendAsync(request("/api/quotes").build(), HttpResponse.BodyHandlers.ofString()))
                .toList();
        var statuses = calls.stream().map(CompletableFuture::join).map(HttpResponse::statusCode).toList();

        assertThat(statuses).contains(200, 503).doesNotContain(429);
        assertThat(breakers.circuitBreaker("quotes").getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        mode.set(Mode.OK);
        assertThat(get("/api/quotes").statusCode()).isEqualTo(200);
    }

    @Test
    void rateLimitsEachClientSeparately() throws Exception {
        var statuses = new ArrayList<Integer>();
        for (int i = 0; i < 60; i++) {
            statuses.add(get("/api/quotes").statusCode());
        }

        assertThat(statuses).contains(200, 429);
        assertThat(statuses.subList(0, 40)).containsOnly(200);

        // Another client still has its full allowance.
        clientIp = "10.0.1." + clients.incrementAndGet();
        var other = get("/api/quotes");
        assertThat(other.statusCode()).isEqualTo(200);
        assertThat(other.headers().firstValue("X-RateLimit-Remaining")).isPresent();
    }

    @Test
    void adminRoutesRequireTheAdminScope() throws Exception {
        assertThat(post("/admin/read-model/rebuild", null).statusCode()).isEqualTo(401);
        assertThat(post("/admin/read-model/rebuild", TestJwts.token("viewer", "quotes.read")).statusCode())
                .isEqualTo(403);
        assertThat(post("/admin/read-model/rebuild", "not-a-jwt").statusCode()).isEqualTo(401);

        var allowed = post("/admin/read-model/rebuild", TestJwts.token("ops", "quotes.admin"));
        assertThat(allowed.statusCode()).isEqualTo(202);
        assertThat(allowed.body()).contains("replaying");
    }

    @Test
    void routesDeadLetterOperationsWithTheAdminScope() throws Exception {
        assertThat(get("/admin/dead-letters").statusCode()).isEqualTo(401);
        var response = http.send(request("/admin/dead-letters")
                .header("Authorization", "Bearer " + TestJwts.token("ops", "quotes.admin")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("[]");
    }

    @Test
    void actuatorDetailsAreAdminOnlyButHealthIsPublic() throws Exception {
        assertThat(get("/actuator/health").statusCode()).isEqualTo(200);
        assertThat(get("/actuator/circuitbreakers").statusCode()).isEqualTo(401);
        var withToken = http.send(request("/actuator/circuitbreakers")
                .header("Authorization", "Bearer " + TestJwts.token("ops", "quotes.admin")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(withToken.statusCode()).isEqualTo(200);
    }

    @Test
    void keepsServerSentEventStreamsOpenPastTheTimeLimit() throws Exception {
        var response = http.send(request("/api/quotes/stream").build(), HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);

        try (var lines = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
            // The stub sends one event now and one after 3 seconds, past the 2 second time limit.
            assertThat(lines.readLine()).isEqualTo("data: first");
            lines.readLine();
            assertThat(lines.readLine()).isEqualTo("data: second");
        }
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("X-Forwarded-For", clientIp);
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(request(path).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String token) throws Exception {
        var builder = request(path).POST(HttpRequest.BodyPublishers.noBody());
        if (token != null) {
            builder.header("Authorization", "Bearer " + token);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpServer startStub() {
        try {
            var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            server.createContext("/api/quotes/stream", GatewayTest::stream);
            server.createContext("/api/quotes", GatewayTest::quotes);
            server.createContext("/admin/read-model/rebuild", exchange -> respond(exchange, 202, "{\"status\":\"replaying\"}"));
            server.createContext("/admin/dead-letters", exchange -> respond(exchange, 200, "[]"));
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
