package dev.rhp.marketdata.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.ComposeContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs the four service images from docker-compose.yml and checks the pipeline from the outside:
 * through the gateway, the way the dashboard uses it.
 */
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class PipelineE2ETest {

    private static final List<String> SYMBOLS = List.of("AAPL", "AMZN", "GOOG", "MSFT", "NVDA", "TSLA");
    private static final Duration STARTUP = Duration.ofMinutes(3);

    @Container
    static final ComposeContainer stack = new ComposeContainer(new File(System.getProperty("compose.file")))
            .withServices("keycloak", "feed-simulator", "ingest-service", "query-service", "gateway")
            .withBuild(true)
            .withExposedService("schema-registry", 8080, Wait.forHttp("/apis/registry/v3/system/info").forStatusCode(200).withStartupTimeout(STARTUP))
            .withExposedService("keycloak", 8080, Wait.forHttp("/realms/market-data").forStatusCode(200).withStartupTimeout(STARTUP))
            .withExposedService("gateway", 8080, Wait.forHttp("/actuator/health").forStatusCode(200).withStartupTimeout(STARTUP))
            .withExposedService("ingest-service", 8081, Wait.forHttp("/actuator/health").forStatusCode(200).withStartupTimeout(STARTUP))
            .withExposedService("query-service", 8082, Wait.forHttp("/actuator/health").forStatusCode(200).withStartupTimeout(STARTUP));

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    @Order(1)
    void quotesForEverySymbolReachTheReadModel() {
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            JsonNode quotes = json.readTree(get(gateway("/api/quotes")).body());
            assertThat(quotes.valueStream().map(q -> q.get("symbol").asString())).containsExactlyElementsOf(SYMBOLS);
        });
    }

    @Test
    @Order(2)
    void badRecordsAreRejectedWithoutStoppingThePipeline() throws Exception {
        var admin = token("ops-cli", "ops-cli-local-secret");
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(metric("ingest-service", 8081, "quotes.rejected", admin)).isPositive();
            assertThat(metric("ingest-service", 8081, "quotes.accepted", admin))
                    .isGreaterThan(metric("ingest-service", 8081, "quotes.rejected", admin));
        });

        // The rejects can be inspected through the gateway.
        var deadLetters = http.send(HttpRequest.newBuilder(gateway("/admin/dead-letters?limit=5"))
                .header("Authorization", "Bearer " + admin).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(deadLetters.statusCode()).isEqualTo(200);
        assertThat(json.readTree(deadLetters.body()).valueStream().map(n -> n.at("/letter/reason").asString()))
                .isNotEmpty().allSatisfy(reason -> assertThat(reason).isNotBlank());
    }

    @Test
    @Order(3)
    void theEventSchemaIsRegisteredUnderFullCompatibility() throws Exception {
        var registry = "http://%s:%d/apis/registry/v3".formatted(
                stack.getServiceHost("schema-registry", 8080), stack.getServicePort("schema-registry", 8080));

        var rule = json.readTree(get(URI.create(registry + "/admin/rules/COMPATIBILITY")).body());
        assertThat(rule.get("config").asString()).isEqualTo("FULL");

        var schema = get(URI.create(registry + "/groups/default/artifacts/quotes.validated-value/versions/branch=latest/content"));
        assertThat(schema.statusCode()).isEqualTo(200);
        assertThat(json.readTree(schema.body()).get("name").asString()).isEqualTo("QuoteValidated");
    }

    @Test
    @Order(4)
    void candlesAreServedForTheCurrentMinute() {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode candles = json.readTree(get(gateway("/api/quotes/AAPL/candles?minutes=2")).body());
            assertThat(candles.size()).isPositive();
            assertThat(candles.get(0).get("volume").asLong()).isPositive();
        });
    }

    @Test
    @Order(5)
    void streamsQuoteUpdatesThroughTheGateway() throws Exception {
        var response = http.send(HttpRequest.newBuilder(gateway("/api/quotes/stream")).build(),
                HttpResponse.BodyHandlers.ofInputStream());
        try (var lines = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
            var event = CompletableFuture.supplyAsync(() ->
                    lines.lines().filter(l -> l.startsWith("data:")).findFirst().orElseThrow());
            assertThat(event.get(30, TimeUnit.SECONDS)).contains("\"symbol\"");
        }
    }

    @Test
    @Order(6)
    void rebuildThroughTheGatewayNeedsAnAdminTokenFromKeycloak() throws Exception {
        var anonymous = post(gateway("/admin/read-model/rebuild"), null);
        assertThat(anonymous.statusCode()).isEqualTo(401);

        var viewer = post(gateway("/admin/read-model/rebuild"), token("viewer-cli", "viewer-cli-local-secret"));
        assertThat(viewer.statusCode()).isEqualTo(403);

        var admin = post(gateway("/admin/read-model/rebuild"), token("ops-cli", "ops-cli-local-secret"));
        assertThat(admin.statusCode()).isEqualTo(202);

        // The replayed read model serves every symbol again.
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            JsonNode quotes = json.readTree(get(gateway("/api/quotes")).body());
            assertThat(quotes.valueStream().map(q -> q.get("symbol").asString())).containsExactlyElementsOf(SYMBOLS);
        });
    }

    @Test
    @Order(7)
    void degradesWhileTheQueryServiceIsDownAndRecoversAfterwards() throws Exception {
        var docker = DockerClientFactory.instance().client();
        var queryService = stack.getContainerByServiceName("query-service").orElseThrow().getContainerId();

        docker.stopContainerCmd(queryService).exec();
        try {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                var response = get(gateway("/api/quotes"));
                assertThat(response.statusCode()).isEqualTo(503);
                assertThat(response.body()).contains("degraded");
            });
        } finally {
            docker.startContainerCmd(queryService).exec();
        }

        // The breaker half-opens after its wait and closes again once calls succeed.
        await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
                assertThat(get(gateway("/api/quotes")).statusCode()).isEqualTo(200));
    }

    private String token(String clientId, String secret) throws Exception {
        var uri = URI.create("http://%s:%d/realms/market-data/protocol/openid-connect/token".formatted(
                stack.getServiceHost("keycloak", 8080), stack.getServicePort("keycloak", 8080)));
        var form = "grant_type=client_credentials&client_id=%s&client_secret=%s".formatted(clientId, secret);
        var response = http.send(HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form)).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return json.readTree(response.body()).get("access_token").asString();
    }

    private HttpResponse<String> post(URI uri, String token) throws Exception {
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).POST(HttpRequest.BodyPublishers.noBody());
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private double metric(String service, int port, String name, String token) throws Exception {
        var uri = URI.create("http://%s:%d/actuator/metrics/%s".formatted(
                stack.getServiceHost(service, port), stack.getServicePort(service, port), name));
        var response = http.send(HttpRequest.newBuilder(uri).header("Authorization", "Bearer " + token).build(),
                HttpResponse.BodyHandlers.ofString());
        JsonNode body = json.readTree(response.body());
        return body.get("measurements").get(0).get("value").asDouble();
    }

    private URI gateway(String path) {
        return URI.create("http://%s:%d%s".formatted(
                stack.getServiceHost("gateway", 8080), stack.getServicePort("gateway", 8080), path));
    }

    private HttpResponse<String> get(URI uri) throws Exception {
        return http.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
