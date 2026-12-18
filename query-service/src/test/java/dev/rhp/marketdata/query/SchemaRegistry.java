package dev.rhp.marketdata.query;

import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** An Apicurio registry for tests, set up like the one in docker-compose.yml. */
final class SchemaRegistry extends GenericContainer<SchemaRegistry> {

    SchemaRegistry() {
        super("apicurio/apicurio-registry:3.4.0");
        withExposedPorts(8080);
        waitingFor(Wait.forHttp("/apis/registry/v3/system/info").forStatusCode(200));
    }

    String url() {
        return "http://%s:%d/apis/registry/v3".formatted(getHost(), getMappedPort(8080));
    }

    @Override
    public void start() {
        super.start();
        try {
            var response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(url() + "/admin/rules"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"ruleType\":\"COMPATIBILITY\",\"config\":\"FULL\"}"))
                    .build(), HttpResponse.BodyHandlers.discarding());
            if (response.statusCode() != 204) {
                throw new IllegalStateException("Could not set the compatibility rule: " + response.statusCode());
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Producer settings that encode Avro values through this registry, as the ingest service does. */
    Map<String, Object> avroProducer() {
        return Map.of(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroKafkaSerializer.class,
                "apicurio.registry.url", url(),
                "apicurio.registry.auto-register", true);
    }
}
