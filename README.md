# Market Data CQRS Pipeline

[![CI](https://github.com/raulhechavarria88/market-data-cqrs-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/raulhechavarria88/market-data-cqrs-pipeline/actions/workflows/ci.yml)
![Coverage](https://raw.githubusercontent.com/raulhechavarria88/market-data-cqrs-pipeline/badges/coverage.svg)

A runnable version of the pattern I use on a real-time trading platform: ingest a broker feed,
validate it with streams so bad records never stop the pipeline, split writes from reads with
CQRS, and put an API gateway with a circuit breaker in front of the read side.

**Highlights**
- Exactly-once effects from raw feed to read model: Kafka transactions on the write side, an
  offset-idempotent Lua projection on the read side ([ADR 002](docs/adr-002-exactly-once-read-model.md)).
- Read model can be rebuilt at any time by replaying the event log, with an identical result.
- Live dashboard over Server-Sent Events that scales across instances ([ADR 003](docs/adr-003-push-updates-through-redis.md)).
- 500 requests per second through the gateway with 0 failures and p95 8 ms, with JWT checks, rate
  limiting and full tracing on ([results](docs/results.md)), after a load test exposed a bulkhead
  default that tripped the breaker ([ADR 004](docs/adr-004-gateway-bulkhead.md)).
- Avro events under a schema registry with FULL compatibility, checked in the build ([ADR 006](docs/adr-006-avro-event-contract.md)).
- One trace per quote, from the feed through Kafka to the Redis write, in Grafana Tempo.
- Chaos tests with Toxiproxy found a real bug: a Redis outage silently dropped events. Now the
  projection waits it out and catches up exactly once ([ADR 007](docs/adr-007-retry-policy-for-outages.md)).
- Tested at every level: unit, Testcontainers integration, chaos, and end-to-end against the real
  images. 91% line coverage.

## What it shows

| Skill | Where to look |
|---|---|
| Java 21: records, sealed interfaces, record patterns in `switch`, virtual threads | `common/`, `ingest-service/.../QuoteCommandHandler.java` |
| Stream-based validation that isolates bad records | `common/.../QuoteValidator.java` |
| Event-driven design with Kafka transactions and a dead-letter topic | `ingest-service/` |
| CQRS with a Redis read model, idempotent projection, rebuild by replay | `query-service/` |
| API Gateway, Circuit Breaker, bulkhead and time limiter (Spring Cloud Gateway, Resilience4j) | `gateway/` |
| OAuth2 resource servers with Keycloak, scope-based admin access, per-client rate limiting | `*/SecurityConfig.java`, `gateway/.../RateLimitConfig.java`, `keycloak/` |
| Avro contract, schema registry, compatibility check in the build | `common/src/main/resources/avro/`, `common/src/test/.../QuoteSchemaCompatibilityTest.java` |
| Dead-letter browsing and replay | `ingest-service/.../DeadLetters.java` |
| Chaos testing with Toxiproxy and paused brokers | `*/src/test/.../*ChaosIT.java` |
| Distributed tracing with OpenTelemetry across Kafka | `ingest-service/.../QuoteCommandHandler.java`, `observability/tempo/` |
| React + TypeScript client with live updates and graceful degradation | `dashboard/` |
| Testcontainers and end-to-end tests | `*/src/test`, `e2e-tests/` |
| Observability with Prometheus, Grafana and Tempo | `observability/` |
| Containers, Helm and CI that publishes images to GHCR | `docker/`, `deploy/helm/`, `.github/workflows/ci.yml` |

## Architecture

```mermaid
flowchart LR
    F[feed-simulator<br/>random walk + 2% broken records] -->|quotes.raw| K[(Kafka)]
    K -->|quotes.raw| I[ingest-service<br/>WRITE side<br/>validate in a transaction]
    I -->|quotes.validated| K
    I -->|quotes.dlq| K
    K -->|quotes.validated<br/>read_committed| Q[query-service<br/>READ side<br/>Lua projection]
    Q --> R[(Redis<br/>latest quotes + candles)]
    R -. pub/sub .-> Q
    SR[(schema registry<br/>Apicurio, FULL)] -. Avro schema .- I
    SR -. Avro schema .- Q
    D[dashboard<br/>React/TS] --> G[gateway<br/>Spring Cloud Gateway<br/>Resilience4j<br/>JWT + rate limit]
    G -->|/api/quotes/**| Q
    G -->|/api/quotes/stream SSE| Q
    G -->|/admin/read-model/**| Q
    G -->|/admin/dead-letters/**| I
    G -. breaker open .-> FB[503 fallback<br/>status: degraded]
    KC[Keycloak] -. JWKS .- G
    G -. rate limit buckets .- R
```

Every service exports OpenTelemetry traces to Tempo and metrics to Prometheus.

**Write side.** `ingest-service` reads raw records in batches. Each record is parsed and passed to
`QuoteValidator`, which returns a sealed `ValidationResult` (`Valid` or `Invalid` with a reason)
instead of throwing. Valid quotes go to `quotes.validated`, keyed by symbol. Rejects go to
`quotes.dlq` with the original payload and the reason. The whole batch, including the consumed
offsets, commits in one Kafka transaction. Validated events are Avro records
(`dev.rhp.marketdata.events.QuoteValidated`, prices as `decimal(18,6)`) whose schema is registered in
Apicurio Registry; the registry rejects any change that is not both backward and forward
compatible. `GET /admin/dead-letters` lists rejected records with their reason, and
`POST /admin/dead-letters/{partition}-{offset}/replay` sends one back through validation, as it
was or with a corrected JSON body.

**Read side.** `query-service` applies each event with one Lua script that updates the latest quote,
the one-minute OHLC candle and the last applied offset for the partition, atomically. A redelivered
event is skipped. The service serves `/api/quotes`, `/api/quotes/{symbol}`,
`/api/quotes/{symbol}/candles?minutes=N` and the SSE stream `/api/quotes/stream`. It never talks to
the write side, so reads scale on their own. `POST /admin/read-model/rebuild` clears Redis, rewinds
the consumer group and replays the topic. If Redis goes down, the projection retries the same
record with backoff for as long as the outage lasts instead of skipping it; a record that cannot be
decoded is skipped after two retries.

**Gateway.** All client traffic goes through `gateway`. Server errors and calls slower than 2 seconds
count as failures; at 50% of the last 20 calls (after at least 10) the circuit opens and clients get
`503 {"status":"degraded"}` at once instead of hanging. The SSE route skips the time limiter.
The dashboard keeps its last good data and shows its status.

**Security.** The services are OAuth2 resource servers that check Keycloak-signed JWTs. Reading
quotes is public; `/admin/**` and the actuator endpoints (other than health and Prometheus) need the
`quotes.admin` scope. The gateway rate-limits each caller with a Redis token bucket, keyed by the
token's subject or, for anonymous calls, the client address (default 100 requests per second,
bursts of 200; `RATE_LIMIT_PER_SECOND` and `RATE_LIMIT_BURST`). See [ADR 005](docs/adr-005-security-and-rate-limiting.md).

## Run it

Needs Java 21, Docker and Node 22.

**Everything in containers**
```bash
./gradlew bootJar
docker compose --profile app --profile observability up -d --build
```

| URL | What |
|---|---|
| http://localhost:3000 | Dashboard |
| http://localhost:8080/api/quotes | API through the gateway |
| http://localhost:3001 | Grafana: dashboard "Market Data Pipeline", traces under Explore > Tempo |
| http://localhost:9090 | Prometheus |
| http://localhost:8180 | Keycloak (admin / admin), realm `market-data` |
| http://localhost:8085 | Apicurio schema registry |

Add `OTLP_TRACING_EXPORT=true` in front of `docker compose` to send traces to Tempo.

**Services on your machine, infrastructure in Docker**
```bash
docker compose up -d                       # Kafka (KRaft), Redis, schema registry, Keycloak
./gradlew bootJar
java -jar feed-simulator/build/libs/feed-simulator-0.1.0-SNAPSHOT.jar    # :8083
java -jar ingest-service/build/libs/ingest-service-0.1.0-SNAPSHOT.jar    # :8081
java -jar query-service/build/libs/query-service-0.1.0-SNAPSHOT.jar      # :8082
java -jar gateway/build/libs/gateway-0.1.0-SNAPSHOT.jar                  # :8080
cd dashboard && npm install && npm run dev                               # http://localhost:5173
```

**Try it**
```bash
curl localhost:8080/api/quotes
curl "localhost:8080/api/quotes/AAPL/candles?minutes=10"
curl -N localhost:8080/api/quotes/stream
docker compose stop query-service && curl localhost:8080/api/quotes   # 503 degraded

# Admin calls need a token with the quotes.admin scope (local demo client)
TOKEN=$(curl -s -d grant_type=client_credentials -d client_id=ops-cli -d client_secret=ops-cli-local-secret \
  localhost:8180/realms/market-data/protocol/openid-connect/token | jq -r .access_token)
curl -H "Authorization: Bearer $TOKEN" "localhost:8080/admin/dead-letters?limit=5"
curl -X POST -H "Authorization: Bearer $TOKEN" localhost:8080/admin/dead-letters/0-42/replay
curl -X POST -H "Authorization: Bearer $TOKEN" localhost:8080/admin/read-model/rebuild
curl -H "Authorization: Bearer $TOKEN" localhost:8080/actuator/circuitbreakers
```

The `viewer-cli` client (`viewer-cli-local-secret`) gets a valid token without the admin scope,
so it is refused with 403. These secrets are for local use only.

## Deploy to Kubernetes

CI publishes the five images to GitHub Container Registry as
`ghcr.io/raulhechavarria88/market-data-cqrs-pipeline/<service>`, tagged `latest`, `sha-<commit>`
and, for release tags, the version. The Helm chart in `deploy/helm/market-data` runs the four
services and the dashboard as non-root, read-only containers with liveness and readiness probes,
optional autoscaling, disruption budgets and an ingress. It expects Kafka, Redis, the schema
registry and Keycloak to exist already.

```bash
helm install market-data deploy/helm/market-data \
  --set image.tag=latest \
  --set infrastructure.kafkaBootstrap=my-kafka:9092 \
  --set infrastructure.redisHost=my-redis
```

CI lints the chart and validates the rendered manifests with kubeconform against Kubernetes 1.33.
```

## Tests

```bash
./gradlew build                 # unit, Testcontainers integration and chaos tests, coverage (needs Docker)
./gradlew :e2e-tests:test       # builds the images and tests the composed stack end to end
cd dashboard && npm test        # Vitest
```

| Suite | Covers |
|---|---|
| `QuoteValidatorTest` | every rejection reason, batches with bad records |
| `QuoteEventsTest`, `QuoteSchemaCompatibilityTest` | Avro round trip; every published schema version stays FULL compatible |
| `QuoteGeneratorTest` | the feed only breaks the share of records it is told to |
| `IngestFlowIT` | valid quotes and dead letters on a real broker, read committed, trace continuity |
| `DeadLetterReplayIT` | listing, lookup, replay as-is and corrected, admin scope |
| `IngestChaosIT` | Kafka paused for 10 s mid-stream: every quote lands exactly once |
| `ReadModelIT` | idempotency per partition, out-of-order events, candles, retention, clear |
| `QueryServiceIT` | API, SSE, rebuild by replay giving an identical read model, poison records, admin scope |
| `KafkaErrorHandlingTest` | which failures are retried until the outage ends and which are skipped |
| `ReadSideChaosIT` | Redis cut off for 25 s and slowed by 500 ms: no event lost or applied twice |
| `GatewayTest` | fallback, fail fast while open, timeouts, bulkhead, rate limit, JWT and scopes, SSE |
| `PipelineE2ETest` | the composed images: all symbols, rejects, candles, SSE, schema rules, Keycloak tokens, outage and recovery |

`./gradlew build` also writes an aggregated JaCoCo report to `coverage-report/build/reports/`.

## Project layout

```
common/          domain records, sealed ValidationResult, QuoteValidator, Avro schema and mapping
feed-simulator/  publishes simulated broker quotes to quotes.raw
ingest-service/  write side: validate, publish events and dead letters in a transaction
query-service/   read side: Lua projection into Redis, query API, SSE, rebuild
gateway/         Spring Cloud Gateway routes, Resilience4j breaker, bulkhead, fallback
dashboard/       React + TypeScript (Vite), live table with sparklines, nginx image
e2e-tests/       end-to-end tests against the composed images
coverage-report/ aggregated JaCoCo coverage
keycloak/        realm with the demo clients and the quotes.admin scope
schema-registry/ sets the registry's global compatibility rule
deploy/helm/     Helm chart
observability/   Prometheus scrape config, provisioned Grafana dashboard, Tempo
load/            k6 load test
docs/            ADRs and load test results
```

## Design decisions

1. [CQRS with Kafka as the event log and Redis as the read model](docs/adr-001-cqrs-with-kafka-and-redis.md)
2. [Exactly-once effects from raw feed to read model](docs/adr-002-exactly-once-read-model.md)
3. [Push updates to browsers through Redis pub/sub](docs/adr-003-push-updates-through-redis.md)
4. [Size the gateway bulkhead and keep it out of the breaker's failure rate](docs/adr-004-gateway-bulkhead.md)
5. [Keycloak JWTs, scope-based admin access and per-client rate limits](docs/adr-005-security-and-rate-limiting.md)
6. [Avro event contract under FULL compatibility](docs/adr-006-avro-event-contract.md)
7. [Retry the projection through infrastructure outages, skip bad records](docs/adr-007-retry-policy-for-outages.md)

## Possible next steps

- A cloud deploy of the Helm chart with managed Kafka and Redis.
- Tail-based sampling in an OpenTelemetry Collector instead of tracing every request.

## Tech

Java 21 · Spring Boot 4.2 · Spring Cloud 2026.0 (Gateway, CircuitBreaker) · Resilience4j · Spring Security
OAuth2 · Keycloak 26 · Spring for Apache Kafka · Apache Kafka 4.1 (KRaft) · Avro · Apicurio Registry 3 ·
Redis 8 · OpenTelemetry · React 19 · TypeScript · Vite · Vitest · Testcontainers 2 · Toxiproxy ·
JaCoCo · Prometheus · Grafana · Tempo · k6 · Gradle · Docker · Helm · GitHub Actions

## License

MIT
