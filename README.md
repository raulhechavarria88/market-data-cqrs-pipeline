# Market Data CQRS Pipeline

A runnable version of the pattern I use on a real-time trading platform: ingest a broker feed,
validate it with streams so bad records never stop the pipeline, split writes from reads with
CQRS, and put an API gateway with a circuit breaker in front of the read side.

**Highlights**
- Exactly-once effects from raw feed to read model: Kafka transactions on the write side, an
  offset-idempotent Lua projection on the read side ([ADR 002](docs/adr-002-exactly-once-read-model.md)).
- Read model can be rebuilt at any time by replaying the event log, with an identical result.
- Live dashboard over Server-Sent Events that scales across instances ([ADR 003](docs/adr-003-push-updates-through-redis.md)).
- 500 requests per second through the gateway with 0 failures and p95 16 ms ([results](docs/results.md)),
  after a load test exposed a bulkhead default that tripped the breaker ([ADR 004](docs/adr-004-gateway-bulkhead.md)).
- Tested at every level: unit, Testcontainers integration, and end-to-end against the real images,
  including a query-service outage and recovery.

## What it shows

| Skill | Where to look |
|---|---|
| Java 21: records, sealed interfaces, record patterns in `switch`, virtual threads | `common/`, `ingest-service/.../QuoteCommandHandler.java` |
| Stream-based validation that isolates bad records | `common/.../QuoteValidator.java` |
| Event-driven design with Kafka transactions and a dead-letter topic | `ingest-service/` |
| CQRS with a Redis read model, idempotent projection, rebuild by replay | `query-service/` |
| API Gateway, Circuit Breaker, bulkhead and time limiter (Spring Cloud Gateway, Resilience4j) | `gateway/` |
| React + TypeScript client with live updates and graceful degradation | `dashboard/` |
| Testcontainers and end-to-end tests | `*/src/test`, `e2e-tests/` |
| Observability with Prometheus and Grafana | `observability/` |
| Containers and CI | `docker/`, `docker-compose.yml`, `.github/workflows/ci.yml` |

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
    D[dashboard<br/>React/TS] --> G[gateway<br/>Spring Cloud Gateway<br/>Resilience4j]
    G -->|/api/quotes/**| Q
    G -->|/api/quotes/stream SSE| Q
    G -. breaker open .-> FB[503 fallback<br/>status: degraded]
```

**Write side.** `ingest-service` reads raw records in batches. Each record is parsed and passed to
`QuoteValidator`, which returns a sealed `ValidationResult` (`Valid` or `Invalid` with a reason)
instead of throwing. Valid quotes go to `quotes.validated`, keyed by symbol. Rejects go to
`quotes.dlq` with the original payload and the reason. The whole batch, including the consumed
offsets, commits in one Kafka transaction.

**Read side.** `query-service` applies each event with one Lua script that updates the latest quote,
the one-minute OHLC candle and the last applied offset for the partition, atomically. A redelivered
event is skipped. The service serves `/api/quotes`, `/api/quotes/{symbol}`,
`/api/quotes/{symbol}/candles?minutes=N` and the SSE stream `/api/quotes/stream`. It never talks to
the write side, so reads scale on their own. `POST /admin/read-model/rebuild` clears Redis, rewinds
the consumer group and replays the topic.

**Gateway.** All client traffic goes through `gateway`. Server errors and calls slower than 2 seconds
count as failures; at 50% of the last 20 calls (after at least 10) the circuit opens and clients get
`503 {"status":"degraded"}` at once instead of hanging. The SSE route skips the time limiter.
The dashboard keeps its last good data and shows its status.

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
| http://localhost:3001 | Grafana, dashboard "Market Data Pipeline" (anonymous view) |
| http://localhost:9090 | Prometheus |

**Services on your machine, infrastructure in Docker**
```bash
docker compose up -d                       # Kafka (KRaft) + Redis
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
curl localhost:8081/actuator/metrics/quotes.rejected
curl -X POST localhost:8082/admin/read-model/rebuild
docker compose stop query-service && curl localhost:8080/api/quotes   # 503 degraded
```

## Tests

```bash
./gradlew build                 # unit + Testcontainers integration tests (needs Docker)
./gradlew :e2e-tests:test       # builds the images and tests the composed stack end to end
cd dashboard && npm test        # Vitest
```

| Suite | Covers |
|---|---|
| `QuoteValidatorTest` | every rejection reason, batches with bad records |
| `QuoteGeneratorTest` | the feed only breaks the share of records it is told to |
| `IngestFlowIT` | valid quotes and dead letters on a real broker, read committed |
| `ReadModelIT` | idempotency per partition, out-of-order events, candles, retention, clear |
| `QueryServiceIT` | API, SSE, and rebuild by replay giving an identical read model |
| `GatewayCircuitBreakerTest` | fallback, fail fast while open, timeouts, bulkhead, SSE past the time limit |
| `PipelineE2ETest` | the composed images: all symbols, rejects, candles, SSE, outage and recovery |

## Project layout

```
common/          domain records, sealed ValidationResult, QuoteValidator (no framework code)
feed-simulator/  publishes simulated broker quotes to quotes.raw
ingest-service/  write side: validate, publish events and dead letters in a transaction
query-service/   read side: Lua projection into Redis, query API, SSE, rebuild
gateway/         Spring Cloud Gateway routes, Resilience4j breaker, bulkhead, fallback
dashboard/       React + TypeScript (Vite), live table with sparklines, nginx image
e2e-tests/       end-to-end tests against the composed images
observability/   Prometheus scrape config, provisioned Grafana dashboard
load/            k6 load test
docs/            ADRs and load test results
```

## Design decisions

1. [CQRS with Kafka as the event log and Redis as the read model](docs/adr-001-cqrs-with-kafka-and-redis.md)
2. [Exactly-once effects from raw feed to read model](docs/adr-002-exactly-once-read-model.md)
3. [Push updates to browsers through Redis pub/sub](docs/adr-003-push-updates-through-redis.md)
4. [Size the gateway bulkhead and keep it out of the breaker's failure rate](docs/adr-004-gateway-bulkhead.md)

## Possible next steps

- Avro or Protobuf with a schema registry instead of JSON strings.
- Kubernetes manifests or a Helm chart, and a cloud deploy.
- Authentication on the admin endpoint.

## Tech

Java 21 · Spring Boot 4.2 · Spring Cloud 2026.0 (Gateway, CircuitBreaker) · Resilience4j · Spring for
Apache Kafka · Apache Kafka 4.1 (KRaft) · Redis 8 · React 19 · TypeScript · Vite · Vitest ·
Testcontainers 2 · Prometheus · Grafana · k6 · Gradle · Docker · GitHub Actions

## License

MIT
