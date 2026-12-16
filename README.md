# Market Data CQRS Pipeline

A small, runnable version of the pattern I use on a real-time trading platform: ingest a broker
feed, validate it with streams so bad records never stop the pipeline, split writes from reads
with CQRS, and put an API gateway with a circuit breaker in front of the read side.

> **Status:** milestone 1 (walking skeleton) works end to end. See [Roadmap](#roadmap).

## What it shows

| Skill | Where to look |
|---|---|
| Java 21: records, sealed interfaces, pattern matching, virtual threads | `common/`, every `application.yml` (`spring.threads.virtual.enabled`) |
| Stream-based validation that isolates bad records | `common/.../QuoteValidator.java` and its test |
| Event-driven design with Kafka, dead-letter topic | `ingest-service/` |
| CQRS: write side emits events, read side owns a Redis projection | `ingest-service/` vs `query-service/` |
| API Gateway + Circuit Breaker (Spring Cloud Gateway, Resilience4j) | `gateway/` |
| React + TypeScript client that degrades gracefully | `dashboard/` |
| CI with GitHub Actions | `.github/workflows/ci.yml` |

## Architecture

```mermaid
flowchart LR
    F[feed-simulator<br/>random walk + ~2% broken records] -->|quotes.raw| K[(Kafka)]
    K -->|quotes.raw| I[ingest-service<br/>WRITE side<br/>stream validation]
    I -->|quotes.validated| K
    I -->|quotes.dlq| K
    K -->|quotes.validated| Q[query-service<br/>READ side<br/>projection]
    Q --> R[(Redis<br/>read model)]
    D[dashboard<br/>React/TS] --> G[gateway<br/>Spring Cloud Gateway<br/>+ Resilience4j]
    G -->|/api/quotes| Q
    G -. breaker open .-> FB[fallback 503<br/>status: degraded]
```

**Write side.** `ingest-service` reads raw records in batches. `QuoteValidator` maps each one to a
sealed `ValidationResult` (`Valid` or `Invalid`) instead of throwing, then partitions the batch.
Valid quotes go to `quotes.validated`; rejects go to `quotes.dlq` with a reason. Accepted and rejected
counts are Micrometer counters (`/actuator/metrics/quotes.accepted`).

**Read side.** `query-service` projects `quotes.validated` into Redis and serves `/api/quotes`.
It never talks to the write side, so reads scale on their own and the read model can be rebuilt
by replaying the topic.

**Gateway.** All client traffic goes through `gateway`. If the query service fails or is slow
(2s time limit), the circuit opens and clients get a `503 {"status":"degraded"}` right away instead
of hanging. The dashboard keeps showing its last good data and marks itself *degraded*.

## Run it locally

Needs Java 21, Docker, Node 22.

```bash
docker compose up -d                      # Kafka (KRaft) + Redis
./gradlew build

# one terminal each, or run from your IDE
java -jar feed-simulator/build/libs/feed-simulator-0.1.0-SNAPSHOT.jar
java -jar ingest-service/build/libs/ingest-service-0.1.0-SNAPSHOT.jar   # :8081
java -jar query-service/build/libs/query-service-0.1.0-SNAPSHOT.jar     # :8082
java -jar gateway/build/libs/gateway-0.1.0-SNAPSHOT.jar                 # :8080

cd dashboard && npm install && npm run dev                              # http://localhost:5173
```

Try it:

```bash
curl localhost:8080/api/quotes             # latest quote per symbol, through the gateway
curl localhost:8080/api/quotes/AAPL
curl localhost:8081/actuator/metrics/quotes.rejected
# stop query-service, then call /api/quotes again: you get the 503 fallback
curl localhost:8080/actuator/circuitbreakers
```

## Project layout

```
common/          domain records, sealed ValidationResult, QuoteValidator (no framework code)
feed-simulator/  publishes simulated broker quotes to quotes.raw
ingest-service/  write side: validate, publish events, dead-letter rejects
query-service/   read side: Redis projection + query API
gateway/         Spring Cloud Gateway routes, Resilience4j breaker, fallback
dashboard/       React + TypeScript (Vite), polls through the gateway
docs/            design notes and decisions (ADRs)
```

## Roadmap

1. **Walking skeleton** ✅ feed → validate → Kafka → Redis → gateway → dashboard; unit tests for the validator; CI.
2. **Tests that prove the claims.** Testcontainers integration tests (Kafka + Redis): bad records land in the DLQ and never block good ones; breaker opens and closes; replaying the topic rebuilds the read model.
3. **Richer read model.** Per-minute OHLC candles in Redis sorted sets, `/api/quotes/{symbol}/candles`, a sparkline per row in the dashboard.
4. **Push instead of poll.** Server-Sent Events from query-service through the gateway.
5. **Observability.** Prometheus + Grafana in compose: throughput, reject rate, consumer lag, breaker state.
6. **Load and resilience.** A short k6 or Gatling run with numbers in this README; virtual threads vs platform threads comparison.
7. **Deploy.** Dockerfiles for each service, then optionally the AWS/Terraform project as the deploy target.

## Design decisions

- **No database on the write side.** The validated Kafka topic is the event log. Simpler to run, and it makes the CQRS split obvious. A Postgres event store is a possible later step.
- **Validation returns values, not exceptions.** A sealed `ValidationResult` forces callers to handle both outcomes and keeps one bad record from failing a batch.
- **JSON over Kafka as strings.** Easy to inspect with `kafka-console-consumer`. Avro or Protobuf with a schema registry is noted as future work.

## Tech

Java 21 · Spring Boot 4.2 · Spring Cloud 2026.0 (Gateway, CircuitBreaker) · Resilience4j · Spring for Apache Kafka · Apache Kafka 4.1 (KRaft) · Redis 8 · React 19 · TypeScript · Vite · Gradle · GitHub Actions

## License

MIT
