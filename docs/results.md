# Load test results

First measured on December 16, 2026, and measured again on December 18, 2026, after adding
JWT security, Redis rate limiting, Avro with a schema registry and OpenTelemetry tracing. Both
runs used the whole stack in Docker Compose on one 4-vCPU, 16 GB
Linux VM (`docker compose --profile app --profile observability up`). Numbers come from k6
and from the Prometheus metrics the services expose.

## Setup
- Feed: about 500 raw quotes per second (`FEED_INTERVALMS=2`), 2% deliberately broken.
- Reads: `load/read-load.js`, a constant 500 requests per second for 60 seconds through the
  gateway: 50% all quotes, 30% one symbol, 20% 30-minute candles. Each virtual user sends its
  own `X-Forwarded-For` address, so the per-client rate limit does not throttle the test.
- December 18 run: tracing exported to Tempo with 100% sampling (`OTLP_TRACING_EXPORT=true`).

## Read side (k6)

| Metric | Dec 16 | Dec 18 (security, rate limit, tracing) |
|---|---|---|
| Requests | 30,000 (500/s) | 30,001 (500/s) |
| Failed | 0 | 0 |
| Median latency | 2.2 ms | 2.4 ms |
| p95 latency | 16.1 ms | 7.9 ms |
| p99 latency | 35.2 ms | 14.4 ms |
| Max latency | 79.5 ms | 42.7 ms |

The December 18 numbers are from the third run after startup. The first run, started three
minutes after the containers came up, had the same zero failures but a p95 of 255 ms and a p99
of 515 ms: the JVMs were still interpreting and compiling the new filter chain (JWT decoding,
the rate limiter's Redis call, span creation). Runs two and three settled at a p95 of 8 to 9 ms.
Warm the stack before you compare numbers.

## Write side (Prometheus, same runs)

| Metric | Dec 16 | Dec 18 (Avro, tracing) |
|---|---|---|
| Published | 500 quotes/s | 500 quotes/s |
| Accepted | 490.7/s | 489.7/s |
| Rejected to DLQ | 9.7/s (1.9%) | 10.3/s (2.0%) |
| Projected to Redis | 490.4/s | 490.8/s |
| Read model freshness p95 / p99 | 318 ms / 369 ms | 243 ms / 318 ms |
| Max consumer lag | 0 records | 1 record |
| Duplicates skipped | 0 | 0 |

Freshness is the time from the quote's timestamp to the read model update. Most of it is the
ingest transaction commit and the consumers' fetch wait; there is no lag building up.

## Before the bulkhead fix
The first run of the same test failed 51% of requests while the query service was healthy.
See [ADR 004](adr-004-gateway-bulkhead.md).

## Reproduce
```bash
./gradlew bootJar
FEED_INTERVALMS=2 OTLP_TRACING_EXPORT=true docker compose --profile app --profile observability up -d --build
# run it once to warm up, then measure
docker run --rm -i --network host grafana/k6:1.3.0 run - < load/read-load.js
```
