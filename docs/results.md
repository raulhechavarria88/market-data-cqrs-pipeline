# Load test results

Measured on December 16, 2026, with the whole stack in Docker Compose on one 4-vCPU, 16 GB
Linux VM (`docker compose --profile app --profile observability up`). Numbers come from k6
and from the Prometheus metrics the services expose.

## Setup
- Feed: about 500 raw quotes per second (`FEED_INTERVALMS=2`), 2% deliberately broken.
- Reads: `load/read-load.js`, a constant 500 requests per second for 60 seconds through the
  gateway: 50% all quotes, 30% one symbol, 20% 30-minute candles.

## Read side (k6)

| Metric | Value |
|---|---|
| Requests | 30,000 (500/s) |
| Failed | 0 |
| Median latency | 2.2 ms |
| p95 latency | 16.1 ms |
| p99 latency | 35.2 ms |
| Max latency | 79.5 ms |

## Write side (Prometheus, same run)

| Metric | Value |
|---|---|
| Published | 500 quotes/s |
| Accepted | 490.7/s |
| Rejected to DLQ | 9.7/s (1.9%) |
| Projected to Redis | 490.4/s |
| Read model freshness p95 / p99 | 318 ms / 369 ms |
| Max consumer lag | 0 records |
| Duplicates skipped | 0 |

Freshness is the time from the quote's timestamp to the read model update. Most of it is the
ingest transaction commit and the consumers' fetch wait; there is no lag building up.

## Before the bulkhead fix
The first run of the same test failed 51% of requests while the query service was healthy.
See [ADR 004](adr-004-gateway-bulkhead.md).

## Reproduce
```bash
./gradlew bootJar
FEED_INTERVALMS=2 docker compose --profile app --profile observability up -d --build
docker run --rm -i --network host grafana/k6 run - < load/read-load.js
```
