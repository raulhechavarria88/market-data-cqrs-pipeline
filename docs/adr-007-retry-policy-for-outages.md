# ADR 007: Retry the projection through infrastructure outages, skip bad records

**Status:** accepted

## Context
The first Toxiproxy chaos test cut the query service off from Redis for 25 seconds. When Redis came
back, events from the outage were missing from the read model. Spring Kafka's default error handler
retried each failing record nine times and then skipped it. Lettuce reports a lost connection as a
`RedisSystemException` wrapping a `SocketException`, which the default handler treats like any
other error.

## Decision
- Classify failures by walking the cause chain. A Redis connection or timeout failure, or any
  `IOException`, means the infrastructure is down: retry the same record with exponential backoff
  from 500 ms up to 10 s, with no limit, so the partition waits until Redis is back.
- Anything else, such as a record that cannot be decoded, is the record's fault: retry twice one
  second apart, then skip it so the partition keeps moving.
- Lower the Redis client timeouts to 2 s so an outage is detected quickly.

## Consequences
- During an outage the consumer lag grows and the read model stays stale, which the dashboard and
  freshness metric show. Nothing is lost, and the offset-idempotent Lua script (ADR 002) makes
  sure the catch-up applies each event exactly once.
- `ReadSideChaosIT` checks both an outage and 500 ms of added latency; `KafkaErrorHandlingTest`
  checks the classification.
- `IngestChaosIT` pauses the Kafka broker for 10 seconds on the write side: the transactional
  producer and consumer recover on their own and every quote lands exactly once.
