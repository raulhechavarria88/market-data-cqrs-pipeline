# ADR 001: CQRS with Kafka as the event log and Redis as the read model

**Status:** accepted

## Context
Quotes arrive fast and some are malformed. Clients mostly read the latest quote per symbol.
Reads and writes have very different load and failure profiles.

## Decision
- The write side validates and publishes events to `quotes.validated`. It keeps no database.
- The read side owns a Redis projection and serves all queries.
- Rejected records go to `quotes.dlq` with a reason, never back into the main flow.

## Consequences
- Reads scale and fail independently of ingestion; the gateway breaker protects clients from read-side outages.
- The read model is eventually consistent (milliseconds behind under normal load).
- The read model can be rebuilt by resetting the projection consumer group and replaying the topic.
