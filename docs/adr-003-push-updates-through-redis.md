# ADR 003: Push updates to browsers through Redis pub/sub

**Status:** accepted

## Context
The dashboard should update as quotes arrive instead of polling. With several `query-service`
instances in one consumer group, each instance consumes only some partitions, so an instance's
own Kafka listener cannot feed its SSE clients every symbol.

## Decision
The projection script publishes each quote that moves the latest price to the Redis channel
`quotes:updates`. Every instance subscribes and fans updates out to its own SSE clients.
The gateway routes `/api/quotes/stream` without the circuit breaker's 2 second time limiter.
The dashboard loads a snapshot whenever its stream (re)connects, so nothing is lost while
disconnected.

## Consequences
- Any instance can serve any SSE client; instances scale independently of partitions.
- Redis pub/sub is fire and forget; the snapshot on reconnect covers gaps.
