# ADR 002: Exactly-once effects from raw feed to read model

**Status:** accepted

## Context
Kafka delivers at least once. Without care, a crash or rebalance can publish part of a batch
twice on the write side, or apply the same event twice on the read side. Duplicates matter here:
candle volumes are sums, so a replayed event would inflate them.

## Decision
- **Write side:** `ingest-service` runs its batch listener in a Kafka transaction
  (`transaction-id-prefix`). Validated events, dead letters and the consumed offsets commit
  together, or not at all. Downstream consumers read with `isolation.level=read_committed`.
- **Read side:** every event is applied by one Lua script that also records the last applied
  offset per partition. An event at or below that offset is skipped, so redelivery is harmless.
  Latest quote, candle and offset change in one atomic step.
- **Event time wins for "latest":** an event older than the stored quote updates candles
  (high, low, volume) but does not replace the latest quote or the candle close.

## Consequences
- No duplicates in the read model, verified by `ReadModelIT` and by the rebuild test, which replays
  the topic and gets an identical result.
- Offsets are tracked per partition, so the partition count of `quotes.validated` must not change
  without a rebuild.
- All keys share the `{quotes}` hash tag so the script also works on Redis Cluster.
