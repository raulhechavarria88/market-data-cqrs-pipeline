# ADR 004: Size the gateway bulkhead and keep it out of the breaker's failure rate

**Status:** accepted

## Context
The first load test at 500 requests per second failed half of all requests, although the query
service was healthy. The gateway's fallback logs showed why: Spring Cloud CircuitBreaker wraps
every Resilience4j breaker in a semaphore bulkhead with a default limit of 25 concurrent calls.
Rejections from that bulkhead counted as failures, the breaker opened, and every request went to
the fallback until it closed again.

## Decision
- Set the `quotes` bulkhead to 200 concurrent calls with no wait.
- Add `BulkheadFullException` to the breaker's ignored exceptions. A full bulkhead means the
  gateway is shedding load, not that the query service is failing.
- Log the cause whenever the fallback is served.

## Consequences
- Same test after the change: 30,000 requests, 0 failed, p95 16 ms (see `docs/results.md`).
- `GatewayCircuitBreakerTest.shedsExcessConcurrentCallsWithoutOpeningTheCircuit` fails if the
  ignore rule is removed.
