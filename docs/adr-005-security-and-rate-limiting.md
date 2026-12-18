# ADR 005: Keycloak JWTs, scope-based admin access and per-client rate limits

**Status:** accepted

## Context
The read API is public market data, but the rebuild and dead-letter endpoints change state, and
the actuator exposes configuration and breaker internals. Without limits, one noisy client can
use up the read side's capacity for everyone.

## Decision
- Every service is an OAuth2 resource server that checks JWTs against Keycloak's JWKS endpoint.
  Checking in each service, not only at the gateway, means a call that bypasses the gateway is
  still refused.
- Reading quotes stays anonymous. `/admin/**` and actuator endpoints other than health and
  Prometheus need the `quotes.admin` scope. Anything not listed is denied.
- Machine clients use the client credentials grant. The realm ships two demo clients, one with
  the admin scope and one without, so the 403 path is tested too.
- The gateway applies Redis-backed token buckets keyed by the JWT subject, or by the client
  address for anonymous calls. The address comes from `X-Forwarded-For` trusting one proxy hop,
  the dashboard's nginx, so a client cannot pick its own bucket by sending the header.
- Services do not check the token's issuer, only its signature, because the issuer URL differs
  between the browser's view of Keycloak and the containers' view. In a real deployment, set
  `issuer-uri` once Keycloak has a single public hostname.

## Consequences
- Each gateway request costs one Redis round trip for the rate limiter. Under 500 requests per
  second the warm p95 stayed under 10 ms (`docs/results.md`).
- Load tests must spread requests over many client addresses, which `load/read-load.js` does.
- `GatewayTest`, `QueryServiceIT`, `DeadLetterReplayIT` and the end-to-end tests cover 401, 403
  and 429 responses.
