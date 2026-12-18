# ADR 006: Avro event contract under FULL compatibility

**Status:** accepted

## Context
`quotes.validated` is the contract between the write and read sides and anything else that
subscribes later. As JSON strings it had no schema: a renamed field would only show up as a
broken read model in production.

## Decision
- `quotes.validated` carries Avro records defined in `common/src/main/resources/avro/quote-validated.avsc`.
  Prices are `decimal(18,6)` so no binary floating point enters the event; the timestamp is
  `timestamp-nanos`.
- The producer registers the schema in Apicurio Registry, and the consumer looks it up by the id
  in the record. The registry's global rule is FULL: a new version must be readable by old
  consumers and must read old events.
- The same rule runs in the build. Every released schema is kept in
  `common/src/test/resources/avro/history/`, and `QuoteSchemaCompatibilityTest` fails if the
  current schema is not FULL compatible with each of them, or if a change was made without adding
  it to the history.
- Raw feed records and dead letters stay JSON: they hold what the broker sent, including records
  that do not parse.
- Consumers use generic records, not generated classes, so the domain model stays plain Java.

## Consequences
- A breaking change fails `./gradlew build` before it reaches the registry. Adding a required field
  without a default, for example, fails three assertions.
- Records that are not valid Avro are skipped by the query service's error handler instead of
  blocking the partition.
- The registry is one more service to run. Apicurio was chosen because its images and Maven
  artifacts are on Docker Hub and Maven Central.
