# LetsScheduleEventz (`lse`) — Core Platform Base (`lse-lib-core-platform-base`)

Shared technical starter and testkit for `core` microservices (`LSE-20`, `ADR-003`, `ADR-006`). Contains **technical primitives only** — zero domain entities, zero business DTOs, zero cross-service table assumptions.

## Modules (`0.1.0`)

| Artifact | Purpose |
|---|---|
| `com.lse:lse-core-kernel` | Pure Java 25 (zero Quarkus/JPA): `Money`, `ActorContext`, RFC 9457 `ProblemDetail` + `ErrorCode`, `IdempotencyKeyScope` / `PayloadHasher`, `LseClock`. |
| `com.lse:lse-core-quarkus` | Quarkus runtime starter: `@NonIdempotent`, `IdempotencyStore` SPI + `InMemoryIdempotencyStore`, `IdempotencyKeyFilter`, `ProblemDetailExceptionMapper`, `CorrelationIdFilter` (W3C `traceparent` + `X-Correlation-Id`), `ActorContextResolver`. |
| `com.lse:lse-core-messaging` | Outbox/Inbox Flyway template (`V0001__platform_outbox_inbox.sql`), `CloudEventEnvelope` (CloudEvents 1.0 + `organizationid`), `OutboxRepository`, `OutboxRelay` (`FOR UPDATE SKIP LOCKED`, backoff `1s/5s/30s/2m/10m`, max 8 → DLQ + `lse_outbox_dlq_total`, retention prune 7d/30d), `KafkaEventPublisher`, `InboxRepository`. |
| `com.lse:lse-core-testkit` | `FixedClockExtension` (JUnit 5), `LseArchRules` (ArchUnit `domain/` purity & `system` BFF ban rules), `CrossTenantTestHelper`, `LseContainers` (Testcontainers PG/Kafka). |

## Verification

```bash
./mvnw -B verify
```

> Requires Java 25 and Docker (for Testcontainers PostgreSQL & Kafka integration tests).
