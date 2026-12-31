# LetsScheduleEventz (`lse`) — Core Platform Base (`lse-lib-core-platform-base`)

Shared technical starter and testkit for `core` microservices (`LSE-20`, `ADR-003`, `ADR-006`). Contains **technical primitives only** — zero domain entities, zero business DTOs, zero cross-service table assumptions.

## Modules (`0.1.0`)

| Artifact | Purpose |
|---|---|
| `com.lse:lse-core-kernel` | Pure Java 25 (zero Quarkus/JPA): `Money`, `ActorContext`, RFC 9457 `ProblemDetail` + `ErrorCode`, `IdempotencyKeyScope` / `PayloadHasher`, `LseClock`. |
| `com.lse:lse-core-quarkus` | Quarkus runtime starter: `@NonIdempotent`, `IdempotencyStore` SPI + `InMemoryIdempotencyStore`, CDI-injectable `IdempotencyEvaluator` (atomic claim/replay/release; consuming services supply an `IdempotencyStore` bean), `IdempotencyKeyFilter`, `ProblemDetailExceptionMapper`, `CorrelationIdFilter` (W3C `traceparent` + `X-Correlation-Id`), `ActorContextHeaders`. |
| `com.lse:lse-core-messaging` | Outbox/Inbox Flyway template (`V0001__platform_outbox_inbox.sql`), `CloudEventEnvelope` (CloudEvents 1.0 + `organizationid`), `OutboxRepository`, `OutboxRelay` (`FOR UPDATE SKIP LOCKED`, backoff `1s/5s/30s/2m/10m`, max 8 → DLQ + `lse_outbox_dlq_total`, retention prune 7d/30d), `KafkaEventPublisher` (CloudEvents 1.0 Kafka binary mode with bounded producer timeouts), `InboxRepository`. |
| `com.lse:lse-core-testkit` | `FixedClockExtension` (thread-safe JUnit 5 clock with `withZone`), `LseArchRules` (ArchUnit `domain/` purity & `system` BFF ban rules incl. reactive SQL), `CrossTenantTestHelper`, `LseContainers` (Testcontainers PG/Kafka). |

## Verification

### Prerequisites
- **Java 25** and **Docker** (for Testcontainers PostgreSQL & Kafka integration tests).
- **Maven GitHub Packages auth:** configure a `<server>` with `<id>github</id>` in `~/.m2/settings.xml` (outside the repository) using a GitHub token with `read:packages` scope so Maven can resolve `com.lse:lse-service-parent:0.1.3` from `Rakshi-72/lse-plat-core`.

```bash
./mvnw -B verify
```
