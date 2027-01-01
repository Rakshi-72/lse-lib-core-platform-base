# LetsScheduleEventz (`lse`) — Core Platform Base (`lse-lib-core-platform-base`)

Shared technical starter and testkit for `core` microservices (`LSE-20`, `ADR-003`, `ADR-006`). Contains **technical primitives only** — zero domain entities, zero business DTOs, zero cross-service table assumptions.

## Modules (`0.1.0`)

| Artifact | Purpose |
|---|---|
| `com.lse:lse-core-kernel` | Pure Java 25 (zero Quarkus/JPA): `Money`, `ActorContext`, RFC 9457 `ProblemDetail` + `ErrorCode`, `IdempotencyKeyScope` / `PayloadHasher`, `LseClock`. |
| `com.lse:lse-core-quarkus` | Quarkus runtime starter: `@NonIdempotent`, `IdempotencyStore` SPI + `InMemoryIdempotencyStore` (tests/local) + `JdbcIdempotencyStore` (PostgreSQL, Flyway template `V0002__platform_idempotency.sql`, stale-claim takeover), CDI-injectable `IdempotencyEvaluator` (atomic claim/replay/release; consuming services supply an `IdempotencyStore` bean), `IdempotencyKeyFilter` + verified-principal `ActorContextResolver` / tenant-membership and trusted-actor SPIs, `ProblemDetailExceptionMapper`, `CorrelationIdFilter` (W3C `traceparent` + `X-Correlation-Id`), `ActorContextHeaders`. |
| `com.lse:lse-core-messaging` | Outbox/Inbox Flyway template (`V0001__platform_outbox_inbox.sql`), `CloudEventEnvelope` (CloudEvents 1.0 + `organizationid`), `OutboxRepository`, `OutboxRelay` (`FOR UPDATE SKIP LOCKED`, backoff `1s/5s/30s/2m/10m`, max 8 → DLQ + `lse_outbox_dlq_total`, retention prune 7d/30d), `KafkaEventPublisher` (CloudEvents 1.0 Kafka binary mode with bounded producer timeouts), `InboxRepository`. |
| `com.lse:lse-core-testkit` | `FixedClockExtension` (thread-safe JUnit 5 clock with `withZone`), `LseArchRules` (ArchUnit `domain/` purity & `system` BFF ban rules incl. reactive SQL), `CrossTenantTestHelper`, `LseContainers` (Testcontainers PG/Kafka). |

## Actor identity (ADR-003 / LSE-76)

Consuming services must configure Quarkus OIDC against the Keycloak realm, set `quarkus.oidc.token.principal-claim=sub`, and validate token signature, issuer, audience, and time claims before the JAX-RS security context is populated. User identity is the UUID-valued JWT `sub`; without `principal-claim=sub`, Quarkus OIDC defaults to `upn` / `preferred_username` and requests will fail closed with `401 ACTOR_CONTEXT_INVALID`. The library does not trust identity claims or actor headers supplied by the request.

- `ActorContextResolver` reads the authenticated principal from `SecurityContext` (OIDC code-flow or bearer-token flow).
- `X-Tenant-Id` is only a tenant-selection hint. A service-provided `TenantMembershipResolver` must verify an active membership for `(principalId, organizationId)` against `tenant-service` (the `GET /v1/principals/me/memberships` contract from LSE-24) or an event-invalidated cache. The resulting active roles form the `TenantActor`.
- A service may provide `TrustedActorContextResolver` for service-account calls and JIT `PlatformSupportActor` identities. It must first authenticate/authorize the service principal from the verified token, then validate any propagated `X-LSE-*` actor context. Those headers alone never establish trust.
- Unauthenticated mutating requests fail closed. They do not receive a shared `anonymous` idempotency scope.
- `ActorContextHeaders` remains a serialization format for already-authenticated trusted internal propagation; it is not an edge authentication mechanism.

## Verification

### Prerequisites
- **Java 25** and **Docker** (for Testcontainers PostgreSQL & Kafka integration tests).
- **Maven GitHub Packages auth:** configure a `<server>` with `<id>github</id>` in `~/.m2/settings.xml` (outside the repository) using a GitHub token with `read:packages` scope so Maven can resolve the platform parent from `Rakshi-72/lse-plat-core`.

```bash
./mvnw -B verify
```
