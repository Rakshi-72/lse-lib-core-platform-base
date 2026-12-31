package com.lse.core.quarkus;

import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.time.Duration;
import java.util.Optional;

/**
 * Persistence SPI for HTTP command idempotency (ADR-006).
 *
 * <p>Services plug in a PostgreSQL-backed implementation in production; {@link
 * InMemoryIdempotencyStore} supports unit tests and local dev.
 */
public interface IdempotencyStore {

  Duration DEFAULT_TTL = Duration.ofHours(24);

  Optional<IdempotencyRecord> find(IdempotencyKeyScope scope);

  void save(IdempotencyKeyScope scope, IdempotencyRecord record);
}
