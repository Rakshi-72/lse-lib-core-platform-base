package com.lse.core.quarkus;

import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/**
 * Persistence SPI for HTTP command idempotency (ADR-006).
 *
 * <p>Services plug in a PostgreSQL-backed implementation in production (for example, {@code INSERT
 * ... ON CONFLICT DO NOTHING} with an {@code IN_PROGRESS} status column); {@link
 * InMemoryIdempotencyStore} supports unit tests and local dev.
 */
public interface IdempotencyStore {

  Duration DEFAULT_TTL = Duration.ofHours(24);

  /** Outcome of atomically attempting to reserve an idempotency scope before handler execution. */
  sealed interface ClaimResult
      permits ClaimResult.Claimed, ClaimResult.InProgress, ClaimResult.Existing {
    record Claimed() implements ClaimResult {}

    record InProgress(String payloadHash) implements ClaimResult {}

    record Existing(IdempotencyRecord record) implements ClaimResult {}
  }

  /**
   * Atomically checks for a non-expired entry and reserves {@code scope} as in-progress if absent.
   * Callers receiving {@link ClaimResult.Claimed} must finish with {@link #save} or {@link
   * #release}.
   */
  ClaimResult claim(IdempotencyKeyScope scope, String payloadHash, Instant expiresAt);

  Optional<IdempotencyRecord> find(IdempotencyKeyScope scope);

  /** Stores the completed response outcome, replacing any active claim for {@code scope}. */
  void save(IdempotencyKeyScope scope, IdempotencyRecord record);

  /**
   * Releases an in-progress claim matching {@code payloadHash} after a failed attempt so retries
   * can proceed. Implementations must never delete a completed record.
   */
  void release(IdempotencyKeyScope scope, String payloadHash);
}
