package com.lse.core.quarkus;

import com.lse.core.kernel.IdempotencyDecision;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/** Core evaluation logic deciding proceed, replay, or 409 payload-mismatch conflict. */
public final class IdempotencyEvaluator {

  private final IdempotencyStore store;
  private final Clock clock;
  private final Duration ttl;

  public IdempotencyEvaluator(IdempotencyStore store, Clock clock, Duration ttl) {
    this.store = Objects.requireNonNull(store, "store must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.ttl = Objects.requireNonNull(ttl, "ttl must not be null");
    if (ttl.compareTo(IdempotencyStore.DEFAULT_TTL) < 0) {
      throw new IllegalArgumentException("Idempotency TTL must be >= 24h (ADR-006), got " + ttl);
    }
  }

  public IdempotencyDecision evaluate(IdempotencyKeyScope scope, String payloadHash) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    Optional<IdempotencyRecord> existing = store.find(scope);
    if (existing.isEmpty()) {
      return new IdempotencyDecision.Proceed();
    }
    IdempotencyRecord rec = existing.get();
    if (!rec.payloadHash().equals(payloadHash)) {
      return new IdempotencyDecision.Conflict(
          "Idempotency-Key was already used with a different request payload");
    }
    return new IdempotencyDecision.Replay(
        rec.responseStatus(), rec.responseBody(), rec.contentType());
  }

  public void recordResponse(
      IdempotencyKeyScope scope, String payloadHash, int status, String body, String contentType) {
    store.save(
        scope,
        new IdempotencyRecord(payloadHash, status, body, contentType, clock.instant().plus(ttl)));
  }
}
