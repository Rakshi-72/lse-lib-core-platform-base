package com.lse.core.quarkus;

import com.lse.core.kernel.IdempotencyDecision;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import com.lse.core.kernel.LseClock;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Core evaluation logic that atomically claims an idempotency scope before returning {@link
 * IdempotencyDecision.Proceed}. Consuming services provide an {@link IdempotencyStore} CDI bean.
 */
@ApplicationScoped
public class IdempotencyEvaluator {

  private final IdempotencyStore store;
  private final Clock clock;
  private final Duration ttl;

  @Inject
  public IdempotencyEvaluator(IdempotencyStore store) {
    this(store, LseClock.utc(), IdempotencyStore.DEFAULT_TTL);
  }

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
    return switch (store.claim(scope, payloadHash, clock.instant().plus(ttl))) {
      case IdempotencyStore.ClaimResult.Claimed _ -> new IdempotencyDecision.Proceed();
      case IdempotencyStore.ClaimResult.InProgress ip ->
          !ip.payloadHash().equals(payloadHash)
              ? new IdempotencyDecision.Conflict(
                  "Idempotency-Key was already used with a different request payload")
              : new IdempotencyDecision.InProgress(
                  "A request with this Idempotency-Key is currently in progress");
      case IdempotencyStore.ClaimResult.Existing ex -> {
        IdempotencyRecord rec = ex.record();
        yield !rec.payloadHash().equals(payloadHash)
            ? new IdempotencyDecision.Conflict(
                "Idempotency-Key was already used with a different request payload")
            : new IdempotencyDecision.Replay(
                rec.responseStatus(), rec.responseBody(), rec.contentType(), rec.responseHeaders());
      }
    };
  }

  public void recordResponse(
      IdempotencyKeyScope scope,
      String payloadHash,
      int status,
      byte[] body,
      String contentType,
      Map<String, List<String>> headers) {
    store.save(
        scope,
        new IdempotencyRecord(
            payloadHash, status, body, contentType, headers, clock.instant().plus(ttl)));
  }

  public void release(IdempotencyKeyScope scope, String payloadHash) {
    store.release(scope, payloadHash);
  }
}
