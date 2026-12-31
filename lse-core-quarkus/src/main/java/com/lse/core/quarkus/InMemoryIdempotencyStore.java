package com.lse.core.quarkus;

import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe in-memory {@link IdempotencyStore} with atomic claim reservation and clock-based TTL
 * expiry.
 */
public final class InMemoryIdempotencyStore implements IdempotencyStore {

  private record Entry(
      boolean inProgress, String payloadHash, IdempotencyRecord record, Instant expiresAt) {
    boolean isExpired(Instant now) {
      return !now.isBefore(expiresAt);
    }
  }

  private final Clock clock;
  private final ConcurrentMap<IdempotencyKeyScope, Entry> entries = new ConcurrentHashMap<>();

  public InMemoryIdempotencyStore(Clock clock) {
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  @Override
  public ClaimResult claim(IdempotencyKeyScope scope, String payloadHash, Instant expiresAt) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    Objects.requireNonNull(expiresAt, "expiresAt must not be null");
    Instant now = clock.instant();
    AtomicReference<ClaimResult> outcome = new AtomicReference<>();
    entries.compute(
        scope,
        (k, existing) -> {
          if (existing == null || existing.isExpired(now)) {
            outcome.set(new ClaimResult.Claimed());
            return new Entry(true, payloadHash, null, expiresAt);
          }
          if (existing.inProgress()) {
            outcome.set(new ClaimResult.InProgress(existing.payloadHash()));
            return existing;
          }
          outcome.set(new ClaimResult.Existing(existing.record()));
          return existing;
        });
    return outcome.get();
  }

  @Override
  public Optional<IdempotencyRecord> find(IdempotencyKeyScope scope) {
    Objects.requireNonNull(scope, "scope must not be null");
    Entry existing = entries.get(scope);
    if (existing == null) {
      return Optional.empty();
    }
    if (existing.isExpired(clock.instant())) {
      entries.remove(scope, existing);
      return Optional.empty();
    }
    return existing.inProgress() ? Optional.empty() : Optional.of(existing.record());
  }

  @Override
  public void save(IdempotencyKeyScope scope, IdempotencyRecord record) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(record, "record must not be null");
    entries.put(scope, new Entry(false, record.payloadHash(), record, record.expiresAt()));
  }

  @Override
  public void release(IdempotencyKeyScope scope, String payloadHash) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    entries.computeIfPresent(
        scope,
        (k, existing) ->
            existing.inProgress() && existing.payloadHash().equals(payloadHash) ? null : existing);
  }
}
