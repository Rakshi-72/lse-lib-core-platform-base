package com.lse.core.quarkus;

import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/** Thread-safe in-memory {@link IdempotencyStore} honoring clock-based TTL expiry. */
public final class InMemoryIdempotencyStore implements IdempotencyStore {

  private final Clock clock;
  private final ConcurrentMap<IdempotencyKeyScope, IdempotencyRecord> entries =
      new ConcurrentHashMap<>();

  public InMemoryIdempotencyStore(Clock clock) {
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  @Override
  public Optional<IdempotencyRecord> find(IdempotencyKeyScope scope) {
    Objects.requireNonNull(scope, "scope must not be null");
    IdempotencyRecord existing = entries.get(scope);
    if (existing == null) {
      return Optional.empty();
    }
    if (existing.isExpired(clock.instant())) {
      entries.remove(scope, existing);
      return Optional.empty();
    }
    return Optional.of(existing);
  }

  @Override
  public void save(IdempotencyKeyScope scope, IdempotencyRecord record) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(record, "record must not be null");
    entries.put(scope, record);
  }
}
