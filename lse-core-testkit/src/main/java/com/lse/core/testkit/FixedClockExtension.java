package com.lse.core.testkit;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * Deterministic thread-safe clock JUnit 5 extension replacing {@code Thread.sleep} in tests
 * (ADR-006).
 *
 * <p>Tests can inject {@link Clock} or call {@link #advance(Duration)} atomically from any thread;
 * derived {@link Clock#withZone(ZoneId)} views observe subsequent advances.
 */
public final class FixedClockExtension implements ParameterResolver {

  private final AtomicReference<Instant> current;

  public FixedClockExtension() {
    this(Instant.parse("2026-12-31T10:00:00Z"));
  }

  public FixedClockExtension(Instant initialInstant) {
    this.current =
        new AtomicReference<>(
            Objects.requireNonNull(initialInstant, "initialInstant must not be null"));
  }

  public Clock clock() {
    return clockForZone(ZoneOffset.UTC);
  }

  private Clock clockForZone(ZoneId zone) {
    Objects.requireNonNull(zone, "zone must not be null");
    return new Clock() {
      @Override
      public ZoneId getZone() {
        return zone;
      }

      @Override
      public Clock withZone(ZoneId targetZone) {
        Objects.requireNonNull(targetZone, "zone must not be null");
        return zone.equals(targetZone) ? this : clockForZone(targetZone);
      }

      @Override
      public Instant instant() {
        return current.get();
      }
    };
  }

  public Instant now() {
    return current.get();
  }

  public Instant advance(Duration delta) {
    Objects.requireNonNull(delta, "delta must not be null");
    return current.updateAndGet(instant -> instant.plus(delta));
  }

  @Override
  public boolean supportsParameter(
      ParameterContext parameterContext, ExtensionContext extensionContext) {
    return parameterContext.getParameter().getType().equals(Clock.class);
  }

  @Override
  public Object resolveParameter(
      ParameterContext parameterContext, ExtensionContext extensionContext) {
    return clock();
  }
}
