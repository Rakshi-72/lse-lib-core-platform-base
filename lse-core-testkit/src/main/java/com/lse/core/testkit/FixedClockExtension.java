package com.lse.core.testkit;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Objects;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * Deterministic UTC clock JUnit 5 extension replacing {@code Thread.sleep} in tests (ADR-006).
 *
 * <p>Tests can inject {@link Clock} or call {@link #advance(Duration)} to step time cleanly.
 */
public final class FixedClockExtension implements ParameterResolver {

  private Instant current;

  public FixedClockExtension() {
    this(Instant.parse("2026-12-31T10:00:00Z"));
  }

  public FixedClockExtension(Instant initialInstant) {
    this.current = Objects.requireNonNull(initialInstant, "initialInstant must not be null");
  }

  public Clock clock() {
    return new Clock() {
      @Override
      public ZoneOffset getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(java.time.ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return current;
      }
    };
  }

  public Instant now() {
    return current;
  }

  public Instant advance(Duration delta) {
    current = current.plus(Objects.requireNonNull(delta, "delta must not be null"));
    return current;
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
