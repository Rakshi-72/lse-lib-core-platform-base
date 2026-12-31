package com.lse.core.kernel;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Objects;

/** Factory helpers enforcing UTC clocks and deterministic test clocks. */
public final class LseClock {

  private LseClock() {}

  public static Clock utc() {
    return Clock.systemUTC();
  }

  public static Clock fixed(Instant instant) {
    return Clock.fixed(Objects.requireNonNull(instant, "instant must not be null"), ZoneOffset.UTC);
  }
}
