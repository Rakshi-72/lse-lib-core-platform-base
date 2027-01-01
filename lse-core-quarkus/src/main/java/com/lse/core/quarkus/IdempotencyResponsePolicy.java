package com.lse.core.quarkus;

import java.util.Set;

/**
 * Defines whether an HTTP response status produced during an idempotent request should be cached
 * for 24h replay or released so the caller can safely retry (LSE-66, ADR-006).
 *
 * <ul>
 *   <li>{@link #RELEASE}: {@code 1xx} (provisional), {@code 5xx} (server/downstream errors), and
 *       transient, auth, or lock-contention {@code 4xx} responses ({@code 401}, {@code 403}, {@code
 *       408}, {@code 409}, {@code 423}, {@code 425}, {@code 429}), plus any out-of-range status.
 *   <li>{@link #CACHE}: {@code 2xx} success responses, {@code 3xx} redirects, and deterministic
 *       client/validation errors (for example {@code 400}, {@code 404}, {@code 405}, {@code 422}).
 * </ul>
 */
public enum IdempotencyResponsePolicy {
  CACHE,
  RELEASE;

  private static final Set<Integer> RELEASED_CLIENT_ERRORS =
      Set.of(401, 403, 408, 409, 423, 425, 429);

  public static IdempotencyResponsePolicy forStatus(int status) {
    if (status < 200 || status >= 500 || RELEASED_CLIENT_ERRORS.contains(status)) {
      return RELEASE;
    }
    return CACHE;
  }

  public boolean shouldCache() {
    return this == CACHE;
  }
}
