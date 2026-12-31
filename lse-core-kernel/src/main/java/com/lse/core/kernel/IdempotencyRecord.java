package com.lse.core.kernel;

import java.time.Instant;
import java.util.Objects;

/** Stored outcome for a processed idempotent command. */
public record IdempotencyRecord(
    String payloadHash,
    int responseStatus,
    String responseBody,
    String contentType,
    Instant expiresAt) {

  public IdempotencyRecord {
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    Objects.requireNonNull(responseBody, "responseBody must not be null");
    Objects.requireNonNull(contentType, "contentType must not be null");
    Objects.requireNonNull(expiresAt, "expiresAt must not be null");
    if (payloadHash.isBlank()) {
      throw new IllegalArgumentException("payloadHash must not be blank");
    }
  }

  public boolean isExpired(Instant now) {
    Objects.requireNonNull(now, "now must not be null");
    return !now.isBefore(expiresAt);
  }
}
