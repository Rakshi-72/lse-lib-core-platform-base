package com.lse.core.kernel;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Stored outcome for a completed idempotent command (lossless bytes and replayable headers). */
public record IdempotencyRecord(
    String payloadHash,
    int responseStatus,
    byte[] responseBody,
    String contentType,
    Map<String, List<String>> responseHeaders,
    Instant expiresAt) {

  public IdempotencyRecord {
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    Objects.requireNonNull(responseBody, "responseBody must not be null");
    Objects.requireNonNull(contentType, "contentType must not be null");
    Objects.requireNonNull(expiresAt, "expiresAt must not be null");
    if (payloadHash.isBlank()) {
      throw new IllegalArgumentException("payloadHash must not be blank");
    }
    responseBody = responseBody.clone();
    responseHeaders = copyHeaders(responseHeaders);
  }

  public IdempotencyRecord(
      String payloadHash,
      int responseStatus,
      byte[] responseBody,
      String contentType,
      Instant expiresAt) {
    this(payloadHash, responseStatus, responseBody, contentType, Map.of(), expiresAt);
  }

  @Override
  public byte[] responseBody() {
    return responseBody.clone();
  }

  public boolean isExpired(Instant now) {
    Objects.requireNonNull(now, "now must not be null");
    return !now.isBefore(expiresAt);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof IdempotencyRecord other)) {
      return false;
    }
    return responseStatus == other.responseStatus
        && payloadHash.equals(other.payloadHash)
        && Arrays.equals(responseBody, other.responseBody)
        && contentType.equals(other.contentType)
        && responseHeaders.equals(other.responseHeaders)
        && expiresAt.equals(other.expiresAt);
  }

  @Override
  public int hashCode() {
    int result = Objects.hash(payloadHash, responseStatus, contentType, responseHeaders, expiresAt);
    return 31 * result + Arrays.hashCode(responseBody);
  }

  @Override
  public String toString() {
    return "IdempotencyRecord[payloadHash="
        + payloadHash
        + ", responseStatus="
        + responseStatus
        + ", responseBodyLength="
        + responseBody.length
        + ", contentType="
        + contentType
        + ", responseHeaders="
        + responseHeaders
        + ", expiresAt="
        + expiresAt
        + "]";
  }

  public static Map<String, List<String>> copyHeaders(Map<String, List<String>> headers) {
    if (headers == null || headers.isEmpty()) {
      return Map.of();
    }
    Map<String, List<String>> copy = new LinkedHashMap<>();
    headers.forEach((k, v) -> {
      if (k != null && v != null && !v.isEmpty()) {
        copy.put(k, List.copyOf(v));
      }
    });
    return Collections.unmodifiableMap(copy);
  }
}
