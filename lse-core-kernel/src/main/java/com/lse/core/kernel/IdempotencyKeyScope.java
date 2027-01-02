package com.lse.core.kernel;

import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/**
 * Scope tuple required by ADR-006: (organization_id, principal_id, http_method_path,
 * idempotency_key).
 *
 * <p>The nil UUID {@code 00000000-0000-0000-0000-000000000000} is reserved to represent "no
 * organization" in persistent stores, so it is rejected as an explicit {@code organizationId}; pass
 * {@code null} instead.
 */
public record IdempotencyKeyScope(
    UUID organizationId, String principalId, String methodAndPath, String idempotencyKey) {

  public IdempotencyKeyScope {
    if (organizationId != null
        && organizationId.getMostSignificantBits() == 0L
        && organizationId.getLeastSignificantBits() == 0L) {
      throw new IllegalArgumentException(
          "organizationId must not be the nil UUID (reserved for no organization); use null");
    }
    Objects.requireNonNull(principalId, "principalId must not be null");
    Objects.requireNonNull(methodAndPath, "methodAndPath must not be null");
    Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
    if (principalId.isBlank()) {
      throw new IllegalArgumentException("principalId must not be blank");
    }
    if (methodAndPath.isBlank()) {
      throw new IllegalArgumentException("methodAndPath must not be blank");
    }
    if (idempotencyKey.isBlank()) {
      throw new IllegalArgumentException("idempotencyKey must not be blank");
    }
    principalId = principalId.trim();
    methodAndPath = normalizeMethodAndPath(methodAndPath);
    idempotencyKey = idempotencyKey.trim();
  }

  private static String normalizeMethodAndPath(String raw) {
    String trimmed = raw.trim();
    int sep = trimmed.indexOf(' ');
    if (sep < 0) {
      return trimmed.toUpperCase(Locale.ROOT);
    }
    String method = trimmed.substring(0, sep).toUpperCase(Locale.ROOT);
    String path = trimmed.substring(sep).trim();
    return path.isEmpty() ? method : method + " " + path;
  }
}
