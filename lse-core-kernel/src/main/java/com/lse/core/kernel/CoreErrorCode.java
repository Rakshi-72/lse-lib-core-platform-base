package com.lse.core.kernel;

/** Platform-level RFC 9457 error codes shared across all core services. */
public enum CoreErrorCode implements ErrorCode {
  IDEMPOTENCY_KEY_REQUIRED(400, "Idempotency-Key header required"),
  IDEMPOTENCY_KEY_IN_PROGRESS(409, "Idempotent request is already in progress"),
  IDEMPOTENCY_KEY_REUSED_DIFFERENT_PAYLOAD(409, "Idempotency-Key reused with different payload"),
  TENANT_ACCESS_DENIED(403, "Tenant access denied"),
  ACTOR_CONTEXT_INVALID(401, "Invalid actor context"),
  VALIDATION_FAILED(400, "Request validation failed"),
  INTERNAL_ERROR(500, "Internal server error");

  private final int defaultStatus;
  private final String defaultTitle;

  CoreErrorCode(int defaultStatus, String defaultTitle) {
    this.defaultStatus = defaultStatus;
    this.defaultTitle = defaultTitle;
  }

  @Override
  public String code() {
    return name();
  }

  @Override
  public int defaultStatus() {
    return defaultStatus;
  }

  @Override
  public String defaultTitle() {
    return defaultTitle;
  }
}
