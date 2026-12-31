package com.lse.core.kernel;

import java.util.Objects;

/** RFC 9457 problem+json representation with stable LSE error code and correlation trace ID. */
public record ProblemDetail(
    String type,
    String title,
    int status,
    String detail,
    String instance,
    String code,
    String traceId) {

  public static final String MEDIA_TYPE = "application/problem+json";

  public ProblemDetail {
    Objects.requireNonNull(type, "type must not be null");
    Objects.requireNonNull(title, "title must not be null");
    Objects.requireNonNull(code, "code must not be null");
    if (status < 100 || status > 599) {
      throw new IllegalArgumentException("HTTP status must be in [100, 599], got " + status);
    }
  }

  public static ProblemDetail of(
      ErrorCode errorCode, String detail, String instance, String traceId) {
    Objects.requireNonNull(errorCode, "errorCode must not be null");
    return new ProblemDetail(
        errorCode.typeUri(),
        errorCode.defaultTitle(),
        errorCode.defaultStatus(),
        detail,
        instance,
        errorCode.code(),
        traceId);
  }
}
