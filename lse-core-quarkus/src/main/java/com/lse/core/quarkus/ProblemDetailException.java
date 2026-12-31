package com.lse.core.quarkus;

import com.lse.core.kernel.ErrorCode;
import com.lse.core.kernel.ProblemDetail;
import java.util.Objects;

/** Runtime exception carrying a structured RFC 9457 {@link ErrorCode} and detail message. */
public class ProblemDetailException extends RuntimeException {

  private final ErrorCode errorCode;

  public ProblemDetailException(ErrorCode errorCode, String detail) {
    super(detail);
    this.errorCode = Objects.requireNonNull(errorCode, "errorCode must not be null");
  }

  public ProblemDetailException(ErrorCode errorCode, String detail, Throwable cause) {
    super(detail, cause);
    this.errorCode = Objects.requireNonNull(errorCode, "errorCode must not be null");
  }

  public ErrorCode errorCode() {
    return errorCode;
  }

  public ProblemDetail toProblemDetail(String instance, String traceId) {
    return ProblemDetail.of(errorCode, getMessage(), instance, traceId);
  }
}
