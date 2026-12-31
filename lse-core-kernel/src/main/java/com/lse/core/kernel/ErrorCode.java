package com.lse.core.kernel;

/** Stable machine-readable error code contract mapped to RFC 9457 {@link ProblemDetail}. */
public interface ErrorCode {

  String code();

  int defaultStatus();

  String defaultTitle();

  default String typeUri() {
    return "https://errors.letsscheduleeventz.example/" + code().toLowerCase().replace('_', '-');
  }
}
