package com.lse.core.kernel;

import java.util.Locale;

/** Stable machine-readable error code contract mapped to RFC 9457 {@link ProblemDetail}. */
public interface ErrorCode {

  String TYPE_URI_BASE = "https://errors.letsscheduleeventz.example/";

  String code();

  int defaultStatus();

  String defaultTitle();

  default String typeUri() {
    return TYPE_URI_BASE + code().toLowerCase(Locale.ROOT).replace('_', '-');
  }
}
