package com.lse.core.kernel;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Exhaustive result of atomically claiming/evaluating an incoming idempotent command. */
public sealed interface IdempotencyDecision
    permits IdempotencyDecision.Proceed,
        IdempotencyDecision.Replay,
        IdempotencyDecision.InProgress,
        IdempotencyDecision.Conflict {

  record Proceed() implements IdempotencyDecision {}

  record Replay(int status, byte[] body, String contentType, Map<String, List<String>> headers)
      implements IdempotencyDecision {
    public Replay {
      Objects.requireNonNull(body, "body must not be null");
      Objects.requireNonNull(contentType, "contentType must not be null");
      body = body.clone();
      headers = IdempotencyRecord.copyHeaders(headers);
    }

    @Override
    public byte[] body() {
      return body.clone();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Replay other)) {
        return false;
      }
      return status == other.status
          && Arrays.equals(body, other.body)
          && contentType.equals(other.contentType)
          && headers.equals(other.headers);
    }

    @Override
    public int hashCode() {
      return 31 * Objects.hash(status, contentType, headers) + Arrays.hashCode(body);
    }

    @Override
    public String toString() {
      return "Replay[status="
          + status
          + ", bodyLength="
          + body.length
          + ", contentType="
          + contentType
          + ", headers="
          + headers
          + "]";
    }
  }

  record InProgress(String message) implements IdempotencyDecision {}

  record Conflict(String message) implements IdempotencyDecision {}
}
