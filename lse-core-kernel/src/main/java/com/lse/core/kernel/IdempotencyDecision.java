package com.lse.core.kernel;

/** Exhaustive result of evaluating an incoming command against an existing idempotency entry. */
public sealed interface IdempotencyDecision
    permits IdempotencyDecision.Proceed, IdempotencyDecision.Replay, IdempotencyDecision.Conflict {

  record Proceed() implements IdempotencyDecision {}

  record Replay(int status, String body, String contentType) implements IdempotencyDecision {}

  record Conflict(String message) implements IdempotencyDecision {}
}
