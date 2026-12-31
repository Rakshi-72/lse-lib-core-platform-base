package com.lse.core.messaging;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Row model for {@code outbox_event}. */
public record OutboxEvent(
    UUID id,
    String aggregateType,
    String aggregateId,
    String eventType,
    String payloadJson,
    String headersJson,
    UUID organizationId,
    Instant createdAt,
    int attemptCount) {

  public OutboxEvent {
    Objects.requireNonNull(id, "id must not be null");
    Objects.requireNonNull(aggregateType, "aggregateType must not be null");
    Objects.requireNonNull(aggregateId, "aggregateId must not be null");
    Objects.requireNonNull(eventType, "eventType must not be null");
    Objects.requireNonNull(payloadJson, "payloadJson must not be null");
    if (headersJson == null || headersJson.isBlank()) {
      headersJson = "{}";
    }
    Objects.requireNonNull(createdAt, "createdAt must not be null");
  }
}
