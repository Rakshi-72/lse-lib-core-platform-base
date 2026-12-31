package com.lse.core.messaging;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** JDBC repository for {@code inbox_event} ensuring idempotent at-least-once event consumption. */
public final class InboxRepository {

  public static final Duration INBOX_RETENTION = Duration.ofDays(30);

  /**
   * Records {@code (consumerGroup, eventId)} inside the consumer's business transaction.
   *
   * @return {@code true} if newly inserted (process event); {@code false} if duplicate (skip)
   */
  public boolean tryMarkProcessed(
      Connection conn, String consumerGroup, UUID eventId, Instant processedAt)
      throws SQLException {
    Objects.requireNonNull(conn, "conn must not be null");
    Objects.requireNonNull(consumerGroup, "consumerGroup must not be null");
    Objects.requireNonNull(eventId, "eventId must not be null");
    Objects.requireNonNull(processedAt, "processedAt must not be null");
    String sql =
        """
        INSERT INTO inbox_event (consumer_group, event_id, processed_at)
        VALUES (?, ?, ?)
        ON CONFLICT (consumer_group, event_id) DO NOTHING
        """;
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setString(1, consumerGroup);
      ps.setObject(2, eventId);
      ps.setTimestamp(3, Timestamp.from(processedAt));
      return ps.executeUpdate() == 1;
    }
  }

  public int pruneProcessed(Connection conn, Instant now) throws SQLException {
    String sql = "DELETE FROM inbox_event WHERE processed_at < ?";
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setTimestamp(1, Timestamp.from(now.minus(INBOX_RETENTION)));
      return ps.executeUpdate();
    }
  }
}
