package com.lse.core.messaging;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * JDBC repository for {@code outbox_event} using PostgreSQL {@code FOR UPDATE SKIP LOCKED} for safe
 * concurrent relay workers.
 */
public final class OutboxRepository {

  public static final Duration OUTBOX_RETENTION = Duration.ofDays(7);

  public void insert(Connection conn, OutboxEvent event) throws SQLException {
    Objects.requireNonNull(conn, "conn must not be null");
    Objects.requireNonNull(event, "event must not be null");
    String sql =
        """
        INSERT INTO outbox_event
          (id, aggregate_type, aggregate_id, event_type, payload, headers, organization_id, created_at, attempt_count, next_attempt_at)
        VALUES
          (?, ?, ?, ?, ?::jsonb, ?::jsonb, ?, ?, 0, ?)
        """;
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setObject(1, event.id());
      ps.setString(2, event.aggregateType());
      ps.setString(3, event.aggregateId());
      ps.setString(4, event.eventType());
      ps.setString(5, event.payloadJson());
      ps.setString(6, event.headersJson());
      if (event.organizationId() != null) {
        ps.setObject(7, event.organizationId());
      } else {
        ps.setNull(7, Types.OTHER);
      }
      Timestamp createdTs = Timestamp.from(event.createdAt());
      ps.setTimestamp(8, createdTs);
      ps.setTimestamp(9, createdTs);
      ps.executeUpdate();
    }
  }

  public List<OutboxEvent> claimBatch(Connection conn, Instant now, int batchSize)
      throws SQLException {
    if (batchSize <= 0) {
      throw new IllegalArgumentException("batchSize must be > 0");
    }
    String sql =
        """
        SELECT id, aggregate_type, aggregate_id, event_type, payload::text, headers::text,
               organization_id, created_at, attempt_count
        FROM outbox_event
        WHERE published_at IS NULL
          AND dead_lettered_at IS NULL
          AND next_attempt_at <= ?
        ORDER BY next_attempt_at ASC, created_at ASC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
        """;
    List<OutboxEvent> rows = new ArrayList<>();
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setTimestamp(1, Timestamp.from(now));
      ps.setInt(2, batchSize);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          rows.add(
              new OutboxEvent(
                  rs.getObject(1, UUID.class),
                  rs.getString(2),
                  rs.getString(3),
                  rs.getString(4),
                  rs.getString(5),
                  rs.getString(6),
                  rs.getObject(7, UUID.class),
                  rs.getTimestamp(8).toInstant(),
                  rs.getInt(9)));
        }
      }
    }
    return rows;
  }

  public void markPublished(Connection conn, UUID eventId, Instant publishedAt)
      throws SQLException {
    String sql = "UPDATE outbox_event SET published_at = ?, last_error = NULL WHERE id = ?";
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setTimestamp(1, Timestamp.from(publishedAt));
      ps.setObject(2, eventId);
      ps.executeUpdate();
    }
  }

  /**
   * Increments {@code attempt_count}, stores {@code last_error}, and either schedules {@code
   * next_attempt_at} or marks {@code dead_lettered_at} when {@code newAttempts >= maxAttempts}.
   *
   * @return {@code true} if the event was dead-lettered
   */
  public boolean markFailed(
      Connection conn,
      UUID eventId,
      int newAttempts,
      int maxAttempts,
      Instant nextAttemptAt,
      Instant now,
      String errorMessage)
      throws SQLException {
    boolean deadLetter = newAttempts >= maxAttempts;
    String truncatedError =
        errorMessage == null
            ? "unknown"
            : errorMessage.substring(0, Math.min(errorMessage.length(), 1024));
    String sql =
        deadLetter
            ? """
            UPDATE outbox_event
            SET attempt_count = ?, last_error = ?, dead_lettered_at = ?
            WHERE id = ?
            """
            : """
            UPDATE outbox_event
            SET attempt_count = ?, last_error = ?, next_attempt_at = ?
            WHERE id = ?
            """;
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setInt(1, newAttempts);
      ps.setString(2, truncatedError);
      ps.setTimestamp(3, Timestamp.from(deadLetter ? now : nextAttemptAt));
      ps.setObject(4, eventId);
      ps.executeUpdate();
    }
    return deadLetter;
  }

  public int prunePublished(Connection conn, Instant now) throws SQLException {
    String sql = "DELETE FROM outbox_event WHERE published_at IS NOT NULL AND published_at < ?";
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      ps.setTimestamp(1, Timestamp.from(now.minus(OUTBOX_RETENTION)));
      return ps.executeUpdate();
    }
  }
}
