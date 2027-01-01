package com.lse.core.quarkus;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * PostgreSQL-backed {@link IdempotencyStore} (ADR-006, LSE-65) so idempotency deduplication works
 * across pods, unlike {@link InMemoryIdempotencyStore}.
 *
 * <p>Requires the {@code idempotency_record} table from {@code
 * db/migration/V0002__platform_idempotency.sql} (run by the consuming service's Flyway). Claims are
 * atomic: a single {@code INSERT ... ON CONFLICT DO UPDATE} reserves the scope, taking over only
 * rows that are expired or whose in-progress claim is older than the stale-claim timeout (the
 * previous holder is presumed crashed). Completed, unexpired records are never taken over.
 *
 * <p>The consuming service supplies the {@link DataSource} (for example the Quarkus Agroal
 * datasource) and registers this store as its {@link IdempotencyStore} CDI bean.
 */
public final class JdbcIdempotencyStore implements IdempotencyStore {

  /** Default age after which an unfinished claim is treated as abandoned. */
  public static final Duration DEFAULT_STALE_CLAIM_TIMEOUT = Duration.ofMinutes(5);

  private static final UUID NO_ORGANIZATION = new UUID(0L, 0L);
  private static final int MAX_CLAIM_ATTEMPTS = 3;

  private static final String CLAIM_SQL =
      """
      INSERT INTO idempotency_record
        (organization_id, principal_id, http_method_path, idempotency_key,
         payload_hash, status, claimed_at, expires_at)
      VALUES (?, ?, ?, ?, ?, 'IN_PROGRESS', ?, ?)
      ON CONFLICT (organization_id, principal_id, http_method_path, idempotency_key)
      DO UPDATE SET
        payload_hash = EXCLUDED.payload_hash,
        status = 'IN_PROGRESS',
        response_status = NULL,
        response_body = NULL,
        content_type = NULL,
        response_headers = '{}'::jsonb,
        claimed_at = EXCLUDED.claimed_at,
        expires_at = EXCLUDED.expires_at
      WHERE idempotency_record.expires_at <= ?
         OR (idempotency_record.status = 'IN_PROGRESS'
             AND idempotency_record.claimed_at <= ?)
      RETURNING status
      """;

  private static final String SELECT_SQL =
      """
      SELECT payload_hash, status, response_status, response_body, content_type,
             response_headers::text, expires_at
      FROM idempotency_record
      WHERE organization_id = ? AND principal_id = ? AND http_method_path = ?
        AND idempotency_key = ?
      """;

  private static final String SAVE_SQL =
      """
      INSERT INTO idempotency_record
        (organization_id, principal_id, http_method_path, idempotency_key,
         payload_hash, status, response_status, response_body, content_type,
         response_headers, claimed_at, expires_at)
      VALUES (?, ?, ?, ?, ?, 'COMPLETED', ?, ?, ?, ?::jsonb, ?, ?)
      ON CONFLICT (organization_id, principal_id, http_method_path, idempotency_key)
      DO UPDATE SET
        payload_hash = EXCLUDED.payload_hash,
        status = 'COMPLETED',
        response_status = EXCLUDED.response_status,
        response_body = EXCLUDED.response_body,
        content_type = EXCLUDED.content_type,
        response_headers = EXCLUDED.response_headers,
        expires_at = EXCLUDED.expires_at
      """;

  private static final String RELEASE_SQL =
      """
      DELETE FROM idempotency_record
      WHERE organization_id = ? AND principal_id = ? AND http_method_path = ?
        AND idempotency_key = ? AND status = 'IN_PROGRESS' AND payload_hash = ?
      """;

  private final DataSource dataSource;
  private final Clock clock;
  private final Duration staleClaimTimeout;
  private final ObjectMapper objectMapper;

  public JdbcIdempotencyStore(DataSource dataSource, Clock clock) {
    this(dataSource, clock, DEFAULT_STALE_CLAIM_TIMEOUT);
  }

  public JdbcIdempotencyStore(DataSource dataSource, Clock clock, Duration staleClaimTimeout) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.staleClaimTimeout =
        Objects.requireNonNull(staleClaimTimeout, "staleClaimTimeout must not be null");
    if (staleClaimTimeout.isNegative() || staleClaimTimeout.isZero()) {
      throw new IllegalArgumentException(
          "staleClaimTimeout must be positive, got " + staleClaimTimeout);
    }
    this.objectMapper = new ObjectMapper();
  }

  @Override
  public ClaimResult claim(IdempotencyKeyScope scope, String payloadHash, Instant expiresAt) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    Objects.requireNonNull(expiresAt, "expiresAt must not be null");
    Instant now = clock.instant();
    try (Connection conn = dataSource.getConnection()) {
      for (int attempt = 0; attempt < MAX_CLAIM_ATTEMPTS; attempt++) {
        if (tryClaim(conn, scope, payloadHash, now, expiresAt)) {
          return new ClaimResult.Claimed();
        }
        Optional<Row> existing = select(conn, scope);
        if (existing.isEmpty()) {
          // Row was released/expired between the claim attempt and the read; retry.
          continue;
        }
        Row row = existing.get();
        if (row.isExpired(now)) {
          continue;
        }
        return row.inProgress
            ? new ClaimResult.InProgress(row.payloadHash)
            : new ClaimResult.Existing(row.toRecord(objectMapper));
      }
      throw new IllegalStateException(
          "Idempotency claim for scope " + scope + " did not settle after retries");
    } catch (SQLException e) {
      throw new IllegalStateException("Idempotency claim failed for scope " + scope, e);
    }
  }

  @Override
  public Optional<IdempotencyRecord> find(IdempotencyKeyScope scope) {
    Objects.requireNonNull(scope, "scope must not be null");
    try (Connection conn = dataSource.getConnection()) {
      return select(conn, scope)
          .filter(row -> !row.inProgress && !row.isExpired(clock.instant()))
          .map(row -> row.toRecord(objectMapper));
    } catch (SQLException e) {
      throw new IllegalStateException("Idempotency lookup failed for scope " + scope, e);
    }
  }

  @Override
  public void save(IdempotencyKeyScope scope, IdempotencyRecord record) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(record, "record must not be null");
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement(SAVE_SQL)) {
      bindScope(ps, scope);
      ps.setString(5, record.payloadHash());
      ps.setInt(6, record.responseStatus());
      ps.setBytes(7, record.responseBody());
      ps.setString(8, record.contentType());
      ps.setString(9, writeHeaders(record.responseHeaders()));
      ps.setTimestamp(10, Timestamp.from(clock.instant()));
      ps.setTimestamp(11, Timestamp.from(record.expiresAt()));
      ps.executeUpdate();
    } catch (SQLException e) {
      throw new IllegalStateException("Idempotency save failed for scope " + scope, e);
    }
  }

  @Override
  public void release(IdempotencyKeyScope scope, String payloadHash) {
    Objects.requireNonNull(scope, "scope must not be null");
    Objects.requireNonNull(payloadHash, "payloadHash must not be null");
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement(RELEASE_SQL)) {
      bindScope(ps, scope);
      ps.setString(5, payloadHash);
      ps.executeUpdate();
    } catch (SQLException e) {
      throw new IllegalStateException("Idempotency release failed for scope " + scope, e);
    }
  }

  private boolean tryClaim(
      Connection conn,
      IdempotencyKeyScope scope,
      String payloadHash,
      Instant now,
      Instant expiresAt)
      throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(CLAIM_SQL)) {
      bindScope(ps, scope);
      ps.setString(5, payloadHash);
      ps.setTimestamp(6, Timestamp.from(now));
      ps.setTimestamp(7, Timestamp.from(expiresAt));
      ps.setTimestamp(8, Timestamp.from(now));
      ps.setTimestamp(9, Timestamp.from(now.minus(staleClaimTimeout)));
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next();
      }
    }
  }

  private Optional<Row> select(Connection conn, IdempotencyKeyScope scope) throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(SELECT_SQL)) {
      bindScope(ps, scope);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          return Optional.empty();
        }
        return Optional.of(
            new Row(
                rs.getString(1),
                "IN_PROGRESS".equals(rs.getString(2)),
                rs.getObject(3, Integer.class),
                rs.getBytes(4),
                rs.getString(5),
                rs.getString(6),
                rs.getTimestamp(7).toInstant()));
      }
    }
  }

  private static void bindScope(PreparedStatement ps, IdempotencyKeyScope scope)
      throws SQLException {
    ps.setObject(1, scope.organizationId() == null ? NO_ORGANIZATION : scope.organizationId());
    ps.setString(2, scope.principalId());
    ps.setString(3, scope.methodAndPath());
    ps.setString(4, scope.idempotencyKey());
  }

  private String writeHeaders(Map<String, List<String>> headers) {
    try {
      return objectMapper.writeValueAsString(headers);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize idempotency response headers", e);
    }
  }

  private static final class Row {
    private final String payloadHash;
    private final boolean inProgress;
    private final Integer responseStatus;
    private final byte[] responseBody;
    private final String contentType;
    private final String responseHeadersJson;
    private final Instant expiresAt;

    private Row(
        String payloadHash,
        boolean inProgress,
        Integer responseStatus,
        byte[] responseBody,
        String contentType,
        String responseHeadersJson,
        Instant expiresAt) {
      this.payloadHash = payloadHash;
      this.inProgress = inProgress;
      this.responseStatus = responseStatus;
      this.responseBody = responseBody;
      this.contentType = contentType;
      this.responseHeadersJson = responseHeadersJson;
      this.expiresAt = expiresAt;
    }

    boolean isExpired(Instant now) {
      return !now.isBefore(expiresAt);
    }

    IdempotencyRecord toRecord(ObjectMapper objectMapper) {
      Map<String, List<String>> headers;
      try {
        headers =
            responseHeadersJson == null || responseHeadersJson.isBlank()
                ? Map.of()
                : objectMapper.readValue(
                    responseHeadersJson, new TypeReference<Map<String, List<String>>>() {});
      } catch (JsonProcessingException e) {
        throw new IllegalStateException("Failed to parse stored idempotency response headers", e);
      }
      return new IdempotencyRecord(
          payloadHash,
          responseStatus,
          responseBody == null ? new byte[0] : responseBody,
          contentType,
          headers,
          expiresAt);
    }
  }
}
