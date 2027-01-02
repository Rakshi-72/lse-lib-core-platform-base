package com.lse.core.quarkus;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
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
 * db/migration/V0002__platform_idempotency.sql} (run by the consuming service's Flyway). Uses a
 * fixed-size length-prefixed SHA-256 {@code scope_hash} primary key while storing and checking all
 * four ADR-006 scope columns, avoiding PostgreSQL's B-tree index entry limit on long {@code TEXT}
 * scopes. Claims are atomic: a single {@code INSERT ... ON CONFLICT DO UPDATE} reserves the scope,
 * taking over only expired rows. An unexpired in-progress claim is never taken over, however old it
 * is, matching {@link InMemoryIdempotencyStore} semantics: a slow-but-alive holder keeps its claim
 * until the record expires (ADR-006 TTL), so a second handler can never execute concurrently.
 *
 * <p>The consuming service supplies the {@link DataSource} (for example the Quarkus Agroal
 * datasource) and registers this store as its {@link IdempotencyStore} CDI bean.
 */
public final class JdbcIdempotencyStore implements IdempotencyStore {

  private static final UUID NO_ORGANIZATION = new UUID(0L, 0L);
  private static final int MAX_CLAIM_ATTEMPTS = 3;

  private static final String CLAIM_SQL =
      """
      INSERT INTO idempotency_record
        (scope_hash, organization_id, principal_id, http_method_path, idempotency_key,
         payload_hash, status, claimed_at, expires_at)
      VALUES (?, ?, ?, ?, ?, ?, 'IN_PROGRESS', ?, ?)
      ON CONFLICT (scope_hash)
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
        AND idempotency_record.organization_id = EXCLUDED.organization_id
        AND idempotency_record.principal_id = EXCLUDED.principal_id
        AND idempotency_record.http_method_path = EXCLUDED.http_method_path
        AND idempotency_record.idempotency_key = EXCLUDED.idempotency_key
      RETURNING status
      """;

  private static final String SELECT_SQL =
      """
      SELECT payload_hash, status, response_status, response_body, content_type,
             response_headers::text, expires_at
      FROM idempotency_record
      WHERE scope_hash = ?
        AND organization_id = ? AND principal_id = ? AND http_method_path = ?
        AND idempotency_key = ?
      """;

  private static final String SAVE_SQL =
      """
      INSERT INTO idempotency_record
        (scope_hash, organization_id, principal_id, http_method_path, idempotency_key,
         payload_hash, status, response_status, response_body, content_type,
         response_headers, claimed_at, expires_at)
      VALUES (?, ?, ?, ?, ?, ?, 'COMPLETED', ?, ?, ?, ?::jsonb, ?, ?)
      ON CONFLICT (scope_hash)
      DO UPDATE SET
        payload_hash = EXCLUDED.payload_hash,
        status = 'COMPLETED',
        response_status = EXCLUDED.response_status,
        response_body = EXCLUDED.response_body,
        content_type = EXCLUDED.content_type,
        response_headers = EXCLUDED.response_headers,
        expires_at = EXCLUDED.expires_at
      WHERE idempotency_record.organization_id = EXCLUDED.organization_id
        AND idempotency_record.principal_id = EXCLUDED.principal_id
        AND idempotency_record.http_method_path = EXCLUDED.http_method_path
        AND idempotency_record.idempotency_key = EXCLUDED.idempotency_key
      """;

  private static final String RELEASE_SQL =
      """
      DELETE FROM idempotency_record
      WHERE scope_hash = ?
        AND organization_id = ? AND principal_id = ? AND http_method_path = ?
        AND idempotency_key = ? AND status = 'IN_PROGRESS' AND payload_hash = ?
      """;

  private final DataSource dataSource;
  private final Clock clock;
  private final ObjectMapper objectMapper;

  public JdbcIdempotencyStore(DataSource dataSource, Clock clock) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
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
      ps.setString(6, record.payloadHash());
      ps.setInt(7, record.responseStatus());
      ps.setBytes(8, record.responseBody());
      ps.setString(9, record.contentType());
      ps.setString(10, writeHeaders(record.responseHeaders()));
      ps.setTimestamp(11, Timestamp.from(clock.instant()));
      ps.setTimestamp(12, Timestamp.from(record.expiresAt()));
      if (ps.executeUpdate() != 1) {
        throw new IllegalStateException(
            "Idempotency save rejected due to scope hash conflict for scope " + scope);
      }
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
      ps.setString(6, payloadHash);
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
      ps.setString(6, payloadHash);
      ps.setTimestamp(7, Timestamp.from(now));
      ps.setTimestamp(8, Timestamp.from(expiresAt));
      ps.setTimestamp(9, Timestamp.from(now));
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

  static String scopeHash(IdempotencyKeyScope scope) {
    UUID org = scope.organizationId() == null ? NO_ORGANIZATION : scope.organizationId();
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      updateLengthPrefixed(md, org.toString());
      updateLengthPrefixed(md, scope.principalId());
      updateLengthPrefixed(md, scope.methodAndPath());
      updateLengthPrefixed(md, scope.idempotencyKey());
      return HexFormat.of().formatHex(md.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 algorithm unavailable", e);
    }
  }

  private static void updateLengthPrefixed(MessageDigest md, String value) {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    md.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
    md.update(bytes);
  }

  private static void bindScope(PreparedStatement ps, IdempotencyKeyScope scope)
      throws SQLException {
    UUID org = scope.organizationId() == null ? NO_ORGANIZATION : scope.organizationId();
    ps.setString(1, scopeHash(scope));
    ps.setObject(2, org);
    ps.setString(3, scope.principalId());
    ps.setString(4, scope.methodAndPath());
    ps.setString(5, scope.idempotencyKey());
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
