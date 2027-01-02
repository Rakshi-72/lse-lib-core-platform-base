package com.lse.core.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.IdempotencyRecord;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class JdbcIdempotencyStoreTest {

  private static final UUID ORG = UUID.fromString("11111111-1111-1111-1111-111111111111");
  private static final Instant T0 = Instant.parse("2027-01-01T10:00:00Z");
  private static final Duration TTL = Duration.ofHours(24);

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

  private final AtomicReference<Instant> now = new AtomicReference<>(T0);
  private final Clock clock =
      new Clock() {
        @Override
        public ZoneId getZone() {
          return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
          return this;
        }

        @Override
        public Instant instant() {
          return now.get();
        }
      };

  private JdbcIdempotencyStore store;

  @BeforeAll
  static void createSchema() throws Exception {
    String ddl =
        new String(
            JdbcIdempotencyStoreTest.class
                .getClassLoader()
                .getResourceAsStream("db/migration/V0002__platform_idempotency.sql")
                .readAllBytes(),
            StandardCharsets.UTF_8);
    try (Connection conn =
            DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
        Statement st = conn.createStatement()) {
      st.execute(ddl);
    }
  }

  @BeforeEach
  void setUp() throws Exception {
    now.set(T0);
    try (Connection conn =
            DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
        Statement st = conn.createStatement()) {
      st.execute("TRUNCATE idempotency_record");
    }
    store = new JdbcIdempotencyStore(dataSource(), clock);
  }

  @Test
  void claimThenSecondClaimIsInProgressAndSaveReplays() {
    IdempotencyKeyScope scope = scope("key-1");

    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.InProgress("hash-1"));
    assertThat(store.find(scope)).isEmpty();

    IdempotencyRecord record =
        new IdempotencyRecord(
            "hash-1",
            201,
            "{\"id\":\"b-1\"}".getBytes(StandardCharsets.UTF_8),
            "application/json",
            Map.of("Location", List.of("/v1/bookings/b-1")),
            T0.plus(TTL));
    store.save(scope, record);

    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.Existing(record));
    assertThat(store.find(scope)).contains(record);
  }

  @Test
  void releaseOnlyReleasesMatchingInProgressClaim() {
    IdempotencyKeyScope scope = scope("key-2");
    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);

    store.release(scope, "other-hash");
    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.InProgress.class);

    store.release(scope, "hash-1");
    assertThat(store.claim(scope, "hash-2", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
  }

  @Test
  void releaseNeverDeletesCompletedRecord() {
    IdempotencyKeyScope scope = scope("key-3");
    store.claim(scope, "hash-1", T0.plus(TTL));
    IdempotencyRecord record =
        new IdempotencyRecord("hash-1", 200, new byte[0], "application/json", T0.plus(TTL));
    store.save(scope, record);

    store.release(scope, "hash-1");

    assertThat(store.find(scope)).contains(record);
  }

  @Test
  void expiredRecordCanBeClaimedAgain() {
    IdempotencyKeyScope scope = scope("key-4");
    store.claim(scope, "hash-1", T0.plus(TTL));
    store.save(
        scope, new IdempotencyRecord("hash-1", 200, new byte[0], "application/json", T0.plus(TTL)));

    now.set(T0.plus(TTL).plusSeconds(1));

    assertThat(store.find(scope)).isEmpty();
    assertThat(store.claim(scope, "hash-2", now.get().plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
  }

  @Test
  void inProgressClaimBlocksUntilExpiryHoweverOldItIs() {
    IdempotencyKeyScope scope = scope("key-5");
    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);

    // Fresh claim blocks, same or different payload.
    now.set(T0.plus(Duration.ofMinutes(1)));
    assertThat(store.claim(scope, "hash-1", now.get().plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.InProgress("hash-1"));
    assertThat(store.claim(scope, "hash-2", now.get().plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.InProgress("hash-1"));

    // Old (slow-but-alive holder) claim still blocks: no stale takeover, so a
    // second handler can never execute concurrently or with a different payload.
    now.set(T0.plus(Duration.ofHours(12)));
    assertThat(store.claim(scope, "hash-1", now.get().plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.InProgress("hash-1"));
    assertThat(store.claim(scope, "hash-2", now.get().plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.InProgress("hash-1"));

    // Only expiry frees the scope.
    now.set(T0.plus(TTL).plusSeconds(1));
    assertThat(store.claim(scope, "hash-2", now.get().plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
  }

  @Test
  void uncompressibleLongScopeExceedingBtreeLimitIsAccepted() {
    String alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
    java.util.Random rng = new java.util.Random(42L);
    StringBuilder randomKey = new StringBuilder(4096);
    for (int i = 0; i < 4096; i++) {
      randomKey.append(alphabet.charAt(rng.nextInt(alphabet.length())));
    }
    IdempotencyKeyScope scope =
        new IdempotencyKeyScope(
            ORG, "p".repeat(300), "POST /v1/" + "x".repeat(600), randomKey.toString());
    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
    assertThat(store.claim(scope, "hash-1", T0.plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.InProgress("hash-1"));
    IdempotencyRecord record =
        new IdempotencyRecord("hash-1", 200, new byte[0], "application/json", T0.plus(TTL));
    store.save(scope, record);
    assertThat(store.find(scope)).contains(record);

    String releaseKey = randomKey.substring(0, 4095) + (randomKey.charAt(4095) == 'a' ? 'b' : 'a');
    IdempotencyKeyScope releaseScope =
        new IdempotencyKeyScope(ORG, "p".repeat(300), "POST /v1/" + "x".repeat(600), releaseKey);
    assertThat(store.claim(releaseScope, "hash-2", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
    store.release(releaseScope, "hash-2");
    assertThat(store.claim(releaseScope, "hash-3", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
  }

  @Test
  void longContentTypeOver200CharsIsStoredAndReplayed() {
    IdempotencyKeyScope scope = scope("key-long-ct");
    String contentType =
        "application/vnd.lse.booking+json; profile=\"https://api.example.com/profiles/"
            + "a".repeat(220)
            + "\"";
    assertThat(contentType.length()).isGreaterThan(250);
    store.claim(scope, "hash-ct", T0.plus(TTL));
    IdempotencyRecord record =
        new IdempotencyRecord(
            "hash-ct", 201, "{}".getBytes(StandardCharsets.UTF_8), contentType, T0.plus(TTL));
    store.save(scope, record);
    assertThat(store.find(scope)).contains(record);
    assertThat(store.claim(scope, "hash-ct", T0.plus(TTL)))
        .isEqualTo(new IdempotencyStore.ClaimResult.Existing(record));
  }

  @Test
  void nilUuidOrganizationIsRejected() {
    assertThatThrownBy(() ->
            new IdempotencyKeyScope(
                new UUID(0L, 0L), "principal-1", "POST /v1/bookings", "key-nil"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void scopesAreIsolatedByOrganizationAndKey() {
    IdempotencyKeyScope a = scope("key-6");
    IdempotencyKeyScope otherOrg =
        new IdempotencyKeyScope(
            UUID.fromString("22222222-2222-2222-2222-222222222222"),
            "principal-1",
            "POST /v1/bookings",
            "key-6");
    IdempotencyKeyScope noOrg =
        new IdempotencyKeyScope(null, "principal-1", "POST /v1/bookings", "key-6");

    assertThat(store.claim(a, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
    assertThat(store.claim(otherOrg, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
    assertThat(store.claim(noOrg, "hash-1", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Claimed.class);
  }

  @Test
  void constructorRejectsNullAndNonPositiveArguments() {
    assertThatThrownBy(() -> new JdbcIdempotencyStore(null, clock))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new JdbcIdempotencyStore(dataSource(), null))
        .isInstanceOf(NullPointerException.class);
    assertThat(new JdbcIdempotencyStore(dataSource(), clock)).isNotNull();
  }

  @Test
  void findHidesMissingInProgressAndExpiredRecords() {
    IdempotencyKeyScope scope = scope("key-find");
    assertThat(store.find(scope)).isEmpty();
    store.claim(scope, "hash-1", T0.plus(TTL));
    assertThat(store.find(scope)).isEmpty();
    store.save(
        scope,
        new IdempotencyRecord(
            "hash-1", 200, new byte[0], "application/json", Map.of(), T0.plus(TTL)));
    assertThat(store.find(scope)).isPresent();
    now.set(T0.plus(TTL).plusSeconds(1));
    assertThat(store.find(scope)).isEmpty();
  }

  @Test
  void claimAfterCompletionReturnsExistingRecord() {
    IdempotencyKeyScope scope = scope("key-existing");
    store.save(
        scope,
        new IdempotencyRecord(
            "hash-1",
            201,
            "{}".getBytes(StandardCharsets.UTF_8),
            "application/json",
            Map.of("X-Test", List.of("1")),
            T0.plus(TTL)));
    assertThat(store.claim(scope, "hash-2", T0.plus(TTL)))
        .isInstanceOf(IdempotencyStore.ClaimResult.Existing.class);
  }

  @Test
  void nullArgumentsAreRejected() {
    IdempotencyKeyScope scope = scope("key-nulls");
    assertThatThrownBy(() -> store.claim(null, "h", T0)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.claim(scope, null, T0)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.claim(scope, "h", null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.find(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.save(null, null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.save(scope, null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.release(null, "h")).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> store.release(scope, null)).isInstanceOf(NullPointerException.class);
  }

  private static IdempotencyKeyScope scope(String key) {
    return new IdempotencyKeyScope(ORG, "principal-1", "POST /v1/bookings", key);
  }

  private static DataSource dataSource() {
    return new DataSource() {
      @Override
      public Connection getConnection() throws SQLException {
        return DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
      }

      @Override
      public Connection getConnection(String username, String password) throws SQLException {
        return DriverManager.getConnection(PG.getJdbcUrl(), username, password);
      }

      @Override
      public PrintWriter getLogWriter() {
        return null;
      }

      @Override
      public void setLogWriter(PrintWriter out) {}

      @Override
      public void setLoginTimeout(int seconds) {}

      @Override
      public int getLoginTimeout() {
        return 0;
      }

      @Override
      public Logger getParentLogger() {
        return Logger.getGlobal();
      }

      @Override
      public <T> T unwrap(Class<T> iface) throws SQLException {
        throw new SQLException("not a wrapper");
      }

      @Override
      public boolean isWrapperFor(Class<?> iface) {
        return false;
      }
    };
  }
}
