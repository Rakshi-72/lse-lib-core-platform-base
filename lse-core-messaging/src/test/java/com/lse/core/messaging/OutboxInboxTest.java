package com.lse.core.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lse.core.kernel.LseClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class OutboxInboxTest {

  private static final UUID ORG_A = UUID.fromString("11111111-1111-1111-1111-111111111111");
  private static final Instant T0 = Instant.parse("2026-12-31T10:00:00Z");

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.9.0"))
          // Testcontainers 2.0.5 defaults CONTROLLER://0.0.0.0:9094, which Kafka 3.9 rejects.
          .withEnv(
              "KAFKA_LISTENERS",
              "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://localhost:9094");

  @Test
  void cloudEventRoundTripsAndBackoffScheduleMatchesSpec() throws IOException {
    var data = new ObjectMapper().readTree("{\"bookingId\":\"b-1\"}");
    UUID eventId = UUID.randomUUID();
    CloudEventEnvelope env =
        CloudEventEnvelope.of(
            eventId,
            "lse-ms-edsoa-core-booking-service",
            "com.lse.booking.created.v1",
            T0,
            "b-1",
            ORG_A,
            "corr-1",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            data);
    CloudEventEnvelope decoded = CloudEventEnvelope.fromJsonBytes(env.toJsonBytes());
    assertThat(decoded).isEqualTo(env);
    assertThat(decoded.organizationid()).isEqualTo(ORG_A);
    assertThat(decoded.specversion()).isEqualTo("1.0");

    assertThat(OutboxRelay.backoffForAttempt(1)).isEqualTo(Duration.ofSeconds(1));
    assertThat(OutboxRelay.backoffForAttempt(2)).isEqualTo(Duration.ofSeconds(5));
    assertThat(OutboxRelay.backoffForAttempt(3)).isEqualTo(Duration.ofSeconds(30));
    assertThat(OutboxRelay.backoffForAttempt(4)).isEqualTo(Duration.ofMinutes(2));
    assertThat(OutboxRelay.backoffForAttempt(5)).isEqualTo(Duration.ofMinutes(10));
    assertThat(OutboxRelay.backoffForAttempt(8)).isEqualTo(Duration.ofMinutes(10));

    org.assertj.core.api.Assertions.assertThatThrownBy(() ->
            CloudEventEnvelope.of(
                eventId, "", "com.lse.booking.created.v1", T0, "b-1", ORG_A, null, null, data))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(() ->
            CloudEventEnvelope.of(
                eventId,
                "bad source",
                "com.lse.booking.created.v1",
                T0,
                "b-1",
                ORG_A,
                null,
                null,
                data))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(() ->
            CloudEventEnvelope.of(eventId, "/bookings", " ", T0, "b-1", ORG_A, null, null, data))
        .isInstanceOf(IllegalArgumentException.class);
    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> new KafkaEventPublisher("localhost:9092", "lse.test.v1", "bad source"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void outboxRelayPublishesToKafkaHandlesDlqInterruptPrunesAndInboxDedupes() throws Exception {
    String ddl =
        new String(
            OutboxInboxTest.class
                .getClassLoader()
                .getResourceAsStream("db/migration/V0001__platform_outbox_inbox.sql")
                .readAllBytes(),
            StandardCharsets.UTF_8);

    OutboxRepository outboxRepo = new OutboxRepository();
    InboxRepository inboxRepo = new InboxRepository();
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    String topic = "lse.platform.test.v1";

    try (Connection conn =
        DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword())) {
      try (Statement st = conn.createStatement()) {
        st.execute(ddl);
      }

      // 1. Insert event and relay to real Kafka container
      UUID okEventId = UUID.randomUUID();
      OutboxEvent okEvent =
          new OutboxEvent(
              okEventId,
              "booking",
              "booking-123",
              "com.lse.booking.created.v1",
              "{\"bookingId\":\"booking-123\"}",
              "{\"traceparent\":\"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\",\"X-Correlation-Id\":\"corr-1\"}",
              ORG_A,
              T0,
              0);
      outboxRepo.insert(conn, okEvent);

      try (KafkaEventPublisher publisher =
          new KafkaEventPublisher(
              KAFKA.getBootstrapServers(), topic, "lse-ms-edsoa-core-booking-service")) {
        OutboxRelay relay =
            new OutboxRelay(outboxRepo, inboxRepo, publisher, LseClock.fixed(T0), meters);
        OutboxRelay.RelayResult res = relay.pollOnce(conn);
        assertThat(res).isEqualTo(new OutboxRelay.RelayResult(1, 1, 0, 0));
      }

      // Consume and verify partition key + conforming CloudEvents binary-mode headers
      Properties cProps = new Properties();
      cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
      cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "lse-test-consumer");
      cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
      cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
      cProps.put(
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
      try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(cProps)) {
        consumer.subscribe(Collections.singletonList(topic));
        ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(10));
        assertThat(records.count()).isEqualTo(1);
        var rec = records.iterator().next();
        assertThat(rec.key()).isEqualTo("booking-123");
        assertThat(
                new String(
                    rec.headers().lastHeader("ce_specversion").value(), StandardCharsets.UTF_8))
            .isEqualTo("1.0");
        assertThat(
                new String(rec.headers().lastHeader("ce_source").value(), StandardCharsets.UTF_8))
            .isEqualTo("lse-ms-edsoa-core-booking-service");
        assertThat(
                new String(
                    rec.headers().lastHeader("content-type").value(), StandardCharsets.UTF_8))
            .isEqualTo("application/json");
        assertThat(
                new String(
                    rec.headers().lastHeader("ce_organizationid").value(), StandardCharsets.UTF_8))
            .isEqualTo(ORG_A.toString());
        assertThat(
                new String(
                    rec.headers().lastHeader("traceparent").value(), StandardCharsets.UTF_8))
            .isEqualTo("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        assertThat(
                new String(
                    rec.headers().lastHeader("X-Correlation-Id").value(), StandardCharsets.UTF_8))
            .isEqualTo("corr-1");
      }

      // 2. Inbox dedupe across 3x redelivery
      assertThat(inboxRepo.tryMarkProcessed(conn, "grp-booking", okEventId, T0)).isTrue();
      assertThat(inboxRepo.tryMarkProcessed(conn, "grp-booking", okEventId, T0)).isFalse();
      assertThat(inboxRepo.tryMarkProcessed(conn, "grp-booking", okEventId, T0)).isFalse();

      // 2b. InterruptedException leaves event untouched (0 attempts) and restores interrupt flag
      UUID intrEventId = UUID.randomUUID();
      outboxRepo.insert(
          conn,
          new OutboxEvent(
              intrEventId,
              "booking",
              "booking-intr",
              "com.lse.booking.intr.v1",
              "{}",
              "{}",
              ORG_A,
              T0,
              0));
      OutboxRelay interruptingRelay =
          new OutboxRelay(
              outboxRepo,
              inboxRepo,
              event -> {
                throw new InterruptedException("shutdown");
              },
              LseClock.fixed(T0),
              meters);
      try {
        OutboxRelay.RelayResult intrRes = interruptingRelay.pollOnce(conn);
        assertThat(intrRes).isEqualTo(new OutboxRelay.RelayResult(1, 0, 0, 0));
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
      } finally {
        Thread.interrupted();
      }
      try (Statement st = conn.createStatement();
          ResultSet rs =
              st.executeQuery(
                  "SELECT attempt_count, dead_lettered_at FROM outbox_event WHERE id = '"
                      + intrEventId
                      + "'")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt(1)).isZero();
        assertThat(rs.getTimestamp(2)).isNull();
      }
      try (Statement st = conn.createStatement()) {
        st.execute("DELETE FROM outbox_event WHERE id = '" + intrEventId + "'");
      }

      // 3. Failing relay retries with backoff and dead-letters at 8th attempt + increments metric
      UUID dlqEventId = UUID.randomUUID();
      outboxRepo.insert(
          conn,
          new OutboxEvent(
              dlqEventId,
              "booking",
              "booking-fail",
              "com.lse.booking.failed.v1",
              "{}",
              "{}",
              ORG_A,
              T0,
              0));

      AtomicReference<Instant> nowRef = new AtomicReference<>(T0);
      Clock steppingClock =
          new Clock() {
            @Override
            public ZoneOffset getZone() {
              return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(java.time.ZoneId zone) {
              return this;
            }

            @Override
            public Instant instant() {
              return nowRef.get();
            }
          };
      OutboxRelay failingRelay =
          new OutboxRelay(
              outboxRepo,
              inboxRepo,
              event -> {
                throw new RuntimeException("broker down");
              },
              steppingClock,
              meters);

      for (int attempt = 1; attempt < OutboxRelay.DEFAULT_MAX_ATTEMPTS; attempt++) {
        OutboxRelay.RelayResult r = failingRelay.pollOnce(conn);
        assertThat(r.retried()).isEqualTo(1);
        assertThat(r.deadLettered()).isZero();
        nowRef.set(nowRef.get().plus(OutboxRelay.backoffForAttempt(attempt)).plusSeconds(1));
      }
      OutboxRelay.RelayResult finalRes = failingRelay.pollOnce(conn);
      assertThat(finalRes.deadLettered()).isEqualTo(1);
      assertThat(meters.counter(OutboxRelay.DLQ_METRIC_NAME).count()).isEqualTo(1.0);

      // 3b. Slow failing publish computes backoff from failure time, not batch start time
      UUID slowEventId = UUID.randomUUID();
      Instant batchStart = T0.plus(Duration.ofHours(1));
      outboxRepo.insert(
          conn,
          new OutboxEvent(
              slowEventId,
              "booking",
              "booking-slow",
              "com.lse.booking.slow.v1",
              "{}",
              "{}",
              ORG_A,
              batchStart,
              0));
      AtomicReference<Instant> slowClockRef = new AtomicReference<>(batchStart);
      Clock slowClock =
          new Clock() {
            @Override
            public ZoneOffset getZone() {
              return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(java.time.ZoneId zone) {
              return this;
            }

            @Override
            public Instant instant() {
              return slowClockRef.get();
            }
          };
      OutboxRelay slowRelay =
          new OutboxRelay(
              outboxRepo,
              inboxRepo,
              event -> {
                slowClockRef.set(batchStart.plusSeconds(10));
                throw new RuntimeException("timeout");
              },
              slowClock,
              meters);
      slowRelay.pollOnce(conn);
      try (Statement st = conn.createStatement();
          ResultSet rs =
              st.executeQuery(
                  "SELECT next_attempt_at FROM outbox_event WHERE id = '" + slowEventId + "'")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getTimestamp(1).toInstant()).isEqualTo(batchStart.plusSeconds(11));
      }
      try (Statement st = conn.createStatement()) {
        st.execute("DELETE FROM outbox_event WHERE id = '" + slowEventId + "'");
      }

      try (Statement st = conn.createStatement();
          ResultSet rs =
              st.executeQuery(
                  "SELECT dead_lettered_at, attempt_count FROM outbox_event WHERE id = '"
                      + dlqEventId
                      + "'")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getTimestamp(1)).isNotNull();
        assertThat(rs.getInt(2)).isEqualTo(8);
      }

      // 4. Retention pruning deletes published outbox > 7d and inbox > 30d
      OutboxRelay pruneRelay =
          new OutboxRelay(
              outboxRepo,
              inboxRepo,
              event -> {},
              LseClock.fixed(T0.plus(Duration.ofDays(31))),
              meters);
      OutboxRelay.PruneResult pruned = pruneRelay.prune(conn);
      assertThat(pruned.outboxDeleted()).isEqualTo(1);
      assertThat(pruned.inboxDeleted()).isEqualTo(1);
    }
  }
}
