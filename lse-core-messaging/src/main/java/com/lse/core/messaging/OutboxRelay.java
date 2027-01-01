package com.lse.core.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Polling transactional outbox relay with {@code FOR UPDATE SKIP LOCKED}, exponential backoff
 * ({@code 1s, 5s, 30s, 2m, 10m}), DLQ transition at 8 attempts, and {@code lse_outbox_dlq_total}
 * metric (LSE-20).
 */
public final class OutboxRelay {

  private static final Logger LOG = LoggerFactory.getLogger(OutboxRelay.class);

  public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofMillis(500);
  public static final int DEFAULT_BATCH_SIZE = 50;
  public static final int DEFAULT_MAX_ATTEMPTS = 8;
  public static final String DLQ_METRIC_NAME = "lse_outbox_dlq_total";

  public static final List<Duration> BACKOFF_SCHEDULE =
      List.of(
          Duration.ofSeconds(1),
          Duration.ofSeconds(5),
          Duration.ofSeconds(30),
          Duration.ofMinutes(2),
          Duration.ofMinutes(10));

  private final OutboxRepository outboxRepository;
  private final InboxRepository inboxRepository;
  private final EventPublisher publisher;
  private final Clock clock;
  private final int batchSize;
  private final int maxAttempts;
  private final Counter dlqCounter;

  public OutboxRelay(
      OutboxRepository outboxRepository,
      InboxRepository inboxRepository,
      EventPublisher publisher,
      Clock clock,
      MeterRegistry meterRegistry) {
    this(
        outboxRepository,
        inboxRepository,
        publisher,
        clock,
        meterRegistry,
        DEFAULT_BATCH_SIZE,
        DEFAULT_MAX_ATTEMPTS);
  }

  public OutboxRelay(
      OutboxRepository outboxRepository,
      InboxRepository inboxRepository,
      EventPublisher publisher,
      Clock clock,
      MeterRegistry meterRegistry,
      int batchSize,
      int maxAttempts) {
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository");
    this.publisher = Objects.requireNonNull(publisher, "publisher");
    this.clock = Objects.requireNonNull(clock, "clock");
    Objects.requireNonNull(meterRegistry, "meterRegistry");
    if (batchSize <= 0 || maxAttempts <= 0) {
      throw new IllegalArgumentException("batchSize and maxAttempts must be > 0");
    }
    this.batchSize = batchSize;
    this.maxAttempts = maxAttempts;
    this.dlqCounter =
        Counter.builder(DLQ_METRIC_NAME)
            .description("Total outbox events transitioned to dead-lettered state")
            .register(meterRegistry);
  }

  public static Duration backoffForAttempt(int attemptNumber) {
    int idx = Math.max(0, Math.min(attemptNumber - 1, BACKOFF_SCHEDULE.size() - 1));
    return BACKOFF_SCHEDULE.get(idx);
  }

  /**
   * Executes one transactional poll batch against {@code conn}. Caller owns {@code conn} lifecycle;
   * this method commits claimed updates and returns publish/failure counts.
   */
  public RelayResult pollOnce(Connection conn) throws SQLException {
    boolean previousAutoCommit = conn.getAutoCommit();
    conn.setAutoCommit(false);
    int published = 0;
    int retried = 0;
    int deadLettered = 0;
    boolean interrupted = false;
    try {
      Instant now = clock.instant();
      List<OutboxEvent> claimed = outboxRepository.claimBatch(conn, now, batchSize);
      for (OutboxEvent event : claimed) {
        try {
          publisher.publish(event);
          outboxRepository.markPublished(conn, event.id(), clock.instant());
          published++;
        } catch (InterruptedException ex) {
          // Leave the interrupted event untouched, commit already-published rows, and re-interrupt
          // in finally so commit/rollback/setAutoCommit finish cleanly without losing the flag.
          interrupted = true;
          break;
        } catch (Exception ex) {
          Instant failedAt = clock.instant();
          int nextAttempt = event.attemptCount() + 1;
          Duration delay = backoffForAttempt(nextAttempt);
          boolean dlq =
              outboxRepository.markFailed(
                  conn,
                  event.id(),
                  nextAttempt,
                  maxAttempts,
                  failedAt.plus(delay),
                  failedAt,
                  ex.getMessage());
          if (dlq) {
            deadLettered++;
            LOG.error(
                "Outbox event {} ({}) dead-lettered after {} attempts: {}",
                event.id(),
                event.eventType(),
                nextAttempt,
                ex.getMessage());
          } else {
            retried++;
          }
        }
      }
      conn.commit();
      if (deadLettered > 0) {
        dlqCounter.increment(deadLettered);
      }
      return new RelayResult(claimed.size(), published, retried, deadLettered);
    } catch (SQLException | RuntimeException ex) {
      conn.rollback();
      throw ex;
    } finally {
      try {
        conn.setAutoCommit(previousAutoCommit);
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  public PruneResult prune(Connection conn) throws SQLException {
    Instant now = clock.instant();
    int outboxDeleted = outboxRepository.prunePublished(conn, now);
    int inboxDeleted = inboxRepository.pruneProcessed(conn, now);
    return new PruneResult(outboxDeleted, inboxDeleted);
  }

  public record RelayResult(int claimed, int published, int retried, int deadLettered) {}

  public record PruneResult(int outboxDeleted, int inboxDeleted) {}
}
