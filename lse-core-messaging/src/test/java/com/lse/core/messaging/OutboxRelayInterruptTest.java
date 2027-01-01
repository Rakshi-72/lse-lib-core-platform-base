package com.lse.core.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.lse.core.kernel.LseClock;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class OutboxRelayInterruptTest {

  private static final Instant T0 = Instant.parse("2027-01-01T10:00:00Z");
  private static final UUID EVENT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
  private static final UUID ORG_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");

  @Test
  void restoresInterruptFlagEvenWhenCommitFails() {
    AtomicBoolean rolledBack = new AtomicBoolean(false);
    AtomicBoolean autoCommitRestored = new AtomicBoolean(false);
    AtomicBoolean commitAttempted = new AtomicBoolean(false);

    Connection conn = stubConnection(commitAttempted, rolledBack, autoCommitRestored);
    OutboxRelay relay =
        new OutboxRelay(
            new OutboxRepository(),
            new InboxRepository(),
            event -> {
              assertThat(Thread.currentThread().isInterrupted()).isFalse();
              throw new InterruptedException("shutdown");
            },
            LseClock.fixed(T0),
            new SimpleMeterRegistry());

    try {
      assertThatThrownBy(() -> relay.pollOnce(conn))
          .isInstanceOf(SQLException.class)
          .hasMessage("simulated commit failure");
      assertThat(commitAttempted).isTrue();
      assertThat(rolledBack).isTrue();
      assertThat(autoCommitRestored).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  private static Connection stubConnection(
      AtomicBoolean commitAttempted, AtomicBoolean rolledBack, AtomicBoolean autoCommitRestored) {
    ResultSet rs = stubSingleEventResultSet();
    PreparedStatement ps =
        (PreparedStatement)
            Proxy.newProxyInstance(
                OutboxRelayInterruptTest.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (proxy, method, args) ->
                    switch (method.getName()) {
                      case "executeQuery" -> rs;
                      case "close", "setTimestamp", "setInt" -> null;
                      default -> defaultValue(method.getReturnType());
                    });

    return (Connection)
        Proxy.newProxyInstance(
            OutboxRelayInterruptTest.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "getAutoCommit" -> true;
                  case "setAutoCommit" -> {
                    if (Boolean.TRUE.equals(args[0])) {
                      autoCommitRestored.set(true);
                    }
                    yield null;
                  }
                  case "prepareStatement" -> ps;
                  case "commit" -> {
                    commitAttempted.set(true);
                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                    throw new SQLException("simulated commit failure");
                  }
                  case "rollback" -> {
                    rolledBack.set(true);
                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                    yield null;
                  }
                  default -> defaultValue(method.getReturnType());
                });
  }

  private static ResultSet stubSingleEventResultSet() {
    AtomicBoolean delivered = new AtomicBoolean(false);
    return (ResultSet)
        Proxy.newProxyInstance(
            OutboxRelayInterruptTest.class.getClassLoader(),
            new Class<?>[] {ResultSet.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "next" -> delivered.compareAndSet(false, true);
                  case "getObject" -> Integer.valueOf(1).equals(args[0]) ? EVENT_ID : ORG_ID;
                  case "getString" ->
                      switch ((Integer) args[0]) {
                        case 2 -> "booking";
                        case 3 -> "booking-intr";
                        case 4 -> "com.lse.booking.intr.v1";
                        case 5, 6 -> "{}";
                        default -> "";
                      };
                  case "getTimestamp" -> Timestamp.from(T0);
                  case "getInt" -> 0;
                  case "close" -> null;
                  default -> defaultValue(method.getReturnType());
                });
  }

  private static Object defaultValue(Class<?> type) {
    if (!type.isPrimitive()) {
      return null;
    }
    if (type == boolean.class) {
      return false;
    }
    if (type == int.class) {
      return 0;
    }
    if (type == long.class) {
      return 0L;
    }
    return null;
  }
}
