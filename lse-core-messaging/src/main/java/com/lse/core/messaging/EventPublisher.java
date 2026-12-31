package com.lse.core.messaging;

/** Outbound event transport SPI implemented by {@link KafkaEventPublisher} or test doubles. */
@FunctionalInterface
public interface EventPublisher {

  /**
   * Publishes {@code event} synchronously (or blocks until broker ack). Must throw on transient
   * failure so {@link OutboxRelay} schedules exponential backoff retry.
   */
  void publish(OutboxEvent event) throws Exception;
}
