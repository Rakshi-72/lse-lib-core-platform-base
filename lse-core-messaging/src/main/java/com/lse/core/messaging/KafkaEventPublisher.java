package com.lse.core.messaging;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Idempotent Kafka {@link EventPublisher} keyed by {@code aggregateId} to preserve per-aggregate
 * ordering across partitions.
 */
public final class KafkaEventPublisher implements EventPublisher, AutoCloseable {

  private final Producer<String, byte[]> producer;
  private final String topic;

  public KafkaEventPublisher(String bootstrapServers, String topic) {
    this(createIdempotentProducer(bootstrapServers), topic);
  }

  public KafkaEventPublisher(Producer<String, byte[]> producer, String topic) {
    this.producer = Objects.requireNonNull(producer, "producer must not be null");
    this.topic = Objects.requireNonNull(topic, "topic must not be null");
  }

  private static Producer<String, byte[]> createIdempotentProducer(String bootstrapServers) {
    Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
    return new KafkaProducer<>(props);
  }

  @Override
  public void publish(OutboxEvent event) throws InterruptedException, ExecutionException {
    ProducerRecord<String, byte[]> record =
        new ProducerRecord<>(
            topic, event.aggregateId(), event.payloadJson().getBytes(StandardCharsets.UTF_8));
    record.headers().add("ce_id", event.id().toString().getBytes(StandardCharsets.UTF_8));
    record.headers().add("ce_type", event.eventType().getBytes(StandardCharsets.UTF_8));
    if (event.organizationId() != null) {
      record
          .headers()
          .add(
              "organizationid", event.organizationId().toString().getBytes(StandardCharsets.UTF_8));
    }
    producer.send(record).get();
  }

  @Override
  public void close() {
    producer.close();
  }
}
