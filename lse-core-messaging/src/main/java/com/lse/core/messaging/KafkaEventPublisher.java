package com.lse.core.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URISyntaxException;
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
 * ordering across partitions, emitting conforming CloudEvents 1.0 Kafka binary-mode headers.
 */
public final class KafkaEventPublisher implements EventPublisher, AutoCloseable {

  public static final String DEFAULT_SOURCE = "urn:lse:outbox";
  public static final int DEFAULT_MAX_BLOCK_MS = 5_000;
  public static final int DEFAULT_REQUEST_TIMEOUT_MS = 5_000;
  public static final int DEFAULT_LINGER_MS = 5;
  public static final int DEFAULT_DELIVERY_TIMEOUT_MS = 10_000;

  private static final ObjectMapper HEADERS_MAPPER = new ObjectMapper();

  private final Producer<String, byte[]> producer;
  private final String topic;
  private final String source;

  public KafkaEventPublisher(String bootstrapServers, String topic) {
    this(bootstrapServers, topic, DEFAULT_SOURCE);
  }

  public KafkaEventPublisher(String bootstrapServers, String topic, String source) {
    this(
        createIdempotentProducer(
            Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null"),
            Objects.requireNonNull(topic, "topic must not be null"),
            validateSource(source)),
        topic,
        source);
  }

  public KafkaEventPublisher(Producer<String, byte[]> producer, String topic) {
    this(producer, topic, DEFAULT_SOURCE);
  }

  public KafkaEventPublisher(Producer<String, byte[]> producer, String topic, String source) {
    this.producer = Objects.requireNonNull(producer, "producer must not be null");
    this.topic = Objects.requireNonNull(topic, "topic must not be null");
    this.source = validateSource(source);
  }

  private static String validateSource(String source) {
    Objects.requireNonNull(source, "source must not be null");
    if (source.isBlank()) {
      throw new IllegalArgumentException("CloudEvents source must not be blank");
    }
    try {
      new URI(source);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException("CloudEvents source must be a valid URI-reference", e);
    }
    return source;
  }

  private static Producer<String, byte[]> createIdempotentProducer(
      String bootstrapServers, String topic, String source) {
    Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
    Objects.requireNonNull(topic, "topic must not be null");
    validateSource(source);
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
    props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, Integer.toString(DEFAULT_MAX_BLOCK_MS));
    props.put(
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Integer.toString(DEFAULT_REQUEST_TIMEOUT_MS));
    props.put(ProducerConfig.LINGER_MS_CONFIG, Integer.toString(DEFAULT_LINGER_MS));
    props.put(
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Integer.toString(DEFAULT_DELIVERY_TIMEOUT_MS));
    return new KafkaProducer<>(props);
  }

  @Override
  public void publish(OutboxEvent event) throws InterruptedException, ExecutionException {
    ProducerRecord<String, byte[]> record =
        new ProducerRecord<>(
            topic, event.aggregateId(), event.payloadJson().getBytes(StandardCharsets.UTF_8));
    var headers = record.headers();
    headers.add(
        "content-type", CloudEventEnvelope.JSON_CONTENT_TYPE.getBytes(StandardCharsets.UTF_8));
    headers.add("ce_specversion", CloudEventEnvelope.SPEC_VERSION.getBytes(StandardCharsets.UTF_8));
    headers.add("ce_id", event.id().toString().getBytes(StandardCharsets.UTF_8));
    headers.add("ce_source", source.getBytes(StandardCharsets.UTF_8));
    headers.add("ce_type", event.eventType().getBytes(StandardCharsets.UTF_8));
    headers.add("ce_time", event.createdAt().toString().getBytes(StandardCharsets.UTF_8));
    headers.add("ce_subject", event.aggregateId().getBytes(StandardCharsets.UTF_8));
    if (event.organizationId() != null) {
      headers.add(
          "ce_organizationid", event.organizationId().toString().getBytes(StandardCharsets.UTF_8));
    }
    addTraceHeaders(record, event.headersJson());
    producer.send(record).get();
  }

  private static void addTraceHeaders(ProducerRecord<String, byte[]> record, String headersJson) {
    JsonNode metadata;
    try {
      metadata = HEADERS_MAPPER.readTree(headersJson);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Invalid outbox headers JSON", e);
    }
    if (metadata == null || !metadata.isObject()) {
      throw new IllegalArgumentException("Outbox headers JSON must be an object");
    }

    addHeader(record, metadata, "traceparent", "traceparent");
    addHeader(record, metadata, "X-Correlation-Id", "X-Correlation-Id", "correlationId");
  }

  private static void addHeader(
      ProducerRecord<String, byte[]> record, JsonNode metadata, String kafkaName, String... names) {
    var fields = metadata.fields();
    while (fields.hasNext()) {
      var field = fields.next();
      boolean matches = false;
      for (String name : names) {
        if (field.getKey().equalsIgnoreCase(name)) {
          matches = true;
          break;
        }
      }
      if (matches && field.getValue().isTextual() && !field.getValue().asText().isBlank()) {
        record.headers().add(kafkaName, field.getValue().asText().getBytes(StandardCharsets.UTF_8));
        return;
      }
    }
  }

  @Override
  public void close() {
    producer.close();
  }
}
