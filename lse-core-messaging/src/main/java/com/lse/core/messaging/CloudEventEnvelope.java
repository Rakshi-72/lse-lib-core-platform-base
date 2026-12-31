package com.lse.core.messaging;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** CloudEvents 1.0 JSON envelope carrying LSE {@code organizationid} and trace metadata. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record CloudEventEnvelope(
    String specversion,
    UUID id,
    String source,
    String type,
    Instant time,
    String subject,
    String datacontenttype,
    UUID organizationid,
    String correlationid,
    String traceparent,
    JsonNode data) {

  public static final String SPEC_VERSION = "1.0";
  public static final String JSON_CONTENT_TYPE = "application/json";

  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .registerModule(new JavaTimeModule())
          .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  public CloudEventEnvelope {
    Objects.requireNonNull(id, "id must not be null");
    Objects.requireNonNull(source, "source must not be null");
    Objects.requireNonNull(type, "type must not be null");
    Objects.requireNonNull(time, "time must not be null");
    Objects.requireNonNull(data, "data must not be null");
    if (source.isBlank()) {
      throw new IllegalArgumentException("CloudEvents source must not be blank");
    }
    try {
      new URI(source);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException("CloudEvents source must be a valid URI-reference", e);
    }
    if (type.isBlank()) {
      throw new IllegalArgumentException("CloudEvents type must not be blank");
    }
    if (specversion == null || specversion.isBlank()) {
      specversion = SPEC_VERSION;
    }
    if (!SPEC_VERSION.equals(specversion)) {
      throw new IllegalArgumentException("Unsupported CloudEvents specversion: " + specversion);
    }
    if (datacontenttype == null || datacontenttype.isBlank()) {
      datacontenttype = JSON_CONTENT_TYPE;
    }
  }

  public static CloudEventEnvelope of(
      UUID id,
      String source,
      String type,
      Instant time,
      String subject,
      UUID organizationId,
      String correlationId,
      String traceParent,
      JsonNode data) {
    return new CloudEventEnvelope(
        SPEC_VERSION,
        id,
        source,
        type,
        time,
        subject,
        JSON_CONTENT_TYPE,
        organizationId,
        correlationId,
        traceParent,
        data);
  }

  public byte[] toJsonBytes() {
    try {
      return MAPPER.writeValueAsBytes(this);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize CloudEventEnvelope " + id, e);
    }
  }

  public static CloudEventEnvelope fromJsonBytes(byte[] bytes) {
    try {
      return MAPPER.readValue(bytes, CloudEventEnvelope.class);
    } catch (IOException e) {
      throw new IllegalArgumentException("Failed to deserialize CloudEventEnvelope", e);
    }
  }
}
