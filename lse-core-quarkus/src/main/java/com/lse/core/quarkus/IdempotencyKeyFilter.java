package com.lse.core.quarkus;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.IdempotencyDecision;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.PayloadHasher;
import com.lse.core.kernel.ProblemDetail;
import jakarta.annotation.Priority;
import jakarta.inject.Inject;
import jakarta.ws.rs.Priorities;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.container.ResourceInfo;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.Provider;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.UUID;

/**
 * Enforces {@code Idempotency-Key} on {@code POST}/{@code PUT}/{@code PATCH}/{@code DELETE} unless
 * the method or resource class is annotated with {@link NonIdempotent} (ADR-006).
 */
@Provider
@Priority(Priorities.USER)
public class IdempotencyKeyFilter implements ContainerRequestFilter, ContainerResponseFilter {

  public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
  public static final String REPLAYED_HEADER = "X-Idempotent-Replay";
  private static final Set<String> MUTATING_METHODS = Set.of("POST", "PUT", "PATCH", "DELETE");

  private static final String PROP_SCOPE = "lse.idempotency.scope";
  private static final String PROP_HASH = "lse.idempotency.hash";
  private static final String PROP_REPLAY = "lse.idempotency.replayed";

  private final IdempotencyEvaluator evaluator;
  private final ObjectMapper objectMapper;

  @Context ResourceInfo resourceInfo;

  @Inject
  public IdempotencyKeyFilter(IdempotencyEvaluator evaluator, ObjectMapper objectMapper) {
    this.evaluator = evaluator;
    this.objectMapper = objectMapper;
  }

  @Override
  public void filter(ContainerRequestContext requestContext) throws IOException {
    String method = requestContext.getMethod().toUpperCase();
    if (!MUTATING_METHODS.contains(method) || isOptedOut()) {
      return;
    }

    String path = requestContext.getUriInfo().getPath();
    String traceId =
        CorrelationIdFilter.resolveCorrelationId(
            requestContext.getHeaderString(CorrelationIdFilter.CORRELATION_HEADER),
            requestContext.getHeaderString(CorrelationIdFilter.TRACEPARENT_HEADER));

    String key = requestContext.getHeaderString(IDEMPOTENCY_KEY_HEADER);
    if (key == null || key.isBlank()) {
      abort(
          requestContext,
          ProblemDetail.of(
              CoreErrorCode.IDEMPOTENCY_KEY_REQUIRED,
              "Missing required Idempotency-Key header on " + method + " /" + path,
              path,
              traceId));
      return;
    }

    byte[] bodyBytes = requestContext.getEntityStream().readAllBytes();
    requestContext.setEntityStream(new ByteArrayInputStream(bodyBytes));
    String payloadHash = PayloadHasher.sha256Hex(bodyBytes);

    UUID orgId = tryParseUuid(requestContext.getHeaderString(ActorContextHeaders.HEADER_ORG_ID));
    String principalId = requestContext.getHeaderString(ActorContextHeaders.HEADER_ACTOR_ID);
    if (principalId == null || principalId.isBlank()) {
      principalId = "anonymous";
    }
    IdempotencyKeyScope scope =
        new IdempotencyKeyScope(orgId, principalId, method + " /" + path, key);

    IdempotencyDecision decision = evaluator.evaluate(scope, payloadHash);
    switch (decision) {
      case IdempotencyDecision.Proceed _ -> {
        requestContext.setProperty(PROP_SCOPE, scope);
        requestContext.setProperty(PROP_HASH, payloadHash);
      }
      case IdempotencyDecision.Replay r -> {
        requestContext.setProperty(PROP_REPLAY, Boolean.TRUE);
        requestContext.abortWith(
            Response.status(r.status())
                .type(r.contentType())
                .header(REPLAYED_HEADER, "true")
                .entity(r.body())
                .build());
      }
      case IdempotencyDecision.Conflict c ->
          abort(
              requestContext,
              ProblemDetail.of(
                  CoreErrorCode.IDEMPOTENCY_KEY_REUSED_DIFFERENT_PAYLOAD,
                  c.message(),
                  path,
                  traceId));
    }
  }

  @Override
  public void filter(
      ContainerRequestContext requestContext, ContainerResponseContext responseContext) {
    if (Boolean.TRUE.equals(requestContext.getProperty(PROP_REPLAY))) {
      return;
    }
    Object scopeObj = requestContext.getProperty(PROP_SCOPE);
    Object hashObj = requestContext.getProperty(PROP_HASH);
    if (!(scopeObj instanceof IdempotencyKeyScope scope) || !(hashObj instanceof String hash)) {
      return;
    }
    int status = responseContext.getStatus();
    if (status >= 500) {
      return;
    }
    String contentType =
        responseContext.getMediaType() != null
            ? responseContext.getMediaType().toString()
            : MediaType.APPLICATION_JSON;
    String body = serializeEntity(responseContext.getEntity());
    evaluator.recordResponse(scope, hash, status, body, contentType);
  }

  private boolean isOptedOut() {
    if (resourceInfo == null) {
      return false;
    }
    Method m = resourceInfo.getResourceMethod();
    if (m != null && m.isAnnotationPresent(NonIdempotent.class)) {
      return true;
    }
    Class<?> c = resourceInfo.getResourceClass();
    return c != null && c.isAnnotationPresent(NonIdempotent.class);
  }

  private String serializeEntity(Object entity) {
    if (entity == null) {
      return "";
    }
    if (entity instanceof String s) {
      return s;
    }
    if (entity instanceof byte[] bytes) {
      return new String(bytes, StandardCharsets.UTF_8);
    }
    try {
      return objectMapper.writeValueAsString(entity);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize idempotent response body", e);
    }
  }

  private static UUID tryParseUuid(String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    try {
      return UUID.fromString(raw.trim());
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static void abort(ContainerRequestContext ctx, ProblemDetail problem) {
    ctx.abortWith(
        Response.status(problem.status()).type(ProblemDetail.MEDIA_TYPE).entity(problem).build());
  }
}
