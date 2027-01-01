package com.lse.core.quarkus;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lse.core.kernel.ActorContext;
import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.IdempotencyDecision;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.PayloadHasher;
import com.lse.core.kernel.ProblemDetail;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Instance;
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
import jakarta.ws.rs.core.UriInfo;
import jakarta.ws.rs.ext.Provider;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Enforces {@code Idempotency-Key} on {@code POST}/{@code PUT}/{@code PATCH}/{@code DELETE} unless
 * the method or resource class is annotated with {@link NonIdempotent} (ADR-006).
 *
 * <p>Requires an {@link IdempotencyStore} CDI bean supplied by the consuming service. Actor
 * identity comes from the authenticated JAX-RS security context; tenant selection is validated
 * through {@link TenantMembershipResolver}. Unauthenticated mutating requests fail closed rather
 * than sharing an anonymous idempotency scope. Canonicalized query parameters are included in the
 * request fingerprint, and response caching vs. claim release follows {@link
 * IdempotencyResponsePolicy}.
 */
@Provider
@Priority(Priorities.USER)
public class IdempotencyKeyFilter implements ContainerRequestFilter, ContainerResponseFilter {

  public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
  public static final String REPLAYED_HEADER = "X-Idempotent-Replay";
  private static final Set<String> MUTATING_METHODS = Set.of("POST", "PUT", "PATCH", "DELETE");
  private static final Set<String> SKIPPED_REPLAY_HEADERS =
      Set.of(
          "content-type",
          "content-length",
          "transfer-encoding",
          "connection",
          "date",
          "server",
          "keep-alive",
          "proxy-authenticate",
          "proxy-authorization",
          "te",
          "trailer",
          "upgrade",
          "set-cookie",
          REPLAYED_HEADER.toLowerCase(Locale.ROOT),
          CorrelationIdFilter.CORRELATION_HEADER.toLowerCase(Locale.ROOT));

  private static final String PROP_SCOPE = "lse.idempotency.scope";
  private static final String PROP_HASH = "lse.idempotency.hash";
  private static final String PROP_REPLAY = "lse.idempotency.replayed";
  private static final String PROP_RECORDING = "lse.idempotency.recording";

  private final IdempotencyEvaluator evaluator;
  private final ObjectMapper objectMapper;

  @Context ResourceInfo resourceInfo;

  @Inject Instance<TenantMembershipResolver> membershipResolvers;
  @Inject Instance<TrustedActorContextResolver> trustedActorResolvers;

  @Inject
  public IdempotencyKeyFilter(IdempotencyEvaluator evaluator, ObjectMapper objectMapper) {
    this.evaluator = evaluator;
    this.objectMapper = objectMapper;
  }

  @Override
  public void filter(ContainerRequestContext requestContext) throws IOException {
    String method = requestContext.getMethod().toUpperCase(Locale.ROOT);
    if (!MUTATING_METHODS.contains(method) || isOptedOut()) {
      return;
    }

    UriInfo uriInfo = requestContext.getUriInfo();
    String path = uriInfo.getPath();
    String rawQuery =
        uriInfo.getRequestUri() != null ? uriInfo.getRequestUri().getRawQuery() : null;
    String traceId = resolveTraceId(requestContext);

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

    ActorContext actor =
        new ActorContextResolver(
                membershipResolvers != null && membershipResolvers.isResolvable()
                    ? membershipResolvers.get()
                    : null,
                trustedActorResolvers != null && trustedActorResolvers.isResolvable()
                    ? trustedActorResolvers.get()
                    : null)
            .resolve(
                requestContext.getSecurityContext(),
                requestContext.getHeaderString(ActorContextResolver.TENANT_ID_HEADER),
                captureActorHeaders(requestContext));

    byte[] bodyBytes = requestContext.getEntityStream().readAllBytes();
    requestContext.setEntityStream(new ByteArrayInputStream(bodyBytes));
    String payloadHash = PayloadHasher.requestFingerprint(rawQuery, bodyBytes);

    IdempotencyKeyScope scope =
        new IdempotencyKeyScope(
            actor.organizationId().orElse(null),
            actor.actorType() + ":" + actor.auditActorId(),
            method + " /" + path,
            key);

    IdempotencyDecision decision = evaluator.evaluate(scope, payloadHash);
    switch (decision) {
      case IdempotencyDecision.Proceed _ -> {
        requestContext.setProperty(PROP_SCOPE, scope);
        requestContext.setProperty(PROP_HASH, payloadHash);
      }
      case IdempotencyDecision.Replay r -> {
        requestContext.setProperty(PROP_REPLAY, Boolean.TRUE);
        Response.ResponseBuilder builder =
            Response.status(r.status())
                .type(r.contentType())
                .header(REPLAYED_HEADER, "true")
                .entity(r.body());
        r.headers()
            .forEach((name, values) -> {
              for (String v : values) {
                builder.header(name, v);
              }
            });
        requestContext.abortWith(builder.build());
      }
      case IdempotencyDecision.InProgress ip ->
          abort(
              requestContext,
              ProblemDetail.of(
                  CoreErrorCode.IDEMPOTENCY_KEY_IN_PROGRESS, ip.message(), path, traceId));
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
    if (Boolean.TRUE.equals(requestContext.getProperty(PROP_REPLAY))
        || Boolean.TRUE.equals(requestContext.getProperty(PROP_RECORDING))) {
      return;
    }
    Object scopeObj = requestContext.getProperty(PROP_SCOPE);
    Object hashObj = requestContext.getProperty(PROP_HASH);
    if (!(scopeObj instanceof IdempotencyKeyScope scope) || !(hashObj instanceof String hash)) {
      return;
    }
    int status = responseContext.getStatus();
    if (!IdempotencyResponsePolicy.forStatus(status).shouldCache()) {
      evaluator.release(scope, hash);
      return;
    }
    // Mark recording before serialization/storage so a failure here keeps the claim reserved
    // instead of letting a 500 error re-enter the filter and trigger release() for a completed
    // command.
    requestContext.setProperty(PROP_RECORDING, Boolean.TRUE);
    String contentType =
        responseContext.getMediaType() != null
            ? responseContext.getMediaType().toString()
            : MediaType.APPLICATION_JSON;
    byte[] body = serializeEntity(responseContext.getEntity());
    Map<String, List<String>> replayHeaders = captureReplayableHeaders(responseContext);
    evaluator.recordResponse(scope, hash, status, body, contentType, replayHeaders);
  }

  private static String resolveTraceId(ContainerRequestContext requestContext) {
    Object existing = requestContext.getProperty(CorrelationIdFilter.MDC_CORRELATION_ID);
    if (existing instanceof String s && !s.isBlank()) {
      return s;
    }
    return CorrelationIdFilter.resolveCorrelationId(
        requestContext.getHeaderString(CorrelationIdFilter.CORRELATION_HEADER),
        requestContext.getHeaderString(CorrelationIdFilter.TRACEPARENT_HEADER));
  }

  private static Map<String, String> captureActorHeaders(ContainerRequestContext requestContext) {
    Map<String, String> headers = new LinkedHashMap<>();
    for (String name :
        List.of(
            ActorContextHeaders.HEADER_ACTOR_TYPE,
            ActorContextHeaders.HEADER_ACTOR_ID,
            ActorContextHeaders.HEADER_ORG_ID,
            ActorContextHeaders.HEADER_ROLES,
            ActorContextHeaders.HEADER_SUPPORT_TICKET,
            ActorContextHeaders.HEADER_SUPPORT_EXPIRES)) {
      String value = requestContext.getHeaderString(name);
      if (value != null) {
        headers.put(name, value);
      }
    }
    return Map.copyOf(headers);
  }

  private static Map<String, List<String>> captureReplayableHeaders(
      ContainerResponseContext responseContext) {
    Map<String, List<String>> captured = new LinkedHashMap<>();
    if (responseContext.getStringHeaders() == null) {
      return Map.of();
    }
    responseContext
        .getStringHeaders()
        .forEach((name, values) -> {
          if (name != null
              && values != null
              && !values.isEmpty()
              && !SKIPPED_REPLAY_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
            captured.put(name, List.copyOf(values));
          }
        });
    return captured;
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

  private byte[] serializeEntity(Object entity) {
    if (entity == null) {
      return new byte[0];
    }
    if (entity instanceof byte[] bytes) {
      return bytes.clone();
    }
    if (entity instanceof String s) {
      return s.getBytes(StandardCharsets.UTF_8);
    }
    try {
      return objectMapper.writeValueAsBytes(entity);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize idempotent response body", e);
    }
  }

  private static void abort(ContainerRequestContext ctx, ProblemDetail problem) {
    ctx.abortWith(
        Response.status(problem.status()).type(ProblemDetail.MEDIA_TYPE).entity(problem).build());
  }
}
