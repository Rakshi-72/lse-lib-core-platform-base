package com.lse.core.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.lse.core.kernel.ActorContext;
import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.IdempotencyDecision;
import com.lse.core.kernel.IdempotencyKeyScope;
import com.lse.core.kernel.LseClock;
import com.lse.core.kernel.PayloadHasher;
import com.lse.core.kernel.ProblemDetail;
import com.lse.core.kernel.Role;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.core.UriInfo;
import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.security.Principal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class QuarkusPrimitivesTest {

  private static final Instant T0 = Instant.parse("2026-12-31T10:00:00Z");
  private static final UUID ORG_A = UUID.fromString("11111111-1111-1111-1111-111111111111");
  private static final UUID ORG_B = UUID.fromString("33333333-3333-3333-3333-333333333333");
  private static final UUID USER_1 = UUID.fromString("22222222-2222-2222-2222-222222222222");

  @Test
  void idempotencyEvaluatorHandlesAtomicClaimReplayBinaryHeadersConflictAndExpiry() {
    Clock clock = LseClock.fixed(T0);
    InMemoryIdempotencyStore store = new InMemoryIdempotencyStore(clock);
    IdempotencyEvaluator evaluator =
        new IdempotencyEvaluator(store, clock, IdempotencyStore.DEFAULT_TTL);

    assertThatThrownBy(() -> new IdempotencyEvaluator(store, clock, Duration.ofHours(23)))
        .isInstanceOf(IllegalArgumentException.class);

    IdempotencyKeyScope scopeA =
        new IdempotencyKeyScope(ORG_A, USER_1.toString(), "POST /v1/holds", "idem-1");
    IdempotencyKeyScope scopeB =
        new IdempotencyKeyScope(ORG_B, USER_1.toString(), "POST /v1/holds", "idem-1");
    String hash1 = PayloadHasher.sha256Hex("{\"qty\":2}");
    String hash2 = PayloadHasher.sha256Hex("{\"qty\":3}");
    byte[] binaryBody = new byte[] {(byte) 0x80, (byte) 0xff, 0x41};
    Map<String, List<String>> headers = Map.of("Location", List.of("/v1/holds/h1"));

    // First request atomically claims; concurrent duplicate returns InProgress; different hash
    // Conflicts.
    assertThat(evaluator.evaluate(scopeA, hash1)).isInstanceOf(IdempotencyDecision.Proceed.class);
    assertThat(evaluator.evaluate(scopeA, hash1))
        .isInstanceOf(IdempotencyDecision.InProgress.class);
    assertThat(evaluator.evaluate(scopeA, hash2)).isInstanceOf(IdempotencyDecision.Conflict.class);

    // Releasing an in-progress claim allows retry to proceed again.
    evaluator.release(scopeA, hash1);
    assertThat(evaluator.evaluate(scopeA, hash1)).isInstanceOf(IdempotencyDecision.Proceed.class);

    evaluator.recordResponse(scopeA, hash1, 201, binaryBody, "application/octet-stream", headers);

    // Releasing after completion must never delete completed outcome.
    evaluator.release(scopeA, hash1);

    // Same key + same payload replays lossless bytes and headers identically.
    assertThat(evaluator.evaluate(scopeA, hash1))
        .isEqualTo(
            new IdempotencyDecision.Replay(201, binaryBody, "application/octet-stream", headers));

    // Same key + different payload rejects with Conflict (409).
    assertThat(evaluator.evaluate(scopeA, hash2)).isInstanceOf(IdempotencyDecision.Conflict.class);

    // Different tenant with same key stays isolated.
    assertThat(evaluator.evaluate(scopeB, hash2)).isInstanceOf(IdempotencyDecision.Proceed.class);

    // After 24h TTL expires, key may proceed again.
    InMemoryIdempotencyStore expiredStore =
        new InMemoryIdempotencyStore(LseClock.fixed(T0.plus(Duration.ofHours(25))));
    expiredStore.save(scopeA, store.find(scopeA).orElseThrow());
    assertThat(expiredStore.find(scopeA)).isEmpty();
  }

  @Test
  void actorContextHeadersRoundTripCaseInsensitivelyAndUseRootLocale() {
    ActorContext.TenantActor tenant =
        new ActorContext.TenantActor(ORG_A, USER_1, Set.of(Role.OWNER, Role.FINANCE));
    assertThat(ActorContextHeaders.fromHeaders(ActorContextHeaders.toHeaders(tenant), T0))
        .isEqualTo(tenant);

    Locale previous = Locale.getDefault();
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"));
      Map<String, String> lowerHeaders =
          Map.of(
              "x-lse-actor-type",
              "tenant",
              "x-lse-organization-id",
              ORG_A.toString(),
              "x-lse-actor-id",
              USER_1.toString(),
              "x-lse-actor-roles",
              "admin");
      assertThat(ActorContextHeaders.fromHeaders(lowerHeaders, T0))
          .isEqualTo(new ActorContext.TenantActor(ORG_A, USER_1, Set.of(Role.ADMIN)));
    } finally {
      Locale.setDefault(previous);
    }

    ActorContext.ConsumerActor consumer = new ActorContext.ConsumerActor(USER_1);
    assertThat(ActorContextHeaders.fromHeaders(ActorContextHeaders.toHeaders(consumer), T0))
        .isEqualTo(consumer);

    ActorContext.PlatformSupportActor support =
        new ActorContext.PlatformSupportActor(USER_1, ORG_A, "INC-7", T0.plusSeconds(300));
    Map<String, String> supportHeaders = ActorContextHeaders.toHeaders(support);
    assertThat(ActorContextHeaders.fromHeaders(supportHeaders, T0)).isEqualTo(support);
    assertThatThrownBy(() -> ActorContextHeaders.fromHeaders(supportHeaders, T0.plusSeconds(301)))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.TENANT_ACCESS_DENIED);

    ActorContext.SystemJob job = new ActorContext.SystemJob("relay-prune");
    assertThat(ActorContextHeaders.fromHeaders(ActorContextHeaders.toHeaders(job), T0))
        .isEqualTo(job);

    assertThatThrownBy(
            () -> ActorContextHeaders.fromHeaders(Map.of("X-LSE-Actor-Type", "unknown"), T0))
        .isInstanceOf(ProblemDetailException.class);
  }

  @Test
  void correlationIdAndProblemDetailMapperWorkCleanly() {
    String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    assertThat(CorrelationIdFilter.extractTraceId(traceparent))
        .isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
    assertThat(
            CorrelationIdFilter.extractTraceId(
                "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"))
        .isNull();
    assertThat(
            CorrelationIdFilter.extractTraceId(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"))
        .isNull();
    assertThat(CorrelationIdFilter.resolveCorrelationId("req-99", traceparent)).isEqualTo("req-99");
    assertThat(CorrelationIdFilter.resolveCorrelationId(null, traceparent))
        .isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
    assertThat(CorrelationIdFilter.resolveCorrelationId(null, "invalid")).isNotBlank();

    ProblemDetailExceptionMapper mapper = new ProblemDetailExceptionMapper();
    var resp =
        mapper.toResponse(new ProblemDetailException(CoreErrorCode.VALIDATION_FAILED, "bad field"));
    assertThat(resp.getStatus()).isEqualTo(400);
    assertThat(resp.getMediaType().toString()).isEqualTo(ProblemDetail.MEDIA_TYPE);
    assertThat(resp.getEntity()).isInstanceOf(ProblemDetail.class);
    assertThat(((ProblemDetail) resp.getEntity()).code()).isEqualTo("VALIDATION_FAILED");

    var rateLimit =
        mapper.toResponse(
            new WebApplicationException(
                "slow down", Response.status(429).header("Retry-After", "12").build()));
    assertThat(rateLimit.getStatus()).isEqualTo(429);
    assertThat(rateLimit.getHeaderString("Retry-After")).isEqualTo("12");
    assertThat(rateLimit.getMediaType().toString()).isEqualTo(ProblemDetail.MEDIA_TYPE);
  }

  @Test
  void actorContextResolverUsesAuthenticatedSubjectAndVerifiedMembership() {
    SecurityContext securityContext = securityContext(USER_1.toString());
    ActorContextResolver resolver =
        new ActorContextResolver(
            (principalId, organizationId) -> {
              assertThat(principalId).isEqualTo(USER_1);
              assertThat(organizationId).isEqualTo(ORG_A);
              return Optional.of(Set.of(Role.MANAGER));
            },
            (principal, headers) -> Optional.empty());

    assertThat(resolver.resolve(securityContext, ORG_A.toString()))
        .isEqualTo(new ActorContext.TenantActor(ORG_A, USER_1, Set.of(Role.MANAGER)));
    assertThat(resolver.resolve(securityContext, null))
        .isEqualTo(new ActorContext.ConsumerActor(USER_1));
  }

  @Test
  void actorContextResolverRejectsMissingPrincipalAndUnverifiedTenantSelection() {
    ActorContextResolver resolver =
        new ActorContextResolver(
            (principalId, organizationId) -> Optional.empty(),
            (principal, headers) -> Optional.empty());

    assertThatThrownBy(() -> resolver.resolve(securityContext(null), null))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.ACTOR_CONTEXT_INVALID);

    assertThatThrownBy(() -> resolver.resolve(securityContext("not-a-uuid"), null))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.ACTOR_CONTEXT_INVALID);

    assertThatThrownBy(() -> resolver.resolve(securityContext(USER_1.toString()), ORG_A.toString()))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.TENANT_ACCESS_DENIED);

    ActorContextResolver withoutMembershipResolver = new ActorContextResolver(null, null);
    assertThatThrownBy(() ->
            withoutMembershipResolver.resolve(securityContext(USER_1.toString()), ORG_A.toString()))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.TENANT_ACCESS_DENIED);
  }

  @Test
  void actorContextResolverAllowsOnlyExplicitTrustedActorResolution() {
    ActorContext.SystemJob job = new ActorContext.SystemJob("tenant-sync");
    Map<String, String> propagatedHeaders =
        Map.of(
            ActorContextHeaders.HEADER_ACTOR_TYPE, "system_job",
            ActorContextHeaders.HEADER_ACTOR_ID, "tenant-sync");
    ActorContextResolver resolver =
        new ActorContextResolver(
            null,
            (principal, headers) -> {
              assertThat(headers).isEqualTo(propagatedHeaders);
              return Optional.of(job);
            });
    assertThat(resolver.resolve(securityContext(USER_1.toString()), null, propagatedHeaders))
        .isEqualTo(job);
  }

  private static SecurityContext securityContext(String subject) {
    return new SecurityContext() {
      @Override
      public Principal getUserPrincipal() {
        return subject == null ? null : () -> subject;
      }

      @Override
      public boolean isUserInRole(String role) {
        return false;
      }

      @Override
      public boolean isSecure() {
        return true;
      }

      @Override
      public String getAuthenticationScheme() {
        return "OIDC";
      }
    };
  }

  @Test
  void idempotencyFilterIgnoresSpoofedActorHeaders() throws Exception {
    Clock clock = LseClock.fixed(T0);
    IdempotencyEvaluator evaluator =
        new IdempotencyEvaluator(
            new InMemoryIdempotencyStore(clock), clock, IdempotencyStore.DEFAULT_TTL);
    IdempotencyKeyFilter filter =
        new IdempotencyKeyFilter(evaluator, new com.fasterxml.jackson.databind.ObjectMapper());
    SecurityContext authenticatedUser = securityContext(USER_1.toString());
    byte[] body = "{amount:100}".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    AtomicReference<Response> firstAbort = new AtomicReference<>();
    filter.filter(
        requestContext(
            authenticatedUser,
            Map.of(
                IdempotencyKeyFilter.IDEMPOTENCY_KEY_HEADER,
                "same-key",
                ActorContextHeaders.HEADER_ACTOR_TYPE,
                "tenant",
                ActorContextHeaders.HEADER_ACTOR_ID,
                USER_1.toString(),
                ActorContextHeaders.HEADER_ORG_ID,
                ORG_A.toString()),
            body,
            firstAbort));
    assertThat(firstAbort.get()).isNull();

    AtomicReference<Response> secondAbort = new AtomicReference<>();
    filter.filter(
        requestContext(
            authenticatedUser,
            Map.of(
                IdempotencyKeyFilter.IDEMPOTENCY_KEY_HEADER,
                "same-key",
                ActorContextHeaders.HEADER_ACTOR_TYPE,
                "tenant",
                ActorContextHeaders.HEADER_ACTOR_ID,
                USER_1.toString(),
                ActorContextHeaders.HEADER_ORG_ID,
                ORG_B.toString()),
            body,
            secondAbort));

    // Changing forged X-LSE-* identity headers cannot create a different idempotency scope.
    assertThat(secondAbort.get()).isNotNull();
    assertThat(secondAbort.get().getStatus()).isEqualTo(409);
  }

  @Test
  void actorContextResolverRejectsNonUuidPrincipalAndHandlesNullHeaders() {
    ActorContextResolver resolver =
        new ActorContextResolver(null, (principal, headers) -> Optional.empty());

    // Simulates default Quarkus OIDC principal lookup (preferred_username) when principal-claim=sub
    // is omitted.
    assertThatThrownBy(() -> resolver.resolve(securityContext("alice"), null, null))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.ACTOR_CONTEXT_INVALID);
  }

  @Test
  void idempotencyFilterRejectsUnauthenticatedRequestsBeforeReadingBody() {
    Clock clock = LseClock.fixed(T0);
    IdempotencyEvaluator evaluator =
        new IdempotencyEvaluator(
            new InMemoryIdempotencyStore(clock), clock, IdempotencyStore.DEFAULT_TTL);
    IdempotencyKeyFilter filter =
        new IdempotencyKeyFilter(evaluator, new com.fasterxml.jackson.databind.ObjectMapper());
    ContainerRequestContext unauthenticated =
        (ContainerRequestContext)
            Proxy.newProxyInstance(
                ContainerRequestContext.class.getClassLoader(),
                new Class<?>[] {ContainerRequestContext.class},
                (proxy, method, args) ->
                    switch (method.getName()) {
                      case "getMethod" -> "POST";
                      case "getUriInfo" ->
                          Proxy.newProxyInstance(
                              UriInfo.class.getClassLoader(),
                              new Class<?>[] {UriInfo.class},
                              (uriProxy, uriMethod, uriArgs) ->
                                  uriMethod.getName().equals("getPath") ? "v1/test" : null);
                      case "getHeaderString" ->
                          IdempotencyKeyFilter.IDEMPOTENCY_KEY_HEADER.equalsIgnoreCase(
                                  (String) args[0])
                              ? "same-key"
                              : null;
                      case "getEntityStream" ->
                          throw new AssertionError(
                              "Must not buffer request body for unauthenticated request");
                      case "getSecurityContext" -> securityContext(null);
                      default -> null;
                    });

    assertThatThrownBy(() -> filter.filter(unauthenticated))
        .isInstanceOf(ProblemDetailException.class)
        .extracting(e -> ((ProblemDetailException) e).errorCode())
        .isEqualTo(CoreErrorCode.ACTOR_CONTEXT_INVALID);
  }

  private static ContainerRequestContext requestContext(
      SecurityContext securityContext,
      Map<String, String> headers,
      byte[] body,
      AtomicReference<Response> aborted) {
    return (ContainerRequestContext)
        Proxy.newProxyInstance(
            ContainerRequestContext.class.getClassLoader(),
            new Class<?>[] {ContainerRequestContext.class},
            (proxy, method, args) -> {
              return switch (method.getName()) {
                case "getMethod" -> "POST";
                case "getUriInfo" ->
                    Proxy.newProxyInstance(
                        UriInfo.class.getClassLoader(),
                        new Class<?>[] {UriInfo.class},
                        (uriProxy, uriMethod, uriArgs) ->
                            uriMethod.getName().equals("getPath") ? "v1/test" : null);
                case "getHeaderString" ->
                    headers.entrySet().stream()
                        .filter(entry -> entry.getKey().equalsIgnoreCase((String) args[0]))
                        .map(Map.Entry::getValue)
                        .findFirst()
                        .orElse(null);
                case "getEntityStream" -> new ByteArrayInputStream(body);
                case "getSecurityContext" -> securityContext;
                case "abortWith" -> {
                  aborted.set((Response) args[0]);
                  yield null;
                }
                default -> null;
              };
            });
  }
}
