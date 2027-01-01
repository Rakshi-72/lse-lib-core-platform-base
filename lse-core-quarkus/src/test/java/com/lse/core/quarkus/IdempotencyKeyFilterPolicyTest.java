package com.lse.core.quarkus;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lse.core.kernel.LseClock;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.core.UriInfo;
import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Full request/response lifecycle tests for query-aware fingerprinting and status caching policy.
 */
class IdempotencyKeyFilterPolicyTest {

  private static final Instant T0 = Instant.parse("2027-01-01T12:00:00Z");
  private static final UUID USER_1 = UUID.fromString("22222222-2222-2222-2222-222222222222");
  private static final byte[] BODY = "{\"qty\":2}".getBytes(StandardCharsets.UTF_8);

  @Test
  void differentQueryParametersConflictWhileReorderedIdenticalQueryReplays() throws Exception {
    IdempotencyKeyFilter filter = newFilter();

    RequestHarness first =
        new RequestHarness(
            URI.create("https://api.example.com/v1/holds?dryRun=true&channel=web"),
            "k-query",
            BODY);
    filter.filter(first.requestContext);
    assertThat(first.aborted.get()).isNull();
    filter.filter(
        first.requestContext,
        responseContext(
            201,
            MediaType.APPLICATION_JSON_TYPE,
            "{\"id\":\"h-1\"}",
            Map.of("Location", "/v1/holds/h-1")));

    RequestHarness differentQuery =
        new RequestHarness(
            URI.create("https://api.example.com/v1/holds?dryRun=false&channel=web"),
            "k-query",
            BODY);
    filter.filter(differentQuery.requestContext);
    assertThat(differentQuery.aborted.get()).isNotNull();
    assertThat(differentQuery.aborted.get().getStatus()).isEqualTo(409);

    RequestHarness reorderedQuery =
        new RequestHarness(
            URI.create("https://api.example.com/v1/holds?channel=web&dryRun=true"),
            "k-query",
            BODY);
    filter.filter(reorderedQuery.requestContext);
    assertThat(reorderedQuery.aborted.get()).isNotNull();
    assertThat(reorderedQuery.aborted.get().getStatus()).isEqualTo(201);
    assertThat(reorderedQuery.aborted.get().getHeaderString(IdempotencyKeyFilter.REPLAYED_HEADER))
        .isEqualTo("true");
    assertThat(reorderedQuery.aborted.get().getHeaderString("Location")).isEqualTo("/v1/holds/h-1");

    // Replaying must not re-enter response recording.
    filter.filter(
        reorderedQuery.requestContext,
        responseContext(201, MediaType.APPLICATION_JSON_TYPE, "{\"id\":\"h-1\"}", Map.of()));
  }

  @Test
  void flagWithoutEqualsAndEmptyFlagValueConflictAndEmptyQueryMatchesAbsentQuery()
      throws Exception {
    IdempotencyKeyFilter filter = newFilter();

    RequestHarness bareFlag =
        new RequestHarness(URI.create("https://api.example.com/v1/holds?flag"), "k-flag", BODY);
    filter.filter(bareFlag.requestContext);
    assertThat(bareFlag.aborted.get()).isNull();
    filter.filter(
        bareFlag.requestContext,
        responseContext(200, MediaType.APPLICATION_JSON_TYPE, "{\"ok\":true}", Map.of()));

    RequestHarness emptyFlag =
        new RequestHarness(URI.create("https://api.example.com/v1/holds?flag="), "k-flag", BODY);
    filter.filter(emptyFlag.requestContext);
    assertThat(emptyFlag.aborted.get()).isNotNull();
    assertThat(emptyFlag.aborted.get().getStatus()).isEqualTo(409);

    RequestHarness noQuery =
        new RequestHarness(URI.create("https://api.example.com/v1/holds"), "k-empty", BODY);
    filter.filter(noQuery.requestContext);
    assertThat(noQuery.aborted.get()).isNull();
    filter.filter(
        noQuery.requestContext,
        responseContext(201, MediaType.APPLICATION_JSON_TYPE, "{\"id\":\"h-2\"}", Map.of()));

    RequestHarness trailingQuestionMark =
        new RequestHarness(URI.create("https://api.example.com/v1/holds?"), "k-empty", BODY);
    filter.filter(trailingQuestionMark.requestContext);
    assertThat(trailingQuestionMark.aborted.get()).isNotNull();
    assertThat(trailingQuestionMark.aborted.get().getStatus()).isEqualTo(201);
    assertThat(
            trailingQuestionMark
                .aborted
                .get()
                .getHeaderString(IdempotencyKeyFilter.REPLAYED_HEADER))
        .isEqualTo("true");
  }

  @ParameterizedTest
  @ValueSource(ints = {100, 401, 403, 408, 409, 423, 425, 429, 500, 503})
  void nonCacheableStatusReleasesClaimSoRetryCanProceed(int status) throws Exception {
    IdempotencyKeyFilter filter = newFilter();
    URI uri = URI.create("https://api.example.com/v1/holds?dryRun=false");

    RequestHarness first = new RequestHarness(uri, "k-" + status, BODY);
    filter.filter(first.requestContext);
    assertThat(first.aborted.get()).isNull();

    Map<String, String> headers = status == 429 ? Map.of("Retry-After", "5") : Map.of();
    filter.filter(
        first.requestContext,
        responseContext(status, MediaType.APPLICATION_JSON_TYPE, "{\"error\":\"retry\"}", headers));

    RequestHarness retry = new RequestHarness(uri, "k-" + status, BODY);
    filter.filter(retry.requestContext);
    assertThat(retry.aborted.get()).isNull();
  }

  @ParameterizedTest
  @ValueSource(ints = {200, 201, 303, 400, 404, 422})
  void cacheableStatusPersistsAndReplaysOnRetry(int status) throws Exception {
    IdempotencyKeyFilter filter = newFilter();
    URI uri = URI.create("https://api.example.com/v1/holds?dryRun=false");

    RequestHarness first = new RequestHarness(uri, "k-cache-" + status, BODY);
    filter.filter(first.requestContext);
    assertThat(first.aborted.get()).isNull();

    filter.filter(
        first.requestContext,
        responseContext(
            status, MediaType.APPLICATION_JSON_TYPE, "{\"status\":" + status + "}", Map.of()));

    RequestHarness retry = new RequestHarness(uri, "k-cache-" + status, BODY);
    filter.filter(retry.requestContext);
    assertThat(retry.aborted.get()).isNotNull();
    assertThat(retry.aborted.get().getStatus()).isEqualTo(status);
    assertThat(retry.aborted.get().getHeaderString(IdempotencyKeyFilter.REPLAYED_HEADER))
        .isEqualTo("true");
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 99, 100, 199, 401, 403, 408, 409, 423, 425, 429, 500, 502, 503, 600})
  void policyReleasesProvisionalAuthTransientAndServerStatuses(int status) {
    assertThat(IdempotencyResponsePolicy.forStatus(status))
        .isEqualTo(IdempotencyResponsePolicy.RELEASE);
    assertThat(IdempotencyResponsePolicy.forStatus(status).shouldCache()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(ints = {200, 201, 202, 204, 301, 303, 400, 404, 405, 410, 415, 422, 428})
  void policyCachesSuccessRedirectAndDeterministicClientErrors(int status) {
    assertThat(IdempotencyResponsePolicy.forStatus(status))
        .isEqualTo(IdempotencyResponsePolicy.CACHE);
    assertThat(IdempotencyResponsePolicy.forStatus(status).shouldCache()).isTrue();
  }

  private static IdempotencyKeyFilter newFilter() {
    Clock clock = LseClock.fixed(T0);
    IdempotencyEvaluator evaluator =
        new IdempotencyEvaluator(
            new InMemoryIdempotencyStore(clock), clock, IdempotencyStore.DEFAULT_TTL);
    return new IdempotencyKeyFilter(evaluator, new ObjectMapper());
  }

  private static final class RequestHarness {
    final Map<String, Object> properties = new HashMap<>();
    final AtomicReference<Response> aborted = new AtomicReference<>();
    final ContainerRequestContext requestContext;

    RequestHarness(URI requestUri, String idempotencyKey, byte[] body) {
      String path = requestUri.getPath().replaceFirst("^/", "");
      UriInfo uriInfo =
          (UriInfo)
              Proxy.newProxyInstance(
                  UriInfo.class.getClassLoader(),
                  new Class<?>[] {UriInfo.class},
                  (proxy, method, args) ->
                      switch (method.getName()) {
                        case "getPath" -> path;
                        case "getRequestUri" -> requestUri;
                        default -> null;
                      });
      SecurityContext securityContext =
          new SecurityContext() {
            @Override
            public Principal getUserPrincipal() {
              return USER_1::toString;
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
      this.requestContext =
          (ContainerRequestContext)
              Proxy.newProxyInstance(
                  ContainerRequestContext.class.getClassLoader(),
                  new Class<?>[] {ContainerRequestContext.class},
                  (proxy, method, args) ->
                      switch (method.getName()) {
                        case "getMethod" -> "POST";
                        case "getUriInfo" -> uriInfo;
                        case "getHeaderString" ->
                            IdempotencyKeyFilter.IDEMPOTENCY_KEY_HEADER.equalsIgnoreCase(
                                    (String) args[0])
                                ? idempotencyKey
                                : null;
                        case "getEntityStream" -> new ByteArrayInputStream(body);
                        case "getSecurityContext" -> securityContext;
                        case "getProperty" -> properties.get(args[0]);
                        case "setProperty" -> {
                          properties.put((String) args[0], args[1]);
                          yield null;
                        }
                        case "abortWith" -> {
                          aborted.set((Response) args[0]);
                          yield null;
                        }
                        default -> null;
                      });
    }
  }

  private static ContainerResponseContext responseContext(
      int status, MediaType mediaType, Object entity, Map<String, String> headers) {
    MultivaluedMap<String, String> stringHeaders = new MultivaluedHashMap<>();
    headers.forEach(stringHeaders::add);
    return (ContainerResponseContext)
        Proxy.newProxyInstance(
            ContainerResponseContext.class.getClassLoader(),
            new Class<?>[] {ContainerResponseContext.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "getStatus" -> status;
                  case "getMediaType" -> mediaType;
                  case "getEntity" -> entity;
                  case "getStringHeaders" -> stringHeaders;
                  default -> null;
                });
  }
}
