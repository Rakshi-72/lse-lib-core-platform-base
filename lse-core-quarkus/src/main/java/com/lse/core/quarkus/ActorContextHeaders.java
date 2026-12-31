package com.lse.core.quarkus;

import com.lse.core.kernel.ActorContext;
import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.Role;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Resolves and serializes {@link ActorContext} across trusted internal HTTP / gRPC metadata headers
 * (ADR-003). Never trust raw client-supplied identity headers from untrusted edge traffic.
 */
public final class ActorContextHeaders {

  public static final String HEADER_ACTOR_TYPE = "X-LSE-Actor-Type";
  public static final String HEADER_ACTOR_ID = "X-LSE-Actor-Id";
  public static final String HEADER_ORG_ID = "X-LSE-Organization-Id";
  public static final String HEADER_ROLES = "X-LSE-Actor-Roles";
  public static final String HEADER_SUPPORT_TICKET = "X-LSE-Support-Ticket";
  public static final String HEADER_SUPPORT_EXPIRES = "X-LSE-Support-Expires-At";

  private ActorContextHeaders() {}

  public static ActorContext fromHeaders(Map<String, String> headers, Instant now) {
    if (headers == null || now == null) {
      throw new ProblemDetailException(
          CoreErrorCode.ACTOR_CONTEXT_INVALID, "Missing actor headers or clock instant");
    }
    String type = requireHeader(headers, HEADER_ACTOR_TYPE);
    return switch (type) {
      case "tenant" -> {
        UUID orgId = parseUuid(requireHeader(headers, HEADER_ORG_ID), HEADER_ORG_ID);
        UUID actorId = parseUuid(requireHeader(headers, HEADER_ACTOR_ID), HEADER_ACTOR_ID);
        String rawRoles = requireHeader(headers, HEADER_ROLES);
        Set<Role> roles =
            Arrays.stream(rawRoles.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(ActorContextHeaders::parseRole)
                .collect(Collectors.toUnmodifiableSet());
        if (roles.isEmpty()) {
          throw new ProblemDetailException(
              CoreErrorCode.ACTOR_CONTEXT_INVALID, "Tenant actor requires at least one role");
        }
        yield new ActorContext.TenantActor(orgId, actorId, roles);
      }
      case "consumer" -> {
        UUID actorId = parseUuid(requireHeader(headers, HEADER_ACTOR_ID), HEADER_ACTOR_ID);
        yield new ActorContext.ConsumerActor(actorId);
      }
      case "platform_support" -> {
        UUID staffId = parseUuid(requireHeader(headers, HEADER_ACTOR_ID), HEADER_ACTOR_ID);
        UUID targetOrgId = parseUuid(requireHeader(headers, HEADER_ORG_ID), HEADER_ORG_ID);
        String ticket = requireHeader(headers, HEADER_SUPPORT_TICKET);
        Instant expiresAt = parseInstant(requireHeader(headers, HEADER_SUPPORT_EXPIRES));
        ActorContext.PlatformSupportActor support =
            new ActorContext.PlatformSupportActor(staffId, targetOrgId, ticket, expiresAt);
        if (support.isExpired(now)) {
          throw new ProblemDetailException(
              CoreErrorCode.TENANT_ACCESS_DENIED, "Platform support grant has expired");
        }
        yield support;
      }
      case "system_job" -> new ActorContext.SystemJob(requireHeader(headers, HEADER_ACTOR_ID));
      default ->
          throw new ProblemDetailException(
              CoreErrorCode.ACTOR_CONTEXT_INVALID, "Unsupported actor type: " + type);
    };
  }

  public static Map<String, String> toHeaders(ActorContext actor) {
    return switch (actor) {
      case ActorContext.TenantActor t ->
          Map.of(
              HEADER_ACTOR_TYPE,
              t.actorType(),
              HEADER_ORG_ID,
              t.getOrganizationId().toString(),
              HEADER_ACTOR_ID,
              t.principalId().toString(),
              HEADER_ROLES,
              t.roles().stream().map(Enum::name).sorted().collect(Collectors.joining(",")));
      case ActorContext.ConsumerActor c ->
          Map.of(HEADER_ACTOR_TYPE, c.actorType(), HEADER_ACTOR_ID, c.principalId().toString());
      case ActorContext.PlatformSupportActor s ->
          Map.of(
              HEADER_ACTOR_TYPE,
              s.actorType(),
              HEADER_ORG_ID,
              s.targetOrganizationId().toString(),
              HEADER_ACTOR_ID,
              s.staffId().toString(),
              HEADER_SUPPORT_TICKET,
              s.ticketRef(),
              HEADER_SUPPORT_EXPIRES,
              s.expiresAt().toString());
      case ActorContext.SystemJob j ->
          Map.of(HEADER_ACTOR_TYPE, j.actorType(), HEADER_ACTOR_ID, j.jobName());
    };
  }

  private static String requireHeader(Map<String, String> headers, String name) {
    String val = null;
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
        val = entry.getValue();
        break;
      }
    }
    if (val == null || val.isBlank()) {
      throw new ProblemDetailException(
          CoreErrorCode.ACTOR_CONTEXT_INVALID, "Missing required header: " + name);
    }
    return val.trim();
  }

  private static UUID parseUuid(String raw, String name) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException e) {
      throw new ProblemDetailException(
          CoreErrorCode.ACTOR_CONTEXT_INVALID, "Invalid UUID in header " + name, e);
    }
  }

  private static Role parseRole(String raw) {
    try {
      return Role.valueOf(raw.toUpperCase(java.util.Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new ProblemDetailException(
          CoreErrorCode.ACTOR_CONTEXT_INVALID, "Unknown role: " + raw, e);
    }
  }

  private static Instant parseInstant(String raw) {
    try {
      return Instant.parse(raw);
    } catch (RuntimeException e) {
      throw new ProblemDetailException(
          CoreErrorCode.ACTOR_CONTEXT_INVALID,
          "Invalid ISO-8601 instant in " + HEADER_SUPPORT_EXPIRES,
          e);
    }
  }
}
