package com.lse.core.quarkus;

import com.lse.core.kernel.ActorContext;
import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.Role;
import jakarta.ws.rs.core.SecurityContext;
import java.security.Principal;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Resolves actor identity from the authenticated runtime principal and authoritative membership.
 *
 * <p>With Quarkus OIDC configured, the runtime security context is populated only after token
 * signature, issuer, audience and time validation. Consumers must configure {@code
 * quarkus.oidc.token.principal-claim=sub} because Quarkus OIDC otherwise defaults to {@code upn} or
 * {@code preferred_username}; the principal name must be the UUID-valued JWT subject ({@code sub})
 * in the LSE identity contract.
 *
 * <p>{@code X-Tenant-Id} is only a selection hint. Tenant access is granted only when the
 * service-provided membership resolver confirms an active membership for that subject and
 * organization. X-LSE-* headers are considered only by the trusted-service resolver after it
 * authenticates the service principal.
 */
public final class ActorContextResolver {

  public static final String TENANT_ID_HEADER = "X-Tenant-Id";

  private final TenantMembershipResolver membershipResolver;
  private final TrustedActorContextResolver trustedActorResolver;

  public ActorContextResolver(
      TenantMembershipResolver membershipResolver,
      TrustedActorContextResolver trustedActorResolver) {
    this.membershipResolver = membershipResolver;
    this.trustedActorResolver = trustedActorResolver;
  }

  public ActorContext resolve(SecurityContext securityContext, String tenantIdHint) {
    return resolve(securityContext, tenantIdHint, Map.of());
  }

  public ActorContext resolve(
      SecurityContext securityContext,
      String tenantIdHint,
      Map<String, String> propagatedActorHeaders) {
    if (securityContext == null) {
      throw invalidActor("Authenticated security context is missing");
    }
    Principal principal = securityContext.getUserPrincipal();
    if (principal == null || principal.getName() == null || principal.getName().isBlank()) {
      throw invalidActor("An authenticated principal is required");
    }

    if (trustedActorResolver != null) {
      Map<String, String> headersCopy =
          propagatedActorHeaders == null ? Map.of() : Map.copyOf(propagatedActorHeaders);
      Optional<ActorContext> trustedActor = trustedActorResolver.resolve(principal, headersCopy);
      if (trustedActor.isPresent()) {
        return Objects.requireNonNull(trustedActor.get(), "trusted actor must not be null");
      }
    }

    UUID principalId = parseUuid(principal.getName(), "JWT sub");
    if (tenantIdHint == null || tenantIdHint.isBlank()) {
      return new ActorContext.ConsumerActor(principalId);
    }

    UUID organizationId = parseUuid(tenantIdHint, TENANT_ID_HEADER);
    if (membershipResolver == null) {
      throw new ProblemDetailException(
          CoreErrorCode.TENANT_ACCESS_DENIED, "Tenant membership could not be verified");
    }

    Set<Role> roles =
        membershipResolver
            .findActiveRoles(principalId, organizationId)
            .filter(found -> found != null && !found.isEmpty())
            .orElseThrow(() ->
                new ProblemDetailException(
                    CoreErrorCode.TENANT_ACCESS_DENIED,
                    "The authenticated principal has no active membership in this tenant"));

    return new ActorContext.TenantActor(organizationId, principalId, roles);
  }

  private static UUID parseUuid(String raw, String source) {
    try {
      return UUID.fromString(raw.trim());
    } catch (IllegalArgumentException e) {
      throw new ProblemDetailException(
          CoreErrorCode.ACTOR_CONTEXT_INVALID, "Invalid UUID in " + source, e);
    }
  }

  private static ProblemDetailException invalidActor(String detail) {
    return new ProblemDetailException(CoreErrorCode.ACTOR_CONTEXT_INVALID, detail);
  }
}
