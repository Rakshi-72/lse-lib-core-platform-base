package com.lse.core.quarkus;

import com.lse.core.kernel.Role;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Service-provided port for resolving active tenant membership from the authenticated principal.
 *
 * <p>Implementations must call the authoritative tenant service (or a cache invalidated by its
 * MembershipChanged.v1 events). A request header or JWT organization claim is not a membership
 * proof.
 */
@FunctionalInterface
public interface TenantMembershipResolver {

  Optional<Set<Role>> findActiveRoles(UUID principalId, UUID organizationId);
}
