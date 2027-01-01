package com.lse.core.quarkus;

import com.lse.core.kernel.ActorContext;
import java.security.Principal;
import java.util.Map;
import java.util.Optional;

/**
 * Optional service-provided resolver for authenticated service and JIT support principals.
 *
 * <p>The supplied principal comes from the runtime security context after authentication. An
 * implementation must first identify an authorized service principal from verified token identity.
 * Only then may it validate propagated X-LSE-* headers as actor context; those headers are never
 * an authentication source. Server-side grants are required for platform-support actors.
 */
@FunctionalInterface
public interface TrustedActorContextResolver {

  Optional<ActorContext> resolve(
      Principal verifiedPrincipal, Map<String, String> propagatedActorHeaders);
}
