package com.lse.core.quarkus;

import com.lse.core.kernel.ActorContext;
import java.security.Principal;
import java.util.Optional;

/**
 * Optional service-provided resolver for authenticated service and JIT support principals.
 *
 * <p>The supplied principal comes from the runtime security context after authentication. An
 * implementation must identify the service/support principal from verified token identity and
 * server-side grants; it must never derive trust from forwarded X-LSE-* headers.
 */
@FunctionalInterface
public interface TrustedActorContextResolver {

  Optional<ActorContext> resolve(Principal verifiedPrincipal);
}
