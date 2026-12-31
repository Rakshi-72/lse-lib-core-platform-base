package com.lse.core.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import com.lse.core.kernel.ActorContext;
import com.lse.core.kernel.Role;
import java.util.Set;
import java.util.UUID;
import java.util.function.IntSupplier;

/**
 * Negative-test helper verifying cross-tenant access returns HTTP 403 or 404 (Invariant Test 9).
 */
public final class CrossTenantTestHelper {

  private CrossTenantTestHelper() {}

  public static ActorContext.TenantActor tenantActor(UUID orgId, UUID principalId) {
    return new ActorContext.TenantActor(orgId, principalId, Set.of(Role.OWNER));
  }

  public static void assertCrossTenantRejected(IntSupplier httpStatusCall) {
    int status = httpStatusCall.getAsInt();
    assertThat(status)
        .as("Cross-tenant access MUST be rejected with 403 Forbidden or 404 Not Found")
        .isIn(403, 404);
  }
}
