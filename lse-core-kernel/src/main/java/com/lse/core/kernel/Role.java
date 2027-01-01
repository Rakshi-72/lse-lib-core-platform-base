package com.lse.core.kernel;

/** Roles assigned to tenant principals inside {@link ActorContext.TenantActor}. */
public enum Role {
  OWNER,
  ADMIN,
  MANAGER,
  STAFF,
  FINANCE,
  VIEWER
}
