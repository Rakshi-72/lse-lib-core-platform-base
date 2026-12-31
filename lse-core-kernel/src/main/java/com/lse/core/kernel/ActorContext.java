package com.lse.core.kernel;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Exhaustive caller identity contract across REST, gRPC metadata, and CloudEvents (ADR-003).
 *
 * <p>Prevents conflating tenant staff, end consumers, time-boxed support access, and background
 * jobs.
 */
public sealed interface ActorContext
    permits ActorContext.TenantActor,
        ActorContext.ConsumerActor,
        ActorContext.PlatformSupportActor,
        ActorContext.SystemJob {

  String CLOUD_EVENT_ORG_EXT = "organizationid";
  String CLOUD_EVENT_ACTOR_TYPE_EXT = "actortype";
  String CLOUD_EVENT_ACTOR_ID_EXT = "actorid";

  Optional<UUID> organizationId();

  String auditActorId();

  String actorType();

  default Map<String, String> toCloudEventExtensions() {
    Map<String, String> ext = new LinkedHashMap<>();
    ext.put(CLOUD_EVENT_ACTOR_TYPE_EXT, actorType());
    ext.put(CLOUD_EVENT_ACTOR_ID_EXT, auditActorId());
    organizationId().ifPresent(orgId -> ext.put(CLOUD_EVENT_ORG_EXT, orgId.toString()));
    return Map.copyOf(ext);
  }

  record TenantActor(UUID organizationIdValue, UUID principalId, Set<Role> roles)
      implements ActorContext {

    public TenantActor {
      Objects.requireNonNull(organizationIdValue, "organizationId must not be null");
      Objects.requireNonNull(principalId, "principalId must not be null");
      Objects.requireNonNull(roles, "roles must not be null");
      if (roles.isEmpty()) {
        throw new IllegalArgumentException("TenantActor roles must not be empty");
      }
      roles = Set.copyOf(roles);
    }

    public UUID getOrganizationId() {
      return organizationIdValue;
    }

    @Override
    public Optional<UUID> organizationId() {
      return Optional.of(organizationIdValue);
    }

    @Override
    public String auditActorId() {
      return principalId.toString();
    }

    @Override
    public String actorType() {
      return "tenant";
    }
  }

  record ConsumerActor(UUID principalId) implements ActorContext {

    public ConsumerActor {
      Objects.requireNonNull(principalId, "principalId must not be null");
    }

    @Override
    public Optional<UUID> organizationId() {
      return Optional.empty();
    }

    @Override
    public String auditActorId() {
      return principalId.toString();
    }

    @Override
    public String actorType() {
      return "consumer";
    }
  }

  record PlatformSupportActor(
      UUID staffId, UUID targetOrganizationId, String ticketRef, Instant expiresAt)
      implements ActorContext {

    public PlatformSupportActor {
      Objects.requireNonNull(staffId, "staffId must not be null");
      Objects.requireNonNull(targetOrganizationId, "targetOrganizationId must not be null");
      Objects.requireNonNull(ticketRef, "ticketRef must not be null");
      Objects.requireNonNull(expiresAt, "expiresAt must not be null");
      if (ticketRef.isBlank()) {
        throw new IllegalArgumentException("ticketRef must not be blank");
      }
      ticketRef = ticketRef.trim();
    }

    public boolean isExpired(Instant now) {
      Objects.requireNonNull(now, "now must not be null");
      return !now.isBefore(expiresAt);
    }

    @Override
    public Optional<UUID> organizationId() {
      return Optional.of(targetOrganizationId);
    }

    @Override
    public String auditActorId() {
      return staffId.toString();
    }

    @Override
    public String actorType() {
      return "platform_support";
    }
  }

  record SystemJob(String jobName) implements ActorContext {

    public SystemJob {
      Objects.requireNonNull(jobName, "jobName must not be null");
      if (jobName.isBlank()) {
        throw new IllegalArgumentException("jobName must not be blank");
      }
      jobName = jobName.trim();
    }

    @Override
    public Optional<UUID> organizationId() {
      return Optional.empty();
    }

    @Override
    public String auditActorId() {
      return jobName;
    }

    @Override
    public String actorType() {
      return "system_job";
    }
  }
}
