package com.lse.core.kernel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Currency;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class KernelPrimitivesTest {

  private static final UUID ORG_A = UUID.fromString("11111111-1111-1111-1111-111111111111");
  private static final UUID USER_1 = UUID.fromString("22222222-2222-2222-2222-222222222222");
  private static final Instant T0 = Instant.parse("2026-12-31T10:00:00Z");

  @Test
  void moneySupportsExactArithmeticAndRejectsMismatchAndOverflow() {
    Money price = Money.ofInrPaise(150_00);
    Money fee = Money.ofInrPaise(12_50);
    assertThat(price.add(fee)).isEqualTo(Money.ofInrPaise(162_50));
    assertThat(price.subtract(fee)).isEqualTo(Money.ofInrPaise(137_50));
    assertThat(fee.multiply(3)).isEqualTo(Money.ofInrPaise(37_50));
    assertThat(Money.zero(Money.INR).isZero()).isTrue();
    assertThat(price.isPositive()).isTrue();
    assertThat(Money.ofInrPaise(-1).isNegative()).isTrue();

    Money usd = new Money(100, Currency.getInstance("USD"));
    assertThatThrownBy(() -> price.add(usd)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Money(1, null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> Money.ofInrPaise(Long.MAX_VALUE).add(Money.ofInrPaise(1)))
        .isInstanceOf(ArithmeticException.class);
    assertThatThrownBy(() -> Money.ofInrPaise(Long.MIN_VALUE).subtract(Money.ofInrPaise(1)))
        .isInstanceOf(ArithmeticException.class);
    assertThatThrownBy(() -> Money.ofInrPaise(Long.MAX_VALUE).multiply(2))
        .isInstanceOf(ArithmeticException.class);
  }

  @Test
  void actorContextEnforcesNonNullInvariantsAndSerializesCloudEventExtensions() {
    Set<Role> mutableRoles = new HashSet<>();
    mutableRoles.add(Role.OWNER);
    ActorContext.TenantActor tenant = new ActorContext.TenantActor(ORG_A, USER_1, mutableRoles);
    mutableRoles.add(Role.ADMIN);

    assertThat(tenant.roles()).containsExactly(Role.OWNER);
    assertThat(tenant.getOrganizationId()).isEqualTo(ORG_A);
    assertThat(tenant.organizationId()).contains(ORG_A);
    assertThat(tenant.toCloudEventExtensions())
        .containsEntry(ActorContext.CLOUD_EVENT_ORG_EXT, ORG_A.toString())
        .containsEntry(ActorContext.CLOUD_EVENT_ACTOR_TYPE_EXT, "tenant")
        .containsEntry(ActorContext.CLOUD_EVENT_ACTOR_ID_EXT, USER_1.toString());

    ActorContext.ConsumerActor consumer = new ActorContext.ConsumerActor(USER_1);
    assertThat(consumer.organizationId()).isEmpty();
    assertThat(consumer.toCloudEventExtensions())
        .doesNotContainKey(ActorContext.CLOUD_EVENT_ORG_EXT)
        .containsEntry(ActorContext.CLOUD_EVENT_ACTOR_TYPE_EXT, "consumer");

    ActorContext.PlatformSupportActor support =
        new ActorContext.PlatformSupportActor(USER_1, ORG_A, " SUP-42 ", T0.plusSeconds(60));
    assertThat(support.ticketRef()).isEqualTo("SUP-42");
    assertThat(support.isExpired(T0)).isFalse();
    assertThat(support.isExpired(T0.plusSeconds(60))).isTrue();
    assertThat(support.organizationId()).contains(ORG_A);

    ActorContext.SystemJob job = new ActorContext.SystemJob(" outbox-prune ");
    assertThat(job.jobName()).isEqualTo("outbox-prune");
    assertThat(job.organizationId()).isEmpty();
    assertThat(job.auditActorId()).isEqualTo("outbox-prune");

    assertThatThrownBy(() -> new ActorContext.TenantActor(null, USER_1, Set.of(Role.OWNER)))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new ActorContext.TenantActor(ORG_A, USER_1, Set.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ActorContext.ConsumerActor(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new ActorContext.PlatformSupportActor(USER_1, ORG_A, "   ", T0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ActorContext.SystemJob(" "))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void problemDetailAndIdempotencyPrimitivesValidateInputs() {
    ProblemDetail detail =
        ProblemDetail.of(
            CoreErrorCode.IDEMPOTENCY_KEY_REQUIRED, "Missing header", "/v1/holds", "trace-123");
    assertThat(detail.status()).isEqualTo(400);
    assertThat(detail.code()).isEqualTo("IDEMPOTENCY_KEY_REQUIRED");
    assertThat(detail.type()).endsWith("idempotency-key-required");
    assertThatThrownBy(() -> new ProblemDetail("u", "t", 99, "d", "i", "C", "tr"))
        .isInstanceOf(IllegalArgumentException.class);

    String hash1 = PayloadHasher.sha256Hex("{\"qty\":2}");
    String hash2 = PayloadHasher.sha256Hex("{\"qty\":3}");
    assertThat(hash1).hasSize(64).isNotEqualTo(hash2);

    IdempotencyKeyScope scope =
        new IdempotencyKeyScope(ORG_A, USER_1.toString(), " post /v1/items/AbC ", "key-1");
    assertThat(scope.methodAndPath()).isEqualTo("POST /v1/items/AbC");
    assertThat(new IdempotencyKeyScope(ORG_A, USER_1.toString(), "PUT /v1/items/a", "key-1"))
        .isNotEqualTo(
            new IdempotencyKeyScope(ORG_A, USER_1.toString(), "PUT /v1/items/A", "key-1"));
    assertThatThrownBy(() -> new IdempotencyKeyScope(ORG_A, " ", "POST /v1", "k"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new IdempotencyKeyScope(ORG_A, "u", "POST /v1", ""))
        .isInstanceOf(IllegalArgumentException.class);

    byte[] raw = new byte[] {(byte) 0x80, (byte) 0xff};
    IdempotencyRecord record =
        new IdempotencyRecord(
            hash1,
            201,
            raw,
            "application/octet-stream",
            java.util.Map.of("Location", java.util.List.of("/v1/items/1")),
            T0.plusSeconds(3600));
    raw[0] = 0x00;
    assertThat(record.responseBody()).containsExactly((byte) 0x80, (byte) 0xff);
    assertThat(record.responseHeaders())
        .containsEntry("Location", java.util.List.of("/v1/items/1"));
    assertThat(record.isExpired(T0)).isFalse();
    assertThat(record.isExpired(T0.plusSeconds(3600))).isTrue();
    assertThat(LseClock.fixed(T0).instant()).isEqualTo(T0);
    assertThat(LseClock.utc().instant()).isNotNull();
  }

  @Test
  void payloadHasherCanonicalizesQueriesAndPreventsQueryBodyCollisions() {
    assertThat(PayloadHasher.canonicalizeQuery(null)).isEmpty();
    assertThat(PayloadHasher.canonicalizeQuery("")).isEmpty();
    assertThat(PayloadHasher.canonicalizeQuery("&&")).isEmpty();
    assertThat(PayloadHasher.canonicalizeQuery("b=2&a=1")).isEqualTo("a=1&b=2");
    assertThat(PayloadHasher.canonicalizeQuery("a=1&&b=2&")).isEqualTo("a=1&b=2");
    assertThat(PayloadHasher.canonicalizeQuery("tag=b&tag=a")).isEqualTo("tag=a&tag=b");
    assertThat(PayloadHasher.canonicalizeQuery("tag=a&tag=a")).isEqualTo("tag=a&tag=a");
    assertThat(PayloadHasher.canonicalizeQuery("flag"))
        .isEqualTo("flag")
        .isNotEqualTo(PayloadHasher.canonicalizeQuery("flag="));
    assertThat(PayloadHasher.canonicalizeQuery("flag=1&flag&flag=")).isEqualTo("flag&flag=&flag=1");
    assertThat(PayloadHasher.canonicalizeQuery("q=%61&p=%7e")).isEqualTo("p=~&q=a");
    assertThat(PayloadHasher.canonicalizeQuery("name=%C3%A9"))
        .isEqualTo(PayloadHasher.canonicalizeQuery("name=é"))
        .isEqualTo("name=%C3%A9");
    assertThat(PayloadHasher.canonicalizeQuery("q=a+b"))
        .isEqualTo("q=a%2Bb")
        .isNotEqualTo(PayloadHasher.canonicalizeQuery("q=a%20b"));
    assertThat(PayloadHasher.canonicalizeQuery("a=1%26b%3D2"))
        .isEqualTo("a=1%26b%3D2")
        .isNotEqualTo(PayloadHasher.canonicalizeQuery("a=1&b=2"));
    assertThat(PayloadHasher.canonicalizeQuery("emoji=😀")).isEqualTo("emoji=%F0%9F%98%80");

    assertThatThrownBy(() -> PayloadHasher.canonicalizeQuery("bad=%2"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PayloadHasher.canonicalizeQuery("bad=%ZZ"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PayloadHasher.canonicalizeQuery("bad=%2G"))
        .isInstanceOf(IllegalArgumentException.class);

    byte[] bodyX = "x".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    byte[] bodyCombined = "a=1\nx".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    assertThat(PayloadHasher.requestFingerprint("b=2&a=1", bodyX))
        .isEqualTo(PayloadHasher.requestFingerprint("a=1&b=2", bodyX));
    assertThat(PayloadHasher.requestFingerprint(null, bodyX))
        .isEqualTo(PayloadHasher.requestFingerprint("", bodyX));
    assertThat(PayloadHasher.requestFingerprint("dryRun=true", bodyX))
        .isNotEqualTo(PayloadHasher.requestFingerprint("dryRun=false", bodyX));
    assertThat(PayloadHasher.requestFingerprint("a=1", bodyX))
        .isNotEqualTo(PayloadHasher.requestFingerprint("", bodyCombined));
    assertThat(PayloadHasher.requestFingerprint("tag=a&tag=b", bodyX))
        .isNotEqualTo(PayloadHasher.requestFingerprint("tag=a&tag=c", bodyX));
    assertThat(PayloadHasher.requestFingerprint("tag=a&tag=a", bodyX))
        .isNotEqualTo(PayloadHasher.requestFingerprint("tag=a", bodyX));
    assertThat(PayloadHasher.requestFingerprint("flag", bodyX))
        .isNotEqualTo(PayloadHasher.requestFingerprint("flag=", bodyX));
  }
}
