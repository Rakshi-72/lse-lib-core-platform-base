package com.lse.core.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TestkitTest {

  @Test
  void fixedClockExtensionStepsDeterministically() {
    Instant t0 = Instant.parse("2026-12-31T00:00:00Z");
    FixedClockExtension ext = new FixedClockExtension(t0);
    assertThat(ext.clock().instant()).isEqualTo(t0);
    ext.advance(Duration.ofMinutes(15));
    assertThat(ext.now()).isEqualTo(t0.plus(Duration.ofMinutes(15)));
  }

  @Test
  void crossTenantHelperAccepts403Or404AndRejects200() {
    var actor = CrossTenantTestHelper.tenantActor(UUID.randomUUID(), UUID.randomUUID());
    assertThat(actor.organizationId()).isPresent();
    CrossTenantTestHelper.assertCrossTenantRejected(() -> 403);
    CrossTenantTestHelper.assertCrossTenantRejected(() -> 404);
    assertThatThrownBy(() -> CrossTenantTestHelper.assertCrossTenantRejected(() -> 200))
        .isInstanceOf(AssertionError.class);
  }

  @Test
  void archRulesPassOnKernelAndSystemCheckRejectsSqlUsage() {
    var kernelClasses = new ClassFileImporter().importPackages("com.lse.core.kernel");
    LseArchRules.checkCoreService(kernelClasses);

    var badBffClasses = new ClassFileImporter().importClasses(BadSqlProbe.class);
    assertThatThrownBy(() -> LseArchRules.checkSystemBff(badBffClasses))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("stateless");
  }

  static final class BadSqlProbe {
    java.sql.Connection forbidden;
  }
}
