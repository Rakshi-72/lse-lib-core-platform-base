package com.lse.core.testkit;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.lang.ArchRule;

/**
 * Shared ArchUnit architecture rules enforcing domain purity and layer boundaries (ADR-003,
 * ADR-006).
 */
public final class LseArchRules {

  private LseArchRules() {}

  /** Fails if {@code ..domain..} imports JPA, Quarkus, Hibernate, or Lombok. */
  public static ArchRule pureDomainRule() {
    return noClasses()
        .that()
        .resideInAPackage("..domain..")
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage(
            "jakarta.persistence..", "io.quarkus..", "org.hibernate..", "org.projectlombok..")
        .allowEmptyShould(true)
        .because(
            "Domain packages must stay pure Java without framework or Lombok coupling (ADR-006)");
  }

  /** Fails if any class imports Lombok anywhere in a repository. */
  public static ArchRule noLombokRule() {
    return noClasses()
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage("lombok..", "org.projectlombok..")
        .allowEmptyShould(true)
        .because("Lombok is banned globally across all LSE repositories (ADR-006)");
  }

  /** Fails if a stateless {@code system} BFF accesses databases or Kafka producers. */
  public static ArchRule statelessSystemBffRule() {
    return noClasses()
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage(
            "jakarta.persistence..",
            "java.sql..",
            "javax.sql..",
            "io.agroal..",
            "io.quarkus.agroal..",
            "io.quarkus.hibernate.orm..",
            "org.hibernate.orm..",
            "io.vertx.sqlclient..",
            "io.vertx.mutiny.sqlclient..",
            "io.vertx.pgclient..",
            "io.vertx.mutiny.pgclient..",
            "io.quarkus.hibernate.reactive..",
            "org.apache.kafka.clients.producer..")
        .allowEmptyShould(true)
        .because(
            "system BFF services are strictly stateless and must not own databases or produce Kafka events (ADR-003)");
  }

  public static void checkCoreService(JavaClasses classes) {
    pureDomainRule().check(classes);
    noLombokRule().check(classes);
  }

  public static void checkSystemBff(JavaClasses classes) {
    noLombokRule().check(classes);
    statelessSystemBffRule().check(classes);
  }
}
