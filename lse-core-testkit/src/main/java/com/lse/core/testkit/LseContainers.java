package com.lse.core.testkit;

import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/** Shared Testcontainers factory helpers pinned to lightweight CI-friendly images. */
public final class LseContainers {

  public static final String POSTGRES_IMAGE = "postgres:17-alpine";
  public static final String KAFKA_IMAGE = "apache/kafka-native:3.9.0";

  private LseContainers() {}

  public static PostgreSQLContainer postgres() {
    return new PostgreSQLContainer(DockerImageName.parse(POSTGRES_IMAGE));
  }

  public static KafkaContainer kafka() {
    return new KafkaContainer(DockerImageName.parse(KAFKA_IMAGE))
        // Testcontainers 2.0.5 defaults CONTROLLER://0.0.0.0:9094, which Kafka 3.9 rejects.
        .withEnv(
            "KAFKA_LISTENERS",
            "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://localhost:9094");
  }
}
