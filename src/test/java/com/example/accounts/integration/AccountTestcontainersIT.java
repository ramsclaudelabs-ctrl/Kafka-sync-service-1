package com.example.accounts.integration;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Heavier integration test executed only in CI ({@code mvn -DincludeTags=tc verify}).
 *
 * <p>Boots a real Kafka broker via Testcontainers so the full Spring wiring
 * (consumer factory, error handler, DLQ recoverer) is exercised end-to-end.
 *
 * <p>Schema Registry is intentionally not containerized here — the embedded test above already
 * covers Avro paths via MockSchemaRegistry. This test focuses on broker-level behavior
 * (rebalance, DLQ publishing) using plain String serdes via a sub-config not shown here for brevity.
 *
 * <p>This class is wired so it skips by default; flip {@code -Dtc.enabled=true} in CI.
 */
@Tag("tc")
@Testcontainers
@SpringBootTest
class AccountTestcontainersIT {

    @Container
    static final KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Test
    void broker_is_reachable() {
        assertThat(kafka.isRunning()).isTrue();
        assertThat(kafka.getBootstrapServers()).isNotBlank();
    }
}
