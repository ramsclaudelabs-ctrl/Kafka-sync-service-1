# GitHub Copilot instructions — kafka-accounts-service

Copilot, when generating code for this repo, follow these conventions strictly. They reflect
choices we've already made and shouldn't be re-debated in completions.

## Stack & versions

- Java 21, Spring Boot 3.3.x, Spring Kafka 3.x, Maven 3.9.x.
- Avro 1.11.x with `SpecificRecord` only — never `GenericRecord`.
- Confluent `kafka-avro-serializer` + Confluent Cloud Schema Registry.
- Tests: JUnit 5 + AssertJ + Mockito + `@EmbeddedKafka` for fast tests, Testcontainers for IT.
- JMH 1.37 for mapper micro-benchmarks under `src/jmh/java`.

## Code style

- Mappers are `final` classes with private constructors and a single public `static` method.
- Configuration is `@ConfigurationProperties` records with `jakarta.validation` annotations.
- Avoid `Optional` in record fields; use nullable typed values instead.
- All Kafka listeners must:
  - Use a dedicated `ConcurrentKafkaListenerContainerFactory` bean (one per topic family).
  - Use `AckMode.MANUAL_IMMEDIATE` and commit the offset only after a successful producer ack.
  - Wrap downstream sends in `CompletableFuture.whenComplete(...)` and rethrow on failure so
    `DefaultErrorHandler` routes to DLQ.
- Producers must be configured with `acks=all`, `enable.idempotence=true`, `compression.type=zstd`,
  `linger.ms=20`, `batch.size=64KB`.
- Error handling lives in `error/KafkaErrorConfig.java` — do not add per-listener try/catch logic.

## Avro

- New fields on **input** topics must be added as `["null", "<type>"]` with `"default": null` so
  the BACKWARD compatibility rule on Confluent Cloud is not violated.
- New fields on the **output** topic are also nullable with defaults.
- Never change a field's name or type in place — add a new field and migrate consumers first.
- Run `mvn generate-sources` after editing any `.avsc` file. Generated classes go to
  `target/generated-sources/avro` and are not committed.

## Testing

- One unit test per mapper branch (happy, nulls, fallbacks, missing required → throws).
- For listener-level tests, use `@EmbeddedKafka` + `MockSchemaRegistry` (`mock://` URL). Avoid
  Testcontainers unless the test needs a real broker for rebalance / DLQ flow.
- Tests must not sleep — use `Awaitility.await().atMost(...)`.
- Tag heavier Testcontainers tests with `@Tag("tc")`; CI runs them in a separate phase.

## Observability

- Every public Spring component must emit at least one Micrometer metric (counter or timer).
- Tag metric names with `service` and `env` via the global `MeterFilter` — do not add tags inline.
- Logback profile `prod` emits JSON; `local` emits human-readable. Don't add a new logback config.

## Don'ts

- Don't introduce Kafka Streams or Flink. The transform is intentionally per-record stateless.
- Don't add `@Transactional` around Kafka sends — idempotent producer is enough.
- Don't catch and swallow `KafkaException` — let the configured `DefaultErrorHandler` see it.
- Don't `@Autowire` field-injection — constructor-inject everything.

## Files Copilot must not rewrite

- `src/main/avro/*.avsc` — schema changes require human review and a compatibility check.
- `helm/templates/secretproviderclass.yaml` — touching this can break Key Vault binding.
- `pom.xml` Avro & Confluent versions — bumps require regenerating sources and full IT pass.
