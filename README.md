# kafka-accounts-service

Real-time Avro field-projection for the Accounts domain.

```
accounts.raw.v1  ──▶  [this service]  ──▶  accounts.projected.v1
                              │
                              └─ on error ──▶  accounts.projected.v1.DLQ
```

See [`../ARCHITECTURE.md`](../ARCHITECTURE.md) for the full design and
[`../docs/perf-tuning.md`](../docs/perf-tuning.md) for performance guidance.

## Build

```bash
./mvnw clean verify          # generates Avro sources, compiles, runs unit + embedded tests
./mvnw -Pjmh clean package   # builds target/benchmarks.jar
```

## Run locally

```bash
docker compose -f ../docs/local-kafka-compose.yml up -d   # broker + schema-registry
./mvnw spring-boot:run
```

Override topic / broker via env vars (see `application.yml` for the full list).

## Run JMH

```bash
./mvnw -Pjmh clean package
java -jar target/benchmarks.jar -i 5 -wi 3 -f 1
```

## Deploy to AKS

```bash
docker build -t myacr.azurecr.io/kafka-accounts-service:1.0.0 .
docker push  myacr.azurecr.io/kafka-accounts-service:1.0.0
helm upgrade --install accounts ./helm -n kafka-platform -f helm/values.yaml
```

## Project layout

```
src/
├── main/
│   ├── avro/                       Avro schemas (input & output)
│   ├── java/com/example/accounts/
│   │   ├── AccountsServiceApplication.java
│   │   ├── config/                 Kafka consumer/producer/topic config
│   │   ├── consumer/               @KafkaListener
│   │   ├── mapper/                 pure field-projection
│   │   ├── error/                  DLQ + classifier
│   │   └── metrics/                Micrometer setup
│   └── resources/
│       ├── application.yml
│       └── logback-spring.xml
├── test/                           JUnit 5 + @EmbeddedKafka + Testcontainers
└── jmh/java/                       JMH micro-benchmark
helm/                               AKS chart
.github/copilot-instructions.md     Copilot conventions
Dockerfile
pom.xml
```

## Field projection

Input fields (`AccountRaw`) are listed in `src/main/avro/AccountRaw.avsc`. Output fields
(`AccountProjected`) are listed in `src/main/avro/AccountProjected.avsc`. The mapping is in
`mapper/AccountMapper.java`.

| Output field   | Source                                             |
|----------------|----------------------------------------------------|
| `accountId`    | `accountId`                                        |
| `displayName`  | `displayName`, falling back to `legalName`         |
| `accountType`  | `accountType.name()`                               |
| `status`       | `status.name()`                                    |
| `industry`     | `industry`                                         |
| `countryCode`  | `primaryAddress.countryCode` (null if no address)  |
| `updatedAt`    | `updatedAt`                                        |
| `sourceSystem` | `sourceSystem`                                     |

PII fields (`taxId`, `phone`, `ownerEmployeeId`) are intentionally dropped.
