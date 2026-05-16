package com.example.accounts.consumer;

import com.example.accounts.avro.*;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Full happy-path integration test: produce an AccountRaw, the listener picks it up,
 * the mapper projects, and the projected record lands on the sink topic.
 *
 * <p>Uses Spring Kafka's {@code @EmbeddedKafka} plus Confluent's
 * {@code MockSchemaRegistry} (no network — registry url scheme {@code mock://}).
 */
@SpringBootTest
@EmbeddedKafka(partitions = 2,
        topics = {"accounts.raw.v1", "accounts.projected.v1", "accounts.projected.v1.DLQ"})
@TestPropertySource(properties = {
        "spring.kafka.consumer.group-id=accounts-test",
        "spring.kafka.listener.concurrency=2",
        "app.kafka.topics.source=accounts.raw.v1",
        "app.kafka.topics.sink=accounts.projected.v1",
        "app.kafka.topics.dlq=accounts.projected.v1.DLQ"
})
class AccountListenerEmbeddedTest {

    private static final String SR_URL = "mock://test-account-listener";

    @DynamicPropertySource
    static void registryProps(DynamicPropertyRegistry r) {
        r.add("spring.kafka.properties.schema.registry.url", () -> SR_URL);
    }

    @Autowired
    private org.springframework.kafka.test.EmbeddedKafkaBroker broker;

    @Test
    void end_to_end_projection() {
        // --- producer for AccountRaw ---
        Map<String, Object> p = KafkaTestUtils.producerProps(broker);
        p.put("key.serializer", StringSerializer.class);
        p.put("value.serializer", KafkaAvroSerializer.class);
        p.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SR_URL);
        KafkaTemplate<String, AccountRaw> rawProducer =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(p));

        AccountRaw raw = AccountRaw.newBuilder()
                .setAccountId("acc-it-1")
                .setLegalName("Acme Corp")
                .setAccountType(AccountType.BUSINESS)
                .setStatus(AccountStatus.ACTIVE)
                .setIndustry("Software")
                .setCreatedAt(Instant.now().toEpochMilli())
                .setUpdatedAt(Instant.now().toEpochMilli())
                .setSourceSystem("SFDC")
                .build();
        rawProducer.send(new ProducerRecord<>("accounts.raw.v1", raw.getAccountId().toString(), raw));
        rawProducer.flush();

        // --- consumer that observes the projected sink ---
        Map<String, Object> c = KafkaTestUtils.consumerProps("verifier", "true", broker);
        c.put("key.deserializer", StringDeserializer.class);
        c.put("value.deserializer", KafkaAvroDeserializer.class);
        c.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SR_URL);
        c.put("specific.avro.reader", true);
        Consumer<String, AccountProjected> verifier =
                new org.apache.kafka.clients.consumer.KafkaConsumer<>(c);
        verifier.subscribe(java.util.List.of("accounts.projected.v1"));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            ConsumerRecords<String, AccountProjected> records = verifier.poll(Duration.ofMillis(500));
            assertThat(records).isNotEmpty();
            ConsumerRecord<String, AccountProjected> rec = records.iterator().next();
            assertThat(rec.value().getAccountId()).hasToString("acc-it-1");
            assertThat(rec.value().getAccountType()).hasToString("BUSINESS");
            assertThat(rec.value().getStatus()).hasToString("ACTIVE");
            assertThat(rec.value().getDisplayName()).hasToString("Acme Corp");
        });

        verifier.close();
        MockSchemaRegistry.dropScope("test-account-listener");
    }
}
