package com.example.accounts.config;

import com.example.accounts.avro.AccountRaw;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Wires the consumer factory and the listener container factory.
 *
 * <p>Key choices:
 * <ul>
 *   <li>{@link ErrorHandlingDeserializer} wraps the Avro deserializer so a poison-pill record
 *       cannot crash the listener — it surfaces as a {@code DeserializationException} that the
 *       configured error handler routes to the DLQ.</li>
 *   <li>{@code AckMode.MANUAL_IMMEDIATE} — offsets are committed only after the producer
 *       acknowledges the projected record, giving us at-least-once with no loss on crash.</li>
 *   <li>{@code CooperativeStickyAssignor} — minimizes partition movement during rebalances.</li>
 * </ul>
 */
@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    private final KafkaProperties bootProps;

    @Value("${spring.kafka.listener.concurrency:6}")
    private int concurrency;

    public KafkaConsumerConfig(KafkaProperties bootProps) {
        this.bootProps = bootProps;
    }

    @Bean
    public ConsumerFactory<String, AccountRaw> consumerFactory() {
        Map<String, Object> props = new HashMap<>(bootProps.buildConsumerProperties(null));
        // Wrap both key & value deserializers in ErrorHandlingDeserializer so poison pills route to DLQ
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaAvroDeserializer.class);
        // Ensure we deserialize into the generated SpecificRecord, not GenericRecord
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean(name = "accountKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, AccountRaw>
    accountKafkaListenerContainerFactory(ConsumerFactory<String, AccountRaw> cf) {
        ConcurrentKafkaListenerContainerFactory<String, AccountRaw> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(concurrency);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setObservationEnabled(true); // Micrometer Observation
        return factory;
    }
}
