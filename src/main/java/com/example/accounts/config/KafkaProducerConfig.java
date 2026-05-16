package com.example.accounts.config;

import com.example.accounts.avro.AccountProjected;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Producer factory + KafkaTemplate for the projected AccountProjected sink.
 *
 * <p>{@code enable.idempotence=true} together with {@code acks=all} guarantees that producer-side
 * retries do not create duplicates, even with {@code max.in.flight.requests.per.connection=5}.
 */
@Configuration
public class KafkaProducerConfig {

    private final KafkaProperties bootProps;

    public KafkaProducerConfig(KafkaProperties bootProps) {
        this.bootProps = bootProps;
    }

    @Bean
    public ProducerFactory<String, AccountProjected> producerFactory() {
        Map<String, Object> props = new HashMap<>(bootProps.buildProducerProperties(null));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, AccountProjected> kafkaTemplate(
            ProducerFactory<String, AccountProjected> pf) {
        KafkaTemplate<String, AccountProjected> tpl = new KafkaTemplate<>(pf);
        tpl.setObservationEnabled(true); // Micrometer Observation for tracing
        return tpl;
    }
}
