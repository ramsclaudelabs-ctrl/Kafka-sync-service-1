package com.example.accounts.error;

import com.example.accounts.config.KafkaTopicsProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Centralized error handling: transient errors retried with exponential backoff;
 * everything else routed to the DLQ topic with diagnostic headers preserved.
 *
 * <p>Backoff: 200ms → 800ms → 3.2s (3 attempts). After exhaustion, the record is published to the
 * DLQ by {@link DeadLetterPublishingRecoverer}, then the offset is committed so the listener moves on.
 */
@Configuration
public class KafkaErrorConfig {

    @Bean
    public DefaultErrorHandler defaultErrorHandler(
            @SuppressWarnings("rawtypes") KafkaOperations kafkaOperations,
            KafkaTopicsProperties topics,
            MeterRegistry meterRegistry) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaOperations,
                        (ConsumerRecord<?, ?> cr, Exception e) ->
                                new TopicPartition(topics.dlq(), cr.partition()));

        // Exponential backoff with cap.
        ExponentialBackOff backOff = new ExponentialBackOff(200L, 4.0);
        backOff.setMaxInterval(5_000L);
        backOff.setMaxElapsedTime(10_000L); // ≈ 3 attempts within 10s

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);

        // Never retry these — they are deterministic and would just thrash.
        handler.addNotRetryableExceptions(
                DeserializationException.class,
                SerializationException.class,
                IllegalArgumentException.class,
                NullPointerException.class);

        // Explicitly retry transient broker errors.
        handler.addRetryableExceptions(RetriableException.class);

        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                meterRegistry.counter("accounts.consumer.retry",
                        "attempt", String.valueOf(deliveryAttempt)).increment());

        return handler;
    }

    /**
     * Helper so other components can inspect classified failures (e.g. metrics, alerts).
     */
    @Bean
    public ErrorClassifier errorClassifier() {
        return new ErrorClassifier();
    }
}
