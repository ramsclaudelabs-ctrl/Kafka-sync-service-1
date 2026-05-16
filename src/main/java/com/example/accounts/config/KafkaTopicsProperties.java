package com.example.accounts.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Strongly-typed configuration for source / sink / DLQ topic names. Bound from
 * {@code app.kafka.topics.*} in application.yml.
 */
@Validated
@ConfigurationProperties(prefix = "app.kafka.topics")
public record KafkaTopicsProperties(
        @NotBlank String source,
        @NotBlank String sink,
        @NotBlank String dlq
) {
}
