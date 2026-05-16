package com.example.accounts.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.config.MeterFilter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Common Micrometer setup: every metric is tagged with the service name and the
 * deployment environment so Prometheus dashboards can split by env.
 */
@Configuration
public class MetricsConfig {

    @Bean
    public MeterFilter commonTags(@Value("${app.env:local}") String env) {
        return MeterFilter.commonTags(java.util.List.of(
                io.micrometer.core.instrument.Tag.of("service", "kafka-accounts-service"),
                io.micrometer.core.instrument.Tag.of("env", env)
        ));
    }

    @Bean
    public MeterRegistryCustomizerHolder meterRegistryCustomizerHolder(MeterRegistry registry) {
        // Touch the registry so Spring eagerly wires it before any @KafkaListener starts.
        return new MeterRegistryCustomizerHolder(registry);
    }

    public record MeterRegistryCustomizerHolder(MeterRegistry registry) {}
}
