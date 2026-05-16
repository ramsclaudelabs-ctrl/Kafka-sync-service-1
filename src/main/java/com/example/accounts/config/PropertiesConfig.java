package com.example.accounts.config;

import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Configuration;

/** Enables {@link KafkaTopicsProperties} binding. */
@Configuration
@ConfigurationPropertiesScan(basePackages = "com.example.accounts.config")
public class PropertiesConfig {
}
