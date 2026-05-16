package com.example.accounts;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * Entry point for the Accounts field-projection service.
 *
 * <p>This service reads {@code accounts.raw.v1}, projects a subset of fields
 * (see {@link com.example.accounts.mapper.AccountMapper}), and writes
 * {@code accounts.projected.v1}. Errors are routed to {@code accounts.projected.v1.DLQ}.
 */
@SpringBootApplication
@EnableKafka
public class AccountsServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountsServiceApplication.class, args);
    }
}
