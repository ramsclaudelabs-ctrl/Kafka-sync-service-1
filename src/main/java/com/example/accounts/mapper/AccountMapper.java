package com.example.accounts.mapper;

import com.example.accounts.avro.AccountProjected;
import com.example.accounts.avro.AccountRaw;
import com.example.accounts.avro.Address;

import java.util.Objects;

/**
 * Pure field-projection: AccountRaw -> AccountProjected.
 *
 * <p>This class is intentionally a {@code final} class with a single static method so it is:
 * <ul>
 *   <li>trivially unit-testable without Spring;</li>
 *   <li>safely callable from multiple consumer threads;</li>
 *   <li>cheap enough to JMH-benchmark (see {@code src/jmh}).</li>
 * </ul>
 *
 * <p>PII fields ({@code taxId}, {@code phone}, {@code ownerEmployeeId}) are intentionally dropped.
 */
public final class AccountMapper {

    private AccountMapper() {}

    public static AccountProjected toProjected(AccountRaw src) {
        Objects.requireNonNull(src, "AccountRaw must not be null");
        Objects.requireNonNull(src.getAccountId(), "accountId is required");

        String displayName = src.getDisplayName() != null && !src.getDisplayName().isBlank()
                ? src.getDisplayName()
                : src.getLegalName();

        String countryCode = null;
        Address addr = src.getPrimaryAddress();
        if (addr != null) {
            countryCode = addr.getCountryCode();
        }

        return AccountProjected.newBuilder()
                .setAccountId(src.getAccountId())
                .setDisplayName(displayName)
                .setAccountType(src.getAccountType().name())
                .setStatus(src.getStatus().name())
                .setIndustry(src.getIndustry())
                .setCountryCode(countryCode)
                .setUpdatedAt(src.getUpdatedAt())
                .setSourceSystem(src.getSourceSystem())
                .build();
    }
}
