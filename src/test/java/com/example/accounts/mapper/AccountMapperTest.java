package com.example.accounts.mapper;

import com.example.accounts.avro.*;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.*;

class AccountMapperTest {

    @Test
    void projects_required_fields_and_drops_pii() {
        AccountRaw raw = AccountRaw.newBuilder()
                .setAccountId("acc-1")
                .setLegalName("Acme Corporation")
                .setDisplayName("Acme")
                .setAccountType(AccountType.BUSINESS)
                .setStatus(AccountStatus.ACTIVE)
                .setTaxId("EIN-123-45-6789")
                .setPhone("+1 555 1212")
                .setOwnerEmployeeId("emp-99")
                .setIndustry("Software")
                .setPrimaryAddress(Address.newBuilder()
                        .setLine1("1 Infinite Loop")
                        .setCity("Cupertino")
                        .setPostalCode("95014")
                        .setCountryCode("US")
                        .build())
                .setCreatedAt(Instant.now().toEpochMilli())
                .setUpdatedAt(Instant.now().toEpochMilli())
                .setSourceSystem("SFDC")
                .build();

        AccountProjected out = AccountMapper.toProjected(raw);

        assertThat(out.getAccountId()).isEqualTo("acc-1");
        assertThat(out.getDisplayName()).isEqualTo("Acme");
        assertThat(out.getAccountType()).isEqualTo("BUSINESS");
        assertThat(out.getStatus()).isEqualTo("ACTIVE");
        assertThat(out.getIndustry()).isEqualTo("Software");
        assertThat(out.getCountryCode()).isEqualTo("US");
        assertThat(out.getSourceSystem()).isEqualTo("SFDC");
        // No accessor exists for PII fields on the projected schema — that's the test.
    }

    @Test
    void falls_back_to_legalName_when_displayName_is_blank() {
        AccountRaw raw = baseRaw().setDisplayName("   ").build();
        assertThat(AccountMapper.toProjected(raw).getDisplayName()).isEqualTo("Acme Corporation");
    }

    @Test
    void falls_back_to_legalName_when_displayName_is_null() {
        AccountRaw raw = baseRaw().setDisplayName(null).build();
        assertThat(AccountMapper.toProjected(raw).getDisplayName()).isEqualTo("Acme Corporation");
    }

    @Test
    void country_is_null_when_no_address() {
        AccountRaw raw = baseRaw().setPrimaryAddress(null).build();
        assertThat(AccountMapper.toProjected(raw).getCountryCode()).isNull();
    }

    @Test
    void throws_when_required_id_is_missing() {
        assertThatThrownBy(() -> AccountMapper.toProjected(null))
                .isInstanceOf(NullPointerException.class);
    }

    private AccountRaw.Builder baseRaw() {
        return AccountRaw.newBuilder()
                .setAccountId("acc-2")
                .setLegalName("Acme Corporation")
                .setAccountType(AccountType.BUSINESS)
                .setStatus(AccountStatus.ACTIVE)
                .setCreatedAt(0L)
                .setUpdatedAt(0L)
                .setSourceSystem("SFDC");
    }
}
