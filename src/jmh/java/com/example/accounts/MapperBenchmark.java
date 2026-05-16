package com.example.accounts;

import com.example.accounts.avro.*;
import com.example.accounts.mapper.AccountMapper;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Micro-benchmark for the field-projection mapper. Establishes a single-thread upper bound for
 * "how fast can one core map records" — useful when sizing pods and partition counts.
 *
 * <p>Run with: {@code ./mvnw -Pjmh clean package && java -jar target/benchmarks.jar -i 5 -wi 3 -f 1}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Benchmark)
@Fork(1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 5)
public class MapperBenchmark {

    private AccountRaw raw;

    @Setup
    public void setup() {
        raw = AccountRaw.newBuilder()
                .setAccountId("acc-bench")
                .setLegalName("Acme Corporation")
                .setDisplayName("Acme")
                .setAccountType(AccountType.BUSINESS)
                .setStatus(AccountStatus.ACTIVE)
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
    }

    @Benchmark
    public void project(Blackhole bh) {
        bh.consume(AccountMapper.toProjected(raw));
    }
}
