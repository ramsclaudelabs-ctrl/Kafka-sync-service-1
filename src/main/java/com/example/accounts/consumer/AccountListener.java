package com.example.accounts.consumer;

import com.example.accounts.avro.AccountProjected;
import com.example.accounts.avro.AccountRaw;
import com.example.accounts.config.KafkaTopicsProperties;
import com.example.accounts.mapper.AccountMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Single Kafka listener for the Accounts pipeline. Reads {@code accounts.raw.v1}, maps to the
 * projected schema, sends to {@code accounts.projected.v1}, then acks the source offset only after
 * the producer ack returns.
 */
@Component
public class AccountListener {

    private static final Logger log = LoggerFactory.getLogger(AccountListener.class);

    private final KafkaTemplate<String, AccountProjected> template;
    private final KafkaTopicsProperties topics;
    private final Timer projectionTimer;

    public AccountListener(KafkaTemplate<String, AccountProjected> template,
                           KafkaTopicsProperties topics,
                           MeterRegistry registry) {
        this.template = template;
        this.topics = topics;
        this.projectionTimer = Timer.builder("accounts.projection.latency")
                .description("End-to-end time from consumer record received to producer ack")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    @KafkaListener(
            topics = "${app.kafka.topics.source}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "accountKafkaListenerContainerFactory"
    )
    public void onMessage(ConsumerRecord<String, AccountRaw> record, Acknowledgment ack) {
        Timer.Sample sample = Timer.start();
        AccountRaw raw = record.value();
        if (raw == null) {
            // Tombstone: pass through to the sink as a null-value record with same key.
            log.debug("Received tombstone for key {} on {}-{}@{}",
                    record.key(), record.topic(), record.partition(), record.offset());
            sendTombstone(record.key(), ack, sample);
            return;
        }

        AccountProjected projected = AccountMapper.toProjected(raw);

        CompletableFuture<SendResult<String, AccountProjected>> future =
                template.send(topics.sink(), record.key(), projected);

        future.whenComplete((res, ex) -> {
            if (ex != null) {
                // Re-throw on the listener thread so DefaultErrorHandler / DLQ takes over.
                throw new RuntimeException("Producer ack failed for key=" + record.key(), ex);
            }
            ack.acknowledge();
            sample.stop(projectionTimer);
            if (log.isDebugEnabled()) {
                log.debug("Projected accountId={} to {}-{}@{}",
                        projected.getAccountId(),
                        res.getRecordMetadata().topic(),
                        res.getRecordMetadata().partition(),
                        res.getRecordMetadata().offset());
            }
        });
    }

    private void sendTombstone(String key, Acknowledgment ack, Timer.Sample sample) {
        template.send(topics.sink(), key, null).whenComplete((r, ex) -> {
            if (ex != null) {
                throw new RuntimeException("Tombstone send failed for key=" + key, ex);
            }
            ack.acknowledge();
            sample.stop(projectionTimer);
        });
    }
}
