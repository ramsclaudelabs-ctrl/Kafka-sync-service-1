package com.example.accounts.error;

import org.apache.kafka.common.errors.RetriableException;
import org.springframework.kafka.support.serializer.DeserializationException;

/**
 * Tiny utility that decides whether an exception is worth retrying. Kept as a separate class so
 * the logic is easy to unit-test in isolation.
 */
public class ErrorClassifier {

    public enum Kind { RETRYABLE, POISON_PILL, BUG }

    public Kind classify(Throwable t) {
        if (t == null) return Kind.BUG;
        if (t instanceof DeserializationException) return Kind.POISON_PILL;
        if (t instanceof RetriableException) return Kind.RETRYABLE;
        // Walk causes — wrapped exceptions are common in Kafka clients
        Throwable cause = t.getCause();
        if (cause != null && cause != t) return classify(cause);
        return Kind.BUG;
    }
}
