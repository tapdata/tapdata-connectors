package io.tapdata.kafka.schema_mode;

/** A deterministic CUSTOM message format error that retrying the same event cannot fix. */
public final class InvalidProcessScriptResultException extends RuntimeException {
    InvalidProcessScriptResultException(String detail) {
        super("Kafka CUSTOM processScript returned an invalid message: " + detail);
    }
}
