package io.tapdata.kafka.schema_mode;

import io.tapdata.connector.error.KafkaErrorCodes;
import io.tapdata.exception.TapCodeException;

/** Keep format errors out of the target's recoverable generic write error. */
public final class InvalidProcessScriptResultException extends TapCodeException {
    InvalidProcessScriptResultException(String detail) {
        super(KafkaErrorCodes.INVALID_PROCESS_SCRIPT_RESULT, "Kafka CUSTOM processScript returned an invalid message: " + detail);
        dynamicDescriptionParameters(getMessage());
    }
}
