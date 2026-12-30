package io.tapdata.connector.iceberg.exception;

import java.util.Objects;

/**
 * Connector exception carrying a structured {@link IcebergErrorCode} and redacted message.
 */
public class IcebergConnectorException extends RuntimeException {

    private final IcebergErrorCode errorCode;

    public IcebergConnectorException(IcebergErrorCode errorCode, String message) {
        super(formatMessage(errorCode, message));
        this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
    }

    public IcebergConnectorException(IcebergErrorCode errorCode, String message, Throwable cause) {
        this(errorCode, message, cause, SecretRedactor.empty());
    }

    public IcebergConnectorException(
            IcebergErrorCode errorCode,
            String message,
            Throwable cause,
            SecretRedactor redactor) {
        super(formatMessage(errorCode, redactor == null ? message : redactor.redact(message)),
                (redactor == null ? SecretRedactor.empty() : redactor).sanitizedCause(cause));
        this.errorCode = Objects.requireNonNull(errorCode, "errorCode");
    }

    public IcebergErrorCode getErrorCode() {
        return errorCode;
    }

    private static String formatMessage(IcebergErrorCode code, String message) {
        String safeCode = code == null ? "UNKNOWN" : code.name();
        String safeMessage = SecretRedactor.redactStatic(message == null ? "" : message);
        if (safeMessage.startsWith(safeCode)) {
            return safeMessage;
        }
        return safeCode + ": " + safeMessage;
    }
}
