package io.tapdata.connector.iceberg.exception;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Redacts credentials (e.g., object storage accessKey/secretKey) from logs and exception messages
 * so secrets never leak (FR-026).
 */
public final class SecretRedactor {

    private static final String REDACTED = "***";
    private static final Pattern KEY_VALUE_SECRET_PATTERN =
            Pattern.compile(
                    "(?i)(secretKey|secret_key|secret\\.key|accessKey|access_key|access\\.key|password|token)(\\s*[=:]\\s*)([^\\s,;\"'}]+)");

    private final Set<String> literalSecrets;

    public SecretRedactor(Collection<String> secrets) {
        Set<String> set = new LinkedHashSet<>();
        if (secrets != null) {
            for (String s : secrets) {
                if (s != null && !s.isEmpty()) {
                    set.add(s);
                }
            }
        }
        this.literalSecrets = Collections.unmodifiableSet(set);
    }

    public static SecretRedactor empty() {
        return new SecretRedactor(Collections.emptyList());
    }

    public String redact(String message) {
        if (message == null || message.isEmpty()) {
            return message;
        }
        String result = message;
        for (String secret : literalSecrets) {
            result = result.replace(secret, REDACTED);
        }
        return redactStatic(result);
    }

    public static String redactStatic(String message) {
        if (message == null || message.isEmpty()) {
            return message;
        }
        return KEY_VALUE_SECRET_PATTERN.matcher(message).replaceAll("$1$2" + REDACTED);
    }
}
