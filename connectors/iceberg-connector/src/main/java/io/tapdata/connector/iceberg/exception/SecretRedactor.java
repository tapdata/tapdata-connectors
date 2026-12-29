package io.tapdata.connector.iceberg.exception;

import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Redacts credentials (e.g., object storage accessKey/secretKey) from logs and exception messages
 * so secrets never leak (FR-026).
 */
public final class SecretRedactor {

    private static final String REDACTED = "***";
    private static final int MIN_LITERAL_SECRET_LENGTH = 4;
    private static final Pattern KEY_VALUE_SECRET_PATTERN =
            Pattern.compile(
                    "(?i)(aws_secret_access_key|aws_access_key_id|secretKey|secret_key|secret\\.key|accessKey|access_key|access\\.key|sessionToken|session_token|credential|password|token)(\\s*[=:]\\s*)([^\\s,;\"'}]+)");
    private static final Pattern URI_USERINFO_PATTERN =
            Pattern.compile("([a-zA-Z][a-zA-Z0-9+.-]*://)([^\\s/@:]+):([^\\s/@]+)@");

    private final Set<String> literalSecrets;

    public SecretRedactor(Collection<String> secrets) {
        Set<String> set = new LinkedHashSet<>();
        if (secrets != null) {
            for (String s : secrets) {
                if (s != null && s.length() >= MIN_LITERAL_SECRET_LENGTH) {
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

    // printStackTrace includes causes and suppressed failures. Copy without mutating shared errors.
    // https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Throwable.html#printStackTrace()
    Throwable sanitizedCause(Throwable failure) {
        return copy(failure, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private Throwable copy(Throwable failure, Set<Throwable> seen) {
        if (failure == null || seen.size() >= 64 || !seen.add(failure)) {
            return null;
        }
        String message = failure.getMessage();
        Throwable safe = new Exception(failure.getClass().getName()
                + (message == null ? "" : ": " + redact(message)));
        safe.setStackTrace(failure.getStackTrace());
        safe.initCause(copy(failure.getCause(), seen));
        for (Throwable suppressed : failure.getSuppressed()) {
            Throwable nested = copy(suppressed, seen);
            if (nested != null) {
                safe.addSuppressed(nested);
            }
        }
        return safe;
    }

    public static String redactStatic(String message) {
        if (message == null || message.isEmpty()) {
            return message;
        }
        String step1 = URI_USERINFO_PATTERN.matcher(message).replaceAll("$1" + REDACTED + ":" + REDACTED + "@");
        return KEY_VALUE_SECRET_PATTERN.matcher(step1).replaceAll("$1$2" + REDACTED);
    }
}
