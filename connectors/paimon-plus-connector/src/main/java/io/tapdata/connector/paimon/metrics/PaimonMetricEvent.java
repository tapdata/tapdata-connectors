package io.tapdata.connector.paimon.metrics;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

public final class PaimonMetricEvent {
    private static final Pattern KEY = Pattern.compile("[a-zA-Z][a-zA-Z0-9_]*");
    public final EventType type;
    public final String severity;
    public final String ownerId;
    public final String tableKey;
    public final long timestampMillis;
    public final Map<String, Object> fields;
    public final boolean deliverToTaskLog;
    public final boolean priorityTaskLog;

    public PaimonMetricEvent(
            EventType type,
            String severity,
            String owner,
            String table,
            long timestampMillis,
            Map<String, ?> fields) {
        this.type = Objects.requireNonNull(type);
        if (!isValidSeverity(severity)
                || timestampMillis < 0
                || owner.isEmpty()
                || table.isEmpty()) throw new IllegalArgumentException("Invalid event header");
        this.severity = severity;
        this.ownerId = clean(owner.substring(0, Math.min(8, owner.length())));
        this.tableKey = clean(table);
        this.timestampMillis = timestampMillis;
        deliverToTaskLog = taskAllowed(type);
        priorityTaskLog =
                deliverToTaskLog
                        && (type != EventType.DEGRADATION_ALERT || severity.equals("ERROR"));
        Map<String, Object> copy = new LinkedHashMap<>();
        fields.forEach(
                (key, value) -> {
                    if (!KEY.matcher(key).matches()
                            || isReservedKey(key)
                            || !(value instanceof String
                                    || value instanceof Integer
                                    || value instanceof Long
                                    || value instanceof Boolean
                                    || value instanceof Double
                                            && Double.isFinite((Double) value))) {
                        throw new IllegalArgumentException("Invalid event field");
                    }
                    if ("errorSummary".equals(key)) {
                        // Never forward an arbitrary exception message, even after redaction.
                        if (isAllowedErrorSummary(value)) {
                            copy.put(key, value);
                        }
                    } else {
                        copy.put(key, value instanceof String ? clean((String) value) : value);
                    }
                });
        this.fields = Collections.unmodifiableMap(copy);
    }

    private static boolean isValidSeverity(String severity) {
        if (severity == null) return false;
        switch (severity) {
            case "INFO":
            case "WARN":
            case "ERROR":
                return true;
            default:
                return false;
        }
    }

    private static boolean isReservedKey(String key) {
        switch (key) {
            case "event":
            case "owner":
            case "table":
                return true;
            default:
                return false;
        }
    }

    private static boolean isAllowedErrorSummary(Object value) {
        if (!(value instanceof String)) return false;
        switch ((String) value) {
            case "timeout":
            case "interrupted":
            case "cancelled":
            case "io_failure":
            case "unavailable":
                return true;
            default:
                return false;
        }
    }

    private static String clean(String text) {
        int limit = Math.min(256, text.length());
        for (int i = 0; i < limit; i++) {
            if (isDirty(text.charAt(i))) {
                char[] buf = new char[limit];
                text.getChars(0, i, buf, 0);
                buf[i] = ' ';
                for (int j = i + 1; j < limit; j++) {
                    char c = text.charAt(j);
                    buf[j] = isDirty(c) ? ' ' : c;
                }
                return new String(buf);
            }
        }
        return limit == text.length() ? text : text.substring(0, limit);
    }

    private static boolean isDirty(char c) {
        int type = Character.getType(c);
        return type == Character.CONTROL
                || type == Character.LINE_SEPARATOR
                || type == Character.PARAGRAPH_SEPARATOR;
    }

    static boolean taskAllowed(EventType type) {
        return type == EventType.INITIAL_SYNC_SUMMARY
                || type == EventType.SERVICE_STOP_SUMMARY
                || type == EventType.DEGRADATION_ALERT;
    }
}
