package io.tapdata.connector.paimon.metrics;

import java.util.Arrays;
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
        if (!Arrays.asList("INFO", "WARN", "ERROR").contains(severity)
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
                            || Arrays.asList("event", "owner", "table").contains(key)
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
                        if (Arrays.asList(
                                        "timeout",
                                        "interrupted",
                                        "cancelled",
                                        "io_failure",
                                        "unavailable")
                                .contains(value)) {
                            copy.put(key, value);
                        }
                    } else {
                        copy.put(key, value instanceof String ? clean((String) value) : value);
                    }
                });
        this.fields = Collections.unmodifiableMap(copy);
    }

    private static String clean(String text) {
        return text.substring(0, Math.min(256, text.length()))
                .replaceAll("[\\p{Cntrl}\\p{Zl}\\p{Zp}]", " ");
    }

    static boolean taskAllowed(EventType type) {
        return type == EventType.INITIAL_SYNC_SUMMARY
                || type == EventType.SERVICE_STOP_SUMMARY
                || type == EventType.DEGRADATION_ALERT;
    }
}
