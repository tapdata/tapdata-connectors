package io.tapdata.connector.paimon.metrics;

import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLogger;

import java.util.Locale;

public final class LogMetricsSink implements PaimonMetricsSink {
    static final String TAG = "PaimonMetrics";

    @Override
    public void onEvent(PaimonMetricEvent event) {
        String line = format(event);
        switch (event.severity) {
            case "ERROR":
                TapLogger.error(TAG, line);
                break;
            case "WARN":
                TapLogger.warn(TAG, line);
                break;
            default:
                TapLogger.info(TAG, line);
        }
    }

    // No series map, so the default no-op onReconcile is sufficient.
    static void task(Log log, PaimonMetricEvent event) {
        if (log == null || !event.deliverToTaskLog || !PaimonMetricEvent.taskAllowed(event.type))
            return;
        String line = format(event);
        switch (event.severity) {
            case "ERROR":
                log.error(line);
                break;
            case "WARN":
                log.warn(line);
                break;
            default:
                log.info(line);
        }
    }

    static String format(PaimonMetricEvent event) {
        StringBuilder line =
                new StringBuilder("[paimon-metrics] event=")
                        .append(event.type.name().toLowerCase(Locale.ROOT))
                        .append(" owner=")
                        .append(scalar(event.ownerId));
        if (!MetricScopeId.SERVICE.equals(event.tableKey))
            line.append(" table=").append(scalar(event.tableKey));
        event.fields.forEach(
                (key, value) -> line.append(' ').append(key).append('=').append(scalar(value)));
        return line.toString();
    }

    private static String scalar(Object value) {
        String s = value.toString();
        return value instanceof String && needsQuoting(s) ? quote(s) : s;
    }

    private static boolean needsQuoting(String s) {
        int len = s.length();
        if (len == 0) return true;
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c == ' '
                    || c == '\t'
                    || c == '\n'
                    || c == '\u000B'
                    || c == '\f'
                    || c == '\r'
                    || c == '='
                    || c == '"'
                    || c == '\\') {
                return true;
            }
        }
        return false;
    }

    private static String quote(String s) {
        StringBuilder out = new StringBuilder(s.length() + 4).append('"');
        for (int i = 0, len = s.length(); i < len; i++) {
            char c = s.charAt(i);
            if (c == '\\' || c == '"') out.append('\\');
            out.append(c);
        }
        return out.append('"').toString();
    }
}
