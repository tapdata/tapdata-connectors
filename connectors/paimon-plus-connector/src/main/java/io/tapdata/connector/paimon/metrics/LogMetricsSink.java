package io.tapdata.connector.paimon.metrics;

import io.tapdata.entity.logger.Log;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;

public final class LogMetricsSink implements PaimonMetricsSink {
    private static final class Engine {
        static final Logger LOG = LoggerFactory.getLogger("io.tapdata.connector.paimon.metrics");
    }

    @Override
    public void onEvent(PaimonMetricEvent event) {
        String line = format(event);
        switch (event.severity) {
            case "ERROR":
                Engine.LOG.error(line);
                break;
            case "WARN":
                Engine.LOG.warn(line);
                break;
            default:
                Engine.LOG.info(line);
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
        return value instanceof String && (s.isEmpty() || s.matches(".*[\\s=\"\\\\].*"))
                ? "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
                : s;
    }
}
