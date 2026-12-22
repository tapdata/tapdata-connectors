package io.tapdata.connector.paimon.metrics;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapdata.entity.logger.Log;

import org.junit.jupiter.api.Test;

import java.util.Map;

class LogMetricsSinkTest {
    static PaimonMetricEvent event(EventType type, String severity, Map<String, ?> fields) {
        return new PaimonMetricEvent(type, severity, "abcdefgh123", "db.t", 1, fields);
    }

    @Test
    void safeScalarsAndFixedHeader() {
        assertThrows(
                IllegalArgumentException.class,
                () -> event(EventType.WRITE_HEARTBEAT, "INFO", Map.of("row", new Object())));
        assertThrows(
                IllegalArgumentException.class,
                () -> event(EventType.WRITE_HEARTBEAT, "INFO", Map.of("owner", "other")));
        var e =
                event(
                        EventType.DIAGNOSTIC_FAILURE,
                        "ERROR",
                        Map.of(
                                "errorType",
                                "IO\nError",
                                "errorSummary",
                                "timeout accessKey=SECRET",
                                "detail",
                                "x".repeat(300)));
        assertFalse(e.fields.containsKey("errorSummary"));
        assertEquals(256, e.fields.get("detail").toString().length());
        String line = LogMetricsSink.format(e);
        assertTrue(
                line.startsWith(
                        "[paimon-metrics] event=diagnostic_failure owner=abcdefgh table=db.t "));
        assertFalse(line.contains("\n"));
        assertFalse(line.contains("SECRET"));
        assertThrows(UnsupportedOperationException.class, e.fields::clear);
        assertEquals(
                "timeout",
                event(EventType.DEGRADATION_ALERT, "WARN", Map.of("errorSummary", "timeout"))
                        .fields
                        .get("errorSummary"));
    }

    @Test
    void taskLogWhitelist() {
        Log log = mock(Log.class);
        for (EventType type : EventType.values()) {
            if (type == EventType.DEGRADATION_ALERT
                    || type == EventType.INITIAL_SYNC_SUMMARY
                    || type == EventType.SERVICE_STOP_SUMMARY) continue;
            var e = event(type, "ERROR", Map.of());
            assertFalse(e.deliverToTaskLog);
            LogMetricsSink.task(log, e);
        }
        verifyNoInteractions(log);
        var stop = event(EventType.SERVICE_STOP_SUMMARY, "INFO", Map.of());
        assertTrue(stop.priorityTaskLog);
        LogMetricsSink.task(log, stop);
        verify(log).info(LogMetricsSink.format(stop));
    }
}
