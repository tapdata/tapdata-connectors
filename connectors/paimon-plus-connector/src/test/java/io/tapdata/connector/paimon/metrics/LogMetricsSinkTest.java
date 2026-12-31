package io.tapdata.connector.paimon.metrics;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLogger;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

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

    @Test
    void cleanFastPathUnicodeControlsTruncationAndValidation() {
        String cleanValue = "clean_value_123";
        String cleanOverLimit = "a".repeat(256) + "\nignored_after_256";
        String dirtyAtLimit = "b".repeat(255) + "\u2028ignored";
        var e =
                event(
                        EventType.WRITE_HEARTBEAT,
                        "INFO",
                        Map.of(
                                "fastPath",
                                cleanValue,
                                "controls",
                                "a\u0000b\tc\nd\re\u001Ff\u007Fg\u0085h\u2028i\u2029j",
                                "cleanTrunc",
                                cleanOverLimit,
                                "dirtyTrunc",
                                dirtyAtLimit));
        assertSame(cleanValue, e.fields.get("fastPath"));
        assertEquals("a b c d e f g h i j", e.fields.get("controls"));
        assertEquals("a".repeat(256), e.fields.get("cleanTrunc"));
        assertEquals("b".repeat(255) + " ", e.fields.get("dirtyTrunc"));

        assertThrows(
                IllegalArgumentException.class,
                () -> event(EventType.WRITE_HEARTBEAT, "DEBUG", Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> event(EventType.WRITE_HEARTBEAT, null, Map.of()));
        for (String reserved : new String[] {"event", "owner", "table"}) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> event(EventType.WRITE_HEARTBEAT, "INFO", Map.of(reserved, "x")));
        }
        for (String allowed :
                new String[] {"timeout", "interrupted", "cancelled", "io_failure", "unavailable"}) {
            assertEquals(
                    allowed,
                    event(EventType.DEGRADATION_ALERT, "WARN", Map.of("errorSummary", allowed))
                            .fields
                            .get("errorSummary"));
        }
    }

    @Test
    void scalarQuotingCoversWhitespaceDelimitersAndEmptyStrings() throws Exception {
        var scalar = LogMetricsSink.class.getDeclaredMethod("scalar", Object.class);
        scalar.setAccessible(true);
        assertEquals("\"\"", scalar.invoke(null, ""));
        assertEquals("plain_123", scalar.invoke(null, "plain_123"));
        assertEquals("\"a b\"", scalar.invoke(null, "a b"));
        assertEquals("\"a\tb\"", scalar.invoke(null, "a\tb"));
        assertEquals("\"a\nb\"", scalar.invoke(null, "a\nb"));
        assertEquals("\"a\rb\"", scalar.invoke(null, "a\rb"));
        assertEquals("\"a\fb\"", scalar.invoke(null, "a\fb"));
        assertEquals("\"a\u000Bb\"", scalar.invoke(null, "a\u000Bb"));
        assertEquals("\"k=v\"", scalar.invoke(null, "k=v"));
        assertEquals("\"say \\\"hi\\\"\"", scalar.invoke(null, "say \"hi\""));
        assertEquals("\"a\\\\b\"", scalar.invoke(null, "a\\b"));
        assertEquals("\"a\\\\\\\"b\"", scalar.invoke(null, "a\\\"b"));
        assertEquals("42", scalar.invoke(null, 42));
        assertEquals("true", scalar.invoke(null, true));

        // Verify MetricScopeId and PaimonMetricDescriptor zero-regex hex12 and label checks.
        assertEquals(
                "012345abcdef",
                new MetricScopeId("svc", "012345abcdef", MetricScopeId.SERVICE, 0).warehouseHash());
        for (String badHex :
                new String[] {null, "", "012345abcde", "012345abcdef0", "012345ABCDEF", "012345abcdeg"}) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new MetricScopeId("svc", badHex, MetricScopeId.SERVICE, 0));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new PaimonMetricDescriptor(
                                    "paimon_connector_test_total",
                                    PaimonMetricType.COUNTER,
                                    "connectorWrite",
                                    Map.of("warehouse", badHex == null ? "" : badHex),
                                    "help"));
        }
        assertTrue(PaimonMetricDescriptor.isGroup("connectorService"));
        assertFalse(PaimonMetricDescriptor.isGroup(null));
        assertFalse(PaimonMetricDescriptor.isGroup("unknown"));
    }

    @Test
    void onEventRoutesToTapLoggerBySeverityAndPreservesBraces() {
        List<String> infos = new CopyOnWriteArrayList<>();
        List<String> warns = new CopyOnWriteArrayList<>();
        List<String> errors = new CopyOnWriteArrayList<>();
        TapLogger.LogListener previous = TapLogger.getLogListener();
        TapLogger.setLogListener(
                new TapLogger.LogListener() {
                    @Override
                    public void debug(String log) {}

                    @Override
                    public void info(String log) {
                        infos.add(log);
                    }

                    @Override
                    public void warn(String log) {
                        warns.add(log);
                    }

                    @Override
                    public void error(String log) {
                        errors.add(log);
                    }

                    @Override
                    public void fatal(String log) {}

                    @Override
                    public void memory(String log) {}
                });
        try {
            LogMetricsSink sink = new LogMetricsSink();
            PaimonMetricEvent infoEvent =
                    event(EventType.COMMIT_COMPLETED, "INFO", Map.of("detail", "a{}b"));
            PaimonMetricEvent warnEvent =
                    event(EventType.DEGRADATION_ALERT, "WARN", Map.of("alertCode", "SLOW_COMMIT"));
            PaimonMetricEvent errorEvent =
                    event(EventType.DIAGNOSTIC_FAILURE, "ERROR", Map.of("errorType", "IOException"));

            sink.onEvent(infoEvent);
            sink.onEvent(warnEvent);
            sink.onEvent(errorEvent);

            assertEquals(1, infos.size());
            assertTrue(infos.get(0).contains(LogMetricsSink.TAG));
            assertTrue(infos.get(0).contains(LogMetricsSink.format(infoEvent)));
            assertTrue(infos.get(0).contains("detail=a{}b"));

            assertEquals(1, warns.size());
            assertTrue(warns.get(0).contains(LogMetricsSink.format(warnEvent)));

            assertEquals(1, errors.size());
            assertTrue(errors.get(0).contains(LogMetricsSink.format(errorEvent)));
        } finally {
            TapLogger.setLogListener(previous);
        }
    }
}
