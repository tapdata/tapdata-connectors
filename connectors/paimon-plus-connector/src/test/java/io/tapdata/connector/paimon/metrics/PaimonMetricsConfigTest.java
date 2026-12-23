package io.tapdata.connector.paimon.metrics;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.tapdata.connector.paimon.PaimonConnector;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.service.PaimonService;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectionContext;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;

class PaimonMetricsConfigTest {
    private static final String ENABLE = "enableMetrics";
    private static final String INTERVAL = "metricsReportIntervalSeconds";

    @Test
    void connectionNodeAndEqualTableSettingsSurviveInitialization(@TempDir Path warehouse)
            throws Exception {
        PaimonConfig c =
                new PaimonConfig().load(Map.of("warehouse", warehouse.toString(), ENABLE, true));
        c.load(Map.of(ENABLE, " fAlSe ", INTERVAL, " 24.0 ")).load(Map.of());
        c.setTableConfig(Map.of("t", DataMap.create().kv(ENABLE, false).kv(INTERVAL, 24L)));
        PaimonService service = new PaimonService(c, null);
        try {
            service.init();
            assertFalse(PaimonMetricsConfig.from(c).enableMetrics);
            assertEquals(24, PaimonMetricsConfig.from(c).reportIntervalSeconds);
        } finally {
            service.close();
        }
    }

    @Test
    void explicitNullResetsAndAbsentPreserves() {
        PaimonConfig c = new PaimonConfig().load(Map.of(ENABLE, false, INTERVAL, 10));
        c.load(Collections.singletonMap(ENABLE, null));
        assertTrue(c.getEnableMetrics());
        assertEquals(10, c.getMetricsReportIntervalSeconds().intValue());
        c.load(Collections.singletonMap(INTERVAL, null));
        assertEquals(180, PaimonMetricsConfig.from(c).reportIntervalSeconds);
        c.load(Map.of(ENABLE, " TRUE ", INTERVAL, "86400"));
        assertEquals(86400, PaimonMetricsConfig.from(c).reportIntervalSeconds);
    }

    @Test
    void invalidTypesAndDisabledIntervalsStillFail() {
        for (Object v : List.of("", 1, "t", "1", List.of(true))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new PaimonConfig().load(Map.of(ENABLE, v)));
        }
        for (Object v :
                List.of("", 9, 86401, "180.1", 10.5, "2147483648", Long.MAX_VALUE, true, "NaN")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new PaimonConfig().load(Map.of(ENABLE, false, INTERVAL, v)));
        }
    }

    @Test
    void tableOverridesFailEvenWhenSetAfterLoad() {
        for (DataMap table :
                List.of(
                        DataMap.create().kv(ENABLE, false),
                        DataMap.create().kv(ENABLE, "no"),
                        DataMap.create().kv(INTERVAL, "180.5"),
                        DataMap.create().kv(INTERVAL, 60))) {
            PaimonConfig c = new PaimonConfig();
            c.setTableConfig(Map.of("t", table));
            assertEquals(
                    "Metrics settings do not support table overrides",
                    assertThrows(IllegalArgumentException.class, c::validate).getMessage());
            assertThrows(IllegalArgumentException.class, () -> PaimonMetricsConfig.from(c));
            assertThrows(IllegalArgumentException.class, () -> new PaimonService(c, null));
        }
    }

    @Test
    void onStartValidatesTableOverridesEvenWithoutNodeSettings(@TempDir Path warehouse)
            throws Throwable {
        for (DataMap node : new DataMap[] {null, DataMap.create()}) {
            for (DataMap table :
                    List.of(
                            DataMap.create().kv(ENABLE, false),
                            DataMap.create().kv(INTERVAL, 60),
                            DataMap.create().kv(INTERVAL, "invalid"))) {
                var context = mock(TapConnectionContext.class);
                when(context.getConnectionConfig())
                        .thenReturn(DataMap.create().kv("warehouse", warehouse.toString()));
                when(context.getLog()).thenReturn(mock(Log.class));
                when(context.getNodeConfig()).thenReturn(node);
                when(context.getTableNodeConfig()).thenReturn(Map.of("t", table));
                var connector = new PaimonConnector();
                try {
                    assertEquals(
                            "Metrics settings do not support table overrides",
                            assertThrows(
                                            IllegalArgumentException.class,
                                            () -> connector.onStart(context))
                                    .getMessage());
                } finally {
                    connector.onStop(context);
                }
            }
        }
    }

    @Test
    void formAndTranslations() throws Exception {
        try (var input = getClass().getResourceAsStream("/spec.json")) {
            var spec = new ObjectMapper().readTree(input);
            var fields = spec.at("/configOptions/node/properties");
            assertEquals(160, fields.get(ENABLE).get("x-index").asInt());
            assertEquals(165, fields.get(INTERVAL).get("x-index").asInt());
            assertTrue(fields.get(ENABLE).get("default").asBoolean());
            assertEquals(180, fields.get(INTERVAL).get("default").asInt());
            for (String field : List.of(ENABLE, INTERVAL)) {
                assertFalse(fields.get(field).path("x-perTable").asBoolean());
            }
            for (String locale : List.of("en_US", "zh_CN", "zh_TW")) {
                for (String key :
                        List.of(
                                ENABLE,
                                ENABLE + "_tip",
                                INTERVAL,
                                INTERVAL + "_tip",
                                INTERVAL + "_placeholder")) {
                    assertFalse(
                            spec.path("messages").path(locale).path(key).asText().isBlank(),
                            locale + key);
                }
            }
        }
    }
}
