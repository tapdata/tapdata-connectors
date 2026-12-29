package io.tapdata.connector.doris.streamload;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.entity.utils.DataMap;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

class DorisBatchOptionsTest {
    @Test
    void defaultsAndLegacyTaskUseIndependentTableThresholds() {
        for (DataMap node : Arrays.asList(null, new DataMap(), new DataMap().kv("flushSizeMB", ""))) {
            DorisBatchOptions options = new DorisBatchOptions(node);
            assertTrue(options.disk);
            assertFalse(options.keepLastSameColumnUpdate);
            assertEquals(100L << 20, options.flushSizeBytes);
            assertEquals(30, options.flushTimeoutSeconds);
            assertEquals(0, options.minuteLimitBytes);
        }
        DataMap old = new DataMap().kv("asyncBatchSizeMiB", 1024).kv("asyncFlushIntervalMs", 10000);
        assertEquals(1L << 30, new DorisBatchOptions(old).flushSizeBytes);
        assertEquals(10, new DorisBatchOptions(old).flushTimeoutSeconds);
        DorisBatchOptions explicit = new DorisBatchOptions(old.kv("flushSizeMB", " 8 ").kv("flushTimeoutSeconds", 2)
                .kv("minuteLimitMB", 10000));
        assertEquals(8L << 20, explicit.flushSizeBytes);
        assertEquals(2, explicit.flushTimeoutSeconds);
        assertEquals(10000L << 20, explicit.minuteLimitBytes);
    }

    @Test
    void nodeUsesStarRocksFieldNamesAndDefaults() throws IOException {
        try (InputStream stream = getClass().getResourceAsStream("/spec_doris.json")) {
            JsonNode spec = new ObjectMapper().readTree(stream);
            checkField(spec, "flushSizeMB", 100, 1, 2048);
            checkField(spec, "flushTimeoutSeconds", 30, 1, 3600);
            checkField(spec, "minuteLimitMB", 0, 0, 10000);
            JsonNode fields = spec.at("/configOptions/node/properties");
            JsonNode option = fields.required("keepLastSameColumnUpdate");
            assertEquals("boolean", option.get("type").asText());
            assertTrue(option.get("default").isBoolean());
            assertFalse(option.get("default").asBoolean());
            assertEquals("node_keepLastSameColumnUpdate", option.get("apiServerKey").asText());
            assertEquals(10240, fields.at("/writeByteBufferCapacity/default").asInt());
            for (String old : Arrays.asList("asyncBatchSizeMiB", "asyncFlushIntervalMs", "asyncBatchRows", "asyncUploadConcurrency")) {
                assertFalse(fields.has(old));
            }
        }
    }

    @Test
    void diskAllowsTwoGiBWithoutByteCountOverflow() {
        DataMap disk = new DataMap().kv("asyncCacheMode", "disk");
        assertEquals(100L << 20, new DorisBatchOptions(disk).flushSizeBytes);
        assertEquals(1L << 30, new DorisBatchOptions(disk.kv("flushSizeMB", 1024)).flushSizeBytes);
        assertEquals(2L << 30, new DorisBatchOptions(disk.kv("flushSizeMB", 2048)).flushSizeBytes);
        assertThrows(IllegalArgumentException.class, () -> new DorisBatchOptions(disk.kv("flushSizeMB", 2049)));
        DataMap memory = new DataMap().kv("asyncCacheMode", "memory").kv("flushSizeMB", 129);
        assertThrows(IllegalArgumentException.class, () -> new DorisBatchOptions(memory));
        assertThrows(IllegalArgumentException.class, () -> new DorisBatchOptions(Collections.singletonMap("asyncCacheMode", "unknown")));
        assertTrue(new DorisBatchOptions(Collections.singletonMap("asyncCacheMode", " ")).disk);
        DorisBatchOptions explicit = new DorisBatchOptions(memory.kv("flushSizeMB", 128));
        assertFalse(explicit.disk);
        assertEquals(128L << 20, explicit.flushSizeBytes);
    }

    private void checkField(JsonNode spec, String key, int fallback, int min, int max) {
        JsonNode fields = spec.at("/configOptions/node/properties");
        JsonNode field = fields.path(key);
        assertEquals(fallback, field.path("default").asInt());
        assertFalse(field.path("required").asBoolean());
        boolean capacity = "flushSizeMB".equals(key);
        if (capacity) {
            assertEquals("disk", fields.at("/asyncCacheMode/default").asText());
            assertEquals(".asyncCacheMode", field.at("/x-reactions/dependencies/1").asText());
            assertTrue(field.at("/x-reactions/fulfill/schema/x-component-props.max").asText().contains("'memory' ? 128 : " + max));
            assertTrue(fields.at("/asyncCacheMode/x-reactions/fulfill/state/disabled").asText().contains("> 128"));
        } else {
            assertEquals(fields.at("/writeByteBufferCapacity/x-reactions"), field.path("x-reactions"));
        }
        assertEquals(min, field.path("minimum").asInt());
        assertEquals(max, field.path("maximum").asInt());
        assertEquals(min, field.at("/x-component-props/min").asInt());
        assertEquals(max, field.at("/x-component-props/max").asInt());
        for (String locale : Arrays.asList("en_US", "zh_CN", "zh_TW")) {
            JsonNode labels = spec.path("messages").path(locale);
            assertFalse(labels.path(key).asText().isEmpty());
            if (capacity) {
                assertTrue(labels.path(key + "Tip").asText().contains("1–128 MB"));
                assertTrue(labels.path("asyncCacheModeTip").asText().contains("128 MB"));
            }
            assertTrue(labels.path(key + "Tip").asText().contains(min + "–" + max));
        }
        new DorisBatchOptions(Collections.singletonMap(key, min));
        new DorisBatchOptions(Collections.singletonMap(key, max));
        for (Object invalid : Arrays.asList(min - 1, max + 1, min + 0.5, "invalid", "4294967297", true)) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> new DorisBatchOptions(Collections.singletonMap(key, invalid)));
            assertTrue(error.getMessage().contains(key));
        }
    }
}
