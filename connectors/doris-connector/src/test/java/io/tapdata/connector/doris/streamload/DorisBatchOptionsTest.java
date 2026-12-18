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
    void missingModeUsesDiskAndKeepsOriginalThresholds() {
        for (DataMap node : Arrays.asList(null, new DataMap(), new DataMap()
                .kv("writeByteBufferCapacity", 10240).kv("asyncBatchRows", null).kv("asyncBatchSizeMiB", ""))) {
            DorisBatchOptions options = new DorisBatchOptions(node);
            assertTrue(options.disk);
            assertEquals(10000, options.maxRows);
            assertEquals(64L << 20, options.maxBytes);
            assertEquals(5000, options.flushIntervalMs);
            assertEquals(12, options.uploadConcurrency);
        }
    }

    @Test
    void acceptsIntegralNumbersAndNumericStringsWithoutChangingOtherDefaults() {
        DorisBatchOptions options = new DorisBatchOptions(new DataMap()
                .kv("asyncBatchRows", " 125 ").kv("asyncBatchSizeMiB", 8L).kv("asyncFlushIntervalMs", 2000.0));
        assertEquals(125, options.maxRows);
        assertEquals(8L << 20, options.maxBytes);
        assertEquals(2000, options.flushIntervalMs);
        assertEquals(12, options.uploadConcurrency);
    }

    @Test
    void nodeThresholdsAreIndependentOfThePerTableBuffer() {
        DataMap node = new DataMap().kv("writeByteBufferCapacity", 1024)
                .kv("asyncBatchRows", 50000).kv("asyncBatchSizeMiB", 100)
                .kv("asyncFlushIntervalMs", 60000).kv("asyncUploadConcurrency", 128);
        DorisBatchOptions options = new DorisBatchOptions(node);
        assertEquals(50000, options.maxRows);
        assertEquals(100L << 20, options.maxBytes);
        assertEquals(60000, options.flushIntervalMs);
        assertEquals(128, options.uploadConcurrency);
        assertEquals(1024, node.get("writeByteBufferCapacity"));
    }

    @Test
    void batchCapacityAcceptsLegacyAndLargerValuesInMiB() {
        for (int mib : new int[]{100, 101, 128, 256, 2048}) {
            DorisBatchOptions options = new DorisBatchOptions(Collections.singletonMap("asyncBatchSizeMiB", mib));
            assertEquals(mib * 1024L * 1024L, options.maxBytes);
        }
    }

    @Test
    void nodeFormAndRuntimeEnforceTheSameBounds() throws IOException {
        try (InputStream stream = getClass().getResourceAsStream("/spec_doris.json")) {
            assertNotNull(stream);
            JsonNode spec = new ObjectMapper().readTree(stream);
            checkField(spec, "asyncBatchRows", 10000, 1, 50000);
            checkField(spec, "asyncBatchSizeMiB", 64, 1, 2048);
            checkField(spec, "asyncFlushIntervalMs", 5000, 1000, 60000);
            checkField(spec, "asyncUploadConcurrency", 12, 1, 128);
        }
    }

    @Test
    void diskAllowsTwoGiBWithoutByteCountOverflow() {
        DataMap disk = new DataMap().kv("asyncCacheMode", "disk");
        assertEquals(64L << 20, new DorisBatchOptions(disk).maxBytes);
        assertEquals(1L << 30, new DorisBatchOptions(disk.kv("asyncBatchSizeMiB", 1024)).maxBytes);
        assertEquals(2L << 30, new DorisBatchOptions(disk.kv("asyncBatchSizeMiB", 2048)).maxBytes);
        assertThrows(IllegalArgumentException.class, () -> new DorisBatchOptions(disk.kv("asyncBatchSizeMiB", 2049)));
        DataMap memory = new DataMap().kv("asyncCacheMode", "memory").kv("asyncBatchSizeMiB", 129);
        assertThrows(IllegalArgumentException.class, () -> new DorisBatchOptions(memory));
        assertThrows(IllegalArgumentException.class, () -> new DorisBatchOptions(Collections.singletonMap("asyncCacheMode", "unknown")));
        assertTrue(new DorisBatchOptions(Collections.singletonMap("asyncCacheMode", " ")).disk);
        DorisBatchOptions explicit = new DorisBatchOptions(memory.kv("asyncBatchSizeMiB", 128));
        assertFalse(explicit.disk);
        assertEquals(128L << 20, explicit.maxBytes);
    }

    private void checkField(JsonNode spec, String key, int fallback, int min, int max) {
        JsonNode fields = spec.at("/configOptions/node/properties");
        JsonNode field = fields.path(key);
        assertEquals(fallback, field.path("default").asInt());
        assertFalse(field.path("required").asBoolean());
        boolean capacity = "asyncBatchSizeMiB".equals(key);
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
                assertTrue(labels.path(key + "Tip").asText().contains("1–128 MiB"));
                assertTrue(labels.path("asyncCacheModeTip").asText().contains("128 MiB"));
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
