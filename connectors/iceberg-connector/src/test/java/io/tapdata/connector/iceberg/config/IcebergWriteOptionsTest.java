package io.tapdata.connector.iceberg.config;

import io.tapdata.connector.iceberg.TestFixtures;
import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergWriteOptionsTest {

    @Test
    void fileFormatIsOptionalAndNormalized() {
        assertNull(options(node(Collections.emptyMap())).getFileFormat());
        assertEquals(
                DataFileFormat.ORC, options(node(Map.of("fileFormat", " ORC "))).getFileFormat());
        assertEquals(
                DataFileFormat.PARQUET,
                options(node(Map.of("fileFormat", "parquet"))).getFileFormat());
    }

    @Test
    void fileFormatRejectsValuesOutsideParquetAndOrc() {
        IcebergConnectorException e =
                assertThrows(
                        IcebergConnectorException.class,
                        () -> options(node(Map.of("fileFormat", "avro"))));
        assertEquals(IcebergErrorCode.ICEBERG_CONFIG_INVALID, e.getErrorCode());
        assertTrue(e.getMessage().contains("fileFormat"), e.getMessage());
    }

    @Test
    void orcCompressionCodecDefaultsToZstdAndIsNormalized() {
        assertEquals(
                IcebergWriteOptions.DEFAULT_ORC_CODEC,
                options(node(Collections.emptyMap())).getOrcCompressionCodec());
        assertEquals("zlib", options(node(Map.of("orcCompressionCodec", " ZLIB "))).getOrcCompressionCodec());
        assertEquals("none", options(node(Map.of("orcCompressionCodec", "none"))).getOrcCompressionCodec());
    }

    @Test
    void orcCompressionCodecRejectsParquetOnlyAndUnknownNames() {
        for (String invalid : new String[] {"gzip", "uncompressed", "lzo", "brotli"}) {
            IcebergConnectorException e =
                    assertThrows(
                            IcebergConnectorException.class,
                            () -> options(node(Map.of("orcCompressionCodec", invalid))));
            assertEquals(IcebergErrorCode.ICEBERG_CONFIG_INVALID, e.getErrorCode());
            assertTrue(e.getMessage().contains("orcCompressionCodec"), e.getMessage());
        }
    }

    @Test
    void compressionCodecFollowsTheFileFormat() {
        IcebergWriteOptions options = options(node(Map.of("orcCompressionCodec", "snappy")));
        assertEquals("zstd", options.compressionCodecFor(DataFileFormat.PARQUET));
        assertEquals("snappy", options.compressionCodecFor(DataFileFormat.ORC));
    }

    private static Map<String, Object> node(Map<String, Object> extra) {
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("microBatchMaxRecords", 10);
        node.put("commitIntervalMs", 1000);
        node.put("commitTimeoutMs", 30000);
        node.put("stopTimeoutSeconds", 30);
        node.putAll(extra);
        return node;
    }

    private static IcebergWriteOptions options(Map<String, Object> node) {
        return IcebergConfig.fromMaps(
                        Map.of("catalogType", "hadoop", "warehouse", "file:///tmp/wh", "namespace", "db"),
                        node,
                        Collections.emptyMap())
                .getWriteOptions();
    }
}
