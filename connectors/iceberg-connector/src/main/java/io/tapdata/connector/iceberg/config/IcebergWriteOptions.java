package io.tapdata.connector.iceberg.config;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Validated node-level write options.
 */
public final class IcebergWriteOptions {

    public static final int DEFAULT_FORMAT_VERSION = 2;
    public static final String DEFAULT_V1_OP_FIELD = "_tapdata_op";
    public static final String DEFAULT_V1_OP_ORDER_FIELD = "_tapdata_op_ts";
    public static final int DEFAULT_MICRO_BATCH_MAX_RECORDS = 5000;
    public static final int MAX_MICRO_BATCH_RECORDS = 1 << 24;
    public static final int DEFAULT_COMMIT_INTERVAL_MS = 10000;
    public static final int DEFAULT_COMMIT_TIMEOUT_MS = 60000;
    public static final int DEFAULT_STOP_TIMEOUT_SECONDS = 180;
    public static final String DEFAULT_PARQUET_CODEC = "zstd";
    public static final String DEFAULT_ORC_CODEC = "zstd";

    private static final Set<String> VALID_PARQUET_CODECS =
            Set.of("zstd", "snappy", "gzip", "lz4", "uncompressed");
    private static final Set<String> VALID_ORC_CODECS =
            Set.of("zstd", "snappy", "zlib", "lz4", "none");

    private final int defaultFormatVersion;
    private final String v1OperationField;
    private final String v1OperationOrderField;
    private final int microBatchMaxRecords;
    private final int commitIntervalMs;
    private final int commitTimeoutMs;
    private final int stopTimeoutSeconds;
    private final Map<String, String> tableProperties;
    private final String parquetCompressionCodec;
    private final DataFileFormat fileFormat;
    private final String orcCompressionCodec;

    public IcebergWriteOptions(
            int defaultFormatVersion,
            String v1OperationField,
            String v1OperationOrderField,
            int microBatchMaxRecords,
            int commitIntervalMs,
            int commitTimeoutMs,
            int stopTimeoutSeconds,
            Map<String, String> tableProperties,
            String parquetCompressionCodec,
            DataFileFormat fileFormat,
            String orcCompressionCodec) {
        if (defaultFormatVersion < 1 || defaultFormatVersion > 3) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "defaultFormatVersion must be 1, 2, or 3, got: " + defaultFormatVersion);
        }
        if (v1OperationField == null || v1OperationField.trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "v1OperationField must be non-blank");
        }
        String normalizedOpField = v1OperationField.trim();
        String normalizedOrderField =
                v1OperationOrderField == null ? "" : v1OperationOrderField.trim();
        if (!normalizedOrderField.isEmpty() && normalizedOpField.equals(normalizedOrderField)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_OPERATION_FIELD_CONFLICT,
                    "v1OperationField and v1OperationOrderField must not have the same name: "
                            + normalizedOpField);
        }
        if (microBatchMaxRecords <= 0 || microBatchMaxRecords > MAX_MICRO_BATCH_RECORDS) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "microBatchMaxRecords must be in [1, "
                            + MAX_MICRO_BATCH_RECORDS
                            + "], got: "
                            + microBatchMaxRecords);
        }
        if (commitIntervalMs <= 0) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "commitIntervalMs must be a positive integer, got: " + commitIntervalMs);
        }
        if (commitTimeoutMs <= 0) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "commitTimeoutMs must be a positive integer, got: " + commitTimeoutMs);
        }
        if (stopTimeoutSeconds <= 0) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "stopTimeoutSeconds must be a positive integer, got: " + stopTimeoutSeconds);
        }
        String normalizedCodec =
                parquetCompressionCodec == null || parquetCompressionCodec.trim().isEmpty()
                        ? DEFAULT_PARQUET_CODEC
                        : parquetCompressionCodec.trim().toLowerCase(Locale.ROOT);
        if (!VALID_PARQUET_CODECS.contains(normalizedCodec)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Unsupported parquetCompressionCodec: " + parquetCompressionCodec);
        }
        String normalizedOrcCodec =
                orcCompressionCodec == null || orcCompressionCodec.trim().isEmpty()
                        ? DEFAULT_ORC_CODEC
                        : orcCompressionCodec.trim().toLowerCase(Locale.ROOT);
        if (!VALID_ORC_CODECS.contains(normalizedOrcCodec)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Unsupported orcCompressionCodec: " + orcCompressionCodec);
        }
        this.defaultFormatVersion = defaultFormatVersion;
        this.v1OperationField = normalizedOpField;
        this.v1OperationOrderField = normalizedOrderField;
        this.microBatchMaxRecords = microBatchMaxRecords;
        this.commitIntervalMs = commitIntervalMs;
        this.commitTimeoutMs = commitTimeoutMs;
        this.stopTimeoutSeconds = stopTimeoutSeconds;
        this.tableProperties =
                tableProperties == null
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(tableProperties));
        this.parquetCompressionCodec = normalizedCodec;
        this.fileFormat = fileFormat;
        this.orcCompressionCodec = normalizedOrcCodec;
    }

    public static IcebergWriteOptions defaults() {
        return new IcebergWriteOptions(
                DEFAULT_FORMAT_VERSION,
                DEFAULT_V1_OP_FIELD,
                DEFAULT_V1_OP_ORDER_FIELD,
                DEFAULT_MICRO_BATCH_MAX_RECORDS,
                DEFAULT_COMMIT_INTERVAL_MS,
                DEFAULT_COMMIT_TIMEOUT_MS,
                DEFAULT_STOP_TIMEOUT_SECONDS,
                Collections.emptyMap(),
                DEFAULT_PARQUET_CODEC,
                null,
                DEFAULT_ORC_CODEC);
    }

    public DataFileFormat getFileFormat() {
        return fileFormat;
    }

    public String getOrcCompressionCodec() {
        return orcCompressionCodec;
    }

    /** The configured compression codec to write files of {@code format} with. */
    public String compressionCodecFor(DataFileFormat format) {
        return format == DataFileFormat.ORC ? orcCompressionCodec : parquetCompressionCodec;
    }

    public int getDefaultFormatVersion() {
        return defaultFormatVersion;
    }

    public String getV1OperationField() {
        return v1OperationField;
    }

    public String getV1OperationOrderField() {
        return v1OperationOrderField;
    }

    public boolean isV1OperationOrderEnabled() {
        return !v1OperationOrderField.isEmpty();
    }

    public int getMicroBatchMaxRecords() {
        return microBatchMaxRecords;
    }

    public int getCommitIntervalMs() {
        return commitIntervalMs;
    }

    public int getCommitTimeoutMs() {
        return commitTimeoutMs;
    }

    public int getStopTimeoutSeconds() {
        return stopTimeoutSeconds;
    }

    public Map<String, String> getTableProperties() {
        return tableProperties;
    }

    public String getParquetCompressionCodec() {
        return parquetCompressionCodec;
    }
}
