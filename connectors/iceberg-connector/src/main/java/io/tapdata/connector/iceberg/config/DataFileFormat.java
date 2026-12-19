package io.tapdata.connector.iceberg.config;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;

/**
 * Physical format of the data and delete files a table is written with.
 *
 * <p>Resolution order: the configured {@code fileFormat}, then the table's own
 * {@code write.format.default} (Parquet when the table does not set it), then Parquet. A table
 * that declares a format this connector cannot write requires an explicit {@code fileFormat}.
 */
public enum DataFileFormat {
    PARQUET(TableProperties.PARQUET_COMPRESSION, TableProperties.DELETE_PARQUET_COMPRESSION),
    ORC(TableProperties.ORC_COMPRESSION, TableProperties.DELETE_ORC_COMPRESSION);

    private final String compressionProperty;
    private final String deleteCompressionProperty;

    DataFileFormat(String compressionProperty, String deleteCompressionProperty) {
        this.deleteCompressionProperty = deleteCompressionProperty;
        this.compressionProperty = compressionProperty;
    }

    /** Parses the {@code fileFormat} option: blank means "not configured" and returns null. */
    public static DataFileFormat parseConfigured(String value) {
        if (isBlank(value)) {
            return null;
        }
        DataFileFormat format = fromPropertyValue(value);
        if (format == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Unsupported fileFormat: " + value + " (expected parquet or orc)");
        }
        return format;
    }

    /**
     * The format an existing table is written with by default. Null means the table names a
     * format this connector cannot write.
     */
    public static DataFileFormat declaredBy(Table table) {
        String value = table.properties().get(TableProperties.DEFAULT_FILE_FORMAT);
        return isBlank(value) ? PARQUET : fromPropertyValue(value);
    }

    /** The format to write an existing table with; fails when the table names an unsupported one. */
    public static DataFileFormat resolveExisting(Table table, DataFileFormat configured) {
        if (configured != null) {
            return configured;
        }
        DataFileFormat declared = declaredBy(table);
        if (declared == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Target Iceberg table "
                            + table.name()
                            + " declares unsupported "
                            + TableProperties.DEFAULT_FILE_FORMAT
                            + "='"
                            + table.properties().get(TableProperties.DEFAULT_FILE_FORMAT)
                            + "'; set fileFormat explicitly to parquet or orc");
        }
        return declared;
    }

    /**
     * Format for a table the connector creates: the configured format, else the one the creation
     * properties ask for, else Parquet. An unsupported creation property is rejected.
     */
    public static DataFileFormat resolveForCreate(
            DataFileFormat configured, Map<String, String> createProperties) {
        if (configured != null) {
            return configured;
        }
        String requested = createProperties.get(TableProperties.DEFAULT_FILE_FORMAT);
        if (isBlank(requested)) {
            return PARQUET;
        }
        DataFileFormat declared = fromPropertyValue(requested);
        if (declared == null) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Unsupported " + TableProperties.DEFAULT_FILE_FORMAT + " in tableProperties: "
                            + requested + " (expected parquet or orc)");
        }
        return declared;
    }

    /**
     * The format a creation property asked for when a configured {@code fileFormat} takes
     * precedence over it; null when there is nothing to report.
     */
    public static String overriddenPropertyFormat(
            DataFileFormat configured, Map<String, String> createProperties) {
        String value = createProperties.get(TableProperties.DEFAULT_FILE_FORMAT);
        if (configured == null || isBlank(value)) {
            return null;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        return configured.tablePropertyValue().equals(normalized) ? null : normalized;
    }

    private static DataFileFormat fromPropertyValue(String value) {
        if (isBlank(value)) {
            return null;
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        return Arrays.stream(values())
                .filter(format -> format.tablePropertyValue().equals(normalized))
                .findFirst()
                .orElse(null);
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    public FileFormat toIceberg() {
        return FileFormat.valueOf(name());
    }

    /** Value to store in {@code write.format.default} on a table the connector creates. */
    public String tablePropertyValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** The Iceberg table property carrying this format's compression codec. */
    public String compressionProperty() {
        return compressionProperty;
    }

    public String deleteCompressionProperty() {
        return deleteCompressionProperty;
    }
}
