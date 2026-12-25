package io.tapdata.connector.iceberg.config;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Per-table configuration overrides (primaryKeys, partitionSpec, location) merged with node defaults.
 */
public final class TableSettings {

    public static final class PartitionFieldSpec {
        private static final Pattern PARAM_TRANSFORM =
                Pattern.compile("^(bucket|truncate)\\s*\\(\\s*(\\d+)\\s*(?:,\\s*([^)\\s]+)\\s*)?\\)$", Pattern.CASE_INSENSITIVE);

        private final String column;
        private final String transform;
        private final Integer transformArg;

        public PartitionFieldSpec(String column, String transform, Integer transformArg) {
            if (column == null || column.trim().isEmpty()) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                        "partitionSpec item requires non-blank column name");
            }
            this.column = column.trim();
            this.transform = normalizeTransform(transform);
            this.transformArg = transformArg;
            validateTransform();
        }

        public static PartitionFieldSpec parse(Map<String, Object> raw) {
            if (raw == null) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID, "partitionSpec entry cannot be null");
            }
            String field = asNonBlank(raw.get("field"), asNonBlank(raw.get("column"), asNonBlank(raw.get("name"), null)));
            String rawTransform = asNonBlank(raw.get("transform"), "identity");
            Integer arg = null;
            Object rawArg = raw.get("arg");
            if (rawArg == null) {
                rawArg = raw.get("param");
            }
            if (rawArg != null) {
                arg = parsePositiveInt(rawArg, "partitionSpec.arg");
            }
            Matcher matcher = PARAM_TRANSFORM.matcher(rawTransform.trim());
            if (matcher.matches()) {
                rawTransform = matcher.group(1).toLowerCase(Locale.ROOT);
                arg = parsePositiveInt(matcher.group(2), "partitionSpec." + rawTransform);
                if (field == null && matcher.group(3) != null) {
                    field = matcher.group(3).trim();
                }
            }
            return new PartitionFieldSpec(field, rawTransform, arg);
        }

        private static String normalizeTransform(String raw) {
            if (raw == null || raw.trim().isEmpty()) {
                return "identity";
            }
            String lower = raw.trim().toLowerCase(Locale.ROOT);
            switch (lower) {
                case "identity":
                case "year":
                case "years":
                    return lower.equals("year") ? "years" : lower;
                case "month":
                case "months":
                    return "months";
                case "day":
                case "days":
                    return "days";
                case "hour":
                case "hours":
                    return "hours";
                case "bucket":
                case "truncate":
                    return lower;
                default:
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                            "Unsupported partition transform: " + raw);
            }
        }

        private void validateTransform() {
            if (("bucket".equals(transform) || "truncate".equals(transform))
                    && (transformArg == null || transformArg <= 0)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                        "Partition transform '" + transform + "' requires a positive integer argument");
            }
        }

        private static String asNonBlank(Object v, String fallback) {
            if (v == null) {
                return fallback;
            }
            String s = v.toString().trim();
            return s.isEmpty() ? fallback : s;
        }

        private static int parsePositiveInt(Object value, String name) {
            try {
                int parsed = Integer.parseInt(value.toString().trim());
                if (parsed <= 0) {
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                            name + " must be a positive integer, got: " + value);
                }
                return parsed;
            } catch (NumberFormatException e) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                        name + " must be a positive integer, got: " + value,
                        e);
            }
        }

        public String getColumn() {
            return column;
        }

        public String getTransform() {
            return transform;
        }

        public Integer getTransformArg() {
            return transformArg;
        }
    }

    private final List<String> primaryKeys;
    private final List<PartitionFieldSpec> partitionSpecs;
    private final String location;
    private final int formatVersion;
    private final Map<String, String> tableProperties;

    public TableSettings(
            List<String> primaryKeys,
            List<PartitionFieldSpec> partitionSpecs,
            String location,
            int formatVersion,
            Map<String, String> tableProperties) {
        if (formatVersion < 1 || formatVersion > 3) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_FORMAT_VERSION_UNSUPPORTED,
                    "Unsupported Iceberg format version: " + formatVersion);
        }
        this.primaryKeys =
                primaryKeys == null
                        ? Collections.emptyList()
                        : Collections.unmodifiableList(new ArrayList<>(primaryKeys));
        this.partitionSpecs =
                partitionSpecs == null
                        ? Collections.emptyList()
                        : Collections.unmodifiableList(new ArrayList<>(partitionSpecs));
        this.location = location == null || location.trim().isEmpty() ? null : location.trim();
        this.formatVersion = formatVersion;
        this.tableProperties =
                tableProperties == null
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(tableProperties));
    }

    public static TableSettings defaults(IcebergWriteOptions options) {
        return new TableSettings(
                Collections.emptyList(),
                Collections.emptyList(),
                null,
                options.getDefaultFormatVersion(),
                options.getTableProperties());
    }

    public List<String> getPrimaryKeys() {
        return primaryKeys;
    }

    public List<PartitionFieldSpec> getPartitionSpecs() {
        return partitionSpecs;
    }

    public String getLocation() {
        return location;
    }

    public int getFormatVersion() {
        return formatVersion;
    }

    public Map<String, String> getTableProperties() {
        return tableProperties;
    }
}
