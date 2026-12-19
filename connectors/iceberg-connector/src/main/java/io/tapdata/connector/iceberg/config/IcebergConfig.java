package io.tapdata.connector.iceberg.config;

import io.tapdata.connector.iceberg.exception.IcebergConnectorException;
import io.tapdata.connector.iceberg.exception.IcebergErrorCode;
import io.tapdata.connector.iceberg.exception.SecretRedactor;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Parses and validates connection, node, and per-table configuration maps.
 */
public final class IcebergConfig {

    public static final String CATALOG_HADOOP = "hadoop";
    public static final String CATALOG_HIVE = "hive";
    public static final String DEFAULT_NAMESPACE = "default";

    private static final Set<String> SUPPORTED_CATALOG_TYPES = Set.of(CATALOG_HADOOP, CATALOG_HIVE);
    private static final Set<String> OBJECT_STORE_SCHEMES = Set.of("s3a");
    private static final Set<String> SUPPORTED_SCHEMES = Set.of("file", "hdfs", "s3a");

    private final String catalogType;
    private final String warehouse;
    private final String namespace;
    private final String hiveMetastoreUris;
    private final boolean hiveLockEnabled;
    private final String accessKey;
    private final String secretKey;
    private final String endpoint;
    private final String region;
    private final boolean pathStyleAccess;
    private final IcebergWriteOptions writeOptions;
    private final TableSettings tableDefaults;
    private final Map<String, TableSettings> tableSettingsMap;
    private final SecretRedactor secretRedactor;

    private IcebergConfig(
            String catalogType,
            String warehouse,
            String namespace,
            String hiveMetastoreUris,
            boolean hiveLockEnabled,
            String accessKey,
            String secretKey,
            String endpoint,
            String region,
            boolean pathStyleAccess,
            IcebergWriteOptions writeOptions,
            TableSettings tableDefaults,
            Map<String, TableSettings> tableSettingsMap) {
        this.catalogType = catalogType;
        this.warehouse = warehouse;
        this.namespace = namespace;
        this.hiveMetastoreUris = hiveMetastoreUris;
        this.hiveLockEnabled = hiveLockEnabled;
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.endpoint = endpoint;
        this.region = region;
        this.pathStyleAccess = pathStyleAccess;
        this.writeOptions = writeOptions;
        this.tableDefaults = tableDefaults;
        this.tableSettingsMap = Collections.unmodifiableMap(tableSettingsMap);
        this.secretRedactor = new SecretRedactor(Arrays.asList(accessKey, secretKey));
    }

    public static void checkJavaVersion() {
        checkJavaVersion(Runtime.version().feature());
    }

    public static void checkJavaVersion(int featureVersion) {
        if (featureVersion < 17) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_JAVA_VERSION_UNSUPPORTED,
                    "Apache Iceberg 1.12.0 requires Java 17 or higher, current Java feature version: "
                            + featureVersion);
        }
    }

    public static IcebergConfig fromMaps(
            Map<String, ?> connectionConfig,
            Map<String, ?> nodeConfig,
            Map<String, ?> tableNodeConfig) {
        if (connectionConfig == null || connectionConfig.isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID, "Connection config cannot be empty");
        }
        String rawCatalogType = getString(connectionConfig, "catalogType", CATALOG_HADOOP);
        String catalogType = rawCatalogType.trim().toLowerCase(Locale.ROOT);
        if (!SUPPORTED_CATALOG_TYPES.contains(catalogType)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CATALOG_TYPE_UNSUPPORTED,
                    "Unsupported catalogType: " + rawCatalogType);
        }

        String warehouse = getString(connectionConfig, "warehouse", null);
        if (warehouse == null || warehouse.trim().isEmpty()) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID, "warehouse is required");
        }
        warehouse = warehouse.trim();
        int schemeEnd = warehouse.indexOf("://");
        if (schemeEnd <= 0) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "warehouse must be a URI with a scheme (file://, hdfs://, s3a://), got: " + warehouse);
        }
        String scheme = warehouse.substring(0, schemeEnd).toLowerCase(Locale.ROOT);
        if ("s3".equals(scheme) || "s3n".equals(scheme)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Unsupported warehouse scheme " + scheme + "://, use s3a:// instead");
        }
        if (!SUPPORTED_SCHEMES.contains(scheme)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "Unsupported warehouse scheme '" + scheme + "://'; supported: "
                            + String.join(", ", SUPPORTED_SCHEMES)
                            + " (oss://, cosn://, gs://, abfs(s):// need a Hadoop FileSystem implementation that is not bundled)");
        }

        String namespace = getString(connectionConfig, "database",
                getString(connectionConfig, "namespace", DEFAULT_NAMESPACE));
        if (namespace == null || namespace.trim().isEmpty()) {
            namespace = DEFAULT_NAMESPACE;
        } else {
            namespace = namespace.trim();
        }

        String hiveMetastoreUris = getString(connectionConfig, "hiveMetastoreUris", null);
        if (CATALOG_HIVE.equals(catalogType)
                && (hiveMetastoreUris == null || hiveMetastoreUris.trim().isEmpty())) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    "hiveMetastoreUris is required when catalogType=hive");
        }
        boolean hiveLockEnabled = getBoolean(connectionConfig, "hiveLockEnabled", true);

        String accessKey = getString(connectionConfig, "accessKey", null);
        String secretKey = getString(connectionConfig, "secretKey", null);
        String endpoint = getString(connectionConfig, "endpoint", null);
        String region = getString(connectionConfig, "region", null);
        boolean pathStyleAccess = getBoolean(connectionConfig, "pathStyleAccess", true);

        Map<String, Object> mergedNode = new LinkedHashMap<>();
        mergedNode.putAll(connectionConfig);
        if (nodeConfig != null) {
            mergedNode.putAll(nodeConfig);
        }

        int defaultFormatVersion =
                parsePositiveInt(
                        mergedNode.get("defaultFormatVersion"),
                        IcebergWriteOptions.DEFAULT_FORMAT_VERSION,
                        "defaultFormatVersion");
        String v1OperationField =
                mergedNode.containsKey("v1OperationField")
                        ? getRawString(mergedNode.get("v1OperationField"))
                        : IcebergWriteOptions.DEFAULT_V1_OP_FIELD;
        String v1OperationOrderField =
                mergedNode.containsKey("v1OperationOrderField")
                        ? getRawString(mergedNode.get("v1OperationOrderField"))
                        : IcebergWriteOptions.DEFAULT_V1_OP_ORDER_FIELD;
        int microBatchMaxRecords =
                parsePositiveInt(
                        mergedNode.get("microBatchMaxRecords"),
                        IcebergWriteOptions.DEFAULT_MICRO_BATCH_MAX_RECORDS,
                        "microBatchMaxRecords");
        int commitIntervalMs =
                parsePositiveInt(
                        mergedNode.get("commitIntervalMs"),
                        IcebergWriteOptions.DEFAULT_COMMIT_INTERVAL_MS,
                        "commitIntervalMs");
        int commitTimeoutMs =
                parsePositiveInt(
                        mergedNode.get("commitTimeoutMs"),
                        IcebergWriteOptions.DEFAULT_COMMIT_TIMEOUT_MS,
                        "commitTimeoutMs");
        int stopTimeoutSeconds =
                parsePositiveInt(
                        mergedNode.get("stopTimeoutSeconds"),
                        IcebergWriteOptions.DEFAULT_STOP_TIMEOUT_SECONDS,
                        "stopTimeoutSeconds");
        String parquetCodec =
                getString(
                        mergedNode,
                        "parquetCompressionCodec",
                        IcebergWriteOptions.DEFAULT_PARQUET_CODEC);
        String orcCodec =
                getString(
                        mergedNode,
                        "orcCompressionCodec",
                        IcebergWriteOptions.DEFAULT_ORC_CODEC);
        DataFileFormat fileFormat =
                DataFileFormat.parseConfigured(getString(mergedNode, "fileFormat", null));
        Map<String, String> tableProps = parseStringMap(mergedNode.get("tableProperties"));

        IcebergWriteOptions writeOptions =
                new IcebergWriteOptions(
                        defaultFormatVersion,
                        v1OperationField,
                        v1OperationOrderField,
                        microBatchMaxRecords,
                        commitIntervalMs,
                        commitTimeoutMs,
                        stopTimeoutSeconds,
                        tableProps,
                        parquetCodec,
                        fileFormat,
                        orcCodec);

        TableSettings defaults = new TableSettings(
                parseStringList(mergedNode.get("primaryKeys")),
                parsePartitionSpecs(mergedNode.get("partitionSpec")),
                getString(mergedNode, "location", null),
                defaultFormatVersion,
                tableProps);
        Map<String, TableSettings> perTable = parseTableSettings(tableNodeConfig, defaults);

        return new IcebergConfig(
                catalogType,
                warehouse,
                namespace,
                hiveMetastoreUris == null ? null : hiveMetastoreUris.trim(),
                hiveLockEnabled,
                accessKey,
                secretKey,
                endpoint == null ? null : endpoint.trim(),
                region == null ? null : region.trim(),
                pathStyleAccess,
                writeOptions,
                defaults,
                perTable);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, TableSettings> parseTableSettings(
            Map<String, ?> tableNodeConfig, TableSettings defaults) {
        Map<String, TableSettings> result = new LinkedHashMap<>();
        if (tableNodeConfig == null || tableNodeConfig.isEmpty()) {
            return result;
        }
        for (Map.Entry<String, ?> entry : tableNodeConfig.entrySet()) {
            if (!(entry.getValue() instanceof Map)) {
                continue;
            }
            Map<String, Object> raw = (Map<String, Object>) entry.getValue();
            List<String> pks = raw.containsKey("primaryKeys")
                    ? parseStringList(raw.get("primaryKeys")) : defaults.getPrimaryKeys();
            List<TableSettings.PartitionFieldSpec> partitions = raw.containsKey("partitionSpec")
                    ? parsePartitionSpecs(raw.get("partitionSpec")) : defaults.getPartitionSpecs();
            String location = getString(raw, "location", defaults.getLocation());
            // Legacy table maps use formatVersion. The Web editor copies defaultFormatVersion.
            Object version = raw.get("formatVersion");
            if (version == null || version.toString().isBlank()) {
                version = raw.get("defaultFormatVersion");
            }
            int formatVersion = parsePositiveInt(version, defaults.getFormatVersion(), "formatVersion");
            Map<String, String> props = new LinkedHashMap<>(defaults.getTableProperties());
            props.putAll(parseStringMap(raw.get("tableProperties")));
            result.put(
                    entry.getKey(),
                    new TableSettings(pks, partitions, location, formatVersion, props));
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static List<TableSettings.PartitionFieldSpec> parsePartitionSpecs(Object raw) {
        if (raw == null || (raw instanceof String && raw.toString().isBlank())) {
            return Collections.emptyList();
        }
        if (!(raw instanceof List)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID, "partitionSpec must be an array");
        }
        List<TableSettings.PartitionFieldSpec> specs = new ArrayList<>();
        for (Object item : (List<?>) raw) {
            if (!(item instanceof Map)) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                        "partitionSpec items must be objects");
            }
            specs.add(TableSettings.PartitionFieldSpec.parse((Map<String, Object>) item));
        }
        return specs;
    }

    private static List<String> parseStringList(Object raw) {
        if (raw == null || (raw instanceof String && raw.toString().isBlank())) {
            return Collections.emptyList();
        }
        if (!(raw instanceof List)) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID, "Expected string list, got: " + raw);
        }
        List<String> out = new ArrayList<>();
        for (Object item : (List<?>) raw) {
            if (item != null && !item.toString().trim().isEmpty()) {
                out.add(item.toString().trim());
            }
        }
        return out;
    }

    private static Map<String, String> parseStringMap(Object raw) {
        if (raw == null || (raw instanceof String && raw.toString().isBlank())) {
            return Collections.emptyMap();
        }
        Map<String, String> out = new LinkedHashMap<>();
        if (raw instanceof Map) {
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) raw).entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    out.put(entry.getKey().toString(), entry.getValue().toString());
                }
            }
            return out;
        }
        if (raw instanceof List) {
            for (Object item : (List<?>) raw) {
                if (!(item instanceof Map)) {
                    throw new IcebergConnectorException(
                            IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                            "tableProperties list entries must be key/value objects");
                }
                Map<?, ?> entry = (Map<?, ?>) item;
                Object k = entry.containsKey("propKey") ? entry.get("propKey") : entry.get("key");
                Object v = entry.containsKey("propValue") ? entry.get("propValue") : entry.get("value");
                if (k != null && !k.toString().trim().isEmpty() && v != null) {
                    out.put(k.toString().trim(), v.toString());
                }
            }
            return out;
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                "tableProperties must be an object or key/value array");
    }

    private static int parsePositiveInt(Object raw, int defaultValue, String key) {
        if (raw == null) {
            return defaultValue;
        }
        if (raw instanceof String && ((String) raw).trim().isEmpty()) {
            return defaultValue;
        }
        try {
            BigDecimal bd = new BigDecimal(raw.toString().trim());
            int val = bd.intValueExact();
            if (val <= 0) {
                throw new IcebergConnectorException(
                        IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                        key + " must be a positive integer, got: " + raw);
            }
            return val;
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IcebergConnectorException(
                    IcebergErrorCode.ICEBERG_CONFIG_INVALID,
                    key + " must be a positive integer within int range, got: " + raw,
                    e);
        }
    }

    private static boolean getBoolean(Map<String, ?> map, String key, boolean defaultValue) {
        Object val = map.get(key);
        if (val == null) {
            return defaultValue;
        }
        if (val instanceof Boolean) {
            return (Boolean) val;
        }
        String s = val.toString().trim().toLowerCase(Locale.ROOT);
        if ("true".equals(s)) {
            return true;
        }
        if ("false".equals(s)) {
            return false;
        }
        throw new IcebergConnectorException(
                IcebergErrorCode.ICEBERG_CONFIG_INVALID, key + " must be boolean, got: " + val);
    }

    private static String getString(Map<String, ?> map, String key, String defaultValue) {
        if (map == null || !map.containsKey(key) || map.get(key) == null) {
            return defaultValue;
        }
        return map.get(key).toString();
    }

    private static String getRawString(Object val) {
        return val == null ? "" : val.toString();
    }

    public boolean isObjectStorageWarehouse() {
        int idx = warehouse.indexOf("://");
        if (idx <= 0) {
            return false;
        }
        String scheme = warehouse.substring(0, idx).toLowerCase(Locale.ROOT);
        return OBJECT_STORE_SCHEMES.contains(scheme);
    }

    public String getCatalogType() {
        return catalogType;
    }

    public String getWarehouse() {
        return warehouse;
    }

    public String getNamespace() {
        return namespace;
    }

    public String getHiveMetastoreUris() {
        return hiveMetastoreUris;
    }

    public boolean isHiveLockEnabled() {
        return hiveLockEnabled;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public String getSecretKey() {
        return secretKey;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public String getRegion() {
        return region;
    }

    public boolean isPathStyleAccess() {
        return pathStyleAccess;
    }

    public IcebergWriteOptions getWriteOptions() {
        return writeOptions;
    }

    public TableSettings tableSettingsFor(String tableName) {
        TableSettings specific = tableSettingsMap.get(tableName);
        return specific != null ? specific : tableDefaults;
    }

    public SecretRedactor getSecretRedactor() {
        return secretRedactor;
    }
}
