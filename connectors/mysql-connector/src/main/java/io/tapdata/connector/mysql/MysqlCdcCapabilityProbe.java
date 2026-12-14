package io.tapdata.connector.mysql;

import io.tapdata.connector.mysql.config.MysqlConfig;
import io.tapdata.connector.mysql.constant.DeployModeEnum;
import io.tapdata.connector.mysql.entity.MysqlBinlogPosition;
import io.tapdata.connector.mysql.entity.MysqlStreamOffset;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.DELETE;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.SCHEMA_VERSION;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.UPDATE;

final class MysqlCdcCapabilityProbe {
    private static final int BATCH_SIZE = 32;
    private static final int IO_TIMEOUT_MS = 350;
    private static final Set<String> GTID_MODES = Set.of("OFF", "ON", "OFF_PERMISSIVE", "ON_PERMISSIVE");
    private static final String SERVER_SQL = "SELECT VERSION(), @@GLOBAL.log_bin, @@GLOBAL.binlog_format, "
            + "@@GLOBAL.binlog_row_image, @@GLOBAL.gtid_mode";
    private static final Map<String, CdcEventCapability> UNKNOWN = events(CdcEventEmission.UNKNOWN);
    private static final Map<String, CdcEventCapability> SUPPORTED = events(CdcEventEmission.SUPPORTED);

    private static final Map<String, CdcEventCapability> JSON_TABLE = Map.of(
            UPDATE, UNKNOWN.get(UPDATE), DELETE, SUPPORTED.get(DELETE));

    private MysqlCdcCapabilityProbe() {
    }

    static CdcEventCapabilitiesResult probe(TapConnectorContext context, CdcEventCapabilitiesRequest request) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1200);
        DataMap connection = context.getConnectionConfig();
        DataMap node = context.getNodeConfig();
        if (!CdcEventCapabilitiesRequest.STREAM_READ.equals(request.getReadVariant())
                || request.getTableIds().isEmpty() || connection == null
                || needsStartup(connection) || needsStartup(node)) {
            return uniform(UNKNOWN);
        }

        MysqlConfig config = new MysqlConfig().load(connection);
        if (node != null) {
            config.load(node);
        }
        boolean fast = Boolean.TRUE.equals(config.getHighPerformance());
        if (!canBind(config) || !knownStart(request.getStartPosition(), fast)) {
            return uniform(UNKNOWN);
        }
        // Use a private connection. The reader's pooled session also initializes SQL mode and state.
        config.setExtParams("connectTimeout=" + IO_TIMEOUT_MS + "&socketTimeout=" + IO_TIMEOUT_MS + "&autoReconnect=false");
        Properties credentials = new Properties();
        credentials.setProperty("user", config.getUser());
        credentials.setProperty("password", config.getPassword() == null ? "" : config.getPassword());
        try {
            com.mysql.cj.jdbc.Driver driver = new com.mysql.cj.jdbc.Driver();
            String url = config.getDatabaseUrl();
            // Reserve both the connection and handshake read timeouts after cold configuration and driver setup.
            if (deadline - System.nanoTime() < TimeUnit.MILLISECONDS.toNanos(2L * IO_TIMEOUT_MS)) {
                return uniform(UNKNOWN);
            }
            try (Connection db = driver.connect(url, credentials)) {
                CdcEventEmission emission = serverEmission(db, fast, deadline);
                if (emission != CdcEventEmission.SUPPORTED) {
                    return uniform(events(emission));
                }
                return tableEvidence(db, request.getTableIds(), deadline);
            }
        } catch (SQLException unavailable) {
            return uniform(UNKNOWN);
        }
    }

    private static boolean needsStartup(DataMap input) {
        // Loading an SSL configuration materializes certificates. Replica selection happens at reader startup.
        if (input == null) {
            return false;
        }
        Object mode = input.get("deploymentMode");
        return (mode != null && !DeployModeEnum.STANDALONE.getMode().equals(mode))
                || (input.get("useSSL") != null && !"false".equalsIgnoreCase(input.get("useSSL").toString()));
    }

    private static boolean canBind(MysqlConfig config) {
        return config.getHost() != null && !config.getHost().isBlank() && config.getPort() > 0
                && config.getUser() != null && config.getDatabase() != null && !config.getDatabase().isBlank()
                && (config.getExtParams() == null || config.getExtParams().isBlank());
    }

    private static boolean knownStart(CdcStartPosition start, boolean fast) {
        if (start == null || start.getKind() == null) {
            return false;
        }
        if (start.getKind() == CdcStartPositionKind.EARLIEST
                && start.getTimestampEpochMillis() != null) {
            return false;
        }
        Object offset = start.getReaderOffset();
        if (offset instanceof MysqlBinlogPosition) {
            MysqlBinlogPosition position = (MysqlBinlogPosition) offset;
            return position.getFilename() != null && !position.getFilename().isBlank() && position.getPosition() >= 4;
        }
        if (offset instanceof MysqlStreamOffset) {
            MysqlStreamOffset stream = (MysqlStreamOffset) offset;
            return !fast && stream.getOffset() != null && !stream.getOffset().isEmpty();
        }
        if (offset != null) {
            return !fast && offset instanceof Long;
        }
        switch (start.getKind()) {
            case LATEST:
            case EARLIEST:
                return true;
            case TIMESTAMP:
                return start.getTimestampEpochMillis() != null;
            default:
                return false;
        }
    }

    private static CdcEventEmission serverEmission(Connection db, boolean fast, long deadline) throws SQLException {
        try (Statement statement = db.createStatement(); ResultSet server = statement.executeQuery(SERVER_SQL)) {
            if (!server.next() || !server.getString(1).matches("(5[.]7|8[.](0|4))[.][0-9]+.*|9[.]0[.]1")
                    || server.getString(1).contains("MariaDB") || !GTID_MODES.contains(server.getString(5))) {
                return CdcEventEmission.UNKNOWN;
            }
            if (!server.getBoolean(2)) {
                return CdcEventEmission.UNSUPPORTED;
            }
            // Debezium validates the global format and row image before it opens the stream.
            if (!fast && (!"ROW".equals(server.getString(3)) || !"FULL".equals(server.getString(4)))) {
                return CdcEventEmission.UNSUPPORTED;
            }
            if (!"ROW".equals(server.getString(3))) {
                return CdcEventEmission.UNKNOWN;
            }
        }
        if (System.nanoTime() >= deadline) {
            return CdcEventEmission.UNKNOWN;
        }
        try (Statement statement = db.createStatement(); ResultSet grants = statement.executeQuery("SHOW GRANTS")) {
            while (grants.next()) {
                String grant = grants.getString(1);
                int global = grant.indexOf(" ON *.* TO ");
                if (global < 0) {
                    continue;
                }
                String privileges = grant.substring(0, global);
                if (privileges.equals("GRANT ALL PRIVILEGES") || (privileges.contains("REPLICATION SLAVE")
                        && (privileges.contains("REPLICATION CLIENT") || privileges.contains("SUPER")))) {
                    return CdcEventEmission.SUPPORTED;
                }
            }
        }
        return CdcEventEmission.UNKNOWN;
    }

    private static CdcEventCapabilitiesResult tableEvidence(Connection db, List<String> ids, long deadline) {
        List<String> tables = new ArrayList<>(new LinkedHashSet<>(ids));
        Map<String, Map<String, CdcEventCapability>> evidence = new LinkedHashMap<>();
        tables.forEach(id -> evidence.put(id, UNKNOWN));
        for (int i = 0; i < tables.size() && System.nanoTime() < deadline; i += BATCH_SIZE) {
            List<String> batch = tables.subList(i, Math.min(i + BATCH_SIZE, tables.size()));
            String placeholders = String.join(",", Collections.nCopies(batch.size(), "?"));
            // A writer can enable PARTIAL_JSON independently. Both readers skip those UPDATEs.
            String sql = "SELECT t.TABLE_NAME, VERSION() NOT LIKE '5.7.%' AND EXISTS ("
                    + "SELECT 1 FROM information_schema.COLUMNS c WHERE c.TABLE_SCHEMA = t.TABLE_SCHEMA "
                    + "AND c.TABLE_NAME = t.TABLE_NAME AND c.DATA_TYPE = 'json') "
                    + "FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA = DATABASE() "
                    + "AND t.TABLE_TYPE = 'BASE TABLE' AND t.ENGINE = 'InnoDB' AND t.TABLE_NAME IN (" + placeholders + ")";
            try (PreparedStatement statement = db.prepareStatement(sql)) {
                for (int j = 0; j < batch.size(); j++) {
                    statement.setString(j + 1, batch.get(j));
                }
                try (ResultSet result = statement.executeQuery()) {
                    while (result.next()) {
                        String table = result.getString(1);
                        if (batch.contains(table)) {
                            evidence.put(table, result.getBoolean(2) ? JSON_TABLE : SUPPORTED);
                        }
                    }
                }
            } catch (SQLException unavailable) {
                // Keep the unknown entries for this batch and the evidence from completed batches.
            }
        }
        Map<String, CdcEventCapability> defaults = evidence.containsValue(SUPPORTED) ? SUPPORTED
                : evidence.containsValue(JSON_TABLE) ? JSON_TABLE : UNKNOWN;
        evidence.values().removeIf(defaults::equals);
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, defaults, evidence);
    }

    private static CdcEventCapabilitiesResult uniform(Map<String, CdcEventCapability> events) {
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, events, Map.of());
    }

    private static Map<String, CdcEventCapability> events(CdcEventEmission emission) {
        // Writers can override the row image per session. Current keys and settings cannot bound historical
        // or future DDL, so neither reader can guarantee the old columns across the requested range.
        CdcEventCapability evidence = new CdcEventCapability(emission, CdcBeforeImage.UNKNOWN);
        return Map.of(UPDATE, evidence, DELETE, evidence);
    }
}
