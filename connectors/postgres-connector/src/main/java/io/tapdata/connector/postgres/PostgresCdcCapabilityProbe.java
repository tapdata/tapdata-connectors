package io.tapdata.connector.postgres;

import io.tapdata.connector.postgres.config.PostgresConfig;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind;
import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.DELETE;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.SCHEMA_VERSION;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.UPDATE;

final class PostgresCdcCapabilityProbe {
    private static final Set<String> WAL2JSON = Set.of("wal2json", "wal2json_rds", "wal2json_streaming", "wal2json_rds_streaming");
    private static final int BATCH_SIZE = 64;
    private static final CdcEventCapability UNKNOWN = new CdcEventCapability(CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN);
    private static final CdcEventCapability OFF = new CdcEventCapability(CdcEventEmission.UNSUPPORTED, CdcBeforeImage.UNKNOWN);
    private static final CdcEventCapability ON = new CdcEventCapability(CdcEventEmission.SUPPORTED, CdcBeforeImage.UNKNOWN);
    private static final CdcEventCapability FULL = new CdcEventCapability(CdcEventEmission.SUPPORTED, CdcBeforeImage.FULL);
    private static final CdcEventCapability KEY = new CdcEventCapability(CdcEventEmission.SUPPORTED, CdcBeforeImage.PARTIAL);
    private static final CdcEventCapability POSSIBLE_KEY = new CdcEventCapability(CdcEventEmission.UNKNOWN, CdcBeforeImage.PARTIAL);
    private static final Map<String, CdcEventCapability> UNRESOLVED = Map.of(UPDATE, UNKNOWN, DELETE, UNKNOWN);
    private static final Map<String, CdcEventCapability> DISABLED = Map.of(UPDATE, OFF, DELETE, OFF);

    private PostgresCdcCapabilityProbe() {
    }

    static CdcEventCapabilitiesResult probe(TapConnectorContext context, CdcEventCapabilitiesRequest request) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1000);
        DataMap connection = context.getConnectionConfig();
        DataMap node = context.getNodeConfig();
        if (connection == null || needsFiles(connection) || needsFiles(node) || !latest(request)) {
            return unknown();
        }
        PostgresConfig config = new PostgresConfig();
        config.load(connection);
        if (node != null) {
            config.load(node);
        }
        Object saved = context.getStateMap() == null ? null : context.getStateMap().get("tapdata_pg_slot");
        String slot = saved == null ? config.getCustomSlotName() : saved.toString();
        if (!canBind(config, slot)) {
            return unknown();
        }
        Properties properties = new Properties();
        properties.setProperty("user", config.getUser());
        properties.setProperty("password", StringUtils.defaultString(config.getPassword()));
        properties.setProperty("connectTimeout", "1");
        properties.setProperty("socketTimeout", "1");
        properties.setProperty("loginTimeout", "1");
        properties.setProperty("options", "-c statement_timeout=300 -c default_transaction_read_only=on -c search_path=pg_catalog");
        try (Connection db = new org.postgresql.Driver().connect(config.getDatabaseUrl(), properties)) {
            int major = db.getMetaData().getDatabaseMajorVersion();
            if (major < 10 || major > 17 || (major < 13 && pgOutput(config) && config.getPartPublication())) {
                return unknown();
            }
            return inspect(db, config, slot, major, request.getTableIds(), deadline);
        } catch (SQLException unavailable) {
            return unknown();
        }
    }

    private static boolean latest(CdcEventCapabilitiesRequest request) {
        // Current catalogs cannot establish the identity or publication that applied to older WAL.
        // The host's batch size affects delivery batching, not the old-row evidence.
        CdcStartPosition start = request.getStartPosition();
        return CdcEventCapabilitiesRequest.STREAM_READ.equals(request.getReadVariant())
                && !request.getTableIds().isEmpty() && start != null && start.getKind() == CdcStartPositionKind.LATEST
                && start.getReaderOffset() == null && start.getTimestampEpochMillis() == null
                && Set.of("batchSize").containsAll(request.getReadOptions().keySet());
    }

    private static boolean needsFiles(DataMap map) {
        // Loading SSL material would write certificates to disk.
        return map != null && map.get("useSSL") != null && !"false".equalsIgnoreCase(map.get("useSSL").toString());
    }

    private static boolean pgOutput(PostgresConfig config) {
        return "pgoutput".equals(config.getLogPluginName());
    }

    private static boolean physical(PostgresConfig config) {
        return "physical".equals(config.getLogPluginName());
    }

    private static boolean canBind(PostgresConfig config, String slot) {
        return StringUtils.isNoneBlank(slot, config.getHost(), config.getUser(), config.getDatabase(), config.getSchema())
                && config.getPort() > 0 && StringUtils.isBlank(config.getExtParams())
                && (config.getDeploymentMode() == null || "standalone".equals(config.getDeploymentMode()))
                && !Boolean.TRUE.equals(config.getDoubleActive()) && !Boolean.TRUE.equals(config.getLogicalSlotFailover())
                && config.getPartPublication() != null && config.getLogPluginName() != null
                && (pgOutput(config) || WAL2JSON.contains(config.getLogPluginName())
                || "decoderbufs".equals(config.getLogPluginName()) || physical(config));
    }

    private static String publicationOrPlugin(PostgresConfig config, String slot) {
        if (!pgOutput(config)) {
            String plugin = config.getLogPluginName();
            return WAL2JSON.contains(plugin) ? "wal2json" : plugin;
        }
        if (Boolean.TRUE.equals(config.getPartPublication())) {
            return StringUtils.defaultIfBlank(config.getCustomPublicationName(), slot);
        }
        return config.getGlobalPublicationName() + (Boolean.TRUE.equals(config.getPartitionRoot()) ? "_root" : "");
    }

    private static CdcEventCapabilitiesResult inspect(Connection db, PostgresConfig config, String slot,
                                                      int major, List<String> ids, long deadline) throws SQLException {
        Map<String, Map<String, CdcEventCapability>> tables = new LinkedHashMap<>();
        for (String id : ids) {
            tables.put(id, UNRESOLVED);
        }
        List<String> names = new ArrayList<>(tables.keySet());
        db.setNetworkTimeout(Runnable::run, 400);
        for (int i = 0; i < names.size() && System.nanoTime() < deadline; i += BATCH_SIZE) {
            List<String> batch = names.subList(i, Math.min(i + BATCH_SIZE, names.size()));
            try (PreparedStatement statement = db.prepareStatement(query(major, batch.size(), config))) {
                statement.setString(1, slot);
                statement.setString(2, publicationOrPlugin(config, slot));
                statement.setString(3, config.getSchema());
                for (int j = 0; j < batch.size(); j++) {
                    statement.setString(j + 4, batch.get(j));
                }
                try (ResultSet rows = statement.executeQuery()) {
                    while (rows.next()) {
                        String id = rows.getString("relname");
                        if (tables.containsKey(id) && !id.contains(".")) {
                            tables.put(id, classify(rows, config));
                        }
                    }
                }
            } catch (SQLException unavailable) {
                // Only completed batches are evidence. A failed connection cannot be reused.
                break;
            }
        }
        Map<String, CdcEventCapability> defaults = tables.values().iterator().next();
        tables.values().removeIf(defaults::equals);
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, defaults, tables);
    }

    private static String query(int major, int count, PostgresConfig config) {
        String membership = major < 15 ? "false AS filtered, false AS projected, "
                : "r.prqual IS NOT NULL AS filtered, r.prattrs IS NOT NULL AS projected, ";
        String schemaMember = major < 15 ? "" : " OR EXISTS (SELECT FROM pg_publication_namespace pn "
                + "WHERE pn.pnpubid=p.oid AND pn.pnnspid=n.oid)";
        String publication = "p.pubupdate, p.pubdelete, " + membership
                + "s.confirmed_flush_lsn >= pg_current_wal_insert_lsn() AS slot_caught_up, "
                + "(p.puballtables OR r.prrelid IS NOT NULL" + schemaMember + ") AS member, ";
        // Generated fields are absent from pgoutput. Scalar strings can collide with the
        // reader's unavailable-value marker even when the source logged the entire row.
        String generated = major >= 12 ? "a.attgenerated <> '' OR " : "";
        // A text[] declaration also permits nested arrays, which the reader flattens incorrectly.
        // Match only an enforced, validated one-dimensional check on this column.
        String vector = "a.atttypid='text[]'::regtype AND EXISTS (SELECT FROM pg_constraint ck "
                + "WHERE ck.conrelid=c.oid AND ck.contype='c' AND ck.convalidated "
                + "AND ck.conkey=ARRAY[a.attnum] AND pg_get_expr(ck.conbin,ck.conrelid) "
                + "=format('(array_ndims(%I) = 1)',a.attname))";
        String shape = "NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 "
                + "AND NOT a.attisdropped AND (" + generated
                + "(a.atttypid NOT IN ('int4'::regtype,'int8'::regtype) AND NOT (" + vector + ")))) "
                + "AS full_shape, ";
        String binding = "JOIN pg_replication_slots s ON s.slot_name=? AND NOT s.active AND NOT s.temporary "
                + (major >= 13 ? "AND s.wal_status IN ('reserved','extended') " : "")
                + (major >= 17 ? "AND s.invalidation_reason IS NULL AND NOT s.failover AND NOT s.synced " : "");
        return "SELECT c.relname, c.relreplident, " + (pgOutput(config) ? publication + shape : "")
                + "k.indexrelid IS NOT NULL AS has_pk, EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=c.oid "
                + "AND a.attnum>0 AND NOT a.attisdropped AND NOT a.attnum=ANY(k.indkey)) AS nonkey "
                + "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                + binding + slotQuery(config)
                + "LEFT JOIN pg_index k ON k.indrelid=c.oid AND k.indisprimary AND k.indisvalid "
                + "WHERE n.nspname=? AND c.relname IN (" + String.join(",", Collections.nCopies(count, "?")) + ") "
                + "AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relispartition AND NOT c.relhassubclass "
                + "AND has_schema_privilege(n.oid,'USAGE') AND has_table_privilege(c.oid,'SELECT') "
                // At replica WAL level even FULL identity cannot guarantee the physical reader has a usable tuple.
                + "AND NOT pg_is_in_recovery() AND current_setting('wal_level')='logical' "
                + "AND EXISTS (SELECT FROM pg_roles WHERE rolname=current_user AND (rolsuper OR rolreplication))";
    }

    private static String slotQuery(PostgresConfig config) {
        if (physical(config)) {
            return "AND s.slot_type=? ";
        }
        String logical = "AND s.slot_type='logical' AND s.database=current_database() AND s.confirmed_flush_lsn IS NOT NULL ";
        return logical + (pgOutput(config)
                ? "AND s.plugin='pgoutput' JOIN pg_publication p ON p.pubname=? "
                + "LEFT JOIN pg_publication_rel r ON r.prpubid=p.oid AND r.prrelid=c.oid "
                : "AND s.plugin=? ");
    }

    private static Map<String, CdcEventCapability> classify(ResultSet row, PostgresConfig config) throws SQLException {
        if (!pgOutput(config)) {
            return "f".equals(row.getString("relreplident")) ? Map.of(UPDATE, ON, DELETE, ON) : UNRESOLVED;
        }
        if (!row.getBoolean("member")) {
            // A filtered publication may be extended by the reader during initialization.
            return Boolean.TRUE.equals(config.getPartPublication()) ? UNRESOLVED : DISABLED;
        }
        if (!row.getBoolean("has_pk")) {
            // The reader attempts ALTER TABLE ... REPLICA IDENTITY FULL for keyless models.
            return UNRESOLVED;
        }
        String identity = row.getString("relreplident");
        // LATEST on an existing slot may replay changes from before an identity switch.
        // NOTHING rejects new changes but does not exclude pending events.
        if ("n".equals(identity) || "i".equals(identity)) {
            return UNRESOLVED;
        }
        CdcEventCapability image = "d".equals(identity) && row.getBoolean("nonkey") ? KEY : ON;
        // Pending WAL can contain partial old rows recorded before the switch to FULL.
        if ("f".equals(identity) && !row.getBoolean("filtered") && row.getBoolean("full_shape")
                && row.getBoolean("slot_caught_up")) {
            image = FULL;
        }
        if (row.getBoolean("projected") && image != KEY) {
            image = UNKNOWN;
        }
        return publishedEvents(row, config, image);
    }

    private static Map<String, CdcEventCapability> publishedEvents(ResultSet row, PostgresConfig config,
                                                                  CdcEventCapability image) throws SQLException {
        boolean update = row.getBoolean("pubupdate");
        CdcEventCapability delete = row.getBoolean("pubdelete") ? image : OFF;
        if (update && delete == OFF && (row.getBoolean("filtered") || !Boolean.FALSE.equals(config.getSplitUpdatePk()))) {
            // A filter exit or a split key change can deliver DELETE even without published deletes.
            delete = image == KEY ? POSSIBLE_KEY : UNKNOWN;
        }
        return Map.of(UPDATE, update ? image : OFF, DELETE, delete);
    }

    private static CdcEventCapabilitiesResult unknown() {
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, UNRESOLVED, Collections.emptyMap());
    }
}
