package io.tapdata.mongodb;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoConfigurationException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.spi.dns.DnsException;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.mongodb.entity.MongodbConfig;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.DELETE;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.SCHEMA_VERSION;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.UPDATE;

final class MongodbCdcCapabilityProbe {
    private static final int TABLE_BATCH_SIZE = 32;
    private static final int IO_TIMEOUT_MS = 300;
    private static final int QUERY_TIMEOUT_MS = 200;
    private static final int BUDGET_MS = 1400;
    // A platform resolver may ignore interruption. Never queue more lookups behind stalled DNS.
    private static final Semaphore DNS_SLOTS = new Semaphore(4);
    private static final Map<String, CdcEventCapability> UNKNOWN = capabilities(
            CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
    private static final Map<String, CdcEventCapability> UNSUPPORTED = capabilities(
            CdcEventEmission.UNSUPPORTED, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);

    private MongodbCdcCapabilityProbe() {
    }

    static CdcEventCapabilitiesResult probe(TapConnectorContext context, CdcEventCapabilitiesRequest request) {
        return probe(context, request, TABLE_BATCH_SIZE);
    }

    static CdcEventCapabilitiesResult probeAtlas(TapConnectorContext context, CdcEventCapabilitiesRequest request) {
        // Atlas accepts exact collection names with collection-level access and rejects $in here.
        return probe(context, request, 1);
    }

    private static CdcEventCapabilitiesResult probe(
            TapConnectorContext context, CdcEventCapabilitiesRequest request, int tableBatchSize) {
        if (!CdcEventCapabilitiesRequest.STREAM_READ.equals(request.getReadVariant())
                || !hasReadScope(request.getStartPosition()) || request.getTableIds().isEmpty()) {
            return result(UNKNOWN);
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BUDGET_MS);
        DataMap nodeConfig = context.getNodeConfig();
        MongodbConfig config = (MongodbConfig) new MongodbConfig().load(context.getConnectionConfig());
        if (nodeConfig != null) {
            config.load(nodeConfig);
        }
        String uri = config.getUri();
        if (uri == null || uri.isEmpty()) {
            return result(UNKNOWN);
        }
        ConnectionString connection = parseConnection(MongodbUtil.appendDefaultHaTimeoutOptions(uri, false));
        if (connection == null || budgetLow(deadline)) {
            return result(UNKNOWN);
        }
        // With several unqualified seeds the reader can select or rewrite the endpoint before opening a stream.
        if (!connection.isSrvProtocol() && connection.getRequiredReplicaSetName() == null
                && connection.getHosts().size() != 1) {
            return result(UNKNOWN);
        }
        MongoClientSettings settings = MongodbUtil.clientSettings(connection, config)
                .retryReads(false)
                .applyToClusterSettings(cluster -> cluster.serverSelectionTimeout(IO_TIMEOUT_MS, TimeUnit.MILLISECONDS))
                .applyToSocketSettings(socket -> socket.connectTimeout(IO_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                        .readTimeout(IO_TIMEOUT_MS, TimeUnit.MILLISECONDS))
                .build();
        try (MongoClient client = MongoClients.create(settings)) {
            String database = config.getIsUri() ? connection.getDatabase() : config.getDatabase();
            if (database == null || "local".equals(database) || "admin".equals(database) || "config".equals(database)) {
                return result(UNKNOWN);
            }
            int majorVersion = MongodbUtil.getVersion(client, database);
            if (majorVersion < 4 || budgetLow(deadline)) {
                return result(UNKNOWN);
            }
            MongoDatabase source = client.getDatabase(database);
            Document hello = source.runCommand(new Document("isMaster", 1));
            if (!hello.containsKey("setName") && !"isdbgrid".equals(hello.getString("msg"))) {
                return result(Boolean.TRUE.equals(hello.get("ismaster")) ? UNSUPPORTED : UNKNOWN);
            }

            boolean preImageExplicit = nodeConfig != null && nodeConfig.get("preImage") != null;
            boolean fillingExplicit = MongodbConnector.isExplicitBooleanTrue(nodeConfig, "enableFillingModifiedData");
            if (majorVersion >= 6 && !preImageExplicit && fillingExplicit) {
                // The reader's initializer can inject the same value as an explicit opt-in.
                return result(UNKNOWN);
            }
            boolean usePreImage = config.getPreImage()
                    || MongodbConnector.defaultsToPreImage(majorVersion, preImageExplicit, fillingExplicit);
            if (usePreImage && majorVersion < 6) {
                return result(UNSUPPORTED);
            }
            boolean fillUpdates = nodeConfig == null || nodeConfig.get("enableFillingModifiedData") == null
                    || config.isEnableFillingModifiedData();
            Map<String, CdcEventCapability> available = capabilities(CdcEventEmission.SUPPORTED,
                    usePreImage ? CdcBeforeImage.UNKNOWN : CdcBeforeImage.NONE,
                    usePreImage || fillUpdates ? CdcBeforeImage.UNKNOWN : CdcBeforeImage.PARTIAL);

            return probeTables(source, request.getTableIds(), usePreImage, available, deadline, tableBatchSize);
        } catch (MongoSecurityException | MongoSocketException | MongoTimeoutException unavailable) {
            return result(UNKNOWN);
        } catch (MongoCommandException failure) {
            if (metadataUnavailable(failure)) {
                return result(UNKNOWN);
            }
            throw failure;
        }
    }

    // The driver resolves TXT synchronously in the URI constructor, before server selection.
    // Only parse here. A late DNS answer must never open a client or start a metadata query.
    private static ConnectionString parseConnection(String uri) {
        if (!uri.startsWith("mongodb+srv://")) {
            return new ConnectionString(uri);
        }
        if (!DNS_SLOTS.tryAcquire()) {
            return null;
        }
        FutureTask<ConnectionString> lookup = new FutureTask<>(() -> new ConnectionString(uri));
        Thread resolver = new Thread(() -> {
            try {
                lookup.run();
            } finally {
                DNS_SLOTS.release();
            }
        }, "mongodb-probe-dns");
        resolver.setDaemon(true);
        resolver.start();
        try {
            return lookup.get(IO_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            return null;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof MongoConfigurationException && cause.getCause() instanceof DnsException) {
                return null;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw (RuntimeException) cause;
        } finally {
            lookup.cancel(true);
        }
    }

    private static CdcEventCapabilitiesResult probeTables(
            MongoDatabase source, List<String> requested, boolean usePreImage,
            Map<String, CdcEventCapability> available, long deadline, int tableBatchSize) {
        List<String> tables = new ArrayList<>(new LinkedHashSet<>(requested));
        Map<String, Map<String, CdcEventCapability>> evidence = new LinkedHashMap<>();
        tables.forEach(table -> evidence.put(table, UNKNOWN));
        for (int start = 0; start < tables.size() && !budgetLow(deadline); start += tableBatchSize) {
            List<String> batch = tables.subList(start, Math.min(start + tableBatchSize, tables.size()));
            try (MongoCursor<Document> found = source.listCollections().filter(batch.size() == 1
                    ? Filters.eq("name", batch.get(0)) : Filters.in("name", batch))
                    .batchSize(tableBatchSize + 1).maxTime(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS).iterator()) {
                while (!budgetLow(deadline) && found.hasNext()) {
                    Document collection = found.next();
                    String table = collection.getString("name");
                    if (batch.contains(table)) {
                        evidence.put(table, tableCapabilities(collection, usePreImage, available));
                    }
                }
            } catch (MongoSecurityException | MongoSocketException | MongoTimeoutException unavailable) {
                // Preserve evidence from other completed queries.
            } catch (MongoCommandException failure) {
                if (!metadataUnavailable(failure)) {
                    throw failure;
                }
            }
        }
        Map<String, CdcEventCapability> defaults = evidence.values().stream()
                .filter(value -> value != UNKNOWN).findFirst().orElse(UNKNOWN);
        evidence.values().removeIf(defaults::equals);
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, defaults, evidence);
    }

    private static Map<String, CdcEventCapability> tableCapabilities(
            Document collection, boolean usePreImage, Map<String, CdcEventCapability> available) {
        if (!"collection".equals(collection.getString("type")) || collection.getString("name").startsWith("system.")) {
            return UNKNOWN;
        }
        if (!usePreImage) {
            return available;
        }
        Document options = collection.get("options", Document.class);
        Document images = options == null ? null : options.get("changeStreamPreAndPostImages", Document.class);
        // The reader may require collMod to proceed. An enabled collection can open with read-only privileges,
        // but whenAvailable gives no completeness guarantee for the requested range.
        return images != null && Boolean.TRUE.equals(images.get("enabled")) ? available : UNKNOWN;
    }

    private static boolean hasReadScope(CdcStartPosition start) {
        if (start == null || start.getKind() == null) {
            return false;
        }
        switch (start.getKind()) {
            case LATEST:
            case EARLIEST:
                return true;
            case TIMESTAMP:
                return start.getTimestampEpochMillis() != null;
            case RESUME:
            case SNAPSHOT_BOUNDARY:
                return start.getReaderOffset() != null;
            default:
                return false;
        }
    }

    private static boolean budgetLow(long deadline) {
        return deadline - System.nanoTime() < TimeUnit.MILLISECONDS.toNanos(IO_TIMEOUT_MS);
    }

    private static boolean metadataUnavailable(MongoCommandException failure) {
        return failure.getErrorCode() == 13 || failure.getErrorCode() == 50;
    }

    private static CdcEventCapabilitiesResult result(Map<String, CdcEventCapability> defaults) {
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, defaults, Collections.emptyMap());
    }

    private static Map<String, CdcEventCapability> capabilities(
            CdcEventEmission emission, CdcBeforeImage update, CdcBeforeImage delete) {
        Map<String, CdcEventCapability> events = new LinkedHashMap<>();
        events.put(UPDATE, new CdcEventCapability(emission, update));
        events.put(DELETE, new CdcEventCapability(emission, delete));
        return Collections.unmodifiableMap(events);
    }
}
