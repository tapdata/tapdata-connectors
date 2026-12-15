package io.tapdata.mongodb;

import com.mongodb.ConnectionString;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.ConnectorTestContext;
import io.tapdata.it.UnderTest;
import io.tapdata.it.dbforge.DbForgeLeaseProvider;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.*;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.set;
import static io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage.*;
import static io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind.*;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MongodbAtlasConnectorIT {
    private DbForgeLeaseProvider lease;
    private MongoClient client;
    private MongoDatabase db;
    private String uri;
    private final boolean slowEndpoint = Boolean.getBoolean("connector.it.expectMetadataTimeout");

    @BeforeAll
    void connect() throws Exception {
        if (DbForgeLeaseProvider.isDbForgeSelected()) {
            lease = DbForgeLeaseProvider.fromEnvironment("tapdata-mongodb-atlas-it");
            uri = lease.acquire("mongodb", "dedicated", "replicaset").required("uri");
        } else {
            uri = System.getenv("CONNECTOR_IT_ATLAS_URI");
        }
        assertNotNull(uri, "Provide CONNECTOR_IT_ATLAS_URI with a dedicated test database");
        String database = new ConnectionString(uri).getDatabase();
        assertNotNull(database, "Include the test database in the URI");
        client = MongoClients.create(uri);
        db = client.getDatabase(database);
        assertTrue(MongodbUtil.getVersion(client, database) >= 6);
    }

    @AfterAll
    void disconnect() throws Exception {
        try {
            if (client != null) {
                client.close();
            }
        } finally {
            if (lease != null) {
                lease.release();
            }
        }
    }

    @Test
    @UnderTest("cdcEventCapabilities")
    @UnderTest("streamRead")
    void comparesColdProbeWithBothImageSettingsAndResumesAcrossAnImageChange() throws Throwable {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String a = "Probe.A_" + suffix;
        String b = "Probe.B_" + suffix;
        List<String> tables = Arrays.asList(a, b);
        MongoCollection<Document> first = db.getCollection(a);
        MongoCollection<Document> second = db.getCollection(b);
        try {
            first.insertMany(Arrays.asList(row(100), row(101), row(102), row(103), row(104)));
            second.insertMany(Arrays.asList(row(201), row(202), row(203), row(204)));
            enableImages(a);
            Document aInfo = info(a);
            Document bInfo = info(b);
            CdcEventCapabilitiesResult off = probe(uri, false, tables, LATEST, null, false);
            assertTrue(off.getTableOverrides().isEmpty());
            expect(off.getDefaultCapabilities(), !slowEndpoint, NONE, PARTIAL);
            CdcEventCapabilitiesResult on = probe(uri, true, tables, LATEST, null, false);
            expect(on.getDefaultCapabilities(), !slowEndpoint, UNKNOWN, UNKNOWN);
            if (slowEndpoint) {
                assertTrue(on.getTableOverrides().isEmpty());
            } else {
                assertEquals(Collections.singleton(b), on.getTableOverrides().keySet());
                expect(on.getTableOverrides().get(b), false, UNKNOWN, UNKNOWN);
            }
            expect(probe(uri, true, Collections.singletonList(b), LATEST, null, false)
                    .getDefaultCapabilities(), false, UNKNOWN, UNKNOWN);
            expect(probe(uri, false, tables, SNAPSHOT_BOUNDARY, null, false)
                    .getDefaultCapabilities(), false, UNKNOWN, UNKNOWN);
            ConnectorTestContext cold = binding(uri, false);
            CdcEventCapabilitiesRequest other = new CdcEventCapabilitiesRequest(tables, "other",
                    new CdcStartPosition(LATEST, null, null), Collections.emptyMap());
            expect(cold.getConnectorFunctions().getCdcEventCapabilitiesFunction().probe(cold.getNodeContext(), other)
                    .getDefaultCapabilities(), false, UNKNOWN, UNKNOWN);
            assertEquals(aInfo, info(a));
            assertEquals(bInfo, info(b));

            Object token;
            try (Reader reader = new Reader(uri, false, tables, null)) {
                mutate(first, 101);
                reader.expectPair(a, 101, false);
                first.updateOne(eq("_id", 100), set("score", 11));
                reader.expectUpdate(a, 100, false);
                token = reader.position.get();
                assertNotNull(token);
            }
            mutate(second, 201);
            enableImages(b);
            mutate(second, 203);
            Document updated = info(b);
            for (boolean cutoff : new boolean[]{false, true}) {
                CdcEventCapabilitiesResult resume = probe(uri, true, tables, RESUME, token, cutoff);
                expect(resume.getDefaultCapabilities(), !slowEndpoint, UNKNOWN, UNKNOWN);
                assertTrue(resume.getTableOverrides().isEmpty());
            }
            for (CdcStartPositionKind kind : Arrays.asList(EARLIEST, TIMESTAMP, LATEST)) {
                expect(probe(uri, true, tables, kind, null, false).getDefaultCapabilities(),
                        !slowEndpoint, UNKNOWN, UNKNOWN);
            }
            assertEquals(updated, info(b));
            try (Reader reader = new Reader(uri, true, tables, token)) {
                reader.expectPair(b, 201, false);
                reader.expectPair(b, 203, true);
                mutate(first, 103);
                reader.expectPair(a, 103, true);
            }
        } finally {
            first.drop();
            second.drop();
        }
    }

    @Test
    @UnderTest("cdcEventCapabilities")
    void releasesTimedOutHandshakeAndCanProbeAgain() throws Throwable {
        String table = "Probe.Timeout_" + UUID.randomUUID().toString().replace("-", "");
        List<String> tables = Collections.singletonList(table);
        try {
            db.createCollection(table);
            try (ServerSocket stalled = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
                stalled.setSoTimeout(2000);
                String endpoint = "mongodb://127.0.0.1:" + stalled.getLocalPort() + "/probe?directConnection=true";
                expect(probe(endpoint, false, tables, LATEST, null, false).getDefaultCapabilities(),
                        false, UNKNOWN, UNKNOWN);
                try (Socket socket = stalled.accept()) {
                    socket.setSoTimeout(2000);
                    assertTrue(socket.getInputStream().read() >= 0);
                    while (socket.getInputStream().read() != -1) {
                        // Wait for the driver's end of the handshake socket to close.
                    }
                }
            }
            expect(probe(uri, false, tables, LATEST, null, false).getDefaultCapabilities(),
                    !slowEndpoint, NONE, PARTIAL);
        } finally {
            db.getCollection(table).drop();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "CONNECTOR_IT_ATLAS_LIMITED_URI", matches = ".+")
    @UnderTest("cdcEventCapabilities")
    @UnderTest("streamRead")
    void restrictedReaderCanCaptureWithoutDatabaseWideMetadata() throws Throwable {
        String limited = System.getenv("CONNECTOR_IT_ATLAS_LIMITED_URI");
        assertEquals(db.getName(), new ConnectionString(limited).getDatabase());
        String table = "Probe.Role_" + UUID.randomUUID().toString().replace("-", "");
        List<String> tables = Collections.singletonList(table);
        MongoCollection<Document> source = db.getCollection(table);
        try {
            source.insertMany(Arrays.asList(row(101), row(102)));
            Document before = info(table);
            boolean tableMetadataVisible;
            try (MongoClient restricted = MongoClients.create(limited)) {
                MongoDatabase limitedDb = restricted.getDatabase(db.getName());
                MongoCommandException denied = assertThrows(MongoCommandException.class,
                        () -> limitedDb.listCollections().first());
                assertTrue(denied.getErrorCode() == 13 || denied.getErrorCode() == 8000);
                try {
                    tableMetadataVisible = before.equals(limitedDb.listCollections().filter(eq("name", table)).first());
                } catch (MongoCommandException hidden) {
                    assertEquals(13, hidden.getErrorCode());
                    tableMetadataVisible = false;
                }
            }
            System.out.printf("Atlas restricted exact-name metadata visible=%s%n", tableMetadataVisible);
            expect(probe(limited, false, tables, LATEST, null, false).getDefaultCapabilities(),
                    tableMetadataVisible && !slowEndpoint, NONE, PARTIAL);
            assertEquals(before, info(table));
            expect(probe(uri, false, tables, LATEST, null, false).getDefaultCapabilities(),
                    !slowEndpoint, NONE, PARTIAL);
            try (Reader reader = new Reader(limited, false, tables, null)) {
                mutate(source, 101);
                reader.expectPair(table, 101, false);
            }
        } finally {
            source.drop();
        }
    }

    private static Document row(int id) {
        return new Document("_id", id).append("score", id % 2 == 0 ? 20 : 10)
                .append("keep", new Document("tag", "old-" + id)).append("n", null);
    }

    private void enableImages(String table) {
        db.runCommand(new Document("collMod", table).append("changeStreamPreAndPostImages", new Document("enabled", true)));
        assertTrue(info(table).get("options", Document.class).get("changeStreamPreAndPostImages", Document.class)
                .getBoolean("enabled"));
    }

    private Document info(String table) {
        return db.listCollections().filter(eq("name", table)).first();
    }

    private static void mutate(MongoCollection<Document> collection, int key) {
        assertEquals(row(key), collection.find(eq("_id", key)).first());
        assertEquals(row(key + 1), collection.find(eq("_id", key + 1)).first());
        assertEquals(1, collection.updateOne(eq("_id", key), set("score", 11)).getModifiedCount());
        assertEquals(1, collection.deleteOne(eq("_id", key + 1)).getDeletedCount());
    }

    private static ConnectorTestContext binding(String uri, boolean images) {
        DataMap connection = DataMap.create();
        connection.put("uri", uri);
        DataMap node = DataMap.create();
        node.put("preImage", images);
        node.put("enableFillingModifiedData", false);
        TapNodeSpecification spec = new TapNodeSpecification();
        spec.setId("mongodb-atlas");
        TapConnectorContext context = new TapConnectorContext(spec, connection, node, new TapLog());
        context.setStateMap(new TestStateMap());
        context.setGlobalStateMap(new TestStateMap());
        ConnectorFunctions functions = new ConnectorFunctions();
        TapCodecsRegistry codecs = TapCodecsRegistry.create();
        MongodbAtlasConnector connector = new MongodbAtlasConnector();
        connector.registerCapabilities(functions, codecs);
        assertNotNull(functions.getCdcEventCapabilitiesFunction());
        return ConnectorTestContext.builder().connector(connector).nodeContext(context)
                .connectorFunctions(functions).codecRegistry(codecs).config(connection).log(context.getLog()).build();
    }

    private static CdcEventCapabilitiesResult probe(String uri, boolean images, List<String> tables,
            CdcStartPositionKind kind, Object token, boolean cutoff) throws Throwable {
        ConnectorTestContext cold = binding(uri, images);
        TapConnectorContext node = cold.getNodeContext();
        CdcStartPosition start = new CdcStartPosition(kind, kind == TIMESTAMP ? 0L : null, token);
        CdcEventCapabilitiesRequest request = new CdcEventCapabilitiesRequest(tables, CdcEventCapabilitiesRequest.STREAM_READ,
                start, cutoff ? Collections.singletonMap("cutoffEpochMillis", 1L) : Collections.emptyMap());
        long begin = System.nanoTime();
        CdcEventCapabilitiesResult result = cold.getConnectorFunctions().getCdcEventCapabilitiesFunction().probe(node, request);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin);
        System.out.printf("Atlas probe images=%s start=%s cutoff=%s elapsedMs=%d%n", images, kind, cutoff, elapsed);
        assertTrue(elapsed < 1800);
        assertEquals(1, result.getSchemaVersion());
        MongodbAtlasConnector connector = (MongodbAtlasConnector) cold.getConnector();
        assertFalse(connector.isAlive());
        assertNull(connector.mongoConfig);
        assertNull(connector.mongoClient);
        assertFalse(node.getStateMap().iterator().hasNext());
        assertFalse(node.getGlobalStateMap().iterator().hasNext());
        assertEquals(images, node.getNodeConfig().get("preImage"));
        assertEquals(false, node.getNodeConfig().get("enableFillingModifiedData"));
        return result;
    }

    private static void expect(Map<String, CdcEventCapability> events, boolean known,
                               CdcBeforeImage update, CdcBeforeImage delete) {
        assertEquals(2, events.size());
        for (String key : Arrays.asList("UPDATE", "DELETE")) {
            assertEquals(known ? CdcEventEmission.SUPPORTED : CdcEventEmission.UNKNOWN, events.get(key).getEmission());
            CdcBeforeImage before = "UPDATE".equals(key) ? update : delete;
            assertEquals(known ? before : UNKNOWN, events.get(key).getBefore());
        }
    }

    private static final class Reader implements AutoCloseable {
        private final ConnectorTestContext binding;
        private final AtomicReference<Object> position = new AtomicReference<>();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final BlockingQueue<TapEvent> events = new LinkedBlockingQueue<>();
        private final StreamReadConsumer consumer = StreamReadConsumer.create((batch, offset) -> {
            position.set(offset);
            events.addAll(batch);
        });
        private final Thread thread;

        Reader(String uri, boolean images, List<String> tables, Object token) throws Throwable {
            binding = binding(uri, images);
            TapConnectorContext node = binding.getNodeContext();
            ConnectorFunctions functions = binding.getConnectorFunctions();
            try {
                binding.getConnector().init(node);
                MongodbAtlasConnector connector = (MongodbAtlasConnector) binding.getConnector();
                assertEquals(images, connector.mongoConfig.getPreImage());
                assertFalse(connector.mongoConfig.isEnableFillingModifiedData());
                Object offset = token != null ? token : functions.getTimestampToStreamOffsetFunction()
                        .timestampToStreamOffset(node, null);
                thread = new Thread(() -> {
                    try {
                        functions.getStreamReadFunction().streamRead(node, new ArrayList<>(tables), offset, 100, consumer);
                    } catch (Throwable error) {
                        failure.set(error);
                    }
                }, "atlas-capability-it");
                thread.setDaemon(true);
                thread.start();
            } catch (Throwable error) {
                binding.getConnector().stop(node);
                throw error;
            }
        }

        void expectUpdate(String table, int key, boolean images) throws InterruptedException {
            TapUpdateRecordEvent update = (TapUpdateRecordEvent) next(table);
            assertEquals(key, update.getAfter().get("_id"));
            assertEquals(11, update.getAfter().get("score"));
            assertEquals(images ? new LinkedHashMap<>(row(key)) : Collections.emptyMap(), update.getBefore());
        }

        void expectPair(String table, int key, boolean images) throws InterruptedException {
            expectUpdate(table, key, images);
            TapDeleteRecordEvent delete = (TapDeleteRecordEvent) next(table);
            assertEquals(images ? new LinkedHashMap<>(row(key + 1)) : Collections.singletonMap("_id", key + 1), delete.getBefore());
        }

        private TapRecordEvent next(String table) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (failure.get() == null && System.nanoTime() < deadline) {
                TapEvent event = events.poll(100, TimeUnit.MILLISECONDS);
                if (event instanceof TapUpdateRecordEvent || event instanceof TapDeleteRecordEvent) {
                    TapRecordEvent record = (TapRecordEvent) event;
                    assertEquals(table, record.getTableId());
                    return record;
                }
            }
            throw new AssertionError("No change from Atlas reader", failure.get());
        }

        @Override
        public void close() throws Exception {
            consumer.streamReadEnded();
            thread.interrupt();
            try {
                binding.getConnector().stop(binding.getNodeContext());
            } catch (Throwable error) {
                throw new AssertionError(error);
            }
            thread.join(5000);
            assertFalse(thread.isAlive());
        }
    }
}
