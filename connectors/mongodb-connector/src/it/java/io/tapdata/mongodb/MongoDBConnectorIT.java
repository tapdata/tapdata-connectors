package io.tapdata.mongodb;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.ConnectorTestContext;
import io.tapdata.it.UnderTest;
import io.tapdata.it.dbforge.DbForgeLeaseProvider;
import io.tapdata.it.performance.PerformanceAdapter;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.it.tpcc.TpccAdapter;
import io.tapdata.it.tpcc.TpccConnectorIT;
import io.tapdata.mongodb.entity.MongoCdcOffset;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.source.TimestampToStreamOffsetFunction;
import io.tapdata.pdk.core.api.impl.JsonParserImpl;
import io.tapdata.pdk.core.api.impl.serialize.ObjectSerializableImplV2;
import org.bson.BsonDocument;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.addToSet;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.popLast;
import static com.mongodb.client.model.Updates.set;
import static com.mongodb.client.model.Updates.unset;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class MongoDBConnectorIT extends TpccConnectorIT {

    private MongoClient directClient;
    private DbForgeLeaseProvider dbForgeLeaseProvider;
    private DataMap dbForgeConnectionConfig;

    @Test
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    @UnderTest(value = "batchRead", requiresVerifier = true)
    void should_preserve_report_high_precision_numbers_at_both_connector_boundaries() throws Throwable {
        String finite = "12345678901234567890.12345678901234";
        collection().insertOne(new Document("_id", "seed").append("V", Decimal128.parse(finite)));
        TapTable table = discoverTable();
        registerTable(table);
        Map<String, Object> wrapped = wrapRow(rowById(batchReadAll(table), "seed"), table);
        Object number = ((io.tapdata.entity.schema.value.TapNumberValue) wrapped.get("V")).numberValue();
        assertEquals(0, new java.math.BigDecimal(finite).compareTo(new java.math.BigDecimal(number.toString())),
                "reading Decimal128 must not pass through double");
        Object unwrapped = unwrapRow(wrapped).get("V");
        assertTrue(unwrapped instanceof java.math.BigDecimal, "the exact numeric carrier must unwrap as a portable decimal");
        assertEquals(0, new java.math.BigDecimal(finite).compareTo((java.math.BigDecimal) unwrapped));
        List<Number> values = Arrays.asList(new java.math.BigDecimal(finite),
                new java.math.BigDecimal("12345678901234567890123456789012345678"),
                new java.math.BigInteger("12345678901234567890123456789012345678"),
                new java.math.BigDecimal("1E+7000"), new java.math.BigDecimal("1E-7000"));
        for (int i = 0; i < values.size(); i++) {
            Number value = values.get(i);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("_id", "exact-" + i); row.put("V", value);
            assertEquals(1, writeInsertEvents(Collections.singletonList(row), table));
            Document document = collection().find(eq("_id", "exact-" + i)).first();
            assertNotNull(document);
            Object actual = document.get("V");
            assertNotNull(actual);
            if (i > 0) assertTrue(actual instanceof String, "numbers outside Decimal128 use exact decimal text");
            assertEquals(0, new java.math.BigDecimal(value.toString()).compareTo(new java.math.BigDecimal(actual.toString())),
                    "target must retain every source digit and exponent");
        }
    }

    @Test
    @DisplayName("真实MongoDB统计：普通、空、capped及不存在集合保持原字段契约")
    void statisticsMatchLegacyCommand() {
        try (MongoClient client = client()) {
            com.mongodb.client.MongoDatabase database = client.getDatabase(context.getConfig().getString("database"));
            for (String collection : Arrays.asList("ao_stats_regular", "ao_stats_empty", "ao_stats_capped", "ao_stats_missing")) {
                database.getCollection(collection).drop();
            }
            try {
                database.createCollection("ao_stats_empty");
                database.createCollection("ao_stats_capped", new com.mongodb.client.model.CreateCollectionOptions()
                        .capped(true).sizeInBytes(1048576).maxDocuments(100));
                database.getCollection("ao_stats_regular").insertMany(Arrays.asList(
                        new Document("_id", 1).append("value", "one"),
                        new Document("_id", 2).append("value", "two")));
                database.getCollection("ao_stats_capped").insertOne(new Document("_id", 1));
                MongoCollectionStatistics reader = new MongoCollectionStatistics();
                for (String collection : Arrays.asList("ao_stats_regular", "ao_stats_empty", "ao_stats_capped", "ao_stats_missing")) {
                    Document before = database.runCommand(new Document("collStats", collection));
                    Document after = reader.read(database, collection);
                    for (String field : Arrays.asList("count", "size", "storageSize", "avgObjSize", "maxSize", "max")) {
                        Number expected = (Number) before.get(field);
                        Number actual = (Number) after.get(field);
                        if (expected == null) assertNull(actual, collection + ":" + field);
                        else {
                            assertNotNull(actual, collection + ":" + field);
                            assertEquals(expected.doubleValue(), actual.doubleValue(), 0.000001,
                                    collection + ":" + field);
                        }
                    }
                    assertEquals(before.get("capped"), after.get("capped"), collection);
                }
            } finally {
                for (String collection : Arrays.asList("ao_stats_regular", "ao_stats_empty", "ao_stats_capped", "ao_stats_missing")) {
                    database.getCollection(collection).drop();
                }
            }
        }
    }

    @Override
    protected PerformanceAdapter createPerformanceAdapter() {
        return new MongoPerformanceAdapter(context.getConfig());
    }

    @Override
    protected TpccAdapter createTpccAdapter() {
        return new MongoTpccAdapter(context.getConfig());
    }

    @Override
    protected long streamReadTimeoutSeconds() {
        return 120L;
    }

    @Override
    protected Set<String> requiredCapabilities() {
        return Stream.of("connectionTest", "discoverSchema", "getTableNames",
                "createTableV2", "dropTable", "batchCount", "batchRead", "streamRead", "cdcEventCapabilities",
                "timestampToStreamOffset", "queryByAdvanceFilter", "countByPartitionFilter",
                "writeRecord", "createIndex", "queryIndexes", "errorHandle",
                "executeCommand", "runRawCommand", "getTableInfo", "getReadPartitions", "queryFieldMinMaxValue",
                "transactionBegin", "transactionCommit", "transactionRollback").collect(Collectors.toSet());
    }

    @Override
    protected String rawQueryCommand(String tableName) {
        // The wrapped form carries its own row limit, so the whole prepared data set is read back no matter which
        // batch size the harness passes.
        return "{\"$find\":{\"filter\":{},\"limit\":1000000}}";
    }

    @Override
    protected String rawCountCommand(String tableName) {
        return "{}";
    }

    @Test
    @UnderTest(value = "batchRead", requiresVerifier = true)
    @UnderTest(value = "writeRecord", requiresVerifier = true)
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_round_trip_bson_nested_and_one_megabyte_values() throws Throwable {
        String largeText = repeat("mongo", 220000);
        byte[] largeBinary = new byte[1024 * 1024];
        Arrays.fill(largeBinary, (byte) 0x5a);
        Document source = fullTypeDocument("full-1", largeText, largeBinary);
        collection().insertOne(source);

        TapTable table = discoverTable();
        registerTable(table);
        Map<String, Object> batchRow = rowById(batchReadAll(table), "full-1");
        assertEquals(largeText, batchRow.get("large_text"));
        assertArrayEquals(largeBinary, binaryValue(batchRow.get("large_binary")));
        assertTrue(batchRow.get("nested") instanceof Map, "nested BSON document should remain structured");
        assertTrue(batchRow.get("array") instanceof List, "BSON array should remain structured");

        Map<String, Object> target = new LinkedHashMap<>(batchRow);
        target.put("_id", "full-2");
        assertEquals(1L, writeInsertEventsViaEngineCodec(Collections.singletonList(target), table));
        Map<String, Object> written = rowById(batchReadAll(table), "full-2");
        assertEquals(largeText, written.get("large_text"));
        assertArrayEquals(largeBinary, binaryValue(written.get("large_binary")));

        Capture capture = startCapture(table, currentOffset());
        try {
            collection().insertOne(fullTypeDocument("full-3", largeText, largeBinary));
            waitForIds(capture, "full-3");
            Map<String, Object> streamed = capture.rows.stream().filter(row -> "full-3".equals(stringId(row))).findFirst()
                    .orElseThrow(() -> new AssertionError("missing MongoDB full-type CDC row"));
            assertEquals(largeText, streamed.get("large_text"));
            assertArrayEquals(largeBinary, binaryValue(streamed.get("large_binary")));
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @UnderTest("timestampToStreamOffset")
    void should_resume_from_saved_offset() throws Throwable {
        collection().insertOne(new Document("_id", "resume-seed").append("value", "seed"));
        TapTable table = discoverTable();
        registerTable(table);
        long runnerNow = System.currentTimeMillis();
        Object savedOffset = functions().getTimestampToStreamOffsetFunction()
                .timestampToStreamOffset(nodeContext(), runnerNow);
        try (ClientSession session = directClient().startSession()) {
            collection().insertOne(session, new Document("_id", "resume-1").append("value", "written-while-stopped"));
            BsonTimestamp write = session.getOperationTime();
            assertNotNull(write, "the replica set must report the insert operation time");
            int start = (Integer) MongoCdcOffset.fromOffset(savedOffset).getCdcOffset();
            System.out.printf("[IT] MongoDB boundary: runnerSec=%d startSec=%d writeSec=%d%n",
                    runnerNow / 1000, start, write.getTime());
            assertTrue(start <= write.getTime(), "saved timestamp must not skip the first write");
        }
        Capture capture = startCapture(table, savedOffset);
        try {
            waitForIds(capture, "resume-1");
            assertNotNull(capture.lastOffset.get(), "stream callback should provide a resumable offset");
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_stream_nested_insert_update_delete_and_array_operators() throws Throwable {
        collection().insertOne(new Document("_id", "mutation-seed").append("value", "seed"));
        TapTable table = discoverTable();
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try {
            collection().insertOne(new Document("_id", "mutation-1")
                    .append("profile", new Document("name", "before").append("obsolete", true))
                    .append("tags", new ArrayList<>(Arrays.asList("one", "two"))));
            waitForIds(capture, "mutation-1");
            collection().updateOne(eq("_id", "mutation-1"), combine(
                    set("profile.name", "after"), unset("profile.obsolete"), addToSet("tags", "three")));
            collection().updateOne(eq("_id", "mutation-1"), popLast("tags"));
            collection().deleteOne(eq("_id", "mutation-1"));
            waitForMutationEvents(capture, "mutation-1");
        } finally {
            capture.stop();
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @DisplayName("MongoDB 6+: missing preImage with enableFillingModifiedData=false emits full DELETE before with business key; explicit preImage=false keeps it off")
    void should_default_enable_pre_image_on_mongo6_delete_when_missing_in_node_config() throws Throwable {
        String dbName = context.getConfig().getString("database");
        try (MongoClient probe = client()) {
            int majorVersion = MongodbUtil.getVersion(probe, dbName);
            Assumptions.assumeTrue(majorVersion >= 6,
                    () -> "changeStreamPreAndPostImages requires MongoDB 6.0+, current major=" + majorVersion);
        }

        long suffix = System.nanoTime();
        String defaultColl = "tap_it_preimage_default_" + suffix;
        String explicitFalseColl = "tap_it_preimage_explicit_false_" + suffix;

        DataMap missingPreImageNodeConfig = new DataMap();
        missingPreImageNodeConfig.put("writeConcern", "w1");
        missingPreImageNodeConfig.put("enableFillingModifiedData", false);

        TapDeleteRecordEvent defaultDelete = captureSingleDeleteWithNodeConfig(
                defaultColl, missingPreImageNodeConfig, "preimage-default-1", "TX-PREIMAGE-DEFAULT-1");
        assertNotNull(defaultDelete.getBefore(), "DELETE event must carry before image");
        assertEquals("preimage-default-1", stringId(defaultDelete.getBefore()));
        assertEquals("TX-PREIMAGE-DEFAULT-1", defaultDelete.getBefore().get("TransID"),
                "MongoDB 6+ with missing preImage and enableFillingModifiedData=false must default-enable preImage and include non-_id key TransID");

        DataMap explicitFalseNodeConfig = new DataMap();
        explicitFalseNodeConfig.put("writeConcern", "w1");
        explicitFalseNodeConfig.put("enableFillingModifiedData", false);
        explicitFalseNodeConfig.put("preImage", false);

        TapDeleteRecordEvent explicitFalseDelete = captureSingleDeleteWithNodeConfig(
                explicitFalseColl, explicitFalseNodeConfig, "preimage-explicit-false-1", "TX-PREIMAGE-OFF-1");
        assertNotNull(explicitFalseDelete.getBefore(), "DELETE event must carry before with _id");
        assertEquals("preimage-explicit-false-1", stringId(explicitFalseDelete.getBefore()));
        assertFalse(explicitFalseDelete.getBefore().containsKey("TransID"),
                "Explicit preImage=false must be respected and must not emit TransID in DELETE before");
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @UnderTest(value = "cdcEventCapabilities", requiresVerifier = true)
    void cdc_probe_matches_update_replace_and_delete() throws Throwable {
        MongoDatabase database = client().getDatabase(context.getConfig().getString("database"));
        int version = MongodbUtil.getVersion(client(), database.getName());
        String a = "Probe.A_" + UUID.randomUUID().toString().replace("-", "");
        String b = a.replace("Probe.A_", "Probe.B_");
        List<String> tables = Arrays.asList(a, b);
        MongodbConnector connector = new MongodbConnector();
        ConnectorFunctions probeFunctions = mongoFunctions(connector);
        assertNull(mongoFunctions(new MongodbConnector() { }).getCdcEventCapabilitiesFunction());
        for (boolean preImage : version >= 6 ? new boolean[]{false, true} : new boolean[]{false}) {
            for (boolean filling : new boolean[]{false, true}) {
                database.createCollection(a);
                database.createCollection(b);
                if (version >= 6) {
                    setProbeImages(database, a, true);
                }
                try {
                    Map<String, Object> config = new LinkedHashMap<>();
                    config.put("preImage", preImage);
                    config.put("enableFillingModifiedData", filling);
                    TapConnectorContext cold = probeContext(config);
                    Document beforeA = collectionInfo(database, a);
                    Document beforeB = collectionInfo(database, b);
                    CdcEventCapabilitiesResult capabilities = probe(probeFunctions, cold, tables,
                            CdcStartPositionKind.LATEST, null, Collections.emptyMap());
                    assertEquals(1, capabilities.getSchemaVersion());
                    assertProbe(capabilities.getDefaultCapabilities(), CdcEventEmission.SUPPORTED,
                            preImage ? CdcBeforeImage.UNKNOWN : CdcBeforeImage.NONE,
                            preImage || filling ? CdcBeforeImage.UNKNOWN : CdcBeforeImage.PARTIAL);
                    if (preImage) {
                        assertEquals(Collections.singleton(b), capabilities.getTableOverrides().keySet());
                        assertProbe(capabilities.getTableOverrides().get(b), CdcEventEmission.UNKNOWN,
                                CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
                        assertProbe(probe(probeFunctions, cold, Collections.singletonList(b),
                                        CdcStartPositionKind.LATEST, null, Collections.emptyMap()).getDefaultCapabilities(),
                                CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
                    } else {
                        assertTrue(capabilities.getTableOverrides().isEmpty());
                    }
                    assertEquals(beforeA, collectionInfo(database, a));
                    assertEquals(beforeB, collectionInfo(database, b));
                    assertEquals(config, cold.getNodeConfig());

                    String u = "update";
                    String d = "delete";
                    MongoCollection<Document> source = database.getCollection(a);
                    Document oldUpdate = probeRow(u, 10);
                    Document oldDelete = probeRow(d, 20);
                    if (preImage) {
                        byte[] binary = new byte[1024 * 1024 + 13];
                        Arrays.fill(binary, (byte) 0x5a);
                        oldUpdate.append("large", new Binary(binary));
                        oldDelete.append("large", new Binary(binary));
                    }
                    source.insertMany(Arrays.asList(oldUpdate, oldDelete));
                    try (ProbeCapture reader = new ProbeCapture(config, Collections.singletonList(a), null)) {
                        source.insertOne(new Document("_id", "ready"));
                        waitForProbeEvents(reader.capture, "ready", 1, TapInsertRecordEvent.class);
                        source.updateOne(eq("_id", u), set("score", 11));
                        TapUpdateRecordEvent setEvent = waitForProbeEvents(reader.capture, u, 1, TapUpdateRecordEvent.class).get(0);
                        source.updateOne(eq("_id", u), unset("keep"));
                        TapUpdateRecordEvent unsetEvent = waitForProbeEvents(reader.capture, u, 2, TapUpdateRecordEvent.class).get(1);
                        source.replaceOne(eq("_id", u), new Document("_id", u).append("replacement", true));
                        TapUpdateRecordEvent replaceEvent = waitForProbeEvents(reader.capture, u, 3, TapUpdateRecordEvent.class).get(2);
                        source.deleteOne(eq("_id", d));
                        TapDeleteRecordEvent deleteEvent = waitForProbeEvents(reader.capture, d, 1, TapDeleteRecordEvent.class).get(0);
                        assertEquals(11, setEvent.getAfter().get("score"));
                        assertTrue(unsetEvent.getRemovedFields().contains("keep"));
                        assertEquals(true, replaceEvent.getAfter().get("replacement"));
                        assertEquals(Boolean.FALSE, setEvent.getIsReplaceEvent());
                        assertEquals(Boolean.TRUE, replaceEvent.getIsReplaceEvent());
                        if (preImage) {
                            assertProbeRow(oldUpdate, setEvent.getBefore());
                            Document beforeUnset = new Document(oldUpdate).append("score", 11);
                            assertProbeRow(beforeUnset, unsetEvent.getBefore());
                            beforeUnset.remove("keep");
                            assertProbeRow(beforeUnset, replaceEvent.getBefore());
                            assertProbeRow(oldDelete, deleteEvent.getBefore());
                        } else {
                            assertTrue(setEvent.getBefore().isEmpty());
                            assertTrue(unsetEvent.getBefore().isEmpty());
                            assertTrue(replaceEvent.getBefore().isEmpty());
                            assertEquals(Collections.singletonMap("_id", d), deleteEvent.getBefore());
                        }
                    }
                } finally {
                    database.getCollection(a).drop();
                    database.getCollection(b).drop();
                }
            }
        }
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    @UnderTest(value = "cdcEventCapabilities", requiresVerifier = true)
    void cdc_probe_keeps_historical_and_ambiguous_preimages_unknown() throws Throwable {
        MongoDatabase database = client().getDatabase(context.getConfig().getString("database"));
        Assumptions.assumeTrue(MongodbUtil.getVersion(client(), database.getName()) >= 6);
        String table = "ProbeHistory_" + UUID.randomUUID().toString().replace("-", "");
        List<String> tables = Collections.singletonList(table);
        MongoCollection<Document> source = database.getCollection(table);
        Map<String, Object> off = new LinkedHashMap<>();
        off.put("preImage", false);
        off.put("enableFillingModifiedData", false);
        Map<String, Object> on = Collections.singletonMap("preImage", true);
        ConnectorFunctions functions = mongoFunctions(new MongodbConnector());
        try {
            source.insertMany(Arrays.asList(probeRow("old-update", 10), probeRow("old-delete", 20),
                    probeRow("new-update", 30), probeRow("new-delete", 40)));
            Object offset;
            try (ProbeCapture reader = new ProbeCapture(off, tables, null)) {
                source.insertOne(new Document("_id", "anchor"));
                waitForProbeEvents(reader.capture, "anchor", 1, TapInsertRecordEvent.class);
                offset = reader.capture.lastOffset.get();
                assertNotNull(offset);
            }
            source.updateOne(eq("_id", "old-update"), set("score", 11));
            source.deleteOne(eq("_id", "old-delete"));
            setProbeImages(database, table, true);
            source.updateOne(eq("_id", "new-update"), set("score", 31));
            source.deleteOne(eq("_id", "new-delete"));
            TapConnectorContext cold = probeContext(on);
            for (Map<String, Object> options : Arrays.asList(Collections.<String, Object>emptyMap(),
                    Collections.<String, Object>singletonMap("cutoffEpochMillis", System.currentTimeMillis()))) {
                assertProbe(probe(functions, cold, tables, CdcStartPositionKind.RESUME, offset, options).getDefaultCapabilities(),
                        CdcEventEmission.SUPPORTED, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            }
            assertProbe(probe(functions, cold, tables, CdcStartPositionKind.LATEST, null, Collections.emptyMap()).getDefaultCapabilities(),
                    CdcEventEmission.SUPPORTED, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            assertProbe(probe(functions, cold, tables, CdcStartPositionKind.SNAPSHOT_BOUNDARY, null, Collections.emptyMap()).getDefaultCapabilities(),
                    CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            assertProbe(probe(functions, cold, tables, CdcStartPositionKind.EARLIEST, null, Collections.emptyMap()).getDefaultCapabilities(),
                    CdcEventEmission.SUPPORTED, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            assertProbe(functions.getCdcEventCapabilitiesFunction().probe(cold,
                            new CdcEventCapabilitiesRequest(tables, CdcEventCapabilitiesRequest.STREAM_READ,
                                    new CdcStartPosition(CdcStartPositionKind.TIMESTAMP, 0L, null),
                                    Collections.emptyMap())).getDefaultCapabilities(),
                    CdcEventEmission.SUPPORTED, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            assertProbe(functions.getCdcEventCapabilitiesFunction().probe(cold,
                            new CdcEventCapabilitiesRequest(tables, "unknown",
                                    new CdcStartPosition(CdcStartPositionKind.LATEST, null, null),
                                    Collections.emptyMap())).getDefaultCapabilities(),
                    CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            TapConnectorContext initialized = probeContext(Collections.emptyMap());
            assertProbe(probe(functions, initialized, tables, CdcStartPositionKind.LATEST, null, Collections.emptyMap()).getDefaultCapabilities(),
                    CdcEventEmission.SUPPORTED, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            MongodbUtil.initMongoDBConfig(initialized);
            assertProbe(probe(functions, initialized, tables, CdcStartPositionKind.LATEST, null, Collections.emptyMap()).getDefaultCapabilities(),
                    CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN, CdcBeforeImage.UNKNOWN);
            try (ProbeCapture reader = new ProbeCapture(on, tables, offset)) {
                TapUpdateRecordEvent oldUpdate = waitForProbeEvents(reader.capture, "old-update", 1, TapUpdateRecordEvent.class).get(0);
                TapDeleteRecordEvent oldDelete = waitForProbeEvents(reader.capture, "old-delete", 1, TapDeleteRecordEvent.class).get(0);
                TapUpdateRecordEvent newUpdate = waitForProbeEvents(reader.capture, "new-update", 1, TapUpdateRecordEvent.class).get(0);
                TapDeleteRecordEvent newDelete = waitForProbeEvents(reader.capture, "new-delete", 1, TapDeleteRecordEvent.class).get(0);
                assertTrue(oldUpdate.getBefore().isEmpty());
                assertEquals(Collections.singletonMap("_id", "old-delete"), oldDelete.getBefore());
                assertProbeRow(probeRow("new-update", 30), newUpdate.getBefore());
                assertProbeRow(probeRow("new-delete", 40), newDelete.getBefore());
            }
        } finally {
            source.drop();
        }
    }

    private static void assertProbe(Map<String, CdcEventCapability> events, CdcEventEmission emission,
                                    CdcBeforeImage update, CdcBeforeImage delete) {
        assertEquals(2, events.size());
        assertEquals(emission, events.get("UPDATE").getEmission());
        assertEquals(emission, events.get("DELETE").getEmission());
        assertEquals(update, events.get("UPDATE").getBefore());
        assertEquals(delete, events.get("DELETE").getBefore());
    }

    private static CdcEventCapabilitiesResult probe(ConnectorFunctions functions, TapConnectorContext cold,
                                                    List<String> tables, CdcStartPositionKind kind,
                                                    Object offset, Map<String, Object> options) throws Throwable {
        assertNotNull(functions.getCdcEventCapabilitiesFunction());
        return functions.getCdcEventCapabilitiesFunction().probe(cold,
                new CdcEventCapabilitiesRequest(tables, CdcEventCapabilitiesRequest.STREAM_READ,
                        new CdcStartPosition(kind, null, offset), options));
    }

    private TapConnectorContext probeContext(Map<String, Object> settings) throws Exception {
        DataMap connection = DataMap.create();
        connection.putAll(context.getConfig());
        DataMap node = DataMap.create();
        node.putAll(settings);
        TapConnectorContext result = new TapConnectorContext(loadSpecification("spec.json"), connection, node, new TapLog());
        result.setStateMap(new TestStateMap());
        result.setGlobalStateMap(new TestStateMap());
        return result;
    }

    private static ConnectorFunctions mongoFunctions(MongodbConnector connector) {
        ConnectorFunctions registry = new ConnectorFunctions();
        connector.registerCapabilities(registry, TapCodecsRegistry.create());
        return registry;
    }

    private static void setProbeImages(MongoDatabase database, String table, boolean enabled) {
        database.runCommand(new Document("collMod", table)
                .append("changeStreamPreAndPostImages", new Document("enabled", enabled)));
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_resume_from_persisted_business_and_heartbeat_tokens() throws Throwable {
        String table = "Resume_" + UUID.randomUUID().toString().replace("-", "");
        List<String> tables = Collections.singletonList(table);
        try (MongoClient client = client()) {
            MongoCollection<Document> source = client.getDatabase(context.getConfig().getString("database"))
                    .getCollection(table);
            source.insertOne(probeRow("seed", 0));
            try {
                Object business;
                Object heartbeat;
                try (ProbeCapture reader = new ProbeCapture(Collections.emptyMap(), tables, null)) {
                    source.insertOne(probeRow("anchor", 1));
                    waitForProbeEvents(reader.capture, "anchor", 1, TapInsertRecordEvent.class);
                    business = reader.businessToken.get();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                    while (reader.heartbeatToken.get() == null && reader.capture.error.get() == null
                            && System.nanoTime() < deadline) {
                        Thread.sleep(50);
                    }
                    assertNull(reader.capture.error.get());
                    heartbeat = reader.heartbeatToken.get();
                    assertNotNull(business, "missing business event token");
                    assertNotNull(heartbeat, "missing idle heartbeat token after anchor");
                }
                source.insertMany(Arrays.asList(probeRow("first", 2), probeRow("second", 3)));
                ObjectSerializableImplV2 serializer = new ObjectSerializableImplV2();
                ReflectionTestUtils.setField(serializer, "jsonParser", new JsonParserImpl());
                assertEquals(BsonDocument.class, business.getClass());
                assertEquals(BsonDocument.class, heartbeat.getClass());
                // Recreate a pre-fix checkpoint with a real, server-issued token.
                RawBsonDocument legacy = new RawBsonDocument((BsonDocument) business, new BsonDocumentCodec());
                for (Object token : Arrays.asList(business, heartbeat, legacy)) {
                    Object restored = serializer.toObject(serializer.fromObject(token));
                    assertEquals(new LinkedHashMap<>((BsonDocument) token), restored);
                    try (ProbeCapture reader = new ProbeCapture(Collections.emptyMap(), tables, restored)) {
                        waitForProbeEvents(reader.capture, "second", 1, TapInsertRecordEvent.class);
                        synchronized (reader.capture.events) {
                            List<String> ids = reader.capture.events.stream().filter(TapInsertRecordEvent.class::isInstance)
                                    .map(event -> stringId(eventRow(event))).collect(Collectors.toList());
                            assertEquals(Arrays.asList("first", "second"), ids);
                        }
                    }
                }
            } finally {
                source.drop();
            }
        }
    }

    private static Document collectionInfo(MongoDatabase database, String table) {
        return database.listCollections().filter(eq("name", table)).first();
    }

    private static Document probeRow(String id, int score) {
        return new Document("_id", id).append("score", score).append("keep", new Document("tag", id)).append("n", null);
    }

    private static void assertProbeRow(Document expected, Map<String, Object> actual) {
        assertEquals(new LinkedHashMap<>(expected), actual);
        assertTrue(actual.containsKey("n"));
        assertFalse(actual.containsKey("optional"));
    }

    private <T extends TapEvent> List<T> waitForProbeEvents(Capture capture, String id, int count,
                                                          Class<T> eventType) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            synchronized (capture.events) {
                List<T> matching = capture.events.stream().filter(eventType::isInstance).map(eventType::cast)
                        .filter(event -> id.equals(stringId(eventRow(event)))).collect(Collectors.toList());
                if (matching.size() >= count && capture.lastOffset.get() != null) {
                    return matching;
                }
            }
            Thread.sleep(50L);
        }
        assertNull(capture.error.get(), () -> "MongoDB stream failed: " + capture.error.get());
        throw new AssertionError("Missing MongoDB CDC events for " + id);
    }

    private final class ProbeCapture implements AutoCloseable {
        private final Capture capture = new Capture();
        private final AtomicReference<Object> businessToken = new AtomicReference<>();
        private final AtomicReference<Object> heartbeatToken = new AtomicReference<>();
        private final MongodbConnector connector = new MongodbConnector();
        private final TapConnectorContext node;

        private ProbeCapture(Map<String, Object> settings, List<String> tables, Object resumeOffset) throws Throwable {
            node = probeContext(settings);
            ConnectorFunctions registry = mongoFunctions(connector);
            connector.onStart(node);
            Object offset = resumeOffset == null ? registry.getTimestampToStreamOffsetFunction()
                    .timestampToStreamOffset(node, null) : resumeOffset;
            capture.consumer = StreamReadConsumer.create((events, currentOffset) -> {
                if (!events.isEmpty()) {
                    TapEvent last = events.get(events.size() - 1);
                    if (last instanceof TapInsertRecordEvent) {
                        businessToken.set(currentOffset);
                    } else if (last instanceof HeartbeatEvent && businessToken.get() != null) {
                        heartbeatToken.compareAndSet(null, currentOffset);
                    }
                }
                capture.lastOffset.set(currentOffset);
                capture.events.addAll(events);
            });
            capture.thread = new Thread(() -> {
                try {
                    registry.getStreamReadFunction().streamRead(node, new ArrayList<>(tables), offset, 100, capture.consumer);
                } catch (Throwable failure) {
                    capture.error.set(failure);
                }
            }, "mongo-capability-it");
            capture.thread.setDaemon(true);
            capture.thread.start();
        }

        @Override
        public void close() throws Exception {
            capture.stop();
            try {
                connector.onStop(node);
            } catch (Throwable failure) {
                throw new AssertionError("Failed to close MongoDB reader", failure);
            }
            capture.thread.join(5000);
            assertFalse(capture.thread.isAlive());
        }
    }

    private TapDeleteRecordEvent captureSingleDeleteWithNodeConfig(
            String collectionName, DataMap nodeConfig, String docId, String transId) throws Throwable {
        String dbName = context.getConfig().getString("database");
        MongodbConnector isolatedConnector = new MongodbConnector();
        DataMap connConfig = DataMap.create();
        connConfig.putAll(context.getConfig());
        TapLog log = new TapLog();
        TapConnectorContext isolatedContext = new TapConnectorContext(
                loadSpecification("spec.json"), connConfig, nodeConfig, log);
        isolatedContext.setStateMap(new TestStateMap());
        isolatedContext.setGlobalStateMap(new TestStateMap());
        ConnectorFunctions isolatedFunctions = new ConnectorFunctions();
        isolatedConnector.registerCapabilities(isolatedFunctions, TapCodecsRegistry.create());

        Capture capture = null;
        try (MongoClient direct = client()) {
            MongoCollection<Document> coll = direct.getDatabase(dbName).getCollection(collectionName);
            coll.drop();
            coll.insertOne(new Document("_id", "seed-" + docId).append("TransID", "SEED"));

            isolatedConnector.onStart(isolatedContext);
            Object offset = isolatedFunctions.getTimestampToStreamOffsetFunction()
                    .timestampToStreamOffset(isolatedContext, null);

            capture = new Capture();
            final Capture activeCapture = capture;
            activeCapture.consumer = StreamReadConsumer.create((events, callbackOffset) -> {
                if (events != null) {
                    activeCapture.events.addAll(events);
                    for (TapEvent event : events) {
                        Map<String, Object> row = eventRow(event);
                        if (row != null) {
                            activeCapture.rows.add(row);
                            String id = stringId(row);
                            if (id != null) {
                                activeCapture.ids.add(id);
                            }
                        }
                    }
                }
                activeCapture.lastOffset.set(callbackOffset);
            });
            activeCapture.thread = new Thread(() -> {
                try {
                    isolatedFunctions.getStreamReadFunction().streamRead(
                            isolatedContext, Collections.singletonList(collectionName), offset, 100, activeCapture.consumer);
                } catch (Throwable throwable) {
                    activeCapture.error.set(throwable);
                }
            }, "tap-it-mongo-preimage-" + docId);
            activeCapture.thread.setDaemon(true);
            activeCapture.thread.start();

            long startDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (activeCapture.consumer.getState() != StreamReadConsumer.STATE_STREAM_READ_STARTED
                    && activeCapture.error.get() == null && System.nanoTime() < startDeadline) {
                Thread.sleep(50L);
            }
            assertNull(activeCapture.error.get(), () -> "Isolated MongoDB stream failed to start: " + activeCapture.error.get());
            assertTrue(activeCapture.thread.isAlive(), "Isolated MongoDB stream thread should remain active");

            coll.insertOne(new Document("_id", docId).append("TransID", transId));
            waitForIds(activeCapture, docId);
            coll.deleteOne(eq("_id", docId));

            long deleteDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            TapDeleteRecordEvent matchedDelete = null;
            while (activeCapture.error.get() == null && System.nanoTime() < deleteDeadline) {
                synchronized (activeCapture.events) {
                    for (TapEvent event : activeCapture.events) {
                        if (event instanceof TapDeleteRecordEvent
                                && docId.equals(stringId(((TapDeleteRecordEvent) event).getBefore()))) {
                            matchedDelete = (TapDeleteRecordEvent) event;
                            break;
                        }
                    }
                }
                if (matchedDelete != null) {
                    break;
                }
                Thread.sleep(100L);
            }
            assertNull(activeCapture.error.get(), () -> "Isolated MongoDB stream failed: " + activeCapture.error.get());
            assertNotNull(matchedDelete, "Expected TapDeleteRecordEvent for " + docId);
            return matchedDelete;
        } finally {
            if (capture != null) {
                capture.stop();
            }
            try {
                isolatedConnector.onStop(isolatedContext);
            } catch (Throwable ignored) {
                // Best-effort cleanup of isolated connector instance.
            }
            try (MongoClient cleanup = client()) {
                cleanup.getDatabase(dbName).getCollection(collectionName).drop();
            } catch (Exception ignored) {
                // Best-effort cleanup of temporary collection.
            }
        }
    }

    @Test
    @UnderTest(value = "discoverSchema", requiresVerifier = true)
    @UnderTest(value = "batchRead", requiresVerifier = true)
    void should_discover_sparse_schema_and_preserve_nested_documents() throws Throwable {
        collection().insertMany(Arrays.asList(
                new Document("_id", "schema-1").append("name", "first").append("nested", new Document("left", 1)),
                new Document("_id", "schema-2").append("name", "second").append("optional", true)
                        .append("nested", new Document("right", Arrays.asList(1, 2, 3)))));
        TapTable table = discoverTable();
        registerTable(table);
        assertTrue(table.getNameFieldMap().containsKey("optional"), "sparse field should be discovered");
        assertTrue(table.getNameFieldMap().containsKey("nested"), "nested document field should be discovered");
        assertEquals(2, batchReadAll(table).size());
    }

    @Test
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_stream_only_committed_transaction_documents() throws Throwable {
        collection().insertOne(new Document("_id", "tx-seed").append("value", "seed"));
        TapTable table = discoverTable();
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        try (MongoClient client = client()) {
            try (ClientSession committed = client.startSession()) {
                committed.startTransaction();
                collection(client).insertOne(committed, new Document("_id", "tx-commit-1").append("value", "one"));
                collection(client).insertOne(committed, new Document("_id", "tx-commit-2").append("value", "two"));
                committed.commitTransaction();
            }
            try (ClientSession aborted = client.startSession()) {
                aborted.startTransaction();
                collection(client).insertOne(aborted, new Document("_id", "tx-abort-1").append("value", "never-visible"));
                aborted.abortTransaction();
            }
            waitForIds(capture, "tx-commit-1", "tx-commit-2");
            Thread.sleep(2000L);
            assertFalse(capture.ids.contains("tx-abort-1"), "aborted transaction must not appear in CDC");
            assertEquals(0L, collection(client).countDocuments(eq("_id", "tx-abort-1")));
        } finally {
            capture.stop();
        }
    }

    @Test
    @Tag("long-transaction")
    @UnderTest(value = "streamRead", requiresVerifier = true)
    void should_stream_large_committed_transaction() throws Throwable {
        collection().insertOne(new Document("_id", "transaction-seed").append("value", "seed"));
        TapTable table = discoverTable();
        registerTable(table);
        Capture capture = startCapture(table, currentOffset());
        int rows = Integer.parseInt(System.getProperty("mongo.longTransactionRows", "2000"));
        try (MongoClient client = client(); ClientSession session = client.startSession()) {
            session.startTransaction();
            List<Document> batch = new ArrayList<>();
            for (int index = 0; index < rows; index++) {
                batch.add(new Document("_id", "long-tx-" + index).append("value", repeat("payload", 64)));
            }
            collection(client).insertMany(session, batch);
            session.commitTransaction();
            waitForCount(capture, rows, 180);
            assertEquals(rows, capture.ids.stream().filter(id -> id.startsWith("long-tx-")).count());
        } finally {
            capture.stop();
        }
    }

    @Override
    protected ConnectorTestContext createContext() throws Throwable {
        MongodbConnector connector = new MongodbConnector();
        DataMap config = loadConnectionConfig();
        TapLog log = new TapLog();
        TapConnectorContext nodeContext = new TapConnectorContext(
                loadSpecification("spec.json"), config, DataMap.create(), log);
        nodeContext.setStateMap(new TestStateMap());
        nodeContext.setGlobalStateMap(new TestStateMap());
        ConnectorFunctions functions = new ConnectorFunctions();
        TapCodecsRegistry codecRegistry = TapCodecsRegistry.create();
        connector.registerCapabilities(functions, codecRegistry);
        // ConnectorIT supplies the runner's wall clock for "now". Translate that clock
        // only in this fixture, keeping the real connector's explicit timestamp path.
        TimestampToStreamOffsetFunction timestampOffset = functions.getTimestampToStreamOffsetFunction();
        assertNotNull(timestampOffset, "MongoDB must register timestampToStreamOffset");
        functions.supportTimestampToStreamOffset((node, runnerTime) ->
                timestampOffset.timestampToStreamOffset(node, runnerTime == null ? null : mongoTime(runnerTime)));
        ConnectorTestContext testContext = ConnectorTestContext.builder()
                .connector(connector)
                .nodeContext(nodeContext)
                .connectorFunctions(functions)
                .codecRegistry(codecRegistry)
                .config(config)
                .log(log)
                .createTableReportsTableExists(false)
                .schemaDiscoveryRequiresSampleData(true)
                .schemaAllowsExtraFields(true)
                .schemaPrimaryKeyStrict(false)
                .executeCommandSupportsPing(false)
                .fieldMinMaxRequiresPartitionIndex(true)
                .build();
        testContext.getLog().info("[IT] MongoDB connection: uri={}, database={}",
                config.getString("uri"), config.getString("database"));
        return testContext;
    }

    private synchronized DataMap loadConnectionConfig() throws Exception {
        if (!DbForgeLeaseProvider.isDbForgeSelected()) {
            return readConnectionConfig("config/mongodb-connection.json");
        }
        if (dbForgeConnectionConfig == null) {
            dbForgeLeaseProvider = DbForgeLeaseProvider.fromEnvironment("tapdata-mongodb-connector-it");
            DbForgeLeaseProvider.Connection connection = dbForgeLeaseProvider.acquire("mongodb", "dedicated", "replicaset");
            dbForgeConnectionConfig = DataMap.create();
            dbForgeConnectionConfig.put("uri", connection.required("uri"));
            dbForgeConnectionConfig.put("database", connection.required("database"));
            System.out.printf("[IT] DBForge MongoDB lease acquired: leaseId=%s, database=%s%n",
                    dbForgeLeaseProvider.getLeaseId(), dbForgeConnectionConfig.getString("database"));
        }
        DataMap config = DataMap.create();
        config.putAll(dbForgeConnectionConfig);
        return config;
    }

    @AfterAll
    void releaseDbForgeLease() {
        if (dbForgeLeaseProvider == null) {
            return;
        }
        try {
            dbForgeLeaseProvider.release();
        } catch (Exception error) {
            throw new RuntimeException("Failed to release DBForge MongoDB lease", error);
        }
    }

    @Override
    protected List<Map<String, Object>> beforeWrite(List<Map<String, Object>> rows) {
        Set<Long> seen = new HashSet<>();
        long sequence = 1_000_001L;
        for (Map<String, Object> row : rows) {
            long value = ((Number) row.get("c_int")).longValue();
            if (!seen.add(value)) {
                row.put("c_int", sequence++);
            }
        }
        return rows;
    }

    @Override
    protected Map<String, Object> specialValueSamples() {
        Map<String, Object> samples = new LinkedHashMap<>();
        samples.put("obj_objectid", new ObjectId());
        samples.put("obj_binary", new Binary((byte) 0x80, new byte[]{1, 2, 3}));
        samples.put("obj_code", new Code("function() { return 1; }"));
        samples.put("obj_decimal128", Decimal128.parse("12345.6789"));
        samples.put("obj_symbol", new Symbol("sym"));
        samples.put("obj_bson_timestamp", new BsonTimestamp(1_700_000_000, 1));
        samples.put("obj_regex", new BsonRegularExpression("^tap.*", "i"));
        return samples;
    }

    @Override
    protected void dropResidualTables() {
        try {
            super.dropResidualTables();
        } finally {
            if (directClient != null) {
                directClient.close();
                directClient = null;
            }
        }
    }

    private Capture startCapture(TapTable table, Object offset) throws Throwable {
        Capture capture = new Capture();
        capture.consumer = StreamReadConsumer.create((events, callbackOffset) -> {
            if (events != null) {
                capture.events.addAll(events);
                for (TapEvent event : events) {
                    Map<String, Object> row = eventRow(event);
                    if (row != null) {
                        capture.rows.add(row);
                        String id = stringId(row);
                        if (id != null) {
                            capture.ids.add(id);
                        }
                    }
                }
            }
            capture.lastOffset.set(callbackOffset);
        });
        capture.thread = new Thread(() -> {
            try {
                functions().getStreamReadFunction().streamRead(nodeContext(), Collections.singletonList(table.getId()),
                        offset, 100, capture.consumer);
            } catch (Throwable throwable) {
                capture.error.set(throwable);
            }
        }, "tap-it-mongo-stream");
        capture.thread.setDaemon(true);
        capture.thread.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (capture.consumer.getState() != StreamReadConsumer.STATE_STREAM_READ_STARTED
                && capture.error.get() == null && System.nanoTime() < deadline) {
            Thread.sleep(50L);
        }
        assertNull(capture.error.get(), () -> "MongoDB stream failed to start: " + capture.error.get());
        assertTrue(capture.thread.isAlive(), "MongoDB stream thread should remain active after startup");
        return capture;
    }

    private void waitForIds(Capture capture, String... ids) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            boolean found = true;
            for (String id : ids) {
                found &= capture.ids.contains(id);
            }
            if (found) {
                return;
            }
            Thread.sleep(250L);
        }
        assertNull(capture.error.get(), () -> "MongoDB stream failed: " + capture.error.get());
        for (String id : ids) {
            assertTrue(capture.ids.contains(id), "missing committed MongoDB document " + id);
        }
    }

    private void waitForMutationEvents(Capture capture, String id) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
        while (capture.error.get() == null && System.nanoTime() < deadline) {
            boolean inserted = capture.events.stream().anyMatch(event -> event instanceof TapInsertRecordEvent && id.equals(stringId(eventRow(event))));
            boolean updated = capture.events.stream().anyMatch(event -> event instanceof TapUpdateRecordEvent && id.equals(stringId(eventRow(event))));
            boolean deleted = capture.events.stream().anyMatch(event -> event instanceof TapDeleteRecordEvent && id.equals(stringId(eventRow(event))));
            if (inserted && updated && deleted) {
                return;
            }
            Thread.sleep(250L);
        }
        assertNull(capture.error.get(), () -> "MongoDB stream failed: " + capture.error.get());
        assertTrue(capture.events.stream().anyMatch(event -> event instanceof TapInsertRecordEvent && id.equals(stringId(eventRow(event)))), "missing insert CDC event");
        assertTrue(capture.events.stream().anyMatch(event -> event instanceof TapUpdateRecordEvent && id.equals(stringId(eventRow(event)))), "missing update CDC event");
        assertTrue(capture.events.stream().anyMatch(event -> event instanceof TapDeleteRecordEvent && id.equals(stringId(eventRow(event)))), "missing delete CDC event");
    }

    private void waitForCount(Capture capture, int rows, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (capture.ids.stream().filter(id -> id.startsWith("long-tx-")).count() < rows
                && capture.error.get() == null && System.nanoTime() < deadline) {
            Thread.sleep(500L);
        }
        assertNull(capture.error.get(), () -> "MongoDB stream failed: " + capture.error.get());
    }

    private Map<String, Object> eventRow(TapEvent event) {
        if (event instanceof TapInsertRecordEvent) {
            return ((TapInsertRecordEvent) event).getAfter();
        }
        if (event instanceof TapUpdateRecordEvent) {
            return ((TapUpdateRecordEvent) event).getAfter();
        }
        if (event instanceof TapDeleteRecordEvent) {
            return ((TapDeleteRecordEvent) event).getBefore();
        }
        return null;
    }

    private Object currentOffset() throws Throwable {
        return functions().getTimestampToStreamOffsetFunction().timestampToStreamOffset(nodeContext(), null);
    }

    private long mongoTime(long runnerTime) {
        MongoDatabase db = directClient().getDatabase(context.getConfig().getString("database"));
        long before = System.currentTimeMillis();
        Date serverTime = db.runCommand(new Document("isMaster", 1)).getDate("localTime");
        long after = System.currentTimeMillis();
        assertNotNull(serverTime, "MongoDB must report localTime");
        // The sample was taken between before and after. Use the lower bound so
        // network latency cannot move the start past an immediately following write.
        System.out.printf("[IT] MongoDB clock: runnerMinusServerMs=[%d,%d]%n",
                before - serverTime.getTime(), after - serverTime.getTime());
        return serverTime.getTime() - (after - runnerTime);
    }

    private MongoClient client() {
        return MongoClients.create(context.getConfig().getString("uri"));
    }

    private MongoClient directClient() {
        if (directClient == null) {
            directClient = client();
        }
        return directClient;
    }

    private MongoCollection<Document> collection() {
        return collection(directClient());
    }

    private MongoCollection<Document> collection(MongoClient client) {
        return client.getDatabase(context.getConfig().getString("database")).getCollection(spec.getTableName());
    }

    private Document fullTypeDocument(String id, String largeText, byte[] largeBinary) {
        return new Document("_id", id)
                .append("string", "TapData")
                .append("int32", 42)
                .append("int64", 9_223_372_036_854_775_000L)
                .append("double", 12.5D)
                .append("decimal128", Decimal128.parse("1234567890.123456789"))
                .append("boolean", true)
                .append("date", new Date(1_704_067_200_123L))
                .append("object_id", new ObjectId())
                .append("regex", new BsonRegularExpression("^tap.*", "i"))
                .append("code", new Code("function() { return 1; }"))
                .append("symbol", new Symbol("tap-symbol"))
                .append("timestamp", new BsonTimestamp(1_700_000_000, 7))
                .append("nested", new Document("level", 1).append("child", new Document("name", "nested")))
                .append("array", Arrays.asList(1, "two", new Document("three", true)))
                .append("large_text", largeText)
                .append("large_binary", new Binary(largeBinary));
    }

    private Map<String, Object> rowById(List<Map<String, Object>> rows, String id) {
        return rows.stream().filter(row -> id.equals(stringId(row))).findFirst()
                .orElseThrow(() -> new AssertionError("missing MongoDB row " + id));
    }

    private String stringId(Map<String, Object> row) {
        if (row == null) {
            return null;
        }
        Object id = row.get("_id");
        return id == null ? null : String.valueOf(id);
    }

    private byte[] binaryValue(Object value) {
        if (value instanceof byte[]) {
            return (byte[]) value;
        }
        if (value instanceof Binary) {
            return ((Binary) value).getData();
        }
        throw new AssertionError("unexpected binary value: " + value);
    }

    private String repeat(String value, int count) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        StringBuilder builder = new StringBuilder(bytes.length * count);
        for (int index = 0; index < count; index++) {
            builder.append(value);
        }
        return builder.toString();
    }

    private static final class Capture {
        private final List<String> ids = Collections.synchronizedList(new ArrayList<>());
        private final List<Map<String, Object>> rows = Collections.synchronizedList(new ArrayList<>());
        private final List<TapEvent> events = Collections.synchronizedList(new ArrayList<>());
        private final AtomicReference<Object> lastOffset = new AtomicReference<>();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private StreamReadConsumer consumer;
        private Thread thread;

        private void stop() {
            if (consumer != null) {
                consumer.streamReadEnded();
            }
            if (thread != null) {
                thread.interrupt();
            }
        }
    }
}
