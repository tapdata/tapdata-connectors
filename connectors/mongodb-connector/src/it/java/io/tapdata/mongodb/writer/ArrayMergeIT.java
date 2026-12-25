package io.tapdata.mongodb.writer;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.mongodb.entity.MongodbConfig;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.merge.MergeInfo;
import io.tapdata.pdk.apis.entity.merge.MergeTableProperties;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.*;
import java.util.concurrent.*;

import static io.tapdata.entity.simplify.TapSimplify.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "MONGO_ARRAY_IT_URI", matches = ".+")
class ArrayMergeIT {
    private MongoClient client;
    private MongoCollection<Document> target;
    private MongodbWriter writer;
    private final MergeTableProperties property = new MergeTableProperties();
    private final String table = "lines_" + UUID.randomUUID();

    @BeforeEach
    void setup() {
        MongodbConfig config = new MongodbConfig();
        config.setUri(System.getenv("MONGO_ARRAY_IT_URI"));
        assertEquals("tap_array_it", config.getDatabase(), "Use a URI with database tap_array_it");
        client = MongoClients.create(config.getUri());
        target = client.getDatabase(config.getDatabase()).getCollection(table);
        target.insertOne(new Document("masterId", 1));
        writer = new MongodbWriter(null, config, client, null, new HashMap<>(), new HashMap<>());
        writer.dmlPolicy(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, null);
        property.setId("line");
        property.setTargetPath("lines");
        property.setIsArray(false);
        property.setMergeType(MergeTableProperties.MergeType.updateIntoArray);
        property.setArrayKeys(Collections.singletonList("invoiceSalesId"));
        Map<String, String> join = new HashMap<>();
        join.put("source", "masterId");
        join.put("target", "masterId");
        property.setJoinKeys(Collections.singletonList(join));
    }

    @AfterEach
    void cleanup() {
        try {
            if (target != null) target.drop();
        } finally {
            if (client != null) client.close();
        }
    }

    private Document line(String id, int quantity) {
        return new Document("masterId", 1).append("invoiceSalesId", id).append("quantity", quantity);
    }

    private void write(TapRecordEvent event) throws Throwable {
        MergeInfo info = new MergeInfo();
        info.setCurrentProperty(property);
        info.setLevel(2);
        event.addInfo(MergeInfo.EVENT_INFO_KEY, info);
        TapTable targetTable = new TapTable(table);
        targetTable.setNameFieldMap(new LinkedHashMap<>());
        writer.writeRecord(Collections.singletonList(event), targetTable, result -> {});
    }

    private void insert(Document row) throws Throwable {
        write(insertRecordEvent(row, "line"));
    }

    private List<Document> lines() {
        return target.find().first().getList("lines", Document.class);
    }

    @Test
    void replayOnlyChildren() throws Throwable {
        insert(line("A", 11).append("local", true).append("invntIndex", new Document("old", 1)));
        insert(line("B", 30));
        for (int i = 0; i < 2; i++) {
            insert(line("A", 20).append("invntIndex", new Document("mc", "NEW")).append("nullable", null));
        }
        assertEquals(Arrays.asList(line("A", 20).append("local", true).append("nullable", null)
                .append("invntIndex", new Document("old", 1).append("mc", "NEW")), line("B", 30)), lines());
    }

    @Test
    void replayExplicitEmptyObjectClearsOnlyThatField() throws Throwable {
        insert(line("A", 11).append("profile", new Document("name", "old")).append("local", true));
        insert(line("B", 30).append("profile", new Document("name", "keep")));
        for (int i = 0; i < 2; i++) {
            insert(line("A", 20).append("profile", new Document()));
        }
        assertEquals(Arrays.asList(line("A", 20).append("profile", new Document()).append("local", true),
                line("B", 30).append("profile", new Document("name", "keep"))), lines());
    }

    @Test
    void compositeKeysAndIgnore() throws Throwable {
        property.setArrayKeys(Arrays.asList("invoiceSalesId", "part"));
        insert(line("A", 1).append("part", 1));
        insert(line("A", 2).append("part", 2));
        insert(line("A", 3).append("part", 2));
        writer.dmlPolicy(ConnectionOptions.DML_INSERT_POLICY_IGNORE_ON_EXISTS, null);
        insert(line("A", 4).append("part", 2));
        assertEquals(Arrays.asList(line("A", 1).append("part", 1), line("A", 3).append("part", 2)), lines());
    }

    @Test
    void missingKeysAndParent() throws Throwable {
        insert(line(null, 1));
        insert(line(null, 2));
        insert(line("X", 3).append("masterId", 2));
        assertEquals(Collections.singletonList(line(null, 1)), lines());
        assertEquals(1, target.countDocuments());
    }

    @Test
    void concurrentReplay() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                tasks.add(pool.submit(() -> {
                    try {
                        insert(line("A", 20));
                    } catch (Throwable e) {
                        throw new AssertionError(e);
                    }
                }));
            }
            for (Future<?> task : tasks) task.get(30, TimeUnit.SECONDS);
            assertEquals(Collections.singletonList(line("A", 20)), lines());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void explicitRemovalAndIncrementalEvents() throws Throwable {
        insert(line("A", 1).append("stale", 4).append("local", 5));
        TapInsertRecordEvent replay = insertRecordEvent(line("A", 2), "line");
        replay.setRemovedFields(Collections.singletonList("stale"));
        write(replay);
        assertEquals(line("A", 2).append("local", 5), lines().get(0));
        TapUpdateRecordEvent update = new TapUpdateRecordEvent();
        update.setBefore(line("A", 2));
        update.setAfter(line("A", 3));
        write(update);
        assertEquals(line("A", 3).append("local", 5), lines().get(0));
        TapDeleteRecordEvent delete = new TapDeleteRecordEvent();
        delete.setBefore(line("A", 3));
        write(delete);
        assertTrue(lines().isEmpty());
    }

    @Test
    void platformIdKeyAndPartialRetry() throws Throwable {
        property.setArrayKeys(Collections.singletonList("_id"));
        Document original = line("A", 11).append("_id", 101);
        target.updateOne(new Document("masterId", 1),
                new Document("$set", new Document("lines", Collections.singletonList(original))));
        Document after = line("A", 20).append("_id", 101).append("invntIndex", new Document("mc", "NEW"));
        insert(after);
        insert(line("B", 30).append("_id", 102));
        assertEquals(Arrays.asList(after, line("B", 30).append("_id", 102)), lines());
    }

    @Test
    void nestedArrayStillUsesParentFilter() throws Throwable {
        insert(line("A", 1));
        insert(line("B", 2));
        property.setTargetPath("lines.parts");
        property.setArrayPath("lines");
        property.setIsArray(true);
        property.setArrayKeys(Collections.singletonList("partId"));
        property.getJoinKeys().get(0).put("source", "parent");
        property.getJoinKeys().get(0).put("target", "lines.invoiceSalesId");
        Document part = new Document("parent", "A").append("partId", 1);
        insert(part);
        insert(part);
        assertEquals(Arrays.asList(line("A", 1).append("parts", Collections.singletonList(part)), line("B", 2)), lines());
    }
}
