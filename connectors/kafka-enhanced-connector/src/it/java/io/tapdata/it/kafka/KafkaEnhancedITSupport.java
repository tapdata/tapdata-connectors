package io.tapdata.it.kafka;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapAlterTableTTLEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.numberrule.KafkaItSupport;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.it.support.TestTableMap;
import io.tapdata.kafka.KafkaEnhancedConnector;
import io.tapdata.kafka.data.KafkaOffset;
import io.tapdata.kafka.data.KafkaTopicOffset;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Kafka Enhanced 通用集成测试夹具。
 *
 * <p>与 {@code AttunityNumberRuleIT} 的 {@code KafkaItSupport} 共用 broker 解析与 DBForge 租约约定，
 * 但把连接/节点配置、生命周期和全部已注册能力（discoverSchema、batchRead、streamRead、
 * writeRecord、createTable/dropTable、TTL、DDL、事务等）暴露为可组合的测试 API。</p>
 *
 * <p>每个夹具持有真实 broker 上的 topic + 真实连接器实例；默认在 {@link #close()} 时删除 topic。
 * 所有读写都经过连接器函数，原始字节消费仅用于断言 wire format，不做替代实现。</p>
 */
public final class KafkaEnhancedITSupport implements AutoCloseable {

    private static final String TOPIC_PREFIX = "tap_kafka_it_";
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private final Options options;
    private final String topic;
    private final TapTable table;
    private final List<TapTable> tables;
    private final TapConnectorContext context;
    private final KafkaEnhancedConnector connector;
    private final ConnectorFunctions functions;
    private final AdminClient admin;
    private final TestStateMap stateMap;
    private final TestTableMap tableMap;
    private final List<StreamCapture> streams = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean connectorStopped;

    private KafkaEnhancedITSupport(Options options, String topic, List<TapTable> tables,
                                   TapConnectorContext context, KafkaEnhancedConnector connector,
                                   ConnectorFunctions functions, AdminClient admin, TestStateMap stateMap,
                                   TestTableMap tableMap) {
        this.options = options;
        this.topic = topic;
        this.tables = Collections.unmodifiableList(tables);
        this.table = tables.stream().filter(t -> topic.equals(t.getId())).findFirst().orElse(tables.get(0));
        this.context = context;
        this.connector = connector;
        this.functions = functions;
        this.admin = admin;
        this.stateMap = stateMap;
        this.tableMap = tableMap;
    }

    // ---------------- 工厂 ----------------

    public static Options newOptions() {
        return new Options();
    }

    public static KafkaEnhancedITSupport start(TapTable table) throws Throwable {
        return start(newOptions().table(table));
    }

    public static KafkaEnhancedITSupport start(Options options) throws Throwable {
        return start(options, new KafkaEnhancedConnector());
    }

    static KafkaEnhancedITSupport start(Options options, KafkaEnhancedConnector connector) throws Throwable {
        String brokers = KafkaItSupport.brokers();
        String topic = resolveTopic(options);
        TapTable table = options.table;
        if (table == null) {
            table = new TapTable(topic);
        }
        if (null == table.getId() || table.getId().isBlank()) {
            table.setId(topic);
        }
        List<TapTable> tables = new ArrayList<>();
        if (options.tables != null && !options.tables.isEmpty()) {
            tables.addAll(options.tables);
        }
        if (tables.stream().noneMatch(t -> topic.equals(t.getId()))) {
            tables.add(table);
        }

        AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", brokers));
        try {
            for (TapTable each : tables) {
                ensureTopic(admin, each.getId(), options.partitions, options.replicas, options.createTopic);
            }
            if (null != options.extraTopics) {
                for (String extra : options.extraTopics) {
                    ensureTopic(admin, extra, options.partitions, options.replicas, true);
                }
            }

            TapNodeSpecification specification = new TapNodeSpecification();
            specification.setId("kafka_enhanced");

            DataMap connectionConfig = DataMap.create()
                    .kv("clusterURI", brokers)
                    .kv("schemaMode", options.schemaMode)
                    .kv("keySerialization", options.keySerialization)
                    .kv("valueSerialization", options.valueSerialization)
                    .kv("acksType", options.acksType)
                    .kv("compressionType", options.compressionType);
            if (options.schemaRegister) {
                connectionConfig.kv("schemaRegister", true)
                        .kv("schemaRegisterUrl", options.schemaRegisterUrl)
                        .kv("schemaRegistryType", options.schemaRegistryType)
                        .kv("registrySchemaType", options.registrySchemaType);
            }
            connectionConfig.putAll(options.connectionConfig);

            DataMap nodeConfig = DataMap.create()
                    .kv("schemaMode", options.schemaMode)
                    .kv("numberOutputRule", options.numberOutputRule)
                    .kv("partitionSize", options.partitions)
                    .kv("replicasSize", (int) options.replicas)
                    .kv("batchMaxDelay", options.batchMaxDelay)
                    .kv("maxConcurrentSize", options.maxConcurrentSize);
            nodeConfig.putAll(options.nodeConfig);

            TapConnectorContext context = new TapConnectorContext(specification, connectionConfig, nodeConfig, options.log);
            TestStateMap stateMap = new TestStateMap();
            stateMap.put("firstConnectorId", options.taskId);
            context.setStateMap(stateMap);
            TestTableMap tableMap = new TestTableMap();
            for (TapTable each : tables) {
                tableMap.put(each.getId(), each);
            }
            context.setTableMap(tableMap);

            ConnectorFunctions functions = new ConnectorFunctions();
            connector.registerCapabilities(functions, TapCodecsRegistry.create());
            connector.init(context);

            return new KafkaEnhancedITSupport(options, topic, tables, context, connector, functions, admin, stateMap, tableMap);
        } catch (Throwable throwable) {
            try {
                admin.close();
            } catch (Exception ignore) {
                // ignore
            }
            throw throwable;
        }
    }

    private static String resolveTopic(Options options) {
        if (null != options.topic && !options.topic.isBlank()) {
            return options.topic;
        }
        if (null != options.table && null != options.table.getId() && !options.table.getId().isBlank()) {
            return options.table.getId();
        }
        return newTopicName();
    }

    // ---------------- 元信息 ----------------

    public Options options() {
        return options;
    }

    public String topic() {
        return topic;
    }

    public TapTable table() {
        return table;
    }

    public List<TapTable> tables() {
        return tables;
    }

    public TapConnectorContext context() {
        return context;
    }

    public KafkaEnhancedConnector connector() {
        return connector;
    }

    public ConnectorFunctions functions() {
        return functions;
    }

    public AdminClient admin() {
        return admin;
    }

    public TestStateMap stateMap() {
        return stateMap;
    }

    public TestTableMap tableMap() {
        return tableMap;
    }

    // ---------------- 目标端写入 ----------------

    public WriteListResult<TapRecordEvent> write(List<TapRecordEvent> events) throws Throwable {
        AtomicReference<WriteListResult<TapRecordEvent>> result = new AtomicReference<>();
        functions.getWriteRecordFunction().writeRecord(context, events, table, result::set);
        if (null == result.get()) {
            throw new IllegalStateException("writeRecord did not return a WriteListResult");
        }
        return result.get();
    }

    public WriteListResult<TapRecordEvent> write(TapRecordEvent... events) throws Throwable {
        return write(List.of(events));
    }

    public WriteListResult<TapRecordEvent> write(TapTable writeTable, List<TapRecordEvent> events) throws Throwable {
        AtomicReference<WriteListResult<TapRecordEvent>> result = new AtomicReference<>();
        functions.getWriteRecordFunction().writeRecord(context, events, writeTable, result::set);
        if (null == result.get()) {
            throw new IllegalStateException("writeRecord did not return a WriteListResult");
        }
        return result.get();
    }

    public TapInsertRecordEvent insert(Map<String, Object> row) {
        return TapInsertRecordEvent.create().table(table.getId()).after(row);
    }

    public TapInsertRecordEvent insert(long id, Object... keyValues) {
        Map<String, Object> row = row(keyValues);
        row.put("id", id);
        return insert(row);
    }

    // ---------------- 源端回读 ----------------

    public long batchCount() throws Throwable {
        return batchCount(table);
    }

    public long batchCount(TapTable countTable) throws Throwable {
        return functions.getBatchCountFunction().count(context, countTable);
    }

    public List<TapEvent> readAll(int expected, Duration timeout) throws Throwable {
        return readAll(null, expected, timeout);
    }

    /**
     * 走连接器 batchRead 回读；offset 为 null 表示 topic 起点。
     */
    public List<TapEvent> readAll(Object offset, int expected, Duration timeout) throws Throwable {
        List<TapEvent> events = Collections.synchronizedList(new ArrayList<>());
        functions.getBatchReadFunction().batchRead(context, table, offset, 100, (batch, ignored) -> events.addAll(batch));
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (nonHeartbeat(events).size() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(50L);
        }
        return new ArrayList<>(events);
    }

    public List<TapEvent> readAll(int expected) throws Throwable {
        return readAll(expected, DEFAULT_TIMEOUT);
    }

    public List<TapEvent> readAll(TapTable readTable, Object offset, int expected, Duration timeout) throws Throwable {
        List<TapEvent> events = Collections.synchronizedList(new ArrayList<>());
        functions.getBatchReadFunction().batchRead(context, readTable, offset, 100, (batch, ignored) -> events.addAll(batch));
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (nonHeartbeat(events).size() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(50L);
        }
        return new ArrayList<>(events);
    }

    /**
     * 回读原始字节（全部 partition，从最早开始），用于 wire-format 断言。
     */
    public List<ConsumerRecord<byte[], byte[]>> readRaw(int expected, Duration timeout) {
        return consumeRaw(topic, expected, timeout, false);
    }

    public List<ConsumerRecord<byte[], byte[]>> readRaw(int expected) {
        return readRaw(expected, DEFAULT_TIMEOUT);
    }

    /**
     * read_committed 视角，用于事务回滚断言。
     */
    public List<ConsumerRecord<byte[], byte[]>> readRawCommitted(int expected, Duration timeout) {
        return consumeRaw(topic, expected, timeout, true);
    }

    public List<ConsumerRecord<byte[], byte[]>> consumeRaw(String topic, int expected, Duration timeout, boolean readCommitted) {
        Properties props = rawConsumerProperties();
        if (readCommitted) {
            props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        }
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = partitionsOf(consumer, topic);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(200))) {
                    records.add(record);
                }
            }
        }
        return records;
    }

    public List<ConsumerRecord<byte[], byte[]>> readRaw(String topic, int expected, Duration timeout) {
        return consumeRaw(topic, expected, timeout, false);
    }

    // ---------------- offset ----------------

    public KafkaOffset beginningOffset() {
        return offset(false, null);
    }

    public KafkaOffset endOffset() {
        return offset(true, null);
    }

    public KafkaOffset offsetAt(long timestamp) {
        return offset(null, timestamp);
    }

    private KafkaOffset offset(Boolean toEnd, Long timestamp) {
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(rawConsumerProperties())) {
            List<TopicPartition> partitions = partitionsOf(consumer, topic);
            KafkaOffset offset = new KafkaOffset();
            if (null != timestamp) {
                Map<TopicPartition, Long> request = new HashMap<>();
                partitions.forEach(partition -> request.put(partition, timestamp));
                consumer.assign(partitions);
                // offsetsForTimes 返回 null 表示该时间之后没有数据，与 KafkaOffsetUtils 一致保留 end offset
                Map<TopicPartition, OffsetAndTimestamp> found = consumer.offsetsForTimes(request);
                for (TopicPartition partition : partitions) {
                    OffsetAndTimestamp value = found.get(partition);
                    long position;
                    if (null == value) {
                        consumer.seekToEnd(Collections.singletonList(partition));
                        position = consumer.position(partition);
                    } else {
                        position = value.offset();
                    }
                    offset.setOffset(partition.topic(), partition.partition(), position);
                }
            } else {
                consumer.assign(partitions);
                if (Boolean.TRUE.equals(toEnd)) {
                    consumer.seekToEnd(partitions);
                } else {
                    consumer.seekToBeginning(partitions);
                }
                for (TopicPartition partition : partitions) {
                    offset.setOffset(partition.topic(), partition.partition(), consumer.position(partition));
                }
            }
            return offset;
        }
    }

    public KafkaTopicOffset topicOffset(long offset) {
        KafkaTopicOffset topicOffset = new KafkaTopicOffset();
        topicOffset.setOffset(0, offset);
        return topicOffset;
    }

    // ---------------- 增量读取 ----------------

    public StreamCapture startStream(Object offset) {
        return startStream(Collections.singletonList(topic), offset);
    }

    public StreamCapture startStream(List<String> topics, Object offset) {
        StreamCapture capture = new StreamCapture(this);
        capture.consumer = StreamReadConsumer.create((events, callbackOffset) -> {
            capture.events.addAll(events);
            if (null != callbackOffset) {
                capture.lastOffset.set(callbackOffset);
            }
        });
        capture.thread = new Thread(() -> {
            try {
                functions.getStreamReadFunction().streamRead(context, topics, offset, 100, capture.consumer);
            } catch (Throwable throwable) {
                if (!connectorStopped) {
                    capture.error.set(throwable);
                }
            }
        }, "tap-it-kafka-stream");
        capture.thread.setDaemon(true);
        capture.thread.start();
        streams.add(capture);
        return capture;
    }

    public Object timestampToStreamOffset(long timestamp) throws Throwable {
        return functions.getTimestampToStreamOffsetFunction().timestampToStreamOffset(context, timestamp);
    }

    // ---------------- 连接/发现 ----------------

    public List<String> tableNames(int batchSize) throws Throwable {
        List<String> names = Collections.synchronizedList(new ArrayList<>());
        functions.getGetTableNamesFunction().tableNames(context, batchSize, names::addAll);
        return new ArrayList<>(names);
    }

    public int tableCount() throws Throwable {
        return connector.tableCount(context);
    }

    public List<TapTable> discoverSchema(List<String> topics) throws Throwable {
        List<TapTable> discovered = Collections.synchronizedList(new ArrayList<>());
        connector.discoverSchema(context, topics, 100, batch -> discovered.addAll(batch));
        return new ArrayList<>(discovered);
    }

    public List<TapTable> discoverSchema() throws Throwable {
        return discoverSchema(Collections.singletonList(topic));
    }

    public ConnectionTestResult testConnection() throws Throwable {
        DataMap connectionConfig = DataMap.create();
        connectionConfig.putAll(context.getConnectionConfig());
        TapConnectionContext connectionContext = new TapConnectionContext(specification(),
                connectionConfig, DataMap.create(), options.log);
        return testConnection(connectionContext);
    }

    public static ConnectionTestResult testConnection(Map<String, Object> connectionConfig) throws Throwable {
        TapConnectionContext context = new TapConnectionContext(specification(),
                DataMap.create(connectionConfig), DataMap.create(), new TapLog());
        return testConnection(context);
    }

    private static ConnectionTestResult testConnection(TapConnectionContext connectionContext) throws Throwable {
        KafkaEnhancedConnector connector = new KafkaEnhancedConnector();
        List<TestItem> items = new ArrayList<>();
        ConnectionOptions options = connector.connectionTest(connectionContext, items::add);
        return new ConnectionTestResult(items, options);
    }

    private static TapNodeSpecification specification() {
        TapNodeSpecification specification = new TapNodeSpecification();
        specification.setId("kafka_enhanced");
        return specification;
    }

    // ---------------- DDL ----------------

    public CreateTableOptions createTable(TapTable createTable) throws Throwable {
        TapCreateTableEvent event = new TapCreateTableEvent();
        event.setTable(createTable);
        event.setTime(System.currentTimeMillis());
        return functions.getCreateTableV2Function().createTable(context, event);
    }

    public void dropTable(String topic) throws Throwable {
        TapDropTableEvent event = new TapDropTableEvent();
        event.setTableId(topic);
        event.setTime(System.currentTimeMillis());
        functions.getDropTableFunction().dropTable(context, event);
    }

    public void alterTableTtl(String topic, Duration duration) throws Throwable {
        TapAlterTableTTLEvent event = new TapAlterTableTTLEvent();
        event.setTableId(topic);
        event.setTime(System.currentTimeMillis());
        event.setDuration(duration);
        functions.getAlterTableTTLFunction().alterTableTTL(context, event);
    }

    public void newField(String topic, TapField... fields) throws Throwable {
        TapNewFieldEvent event = new TapNewFieldEvent();
        event.setTableId(topic);
        event.setTime(System.currentTimeMillis());
        event.setNewFields(List.of(fields));
        functions.getNewFieldFunction().newField(context, event);
    }

    public void dropField(String topic, String fieldName) throws Throwable {
        TapDropFieldEvent event = new TapDropFieldEvent();
        event.setTableId(topic);
        event.setTime(System.currentTimeMillis());
        event.setFieldName(fieldName);
        functions.getDropFieldFunction().dropField(context, event);
    }

    public void alterFieldName(String topic, String before, String after) throws Throwable {
        TapAlterFieldNameEvent event = new TapAlterFieldNameEvent();
        event.setTableId(topic);
        event.setTime(System.currentTimeMillis());
        event.setNameChange(ValueChange.create(before, after));
        functions.getAlterFieldNameFunction().alterFieldName(context, event);
    }

    public void alterFieldAttributes(String topic, String fieldName, Boolean nullable) throws Throwable {
        TapAlterFieldAttributesEvent event = new TapAlterFieldAttributesEvent();
        event.setTableId(topic);
        event.setTime(System.currentTimeMillis());
        event.setFieldName(fieldName);
        event.nullable(ValueChange.create(nullable));
        functions.getAlterFieldAttributesFunction().alterFieldAttributes(context, event);
    }

    // ---------------- 查询 ----------------

    public FilterQueryResult query(TapAdvanceFilter filter) throws Throwable {
        AtomicReference<FilterResults> results = new AtomicReference<>(new FilterResults());
        Throwable error = null;
        try {
            functions.getQueryByAdvanceFilterFunction().query(context, filter, table, results::set);
        } catch (Throwable throwable) {
            error = throwable;
        }
        return new FilterQueryResult(results.get(), error);
    }

    // ---------------- 事务 ----------------

    public void beginTransaction() throws Throwable {
        functions.getTransactionBeginFunction().begin(context);
    }

    public void commitTransaction() throws Throwable {
        functions.getTransactionCommitFunction().commit(context);
    }

    public void rollbackTransaction() throws Throwable {
        functions.getTransactionRollbackFunction().rollback(context);
    }

    // ---------------- 原始 producer（用于 ORIGINAL/外部消息场景） ----------------

    public void produce(String topic, byte[] key, byte[] value, Integer partition, Long timestamp,
                        Map<String, byte[]> headers) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", KafkaItSupport.brokers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            RecordHeaders recordHeaders = new RecordHeaders();
            if (null != headers) {
                headers.forEach((name, content) -> recordHeaders.add(name, content));
            }
            ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, partition, timestamp,
                    key, value, recordHeaders);
            producer.send(record).get(30, TimeUnit.SECONDS);
        }
    }

    public void produceJson(String topic, String key, String json) throws Exception {
        produce(topic, null == key ? null : key.getBytes(StandardCharsets.UTF_8),
                json.getBytes(StandardCharsets.UTF_8), null, null, null);
    }

    // ---------------- admin ----------------

    public Set<String> listTopics() throws Exception {
        return admin.listTopics().names().get(30, TimeUnit.SECONDS);
    }

    Set<String> internalTopicNames() throws Exception {
        return admin.listTopics(new ListTopicsOptions().listInternal(true)).listings()
                .get(30, TimeUnit.SECONDS).stream()
                .filter(TopicListing::isInternal)
                .map(TopicListing::name)
                .collect(Collectors.toSet());
    }

    public boolean topicExists(String topic) throws Exception {
        return listTopics().contains(topic);
    }

    public int partitionCount(String topic) throws Exception {
        return describeTopic(topic).partitions().size();
    }

    public int replicaCount(String topic) throws Exception {
        TopicDescription description = describeTopic(topic);
        return description.partitions().get(0).replicas().size();
    }

    public List<TopicPartitionInfo> partitions(String topic) throws Exception {
        return describeTopic(topic).partitions();
    }

    public TopicDescription describeTopic(String topic) throws Exception {
        return admin.describeTopics(Collections.singletonList(topic)).values().get(topic)
                .get(30, TimeUnit.SECONDS);
    }

    public String topicConfig(String topic, String name) throws Exception {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        Map<ConfigResource, org.apache.kafka.clients.admin.Config> configs =
                admin.describeConfigs(Collections.singletonList(resource)).all().get(30, TimeUnit.SECONDS);
        ConfigEntry entry = configs.get(resource).get(name);
        return null == entry ? null : entry.value();
    }

    public void ensureTopic(String topic, int partitions, short replicas) throws Exception {
        ensureTopic(admin, topic, partitions, replicas, true);
    }

    public void deleteTopic(String topic) throws Exception {
        try {
            admin.deleteTopics(Collections.singletonList(topic)).all().get(30, TimeUnit.SECONDS);
        } catch (org.apache.kafka.common.errors.UnknownTopicOrPartitionException ignore) {
            return;
        } catch (java.util.concurrent.ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) {
                return;
            }
            throw e;
        }
        long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline && topicExists(topic)) {
            Thread.sleep(100L);
        }
    }

    private static void ensureTopic(AdminClient admin, String topic, int partitions, short replicas,
                                    boolean create) throws Exception {
        if (!create) {
            return;
        }
        try {
            admin.createTopics(Collections.singletonList(new NewTopic(topic, partitions, replicas)
                    .configs(replicas == 1 ? Map.of("min.insync.replicas", "1") : Map.of())))
                    .all().get(30, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException e) {
            if (!(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                throw e;
            }
        }
    }

    // ---------------- 生命周期 ----------------

    /**
     * 停止连接器（streamRead 线程会因此退出）；可重复调用。
     */
    public synchronized void stopConnector() {
        if (connectorStopped) {
            return;
        }
        connectorStopped = true;
        try {
            connector.stop(context);
        } catch (Throwable throwable) {
            throw new IllegalStateException("Failed to stop kafka_enhanced connector", throwable);
        }
        List<StreamCapture> current;
        synchronized (streams) {
            current = new ArrayList<>(streams);
        }
        for (StreamCapture capture : current) {
            capture.awaitStopped(Duration.ofSeconds(30));
        }
    }

    @Override
    public void close() {
        stopConnector();
        if (!options.keepTopicOnClose) {
            Set<String> cleanup = new LinkedHashSet<>();
            tables.forEach(each -> cleanup.add(each.getId()));
            if (null != options.extraTopics) {
                cleanup.addAll(options.extraTopics);
            }
            for (String each : cleanup) {
                try {
                    deleteTopic(each);
                } catch (Exception ignore) {
                    // topic 清理失败不影响用例结论
                }
            }
        }
        try {
            admin.close();
        } catch (Exception ignore) {
            // ignore
        }
    }

    // ---------------- 工具 ----------------

    public static String newTopicName() {
        return TOPIC_PREFIX + UUID.randomUUID().toString().replace("-", "");
    }

    public static Map<String, Object> row(Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("row requires key/value pairs");
        }
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put(String.valueOf(keyValues[i]), keyValues[i + 1]);
        }
        return row;
    }

    public static String text(ConsumerRecord<byte[], byte[]> record) {
        return new String(record.value(), StandardCharsets.UTF_8);
    }

    public static String keyText(ConsumerRecord<byte[], byte[]> record) {
        return null == record.key() ? null : new String(record.key(), StandardCharsets.UTF_8);
    }

    public static String header(ConsumerRecord<byte[], byte[]> record, String name) {
        Header header = record.headers().lastHeader(name);
        return null == header || null == header.value() ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    public static List<TapEvent> nonHeartbeat(Collection<TapEvent> events) {
        synchronized (events) {
            return events.stream().filter(event -> !(event instanceof HeartbeatEvent)).collect(Collectors.toList());
        }
    }

    public static <T extends TapEvent> List<T> eventsOfType(Collection<TapEvent> events, Class<T> type) {
        synchronized (events) {
            return events.stream().filter(type::isInstance).map(type::cast).collect(Collectors.toList());
        }
    }

    private Properties rawConsumerProperties() {
        Properties props = new Properties();
        props.put("bootstrap.servers", KafkaItSupport.brokers());
        props.put("group.id", "it-" + UUID.randomUUID().toString().replace("-", ""));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return props;
    }

    private List<TopicPartition> partitionsOf(KafkaConsumer<byte[], byte[]> consumer, String topic) {
        long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline) {
            List<org.apache.kafka.common.PartitionInfo> info = consumer.partitionsFor(topic);
            if (null != info && !info.isEmpty()) {
                List<TopicPartition> partitions = info.stream()
                        .map(partition -> new TopicPartition(topic, partition.partition()))
                        .sorted((left, right) -> Integer.compare(left.partition(), right.partition()))
                        .collect(Collectors.toList());
                return partitions;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new IllegalStateException("Topic " + topic + " has no partition metadata");
    }

    // ---------------- 数据结构 ----------------

    public static final class Options {
        public String topic;
        public TapTable table;
        public List<TapTable> tables;
        public String schemaMode = "STANDARD_JSON";
        public String numberOutputRule = "DEFAULT";
        public String keySerialization = "String";
        public String valueSerialization = "String";
        public String acksType = "all";
        public String compressionType = "none";
        public boolean schemaRegister;
        public String schemaRegisterUrl = "";
        public String schemaRegistryType = "CONFLUENT";
        public String registrySchemaType = "JSON";
        public int partitions = 1;
        public short replicas = 1;
        public boolean createTopic = true;
        public boolean keepTopicOnClose;
        public int batchMaxDelay = 500;
        public int maxConcurrentSize = 1;
        public String taskId = "it-task";
        public Log log = new TapLog();
        public List<String> extraTopics;
        public final Map<String, Object> connectionConfig = new LinkedHashMap<>();
        public final Map<String, Object> nodeConfig = new LinkedHashMap<>();

        public Options topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Options table(TapTable table) {
            this.table = table;
            return this;
        }

        public Options tables(List<TapTable> tables) {
            this.tables = tables;
            return this;
        }

        public Options schemaMode(String schemaMode) {
            this.schemaMode = schemaMode;
            return this;
        }

        public Options numberOutputRule(String numberOutputRule) {
            this.numberOutputRule = numberOutputRule;
            return this;
        }

        public Options keySerialization(String keySerialization) {
            this.keySerialization = keySerialization;
            return this;
        }

        public Options valueSerialization(String valueSerialization) {
            this.valueSerialization = valueSerialization;
            return this;
        }

        public Options acksType(String acksType) {
            this.acksType = acksType;
            return this;
        }

        public Options compressionType(String compressionType) {
            this.compressionType = compressionType;
            return this;
        }

        public Options partitions(int partitions) {
            this.partitions = partitions;
            return this;
        }

        public Options replicas(short replicas) {
            this.replicas = replicas;
            return this;
        }

        public Options createTopic(boolean createTopic) {
            this.createTopic = createTopic;
            return this;
        }

        public Options keepTopicOnClose(boolean keepTopicOnClose) {
            this.keepTopicOnClose = keepTopicOnClose;
            return this;
        }

        public Options batchMaxDelay(int batchMaxDelay) {
            this.batchMaxDelay = batchMaxDelay;
            return this;
        }

        public Options maxConcurrentSize(int maxConcurrentSize) {
            this.maxConcurrentSize = maxConcurrentSize;
            return this;
        }

        public Options taskId(String taskId) {
            this.taskId = taskId;
            return this;
        }

        public Options log(Log log) {
            this.log = log;
            return this;
        }

        public Options extraTopics(List<String> extraTopics) {
            this.extraTopics = extraTopics;
            return this;
        }

        public Options connectionConfig(String key, Object value) {
            connectionConfig.put(key, value);
            return this;
        }

        public Options nodeConfig(String key, Object value) {
            nodeConfig.put(key, value);
            return this;
        }
    }

    public static final class ConnectionTestResult {
        public final List<TestItem> items;
        public final ConnectionOptions options;

        private ConnectionTestResult(List<TestItem> items, ConnectionOptions options) {
            this.items = items;
            this.options = options;
        }

        public boolean allPassed() {
            return items.stream().allMatch(TestItem::isSuccess);
        }

        public Set<String> ddlCapabilities() {
            return options.getCapabilities().stream()
                    .filter(capability -> null != capability.getType()
                            && capability.getType() == io.tapdata.pdk.apis.entity.Capability.TYPE_DDL)
                    .map(io.tapdata.pdk.apis.entity.Capability::getId)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
        }
    }

    public static final class FilterQueryResult {
        public final FilterResults results;
        public final Throwable error;

        private FilterQueryResult(FilterResults results, Throwable error) {
            this.results = results;
            this.error = error;
        }
    }

    /**
     * streamRead 会话：事件、回调 offset、错误与心跳分别可断言。
     */
    public static final class StreamCapture {
        private final KafkaEnhancedITSupport support;
        private final List<TapEvent> events = Collections.synchronizedList(new ArrayList<>());
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final AtomicReference<Object> lastOffset = new AtomicReference<>();
        private StreamReadConsumer consumer;
        private Thread thread;

        private StreamCapture(KafkaEnhancedITSupport support) {
            this.support = support;
        }

        public List<TapEvent> events() {
            return new ArrayList<>(events);
        }

        public List<TapEvent> nonHeartbeatEvents() {
            return nonHeartbeat(events);
        }

        public List<HeartbeatEvent> heartbeats() {
            return eventsOfType(events, HeartbeatEvent.class);
        }

        public Throwable error() {
            return error.get();
        }

        public KafkaOffset lastOffset() {
            Object offset = lastOffset.get();
            return offset instanceof KafkaOffset ? ((KafkaOffset) offset).clone() : null;
        }

        public StreamCapture awaitHeartbeat(int expected, Duration timeout) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (heartbeats().size() < expected && System.currentTimeMillis() < deadline
                    && null == error.get()) {
                Thread.sleep(20L);
            }
            return this;
        }

        public StreamCapture awaitAtLeast(int expected, Duration timeout) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (nonHeartbeat(events).size() < expected && System.currentTimeMillis() < deadline
                    && null == error.get()) {
                Thread.sleep(50L);
            }
            return this;
        }

        public StreamCapture awaitContains(long id, Duration timeout) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline && null == error.get()) {
                if (nonHeartbeat(events).stream().anyMatch(event -> hasId(event, id))) {
                    return this;
                }
                Thread.sleep(50L);
            }
            return this;
        }

        public StreamCapture awaitDdlAtLeast(int expected, Duration timeout) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (eventsOfType(events, io.tapdata.entity.event.ddl.TapDDLEvent.class).size() < expected
                    && System.currentTimeMillis() < deadline && null == error.get()) {
                Thread.sleep(50L);
            }
            return this;
        }

        public StreamCapture stop() {
            support.stopConnector();
            awaitStopped(Duration.ofSeconds(30));
            return this;
        }

        private void awaitStopped(Duration timeout) {
            if (null == thread) {
                return;
            }
            try {
                thread.join(timeout.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (thread.isAlive()) {
                thread.interrupt();
            }
        }

        private static boolean hasId(TapEvent event, long id) {
            Map<String, Object> data = null;
            if (event instanceof io.tapdata.entity.event.dml.TapInsertRecordEvent) {
                data = ((io.tapdata.entity.event.dml.TapInsertRecordEvent) event).getAfter();
            } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent) {
                data = ((io.tapdata.entity.event.dml.TapUpdateRecordEvent) event).getAfter();
            } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent) {
                data = ((io.tapdata.entity.event.dml.TapDeleteRecordEvent) event).getBefore();
            }
            if (null == data) {
                return false;
            }
            Object value = data.get("id");
            return value instanceof Number && ((Number) value).longValue() == id;
        }
    }
}
