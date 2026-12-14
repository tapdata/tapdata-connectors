package io.tapdata.it.numberrule;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.dbforge.DbForgeLeaseProvider;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.it.support.TestTableMap;
import io.tapdata.kafka.KafkaEnhancedCoreConnector;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Kafka Enhanced 集成测试夹具（与仓库 MySQL/Kafka DDL IT 的基础设施约定一致）。
 *
 * <p>连接信息解析顺序：</p>
 * <ol>
 *     <li>{@code -Dconnector.it.kafka.brokers=host:port}</li>
 *     <li>环境变量 {@code CONNECTOR_IT_KAFKA_BROKERS}</li>
 *     <li>DBForge 租约（{@code -Dconnector.it.dbforge...}，与 Kafka DDL IT 相同）</li>
 *     <li>{@code src/it/resources/config/kafka-connection.json} 的 {@code clusterURI}</li>
 * </ol>
 *
 * <p>每个会话提供三类能力：目标端写入（writeRecord）、源端回读（batchRead，用于端到端校验）、
 * 原始字节消费（用于校验数值文本，避免反序列化归一化）。</p>
 */
public final class KafkaItSupport implements AutoCloseable {

    public static final String BROKER_PROPERTY = "connector.it.kafka.brokers";
    public static final String BROKER_ENV = "CONNECTOR_IT_KAFKA_BROKERS";
    private static final String CONFIG_RESOURCE = "config/kafka-connection.json";
    private static final String TOPIC_PREFIX = "tap_number_rule_it_";
    private static final int PARTITIONS = 1;

    private static volatile DbForgeLeaseProvider lease;
    private static volatile DbForgeLeaseProvider.Connection leaseConnection;

    private final String topic;
    private final TapTable table;
    private final TapConnectorContext context;
    private final KafkaEnhancedCoreConnector connector;
    private final ConnectorFunctions functions;
    private final AdminClient admin;
    private final boolean keepTopicOnClose;

    private KafkaItSupport(String topic, TapTable table, TapConnectorContext context,
                           KafkaEnhancedCoreConnector connector, ConnectorFunctions functions,
                           AdminClient admin, boolean keepTopicOnClose) {
        this.topic = topic;
        this.table = table;
        this.context = context;
        this.connector = connector;
        this.functions = functions;
        this.admin = admin;
        this.keepTopicOnClose = keepTopicOnClose;
    }

    public static KafkaItSupport start(String numberOutputRule, TapTable table) throws Throwable {
        return start(numberOutputRule, table, false, new TapLog());
    }

    public static KafkaItSupport start(String numberOutputRule, TapTable table, boolean keepTopicOnClose) throws Throwable {
        return start(numberOutputRule, table, keepTopicOnClose, new TapLog());
    }

    /**
     * @param keepTopicOnClose 规则切换类用例需要保留 topic 以观察历史消息
     * @param log              可注入记录型日志，用于断言规则匹配记录
     */
    public static KafkaItSupport start(String numberOutputRule, TapTable table, boolean keepTopicOnClose, Log log) throws Throwable {
        String brokers = brokers();
        String topic = table.getId();
        AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", brokers));
        createTopic(admin, topic);

        TapNodeSpecification specification = new TapNodeSpecification();
        specification.setId("kafka_enhanced");

        DataMap connectionConfig = DataMap.create()
                .kv("clusterURI", brokers)
                .kv("schemaMode", "STANDARD_JSON")
                .kv("keySerialization", "STRING")
                .kv("valueSerialization", "STRING")
                .kv("acksType", "all")
                .kv("compressionType", "none");

        DataMap nodeConfig = DataMap.create()
                .kv("schemaMode", "STANDARD_JSON")
                .kv("numberOutputRule", numberOutputRule)
                .kv("partitionSize", PARTITIONS)
                .kv("replicasSize", 1);

        TapConnectorContext context = new TapConnectorContext(specification, connectionConfig, nodeConfig, log);
        TestStateMap stateMap = new TestStateMap();
        // 模拟引擎写入的任务标识，用于规则记录/异常信息中的 task 维度
        stateMap.put("firstConnectorId", "it-task");
        context.setStateMap(stateMap);
        TestTableMap tableMap = new TestTableMap();
        tableMap.put(table.getId(), table);
        context.setTableMap(tableMap);

        KafkaEnhancedCoreConnector connector = new KafkaEnhancedCoreConnector();
        ConnectorFunctions functions = new ConnectorFunctions();
        connector.registerCapabilities(functions, TapCodecsRegistry.create());
        connector.init(context);

        return new KafkaItSupport(topic, table, context, connector, functions, admin, keepTopicOnClose);
    }

    /**
     * 目标端写入（真实 producer，等待全部 ack 后返回）。
     */
    public WriteListResult<TapRecordEvent> write(List<TapRecordEvent> events) throws Throwable {
        AtomicReference<WriteListResult<TapRecordEvent>> result = new AtomicReference<>();
        functions.getWriteRecordFunction().writeRecord(context, events, table, result::set);
        if (null == result.get()) {
            throw new IllegalStateException("writeRecord did not return a WriteListResult");
        }
        return result.get();
    }

    /**
     * 源端回读：走连接器自己的 batchRead，覆盖"写入序列化 → Kafka → 读取反序列化"完整链路。
     */
    public List<TapEvent> readAll(int expected, Duration timeout) throws Throwable {
        List<TapEvent> events = Collections.synchronizedList(new ArrayList<>());
        functions.getBatchReadFunction().batchRead(context, table, null, 100, (batch, offset) -> events.addAll(batch));
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (events.size() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(50L);
        }
        return new ArrayList<>(events);
    }

    /**
     * 原始字节消费：用于断言数值文本（类型与字面量），不做任何解析。
     */
    public List<ConsumerRecord<byte[], byte[]>> readRaw(int expected, Duration timeout) {
        return consume(topic, expected, timeout);
    }

    public static List<ConsumerRecord<byte[], byte[]>> consume(String topic, int expected, Duration timeout) {
        Properties props = new Properties();
        props.put("bootstrap.servers", brokers());
        props.put("group.id", "it-" + UUID.randomUUID().toString().replace("-", ""));
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("key.deserializer", ByteArrayDeserializer.class.getName());
        props.put("value.deserializer", ByteArrayDeserializer.class.getName());

        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            TopicPartition partition = new TopicPartition(topic, 0);
            consumer.assign(Collections.singletonList(partition));
            consumer.seekToBeginning(Collections.singletonList(partition));
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (records.size() < expected && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(200))) {
                    records.add(record);
                }
            }
        }
        return records;
    }

    public String topic() {
        return topic;
    }

    @Override
    public void close() {
        try {
            connector.stop(context);
        } catch (Throwable e) {
            throw new IllegalStateException("Failed to stop kafka_enhanced connector", e);
        }
        if (!keepTopicOnClose) {
            try {
                admin.deleteTopics(Collections.singletonList(topic)).all().get(30, TimeUnit.SECONDS);
            } catch (Exception ignore) {
                // topic 清理失败不影响用例结论
            }
        }
        try {
            admin.close();
        } catch (Exception ignore) {
            // ignore
        }
    }

    public static void releaseLease() {
        DbForgeLeaseProvider current = lease;
        if (null != current) {
            try {
                current.release();
            } catch (Exception ignore) {
                // ignore
            } finally {
                lease = null;
                leaseConnection = null;
            }
        }
    }

    public static String newTopicName() {
        return TOPIC_PREFIX + UUID.randomUUID().toString().replace("-", "");
    }

    public static ConsumerRecord<byte[], byte[]> consumeOne(String topic) {
        List<ConsumerRecord<byte[], byte[]>> records = consume(topic, 1, Duration.ofSeconds(20));
        if (records.isEmpty()) {
            throw new IllegalStateException("no raw message in topic " + topic);
        }
        return records.get(0);
    }

    public static String text(ConsumerRecord<byte[], byte[]> record) {
        return new String(record.value(), StandardCharsets.UTF_8);
    }

    public static String keyText(ConsumerRecord<byte[], byte[]> record) {
        return null == record.key() ? null : new String(record.key(), StandardCharsets.UTF_8);
    }

    public static Map<String, Object> row(Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("row requires key/value pairs");
        }
        Map<String, Object> row = new java.util.LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put(String.valueOf(keyValues[i]), keyValues[i + 1]);
        }
        return row;
    }

    /**
     * 与 {@link AttunityNumberRuleIT} 共用同一套 broker 解析顺序（属性 → 环境变量 → DBForge → 配置文件），
     * 供其它 IT 套件复用，避免出现第二套连接配置来源。
     */
    public static String brokers() {
        String property = System.getProperty(BROKER_PROPERTY);
        if (notBlank(property)) {
            return property.trim();
        }
        String environment = System.getenv(BROKER_ENV);
        if (notBlank(environment)) {
            return environment.trim();
        }
        String leased = leasedBrokers();
        if (notBlank(leased)) {
            return leased.trim();
        }
        String configured = localConnectionSetting("clusterURI");
        if (notBlank(configured)) {
            return configured.trim();
        }
        throw new IllegalStateException("Kafka IT broker is not configured. Pass -D" + BROKER_PROPERTY
                + "=host:port, set " + BROKER_ENV + ", select DBForge, or edit src/it/resources/" + CONFIG_RESOURCE);
    }

    private static synchronized String leasedBrokers() {
        if (!DbForgeLeaseProvider.isDbForgeSelected()) {
            return null;
        }
        if (null == leaseConnection) {
            try {
                lease = DbForgeLeaseProvider.fromEnvironment("tapdata-kafka-number-rule-it");
                leaseConnection = lease.acquire("kafka", "dedicated", "single");
            } catch (Exception e) {
                throw new IllegalStateException("Failed to acquire DBForge Kafka lease", e);
            }
        }
        try {
            return leaseConnection.required("bootstrap_servers");
        } catch (Exception e) {
            throw new IllegalStateException("DBForge Kafka lease does not expose bootstrap_servers", e);
        }
    }

    public static String localConnectionSetting(String key) {
        try (InputStream input = KafkaItSupport.class.getClassLoader().getResourceAsStream(CONFIG_RESOURCE)) {
            if (null == input) {
                return null;
            }
            JSONObject config = JSON.parseObject(new String(input.readAllBytes(), StandardCharsets.UTF_8));
            return config.getString(key);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read " + CONFIG_RESOURCE, e);
        }
    }

    private static void createTopic(AdminClient admin, String topic) throws Exception {
        try {
            admin.createTopics(Collections.singletonList(new NewTopic(topic, PARTITIONS, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            // 规则切换场景会在同一 topic 上再次启动连接器
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
        }
    }

    private static boolean notBlank(String value) {
        return null != value && !value.trim().isEmpty();
    }
}
