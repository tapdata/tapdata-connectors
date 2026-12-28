package io.tapdata.connector.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import io.tapdata.common.AbstractMqService;
import io.tapdata.common.constant.MqOp;
import io.tapdata.connector.rabbitmq.config.RabbitmqConfig;
import io.tapdata.constant.MqTestItem;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.simplify.TapSimplify;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.kit.EmptyKit;
import io.tapdata.kit.ErrorKit;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connection.ConnectionCheckItem;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class RabbitmqService extends AbstractMqService {

    private static final String TAG = RabbitmqService.class.getSimpleName();
    private static final JsonParser jsonParser = InstanceFactory.instance(JsonParser.class);
    private final ConnectionFactory connectionFactory;
    private Connection rabbitmqConnection;
    private static final int MANAGEMENT_CONNECT_TIMEOUT_MS = 10_000;
    private static final int MANAGEMENT_READ_TIMEOUT_MS = 30_000;
    protected static final String RABBIT_CONTENT_TYPE_JSON = "application/json";
    protected static final String RABBIT_CONTENT_ENCODE = "utf-8";
    public static final String MQ_OP = "mqOp";
    AtomicReference<Throwable> atomicReference = new AtomicReference<>();

    public RabbitmqService(RabbitmqConfig mqConfig) {
        this.mqConfig = mqConfig;
        connectionFactory = new ConnectionFactory();
        connectionFactory.setHost(mqConfig.getMqHost());
        connectionFactory.setPort(mqConfig.getMqPort());
        connectionFactory.setUsername(mqConfig.getMqUsername());
        connectionFactory.setPassword(mqConfig.getMqPassword());
        connectionFactory.setVirtualHost(mqConfig.getVirtualHost());
    }

    @Override
    public TestItem testConnect() {
        try {
            rabbitmqConnection = connectionFactory.newConnection();
            return new TestItem(MqTestItem.RABBIT_MQ_CONNECTION.getContent(), TestItem.RESULT_SUCCESSFULLY, null);
        } catch (Exception t) {
            return new TestItem(MqTestItem.RABBIT_MQ_CONNECTION.getContent(), TestItem.RESULT_FAILED, t.getMessage());
        }
    }

    @Override
    public ConnectionCheckItem testConnection() {
        long start = System.currentTimeMillis();
        ConnectionCheckItem connectionCheckItem = ConnectionCheckItem.create();
        connectionCheckItem.item(ConnectionCheckItem.ITEM_CONNECTION);
        try {
            rabbitmqConnection.createChannel().close();
            connectionCheckItem.result(ConnectionCheckItem.RESULT_SUCCESSFULLY);
        } catch (Exception e) {
            connectionCheckItem.result(ConnectionCheckItem.RESULT_FAILED).information(e.getMessage());
        }
        connectionCheckItem.takes(System.currentTimeMillis() - start);
        return connectionCheckItem;
    }

    @Override
    public void init() throws Throwable {
        rabbitmqConnection = connectionFactory.newConnection();
    }

    @Override
    public void close() {
        // RabbitMQ samples on the calling thread and owns no schema executor.
        consuming.set(false);
        try {
            if (EmptyKit.isNotNull(rabbitmqConnection)) {
                rabbitmqConnection.close();
            }
        } catch (IOException e) {
            TapLogger.error(TAG, "close connection error", e);
        }
    }

    @Override
    protected <T> Map<String, Object> analyzeTable(Object object, T destination, TapTable tapTable) throws Exception {
        Channel channel = (Channel) object;
        tapTable.setId((String) destination);
        tapTable.setName((String) destination);
        GetResponse message = channel.basicGet((String) destination, false);
        if (message == null) {
            return Collections.emptyMap();
        }
        // Only schema discovery can fall back to an empty model. Consumption stays strict.
        byte[] body = message.getBody();
        Map<String, Object> sample;
        try {
            sample = jsonParser.fromJsonBytes(body, Map.class);
        } catch (RuntimeException invalidSample) {
            // Parser exception messages can contain the payload. Never log them here.
            sample = null;
        }
        if (sample != null) {
            return sample;
        }
        if (tapLogger != null) {
            tapLogger.warn("Cannot infer RabbitMQ schema from sample in vhost {}, queue {}. Using an empty schema.",
                    ((RabbitmqConfig) mqConfig).getVirtualHost(), destination);
        }
        return Collections.emptyMap();
    }

    @Override
    public int countTables() throws Throwable {
        if (EmptyKit.isEmpty(mqConfig.getMqQueueSet())) {
            return getManagementQueueNames().size();
        } else {
            return mqConfig.getMqQueueSet().size();
        }
    }

    @Override
    public void loadTables(int tableSize, Consumer<List<TapTable>> consumer) throws Throwable {
        Set<String> existQueueSet = new HashSet<>(getManagementQueueNames());
        try (Channel channel = rabbitmqConnection.createChannel()) {
            Set<String> destinationSet = new HashSet<>();
            Set<String> existQueueNameSet = new HashSet<>();
            if (EmptyKit.isEmpty(mqConfig.getMqQueueSet())) {
                destinationSet.addAll(existQueueSet);
            } else {
                //query queue which exists
                for (String queue : existQueueSet) {
                    if (mqConfig.getMqQueueSet().contains(queue)) {
                        destinationSet.add(queue);
                        existQueueNameSet.add(queue);
                    }
                }
                //create queue which not exists
                Set<String> needCreateQueueSet = mqConfig.getMqQueueSet().stream()
                        .filter(i -> !existQueueNameSet.contains(i)).collect(Collectors.toSet());
                if (EmptyKit.isNotEmpty(needCreateQueueSet)) {
                    for (String queue : needCreateQueueSet) {
                        channel.queueDeclare(queue, true, false, false, null);
                        destinationSet.add(queue);
                    }
                }
            }
            loadQueueSchemas(channel, destinationSet, tableSize, consumer);
        }
    }

    // A channel serializes basic.get RPCs. Keep reads on its owner thread so channel
    // failures reach the caller instead of leaving a batch waiting for a failed worker.
    void loadQueueSchemas(Channel channel, Set<String> queues, int tableSize,
                          Consumer<List<TapTable>> consumer) throws Exception {
        if (tableSize <= 0) {
            throw new IllegalArgumentException("Schema batch size must be positive");
        }
        List<TapTable> batch = new ArrayList<>();
        for (String queue : queues) {
            TapTable table = new TapTable();
            SCHEMA_PARSER.parse(table, analyzeTable(channel, queue, table));
            batch.add(table);
            if (batch.size() == tableSize) {
                consumer.accept(batch);
                batch = new ArrayList<>();
            }
        }
        if (!batch.isEmpty()) {
            consumer.accept(batch);
        }
    }

    private List<String> getManagementQueueNames() throws IOException {
        int port = ((RabbitmqConfig) mqConfig).getApiPort();
        URL url = new URL("http", mqConfig.getMqHost(), port, "/api/queues");
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setConnectTimeout(MANAGEMENT_CONNECT_TIMEOUT_MS);
        connection.setReadTimeout(MANAGEMENT_READ_TIMEOUT_MS);
        connection.setInstanceFollowRedirects(false);
        connection.setRequestProperty("Accept", RABBIT_CONTENT_TYPE_JSON);
        String credentials = mqConfig.getMqUsername() + ":" + mqConfig.getMqPassword();
        connection.setRequestProperty("Authorization", "Basic " + Base64.getEncoder()
                .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));

        try {
            int status = connection.getResponseCode();
            if (status != HttpURLConnection.HTTP_OK) {
                throw new IOException("RabbitMQ Management API queue listing failed (HTTP " + status + ")");
            }
            try (InputStream response = connection.getInputStream();
                 ByteArrayOutputStream body = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[8192];
                int bytesRead;
                while ((bytesRead = response.read(buffer)) != -1) {
                    body.write(buffer, 0, bytesRead);
                }
                return parseManagementQueueNames(body.toByteArray());
            }
        } finally {
            connection.disconnect();
        }
    }

    private List<String> parseManagementQueueNames(byte[] body) throws IOException {
        List<?> queues;
        try {
            queues = jsonParser.fromJsonBytes(body, List.class);
        } catch (RuntimeException e) {
            throw new IOException("Invalid RabbitMQ Management API queue listing");
        }
        if (queues == null) {
            throw new IOException("Invalid RabbitMQ Management API queue listing");
        }

        List<String> names = new ArrayList<>(queues.size());
        for (Object queue : queues) {
            Object name = queue instanceof Map ? ((Map<?, ?>) queue).get("name") : null;
            if (!(name instanceof String) || ((String) name).isEmpty()) {
                throw new IOException("RabbitMQ Management API returned a queue without a name");
            }
            names.add((String) name);
        }
        return names;
    }

    @Override
    public void produce(List<TapRecordEvent> tapRecordEvents, TapTable tapTable, Consumer<WriteListResult<TapRecordEvent>> writeListResultConsumer, Supplier<Boolean> isAlive) throws Throwable {
        if (EmptyKit.isNull(tapTable)) {
            return;
        }
        AtomicLong insert = new AtomicLong(0);
        AtomicLong update = new AtomicLong(0);
        AtomicLong delete = new AtomicLong(0);
        WriteListResult<TapRecordEvent> listResult = new WriteListResult<>();
        Channel channel = rabbitmqConnection.createChannel();
        if (EmptyKit.isNull(channel)) {
            ErrorKit.ignoreAnyError(rabbitmqConnection::close);
            rabbitmqConnection = connectionFactory.newConnection();
            channel = rabbitmqConnection.createChannel();
        }
        try {
            channel.queueDeclare(tapTable.getId(), true, false, false, null);
            for (TapRecordEvent event : tapRecordEvents) {
                if (null != isAlive && !isAlive.get()) {
                    break;
                }
                Map<String, Object> headers = new HashMap<>();
                byte[] body = null;
                MqOp mqOp = MqOp.INSERT;
                if (event instanceof TapInsertRecordEvent) {
                    body = jsonParser.toJsonBytes(((TapInsertRecordEvent) event).getAfter());
                } else if (event instanceof TapUpdateRecordEvent) {
                    body = jsonParser.toJsonBytes(((TapUpdateRecordEvent) event).getAfter());
                    mqOp = MqOp.UPDATE;
                } else if (event instanceof TapDeleteRecordEvent) {
                    body = jsonParser.toJsonBytes(((TapDeleteRecordEvent) event).getBefore());
                    mqOp = MqOp.DELETE;
                }
                headers.put(MQ_OP, mqOp.getOp());
                AMQP.BasicProperties props = new AMQP.BasicProperties().builder()
                        .contentType(RABBIT_CONTENT_TYPE_JSON)
                        .contentEncoding(RABBIT_CONTENT_ENCODE)
                        .headers(headers)
                        .build();
                try {
                    channel.basicPublish("", tapTable.getId(), props, body);
                    switch (mqOp) {
                        case UPDATE:
                            update.incrementAndGet();
                            break;
                        case DELETE:
                            delete.incrementAndGet();
                            break;
                        default:
                            insert.incrementAndGet();
                    }
                } catch (Exception e) {
                    listResult.addError(event, e);
                }
            }
            writeListResultConsumer.accept(listResult.insertedCount(insert.get()).modifiedCount(update.get()).removedCount(delete.get()));
        } finally {
            Optional.ofNullable(channel).ifPresent(c -> {
                try {
                    c.close();
                } catch (Exception e) {
                    tapLogger.warn(e.getMessage(), e);
                }
            });
        }
    }

    @Override
    public void consumeOne(TapTable tapTable, int eventBatchSize, BiConsumer<List<TapEvent>, Object> eventsOffsetConsumer) throws Throwable {
        atomicReference.set(null);
        consuming.set(true);
        try (Channel channel = rabbitmqConnection.createChannel()) {
            String tableName = tapTable.getId();
            List<TapEvent> list = TapSimplify.list();
            AtomicLong time = new AtomicLong(System.currentTimeMillis());
            DefaultConsumer consumer = mqConsumer(channel, list, tableName, eventBatchSize, time, eventsOffsetConsumer);
            channel.queueDeclare(tableName, true, false, false, null);
            channel.basicConsume(tableName, consumer);
            while (consuming.get() && System.currentTimeMillis() - time.get() < 10000) {
                exception();
                ErrorKit.ignoreAnyError(() -> Thread.sleep(1000));
            }
            if (EmptyKit.isNotEmpty(list)) {
                eventsOffsetConsumer.accept(list, TapSimplify.list());
            }
        }
    }

    protected void exception() {
        Throwable throwable = atomicReference.get();
        if (null != throwable) {
            tapLogger.warn(throwable.getMessage(), throwable);
            throw new CoreException(throwable, throwable.getMessage());
        }
    }

    @Override
    public void streamConsume(List<String> tableList, int eventBatchSize, BiConsumer<List<TapEvent>, Object> eventsOffsetConsumer) throws Throwable {
        consuming.set(true);
        atomicReference.set(null);
        List<TapEvent> list = TapSimplify.list();
        try (Channel channel = rabbitmqConnection.createChannel()) {
            for (String tableName : tableList) {
                AtomicLong time = new AtomicLong(System.currentTimeMillis());
                DefaultConsumer consumer = mqConsumer(channel, list, tableName, eventBatchSize, time, eventsOffsetConsumer);
                channel.queueDeclare(tableName, true, false, false, null);
                channel.basicConsume(tableName, consumer);
            }
            while (consuming.get()) {
                exception();
                ErrorKit.ignoreAnyError(() -> Thread.sleep(1000));
            }
        } catch (Exception e) {
            throw new CoreException(e, e.getMessage());
        } finally {
            if (EmptyKit.isNotEmpty(list)) {
                eventsOffsetConsumer.accept(list, TapSimplify.list());
            }
        }
    }

    protected DefaultConsumer mqConsumer(Channel channel, List<TapEvent> list, String tableName, int eventBatchSize, AtomicLong time, BiConsumer<List<TapEvent>, Object> eventsOffsetConsumer) {
        return new DefaultConsumer(channel) {
            @Override
            public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                try {
                    super.handleDelivery(consumerTag, envelope, properties, body);
                    MqOp mqOp = MqOp.fromValue(String.valueOf(properties.getHeaders().get(MQ_OP)));
                    Map<String, Object> data = parse(properties, body);
                    switch (mqOp) {
                        case UPDATE:
                            list.add(new TapUpdateRecordEvent().init().table(tableName).after(data).referenceTime(System.currentTimeMillis()));
                            break;
                        case DELETE:
                            list.add(new TapDeleteRecordEvent().init().table(tableName).before(data).referenceTime(System.currentTimeMillis()));
                            break;
                        default:
                            list.add(new TapInsertRecordEvent().init().table(tableName).after(data).referenceTime(System.currentTimeMillis()));
                    }
                    channel.basicAck(envelope.getDeliveryTag(), false);
                    if (list.size() >= eventBatchSize) {
                        List<TapEvent> subList = TapSimplify.list();
                        subList.addAll(list);
                        eventsOffsetConsumer.accept(subList, TapSimplify.list());
                        time.set(System.currentTimeMillis());
                        list.clear();
                    }
                } catch (Exception e) {
                    atomicReference.set(e);
                    throw e;
                }
            }
        };
    }

    public void blockConsume() {
        consuming.compareAndSet(true, false);
    }

    public Map<String, Object> parse(AMQP.BasicProperties props, byte[] body) {
        try {
            //兼容 TAP-3840，客户场景：json字符串toString->转义->无法解析
            //Object parse = com.alibaba.fastjson.JSONObject.parse(body);
            //if (parse instanceof String) {
            //    return TapSimplify.fromJson((String) parse, Map.class);
            //} else if (parse instanceof Map) {
            //    return (Map<String, Object>) parse;
            //}
            return jsonParser.fromJsonBytes(body, Map.class);
        } catch (Exception e) {
            tapLogger.warn("Can not parse bytes from RabbitMQ, data format mismatch: {}, props: {}", new String(body), TapSimplify.toJson(props));
            throw e;
        }
    }
}
