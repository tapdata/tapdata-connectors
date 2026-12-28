package io.tapdata.connector.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import io.tapdata.connector.rabbitmq.config.RabbitmqConfig;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.kit.EmptyKit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(45)
class RabbitmqSchemaIT {
    private final String first = "tap-schema-it-" + UUID.randomUUID();
    private final String second = "tap-schema-it-" + UUID.randomUUID();
    private RabbitmqConfig config;
    private Connection fixture;

    @BeforeEach
    void connectToFixture() throws Exception {
        config = config(required("RABBITMQ_IT_USER"), required("RABBITMQ_IT_PASSWORD"));
        fixture = connect(config);
    }

    @AfterEach
    void removeTestQueues() throws Exception {
        if (fixture != null) {
            try (Connection connection = fixture; Channel channel = connection.createChannel()) {
                channel.queueDelete(first);
                channel.queueDelete(second);
            }
        }
    }

    @Test
    void discoversAndSamplesAllQueues() throws Throwable {
        publishSample(first);
        publishSample(second);
        try (RabbitmqService service = start(config)) {
            assertEquals(2, service.countTables());
            List<TapTable> tables = discover(service);
            assertEquals(new HashSet<>(Arrays.asList(first, second)),
                    tables.stream().map(TapTable::getId).collect(Collectors.toSet()));
            for (TapTable table : tables) {
                assertTrue(table.getNameFieldMap().containsKey("sampleField"));
            }
        }
    }

    @Test
    void keepsNonJsonQueueAndRequeuesSamplesAcrossBatches() throws Throwable {
        String plain = "not a JSON object";
        String json = "{\"sampleField\":123}";
        publishSample(first, plain);
        publishSample(second, json);

        try (RabbitmqService service = start(config)) {
            // Discover one queue per batch, without relying on broker enumeration order.
            Map<String, TapTable> tables = discover(service).stream()
                    .collect(Collectors.toMap(TapTable::getId, table -> table));
            assertEquals(new HashSet<>(Arrays.asList(first, second)), tables.keySet());
            assertEquals(first, tables.get(first).getName());
            assertTrue(EmptyKit.isEmpty(tables.get(first).getNameFieldMap()));
            assertTrue(tables.get(second).getNameFieldMap().containsKey("sampleField"));
        }

        try (Channel channel = fixture.createChannel()) {
            assertSample(channel, first, plain);
            assertSample(channel, second, json);
        }
    }

    private static void assertSample(Channel channel, String queue, String expected) throws IOException {
        GetResponse message = channel.basicGet(queue, true);
        assertNotNull(message, "Schema discovery consumed the sample from " + queue);
        assertEquals(expected, new String(message.getBody(), StandardCharsets.UTF_8));
    }

    @Test
    void limitsDiscoveryToConfiguredExistingQueue() throws Throwable {
        publishSample(first);
        publishSample(second);
        config.setMqQueueSet(Collections.singleton(first));
        try (RabbitmqService service = start(config)) {
            assertEquals(1, service.countTables());
            assertEquals(Collections.singletonList(first),
                    discover(service).stream().map(TapTable::getId).collect(Collectors.toList()));
        }
    }

    @Test
    void declaresConfiguredQueueWhenItDoesNotExist() throws Throwable {
        config.setMqQueueSet(Collections.singleton(first));
        try (RabbitmqService service = start(config)) {
            assertEquals(Collections.singletonList(first),
                    discover(service).stream().map(TapTable::getId).collect(Collectors.toList()));
            try (Channel channel = fixture.createChannel()) {
                assertEquals(first, channel.queueDeclarePassive(first).getQueue());
            }
        }
    }

    @Test
    void acceptsAnEmptyQueueList() throws Throwable {
        try (RabbitmqService service = start(config)) {
            assertEquals(0, service.countTables());
            assertTrue(discover(service).isEmpty());
        }
    }

    @Test
    void rejectsManagementAccessDeniedWithoutCreatingQueues() throws Throwable {
        RabbitmqConfig restricted = config(required("RABBITMQ_IT_AMQP_ONLY_USER"),
                required("RABBITMQ_IT_AMQP_ONLY_PASSWORD"));
        restricted.setMqQueueSet(Collections.singleton(first));
        try (RabbitmqService service = start(restricted)) {
            IOException error = assertThrows(IOException.class, () -> discover(service));
            assertTrue(error.getMessage().contains("HTTP 401") || error.getMessage().contains("HTTP 403"),
                    error.getMessage());
        }
        try (RabbitmqService service = start(config)) {
            assertFalse(discover(service).stream().anyMatch(table -> first.equals(table.getId())));
        }
    }

    private void publishSample(String queue) throws Exception {
        publishSample(queue, "{\"sampleField\":123}");
    }

    private void publishSample(String queue, String body) throws Exception {
        try (Channel channel = fixture.createChannel()) {
            channel.queueDeclare(queue, true, false, false, null);
            channel.basicPublish("", queue, null, body.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static List<TapTable> discover(RabbitmqService service) throws Throwable {
        List<TapTable> tables = new ArrayList<>();
        service.loadTables(1, tables::addAll);
        return tables;
    }

    private static RabbitmqService start(RabbitmqConfig config) throws Throwable {
        RabbitmqService service = new RabbitmqService(config);
        service.init();
        return service;
    }

    private static Connection connect(RabbitmqConfig config) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(config.getMqHost());
        factory.setPort(config.getMqPort());
        factory.setVirtualHost(config.getVirtualHost());
        factory.setUsername(config.getMqUsername());
        factory.setPassword(config.getMqPassword());
        factory.setConnectionTimeout(10_000);
        return factory.newConnection();
    }

    // The opt-in profile requires an isolated, initially empty broker fixture.
    private static RabbitmqConfig config(String user, String password) {
        RabbitmqConfig config = new RabbitmqConfig();
        config.setMqHost(required("RABBITMQ_IT_HOST"));
        config.setMqPort(Integer.parseInt(required("RABBITMQ_IT_AMQP_PORT")));
        config.setApiPort(Integer.parseInt(required("RABBITMQ_IT_HTTP_PORT")));
        config.setVirtualHost(required("RABBITMQ_IT_VHOST"));
        config.setMqUsername(user);
        config.setMqPassword(password);
        return config;
    }

    private static String required(String name) {
        String value = System.getenv(name);
        assertNotNull(value, "Missing RabbitMQ IT fixture setting: " + name);
        assertFalse(value.isEmpty(), "Empty RabbitMQ IT fixture setting: " + name);
        return value;
    }
}
