package io.tapdata.connector.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.MessageProperties;
import io.tapdata.connector.rabbitmq.config.RabbitmqConfig;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.kit.EmptyKit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RabbitmqSchemaTest {
    private final Channel channel = mock(Channel.class);
    private final Log log = mock(Log.class);
    private RabbitmqService service;

    @BeforeEach
    void setup() {
        RabbitmqConfig config = new RabbitmqConfig();
        config.setMqHost("localhost");
        config.setMqPort(5672);
        config.setVirtualHost("/test");
        service = new RabbitmqService(config);
        service.setTapLogger(log);
    }

    private GetResponse sample(String text) {
        return new GetResponse(null, MessageProperties.PERSISTENT_BASIC, text.getBytes(StandardCharsets.UTF_8), 0);
    }

    @Test
    void keepsQueueAndContinuesAcrossBatchesWhenSampleIsNotJson() throws Exception {
        Set<String> queues = new LinkedHashSet<>(Arrays.asList("empty", "bad", "valid"));
        when(channel.basicGet("bad", false)).thenReturn(sample("not-a-json-object"));
        when(channel.basicGet("valid", false)).thenReturn(sample("{\"amount\":13429}"));
        List<List<TapTable>> batches = new ArrayList<>();
        service.loadQueueSchemas(channel, queues, 2, batches::add);

        assertEquals(2, batches.size());
        assertEquals(2, batches.get(0).size());
        assertTrue(EmptyKit.isEmpty(batches.get(0).get(0).getNameFieldMap()));
        TapTable bad = batches.get(0).get(1);
        assertEquals("bad", bad.getId());
        assertEquals("bad", bad.getName());
        assertTrue(EmptyKit.isEmpty(bad.getNameFieldMap()));
        assertEquals(1, batches.get(1).size());
        assertTrue(batches.get(1).get(0).getNameFieldMap().containsKey("amount"));
        verify(log).warn("Cannot infer RabbitMQ schema from sample in vhost {}, queue {}. Using an empty schema.",
                "/test", "bad");
        verifyNoMoreInteractions(log);
        for (String queue : queues) {
            verify(channel).basicGet(queue, false);
        }
        verifyNoMoreInteractions(channel);
    }

    @Test
    void nullSampleYieldsAnEmptyModelWithoutAnExtraBatch() throws Exception {
        when(channel.basicGet("null", false)).thenReturn(sample("null"));
        List<List<TapTable>> batches = new ArrayList<>();
        service.loadQueueSchemas(channel, Collections.singleton("null"), 1, batches::add);
        assertEquals(1, batches.size());
        assertTrue(EmptyKit.isEmpty(batches.get(0).get(0).getNameFieldMap()));
    }

    @Test
    void propagatesReadFailureWithoutPublishingAPartialBatch() throws Exception {
        IOException denied = new IOException("access refused");
        when(channel.basicGet("denied", false)).thenThrow(denied);
        Set<String> queues = new LinkedHashSet<>(Arrays.asList("empty", "denied"));
        assertSame(denied, assertThrows(IOException.class,
                () -> service.loadQueueSchemas(channel, queues, 20, batch -> fail("partial batch"))));
        verifyNoInteractions(log);
    }

    @Test
    void consumptionStillRejectsNonJson() {
        assertThrows(RuntimeException.class, () -> service.parse(MessageProperties.PERSISTENT_BASIC,
                "not-a-json-object".getBytes(StandardCharsets.UTF_8)));
    }
}
