package io.tapdata.dummy;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DummyStreamTest {
    @Test
    void firstCallbackHasSerialWithoutSnapshot() throws Throwable {
        for (int operation : new int[]{2, 3}) {
            DataMap config = DataMap.create();
            config.put("table_name", "t");
            config.put("table_fields", List.of(Map.of("name", "id", "type", "serial(8,2)", "pri", true)));
            config.put("incremental_types", List.of(operation));
            TapConnectorContext context = new TapConnectorContext(new TapNodeSpecification(), config, DataMap.create(), new TapLog());
            List<TapEvent> events = new ArrayList<>();
            DummyConnector connector = new DummyConnector() {
                @Override
                public boolean isAlive() {
                    return events.isEmpty();
                }
            };
            connector.onStart(context);
            try {
                connector.supportStreamRead(context, List.of("t"), null, 1,
                        StreamReadConsumer.create((batch, offset) -> events.addAll(batch)));
                assertEquals(1, events.size());
                Map<String, Object> before = operation == 3
                        ? ((TapDeleteRecordEvent) events.get(0)).getBefore()
                        : ((TapUpdateRecordEvent) events.get(0)).getBefore();
                assertEquals(8L, before.get("id"));
            } finally {
                connector.onStop(context);
            }
        }
    }
}
