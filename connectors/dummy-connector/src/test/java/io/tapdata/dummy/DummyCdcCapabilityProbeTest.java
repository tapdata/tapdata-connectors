package io.tapdata.dummy;

import io.tapdata.dummy.po.DummyOffset;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.*;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage.FULL;
import static io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage.UNKNOWN;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventEmission.SUPPORTED;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventEmission.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class DummyCdcCapabilityProbeTest {
    private static final String TABLE = "Dummy.A";

    @Test
    void matchesFiniteStreamAndPreservesStart() throws Throwable {
        for (List<Integer> types : Arrays.asList(Collections.singletonList(1), Collections.singletonList(2),
                Collections.singletonList(3), Arrays.asList(1, 2), Arrays.asList(1, 3),
                Arrays.asList(2, 3), Arrays.asList(1, 2, 3))) {
            long control = capture(TABLE, types, null);
            assertEquals(control, capture(TABLE, types, CdcStartPositionKind.RESUME));
            assertEquals(control, capture("Dummy.B", types, CdcStartPositionKind.SNAPSHOT_BOUNDARY));
        }
    }

    private long capture(String table, List<Integer> types, CdcStartPositionKind kind) throws Throwable {
        TapConnectorContext context = context(table, types);
        DummyConnector reader = new DummyConnector();
        ConnectorFunctions functions = register(reader);
        DummyOffset offset = (DummyOffset) functions.getTimestampToStreamOffsetFunction()
                .timestampToStreamOffset(context, 1234L);
        if (kind != null) {
            CdcEventCapabilitiesResult result = probe(context, Collections.singletonList(table),
                    new CdcStartPosition(kind, null, kind == CdcStartPositionKind.RESUME ? offset : null));
            assertEquals(1, result.getSchemaVersion());
            assertTrue(result.getTableOverrides().isEmpty());
            Map<String, CdcEventCapability> events = result.getDefaultCapabilities();
            assertEquals(2, events.size());
            assertCapability(events.get("UPDATE"), types.contains(2) ? SUPPORTED : UNSUPPORTED,
                    types.contains(1) && types.contains(2) ? FULL : UNKNOWN);
            assertCapability(events.get("DELETE"), types.contains(3) ? SUPPORTED : UNSUPPORTED,
                    types.equals(Arrays.asList(1, 3)) ? FULL : UNKNOWN);
            assertEquals(0, offset.getLastTN());
            assertNull(offset.getSyncStage());
            assertTrue(offset.getTableStats().isEmpty());
            assertEquals(1234L, offset.getLastTimes());
        }
        List<TapEvent> batch = new ArrayList<>();
        reader.init(context);
        try {
            StreamReadConsumer consumer = StreamReadConsumer.create((events, position) -> {
                assertSame(offset, position);
                batch.addAll(events);
                if (batch.size() == types.size()) {
                    try {
                        reader.stop(context);
                    } catch (Throwable error) {
                        throw new AssertionError(error);
                    }
                }
            });
            functions.getStreamReadFunction().streamRead(context, Collections.singletonList(table), offset, 1, consumer);
        } finally {
            reader.stop(context);
        }
        assertEquals(types.size(), batch.size());
        Map<String, Object> inserted = null;
        for (int i = 0; i < types.size(); i++) {
            TapEvent event = batch.get(i);
            assertEquals(table, ((TapRecordEvent) event).getTableId());
            if (types.get(i) == 1) {
                inserted = ((TapInsertRecordEvent) event).getAfter();
                checkRow(inserted);
            } else if (types.get(i) == 2) {
                TapUpdateRecordEvent change = (TapUpdateRecordEvent) event;
                checkRow(change.getBefore());
                assertEquals(change.getBefore().get("id"), change.getAfter().get("id"));
                if (inserted != null) {
                    assertEquals(inserted, change.getBefore());
                }
            } else {
                Map<String, Object> before = ((TapDeleteRecordEvent) event).getBefore();
                checkRow(before);
                if (inserted != null) {
                    assertEquals(inserted, before);
                }
            }
        }
        assertEquals(1234L, offset.getBeginTimes());
        assertEquals(types.size() + (types.contains(2) && !types.contains(1) ? 1 : 0), offset.getLastTN());
        return offset.getLastTN();
    }

    @Test
    void deleteOnlyCannotAssumeTheSerialCounterWasInitialized() throws Throwable {
        TapConnectorContext context = context(TABLE, Collections.singletonList(3));
        CdcStartPosition start = new CdcStartPosition(CdcStartPositionKind.LATEST, null, null);
        for (String type : Arrays.asList("serial", "serial(10,2)")) {
            context.getConnectionConfig().put("table_fields", Collections.singletonList(
                    Map.of("name", "id", "type", type, "pri", true)));
            Map<String, CdcEventCapability> result = probe(context, Collections.singletonList(TABLE), start)
                    .getDefaultCapabilities();
            assertCapability(result.get("UPDATE"), UNSUPPORTED, UNKNOWN);
            assertCapability(result.get("DELETE"), CdcEventEmission.UNKNOWN, UNKNOWN);
        }
    }

    @Test
    void resolvesOnlyTheConfiguredTableAndDoesNotInitializeHeartbeat() throws Throwable {
        for (String table : Arrays.asList(TABLE, "Dummy.B")) {
            TapConnectorContext context = context(table, Collections.emptyList());
            context.getConnectionConfig().put("mode", "ConnHeartbeat");
            context.getNodeConfig().put("connId", "heartbeat");
            CdcStartPosition start = new CdcStartPosition(CdcStartPositionKind.LATEST, null, null);
            CdcEventCapabilitiesResult result = probe(context, Collections.singletonList(table), start);
            assertTrue(result.getTableOverrides().isEmpty());
            assertCapability(result.getDefaultCapabilities().get("UPDATE"), UNSUPPORTED, UNKNOWN);
            assertCapability(result.getDefaultCapabilities().get("DELETE"), UNSUPPORTED, UNKNOWN);
            result = probe(context, Arrays.asList(table, "unknown"), start);
            assertEquals(Collections.singleton("unknown"), result.getTableOverrides().keySet());
            assertCapability(result.getTableOverrides().get("unknown").get("UPDATE"), CdcEventEmission.UNKNOWN, UNKNOWN);
            assertCapability(result.getTableOverrides().get("unknown").get("DELETE"), CdcEventEmission.UNKNOWN, UNKNOWN);
            assertFalse(context.getConnectionConfig().containsKey("connId"));
            assertNull(register(new DummyConnector() { }).getCdcEventCapabilitiesFunction());
            assertCapability(register(new DummyConnector()).getCdcEventCapabilitiesFunction()
                    .probe(context, new CdcEventCapabilitiesRequest(Collections.singletonList(table), "other", start,
                            Collections.emptyMap())).getDefaultCapabilities().get("UPDATE"), CdcEventEmission.UNKNOWN, UNKNOWN);
        }
    }

    private static void checkRow(Map<String, Object> row) {
        assertEquals(4, row.size());
        assertNotNull(row.get("label"));
        assertNotNull(row.get("id"));
        assertEquals(10, row.get("score"));
        assertTrue(row.containsKey("optional"));
        assertNull(row.get("optional"));
    }

    private static TapConnectorContext context(String table, List<Integer> types) {
        DataMap config = DataMap.create();
        config.put("incremental_types", types);
        config.put("incremental_interval_totals", 0);
        config.put("table_name", table);
        config.put("table_fields", Arrays.asList(Map.of("name", "id", "type", "uuid", "pri", true),
                Map.of("name", "score", "type", "static", "def", 10),
                Map.of("name", "label", "type", "uuid"), Map.of("name", "optional", "type", "static")));
        return new TapConnectorContext(new TapNodeSpecification(), config, DataMap.create(), new TapLog());
    }

    private static ConnectorFunctions register(DummyConnector connector) {
        ConnectorFunctions functions = new ConnectorFunctions();
        connector.registerCapabilities(functions, TapCodecsRegistry.create());
        return functions;
    }

    private static CdcEventCapabilitiesResult probe(TapConnectorContext context, List<String> tables,
                                                     CdcStartPosition start) throws Throwable {
        ConnectorFunctions functions = register(new DummyConnector());
        assertNotNull(functions.getCdcEventCapabilitiesFunction());
        return functions.getCdcEventCapabilitiesFunction().probe(context, new CdcEventCapabilitiesRequest(
                tables, CdcEventCapabilitiesRequest.STREAM_READ, start, Collections.emptyMap()));
    }

    private static void assertCapability(CdcEventCapability value, CdcEventEmission emission, CdcBeforeImage before) {
        assertEquals(emission, value.getEmission());
        assertEquals(before, value.getBefore());
    }
}
