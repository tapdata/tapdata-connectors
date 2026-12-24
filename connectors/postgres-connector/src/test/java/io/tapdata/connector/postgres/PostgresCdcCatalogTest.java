package io.tapdata.connector.postgres;

import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.it.support.TestStateMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.*;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.postgresql.Driver;

import java.sql.*;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.tapdata.pdk.apis.entity.cdc.CdcEventEmission.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PostgresCdcCatalogTest {
    private final Connection db = mock(Connection.class);
    private final DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    private final PreparedStatement catalog = mock(PreparedStatement.class);
    private final ResultSet rows = mock(ResultSet.class);
    private final DataMap connection = DataMap.create().kv("host", "localhost").kv("port", 5432)
            .kv("database", "source").kv("schema", "public").kv("user", "reader").kv("customSlotName", "slot");
    private final DataMap node = DataMap.create();
    private final TestStateMap state = new TestStateMap();

    PostgresCdcCatalogTest() throws SQLException {
        when(db.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseMajorVersion()).thenReturn(16);
        when(db.prepareStatement(anyString())).thenReturn(catalog);
        when(catalog.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, false);
        when(rows.getString("relname")).thenReturn("A");
        when(rows.getString("relreplident")).thenReturn("d");
        for (String column : List.of("member", "has_pk", "nonkey", "pubupdate", "pubdelete")) {
            when(rows.getBoolean(column)).thenReturn(true);
        }
    }

    private CdcEventCapabilitiesResult probe(List<String> ids) {
        return probe(ids, Map.of());
    }

    private CdcEventCapabilitiesResult probe(List<String> ids, Map<String, Object> options) {
        try (MockedConstruction<Driver> ignored = mockConstruction(Driver.class, (driver, context) ->
                when(driver.connect(anyString(), any())).thenReturn(db))) {
            TapConnectorContext input = new TapConnectorContext(null, connection, node, new TapLog());
            input.setStateMap(state);
            return PostgresCdcCapabilityProbe.probe(input, new CdcEventCapabilitiesRequest(ids,
                    CdcEventCapabilitiesRequest.STREAM_READ,
                    new CdcStartPosition(CdcStartPositionKind.LATEST, null, null), options));
        }
    }

    private void expect(CdcEventEmission update, CdcEventEmission delete, CdcBeforeImage before) throws SQLException {
        when(rows.next()).thenReturn(true, false);
        CdcEventCapabilitiesResult result = probe(List.of("A"));
        assertTrue(result.getTableOverrides().isEmpty());
        Map<String, CdcEventCapability> events = result.getDefaultCapabilities();
        assertEquals(update, events.get("UPDATE").getEmission());
        assertEquals(delete, events.get("DELETE").getEmission());
        assertEquals(before, events.get("UPDATE").getBefore());
        assertEquals(delete == UNSUPPORTED ? CdcBeforeImage.UNKNOWN : before, events.get("DELETE").getBefore());
    }

    @Test
    void latestWithPendingWalCannotGuaranteeFullOldRows() throws SQLException {
        when(rows.getString("relreplident")).thenReturn("f");
        when(rows.getBoolean("full_shape")).thenReturn(true);
        when(rows.getBoolean("slot_caught_up")).thenReturn(false);
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.UNKNOWN);
    }

    @Test
    void fullIdentityRequiresAnUnfilteredUnprojectedPublicationAndMappedColumns() throws Exception {
        when(rows.getString("relreplident")).thenReturn("f");
        when(rows.getBoolean("full_shape")).thenReturn(true);
        when(rows.getBoolean("slot_caught_up")).thenReturn(true);
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.FULL);
        when(rows.getBoolean("filtered")).thenReturn(true);
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.UNKNOWN);
        when(rows.getBoolean("filtered")).thenReturn(false);
        when(rows.getBoolean("projected")).thenReturn(true);
        expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        when(rows.getBoolean("projected")).thenReturn(false);
        when(rows.getBoolean("full_shape")).thenReturn(false);
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.UNKNOWN);
    }

    @Test
    void batchSizeDoesNotChangeCatalogEvidence() throws Exception {
        Map<String, CdcEventCapability> events = probe(List.of("A"), Map.of("batchSize", 1000))
                .getDefaultCapabilities();
        for (String operation : List.of("UPDATE", "DELETE")) {
            assertEquals(SUPPORTED, events.get(operation).getEmission());
            assertEquals(CdcBeforeImage.PARTIAL, events.get(operation).getBefore());
        }
        verify(catalog).executeQuery();
    }

    @Test
    void unrecognizedReadOptionRetainsUnknownEvidence() throws Exception {
        Map<String, CdcEventCapability> events = probe(List.of("A"),
                Map.of("batchSize", 1000, "cutoffEpochMillis", 1L)).getDefaultCapabilities();
        for (String operation : List.of("UPDATE", "DELETE")) {
            assertEquals(UNKNOWN, events.get(operation).getEmission());
            assertEquals(CdcBeforeImage.UNKNOWN, events.get(operation).getBefore());
        }
        verifyNoInteractions(db);
    }

    @Test
    void resolvesSavedSlotAndDoesNotMutateState() throws Exception {
        state.put("tapdata_pg_slot", "saved");
        node.put("partitionRoot", true);
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.PARTIAL);
        verify(catalog).setString(1, "saved");
        verify(catalog).setString(2, "dbz_publication_root");
        verify(catalog).setString(3, "public");
        verify(catalog).setString(4, "A");
        assertEquals("saved", state.get("tapdata_pg_slot"));
        verify(rows).close();
        verify(catalog).close();
        verify(db).close();
    }

    @Test
    void separatesUnknownProjectedAndKeyOnlyImages() throws Exception {
        when(rows.next()).thenReturn(true, true, true, true, false);
        when(rows.getString("relname")).thenReturn("A", "B", "other", "public.A");
        when(rows.getString("relreplident")).thenReturn("d", "f");
        when(rows.getBoolean("projected")).thenReturn(true);
        CdcEventCapabilitiesResult result = probe(List.of("A", "B", "public.A"));
        assertEquals(CdcBeforeImage.PARTIAL, result.getDefaultCapabilities().get("DELETE").getBefore());
        assertEquals(2, result.getTableOverrides().size());
        for (String id : List.of("B", "public.A")) {
            assertEquals(UNKNOWN, result.getTableOverrides().get(id).get("UPDATE").getEmission());
        }
    }

    @Test
    void onlyFixedPublicationCanRuleOutMissingMember() throws Exception {
        when(rows.getBoolean("member")).thenReturn(false);
        expect(UNSUPPORTED, UNSUPPORTED, CdcBeforeImage.UNKNOWN);
        node.put("partPublication", true);
        expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        verify(catalog).setString(2, "slot");
        node.put("customPublicationName", "selected");
        expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        verify(catalog).setString(2, "selected");
    }

    @Test
    void filterExitsAndKeySplitsCanStillEmitDeletes() throws Exception {
        when(rows.getBoolean("pubdelete")).thenReturn(false);
        expect(SUPPORTED, UNKNOWN, CdcBeforeImage.PARTIAL);
        node.put("splitUpdatePk", false);
        expect(SUPPORTED, UNSUPPORTED, CdcBeforeImage.PARTIAL);
        when(rows.getBoolean("filtered")).thenReturn(true);
        expect(SUPPORTED, UNKNOWN, CdcBeforeImage.PARTIAL);
        when(rows.getString("relreplident")).thenReturn("f");
        expect(SUPPORTED, UNKNOWN, CdcBeforeImage.UNKNOWN);
        when(rows.getBoolean("pubupdate")).thenReturn(false);
        expect(UNSUPPORTED, UNSUPPORTED, CdcBeforeImage.UNKNOWN);
    }

    @Test
    void unprovenIdentityDoesNotBecomeAKeyGuarantee() throws Exception {
        when(rows.getBoolean("has_pk")).thenReturn(false);
        expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        when(rows.getBoolean("has_pk")).thenReturn(true);
        for (String identity : List.of("i", "n")) {
            when(rows.getString("relreplident")).thenReturn(identity);
            expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        }
        when(rows.getString("relreplident")).thenReturn("d");
        when(rows.getBoolean("nonkey")).thenReturn(false);
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.UNKNOWN);
    }

    @Test
    void bindsDecoderAndUsesOnlyCatalogFieldsAvailableOnTheServer() throws Exception {
        when(metadata.getDatabaseMajorVersion()).thenReturn(10, 14, 17);
        node.put("logPluginName", "wal2json_rds_streaming");
        expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        verify(catalog).setString(2, "wal2json");
        verify(db).prepareStatement(argThat(sql -> !sql.contains("wal_status")));
        when(rows.getString("relreplident")).thenReturn("f");
        node.put("logPluginName", "decoderbufs");
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.UNKNOWN);
        verify(catalog).setString(2, "decoderbufs");
        node.put("logPluginName", "physical");
        expect(SUPPORTED, SUPPORTED, CdcBeforeImage.UNKNOWN);
        verify(catalog).setString(2, "physical");
        verify(db).prepareStatement(contains("invalidation_reason"));
    }

    @Test
    void unknownVersionsAndUnboundReadersDoNotQueryTables() throws Exception {
        node.put("partPublication", true);
        when(metadata.getDatabaseMajorVersion()).thenReturn(9, 18, 12);
        for (int i = 0; i < 3; i++) {
            expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        }
        for (String option : List.of("doubleActive", "logicalSlotFailover", "useSSL")) {
            node.clear();
            node.put(option, true);
            expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        }
        node.clear();
        node.put("extParams", "currentSchema=other");
        expect(UNKNOWN, UNKNOWN, CdcBeforeImage.UNKNOWN);
        verify(db, times(3)).getMetaData();
        verify(db, never()).prepareStatement(anyString());
    }

    @Test
    void queryTimeoutPreservesFirstBatchAndStopsReading() throws Exception {
        when(catalog.executeQuery()).thenReturn(rows).thenThrow(new SQLTimeoutException());
        List<String> ids = IntStream.range(0, 130).mapToObj(i -> i == 0 ? "A" : "B" + i).collect(Collectors.toList());
        CdcEventCapabilitiesResult result = probe(ids);
        assertEquals(SUPPORTED, result.getDefaultCapabilities().get("UPDATE").getEmission());
        assertEquals(UNKNOWN, result.getTableOverrides().get("B129").get("DELETE").getEmission());
        verify(catalog, times(2)).executeQuery();
        verify(db).close();
    }
}
