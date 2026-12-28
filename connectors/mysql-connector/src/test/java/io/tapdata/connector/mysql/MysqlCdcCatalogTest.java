package io.tapdata.connector.mysql;

import com.mysql.cj.jdbc.Driver;
import io.tapdata.connector.mysql.entity.MysqlBinlogPosition;
import io.tapdata.connector.mysql.entity.MysqlStreamOffset;
import io.tapdata.entity.logger.TapLog;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.*;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.sql.*;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.tapdata.pdk.apis.entity.cdc.CdcEventEmission.*;
import static io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MysqlCdcCatalogTest {
    private final Connection db = mock(Connection.class);
    private final Statement statement = mock(Statement.class);
    private final PreparedStatement catalog = mock(PreparedStatement.class);
    private final ResultSet server = mock(ResultSet.class);
    private final ResultSet grants = mock(ResultSet.class);
    private final ResultSet tables = mock(ResultSet.class);
    private final DataMap connection = DataMap.create().kv("host", "localhost").kv("port", 3306)
            .kv("database", "source").kv("user", "reader").kv("password", "fixture");
    private final DataMap node = DataMap.create();
    private static final CdcStartPosition CURRENT = new CdcStartPosition(LATEST, null, null);

    MysqlCdcCatalogTest() throws SQLException {
        when(db.createStatement()).thenReturn(statement);
        when(statement.executeQuery(startsWith("SELECT VERSION()"))).thenReturn(server);
        when(statement.executeQuery("SHOW GRANTS")).thenReturn(grants);
        when(server.next()).thenReturn(true);
        when(server.getString(1)).thenReturn("8.4.13");
        when(server.getBoolean(2)).thenReturn(true);
        when(server.getString(3)).thenReturn("ROW");
        when(server.getString(4)).thenReturn("FULL");
        when(server.getString(5)).thenReturn("OFF");
        when(grants.next()).thenReturn(true, false);
        when(grants.getString(1)).thenReturn("GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO reader");
        when(db.prepareStatement(anyString())).thenReturn(catalog);
        when(catalog.executeQuery()).thenReturn(tables);
        when(tables.next()).thenReturn(true, false);
        when(tables.getString(1)).thenReturn("A");
    }

    private CdcEventCapabilitiesResult probe(List<String> ids, CdcStartPosition start) {
        try (MockedConstruction<Driver> ignored = mockConstruction(Driver.class, (driver, context) ->
                when(driver.connect(anyString(), any())).thenReturn(db))) {
            return MysqlCdcCapabilityProbe.probe(new TapConnectorContext(null, connection, node, new TapLog()),
                    new CdcEventCapabilitiesRequest(ids, CdcEventCapabilitiesRequest.STREAM_READ, start, Map.of()));
        }
    }

    private void expect(CdcEventEmission expected, CdcStartPosition start) {
        CdcEventCapabilitiesResult result = probe(List.of("A"), start);
        assertTrue(result.getTableOverrides().isEmpty());
        for (String op : List.of("UPDATE", "DELETE")) {
            CdcEventCapability capability = result.getDefaultCapabilities().get(op);
            assertEquals(expected, capability.getEmission());
            assertEquals(CdcBeforeImage.UNKNOWN, capability.getBefore());
        }
    }

    @Test
    void freshKeyOnlyRowsRequireCompleteColumnVisibility() throws Exception {
        when(grants.next()).thenReturn(true, true, true, true, false);
        when(tables.next()).thenReturn(true, true, false, true, false, true, false, true, false);
        when(tables.getString(1)).thenReturn("A", "B");
        when(tables.getBoolean(3)).thenReturn(true, false);
        when(grants.getString(1)).thenReturn("GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO reader");
        CdcEventCapabilitiesResult result = probe(List.of("A", "B"), CURRENT);
        for (String op : List.of("UPDATE", "DELETE")) {
            assertEquals(CdcBeforeImage.FULL, result.getTableOverrides().get("A").get(op).getBefore());
            assertEquals(CdcBeforeImage.UNKNOWN, result.getDefaultCapabilities().get(op).getBefore());
        }
        when(tables.getBoolean(3)).thenReturn(true);
        when(tables.getString(1)).thenReturn("A");
        expect(SUPPORTED, new CdcStartPosition(EARLIEST, null, null));
        expect(SUPPORTED, new CdcStartPosition(TIMESTAMP, 0L, null));
        when(grants.getString(1)).thenReturn("GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO reader");
        expect(SUPPORTED, CURRENT);
    }

    @Test
    void catalogSeparatesJsonMissingAndOrdinaryTablesUsingExactIds() throws Exception {
        when(server.getString(1)).thenReturn("9.0.1");
        when(tables.next()).thenReturn(true, true, true, false);
        when(tables.getString(1)).thenReturn("A", "Mixed", "missing");
        when(tables.getBoolean(2)).thenReturn(false, true);
        CdcEventCapabilitiesResult result = probe(List.of("A", "Mixed", "Missing"), CURRENT);
        assertEquals(SUPPORTED, result.getDefaultCapabilities().get("UPDATE").getEmission());
        Map<String, Map<String, CdcEventCapability>> overrides = result.getTableOverrides();
        assertEquals(2, overrides.size());
        assertEquals(UNKNOWN, overrides.get("Mixed").get("UPDATE").getEmission());
        assertEquals(SUPPORTED, overrides.get("Mixed").get("DELETE").getEmission());
        assertEquals(UNKNOWN, overrides.get("Missing").get("DELETE").getEmission());
        verify(catalog).setString(2, "Mixed");
        verify(catalog).setString(3, "Missing");
        verify(catalog).setNull(4, Types.VARCHAR);
        verify(catalog).setNull(32, Types.VARCHAR);
        verify(tables).close();
        verify(catalog).close();
        verify(db).close();
    }

    @Test
    void jsonOnlyDoesNotBorrowOrdinaryDefaults() throws Exception {
        when(tables.getBoolean(2)).thenReturn(true);
        CdcEventCapabilitiesResult result = probe(List.of("A"), CURRENT);
        assertTrue(result.getTableOverrides().isEmpty());
        assertEquals(UNKNOWN, result.getDefaultCapabilities().get("UPDATE").getEmission());
        assertEquals(SUPPORTED, result.getDefaultCapabilities().get("DELETE").getEmission());
    }

    @Test
    void laterBatchTimeoutPreservesCompletedEvidence() throws Exception {
        when(catalog.executeQuery()).thenReturn(tables).thenThrow(new SQLTimeoutException());
        List<String> ids = IntStream.range(0, 33).mapToObj(i -> i == 0 ? "A" : "B" + i).collect(Collectors.toList());
        CdcEventCapabilitiesResult result = probe(ids, CURRENT);
        assertEquals(SUPPORTED, result.getDefaultCapabilities().get("DELETE").getEmission());
        assertEquals(UNKNOWN, result.getTableOverrides().get("B32").get("DELETE").getEmission());
        verify(catalog, times(2)).close();
        verify(db).close();
    }

    @Test
    void onlyRecognizedVersionsAndGtidStatesCanBeProved() throws Exception {
        for (String version : List.of("9.0.10", "8.1.0", "5.7.44-MariaDB", "8.0.")) {
            when(server.getString(1)).thenReturn(version);
            expect(UNKNOWN, CURRENT);
        }
        when(server.getString(1)).thenReturn("5.7.44-log");
        when(server.getString(5)).thenReturn("future", "ON");
        expect(UNKNOWN, CURRENT);
        expect(SUPPORTED, CURRENT);
    }

    @Test
    void formatAndRowImageDependOnEffectiveReader() throws Exception {
        when(server.getBoolean(2)).thenReturn(false, true);
        expect(UNSUPPORTED, CURRENT);
        when(server.getString(3)).thenReturn("STATEMENT");
        expect(UNSUPPORTED, CURRENT);
        node.put("highPerformance", true);
        expect(UNKNOWN, CURRENT);
        when(server.getString(3)).thenReturn("ROW");
        when(server.getString(4)).thenReturn("MINIMAL");
        expect(SUPPORTED, CURRENT);
        node.put("highPerformance", false);
        expect(UNSUPPORTED, CURRENT);
    }

    @Test
    void replicationGrantsMustBeGlobal() throws Exception {
        when(grants.next()).thenReturn(true, true, true, false);
        when(grants.getString(1)).thenReturn("GRANT ALL PRIVILEGES ON source.* TO reader",
                "GRANT SELECT ON *.* TO reader", "GRANT REPLICATION SLAVE ON *.* TO reader");
        expect(UNKNOWN, CURRENT);
        when(grants.next()).thenReturn(true, false);
        when(grants.getString(1)).thenReturn("GRANT SUPER, REPLICATION SLAVE ON *.* TO reader");
        expect(SUPPORTED, CURRENT);
    }

    @Test
    void resumesAreBoundToReaderAndPosition() throws Exception {
        when(grants.next()).thenReturn(true, true, true, true, true, false);
        when(grants.getString(1)).thenReturn("GRANT ALL PRIVILEGES ON *.* TO reader");
        when(tables.next()).thenReturn(true, false, true, false, true, false, true, false, true, false);
        MysqlStreamOffset stream = new MysqlStreamOffset();
        CdcStartPosition resume = new CdcStartPosition(RESUME, null, stream);
        expect(UNKNOWN, resume);
        stream.setOffset(Map.of("file", "fixture"));
        expect(SUPPORTED, resume);
        expect(SUPPORTED, new CdcStartPosition(RESUME, null, 4L));
        node.put("highPerformance", true);
        expect(UNKNOWN, resume);
        expect(UNKNOWN, new CdcStartPosition(RESUME, null, 4L));
        expect(UNKNOWN, new CdcStartPosition(RESUME, null, new MysqlBinlogPosition("bin", 3)));
        expect(UNKNOWN, new CdcStartPosition(RESUME, null, new MysqlBinlogPosition("", 4)));
        expect(SUPPORTED, new CdcStartPosition(RESUME, null, new MysqlBinlogPosition("bin", 4)));
        expect(SUPPORTED, new CdcStartPosition(EARLIEST, null, null));
        expect(SUPPORTED, new CdcStartPosition(TIMESTAMP, 0L, null));
        verify(db, times(5)).close();
    }

    @Test
    void unboundEndpointsDoNotQueryMetadata() throws Exception {
        node.put("extParams", "useCursorFetch=true");
        expect(UNKNOWN, CURRENT);
        node.clear();
        node.put("useSSL", true);
        expect(UNKNOWN, CURRENT);
        node.clear();
        connection.put("deploymentMode", "replica");
        expect(UNKNOWN, CURRENT);
        verifyNoInteractions(db);
    }
}
