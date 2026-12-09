package io.tapdata.connector.postgres;

import io.tapdata.common.CommonSqlMaker;
import io.tapdata.common.JdbcContext;
import io.tapdata.common.ResultSetConsumer;
import io.tapdata.connector.postgres.config.PostgresConfig;
import io.tapdata.connector.postgres.cdc.physical.PhysicalWalLogMiner;
import io.tapdata.connector.postgres.partition.PostgresPartitionContext;
import io.tapdata.connector.postgres.partition.TableType;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.error.CoreException;
import io.tapdata.entity.schema.type.TapTime;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.partition.TapPartition;
import io.tapdata.entity.schema.type.*;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.common.vo.TapHashResult;
import io.tapdata.pdk.apis.functions.connector.common.vo.TapPartitionResult;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

public class PostgresConnectorTest {

    @Test
    void testRegisterCapabilitiesQueryTableHash(){
        PostgresConnector postgresConnector = new PostgresConnector();
        ConnectorFunctions connectorFunctions = new ConnectorFunctions();
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        ReflectionTestUtils.invokeMethod(postgresConnector,"registerCapabilities",connectorFunctions,codecRegistry);
        Assertions.assertTrue(connectorFunctions.getQueryHashByAdvanceFilterFunction()!=null);
    }

    @Test
    void timeWithTimeZoneCodecPreservesClockAndSourceOffset() {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setOldVersionTimezone(false);
        config.setZoneId(ZoneOffset.UTC);
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        ReflectionTestUtils.invokeMethod(postgresConnector, "registerCapabilities", new ConnectorFunctions(), codecRegistry);

        DateTime source = new DateTime(LocalDateTime.of(2024, 2, 29, 9, 5, 1, 123_456_000)
                .atZone(ZoneOffset.ofHoursMinutes(5, 30)));
        TapTimeValue value = new TapTimeValue(source);
        TapField targetField = new TapField("time", "time with time zone")
                .tapType(new TapTime().withTimeZone(true));

        Object converted = codecRegistry.getCustomFromTapValueCodecV2(TapTimeValue.class)
                .fromTapValue(value, targetField);

        Assertions.assertEquals(OffsetTime.of(9, 5, 1, 123_456_000, ZoneOffset.ofHoursMinutes(5, 30)), converted);
    }

    @Test
    void timeWithTimeZoneCodecUsesConfiguredOffsetWhenSourceHasNone() {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setOldVersionTimezone(false);
        config.setZoneId(ZoneOffset.ofHoursMinutes(5, 30));
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        ReflectionTestUtils.invokeMethod(postgresConnector, "registerCapabilities", new ConnectorFunctions(), codecRegistry);

        DateTime source = new DateTime(LocalDateTime.of(1970, 1, 1, 9, 5, 1, 123_456_000));
        TapTimeValue value = new TapTimeValue(source);
        TapField targetField = new TapField("time", "time with time zone")
                .tapType(new TapTime().withTimeZone(true));

        Object converted = codecRegistry.getCustomFromTapValueCodecV2(TapTimeValue.class)
                .fromTapValue(value, targetField);

        Assertions.assertEquals(OffsetTime.of(9, 5, 1, 123_456_000, ZoneOffset.ofHoursMinutes(5, 30)), converted);
    }

    @Test
    void ordinaryTimeCodecKeepsExistingConversion() {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setOldVersionTimezone(false);
        config.setZoneId(ZoneOffset.UTC);
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        ReflectionTestUtils.invokeMethod(postgresConnector, "registerCapabilities", new ConnectorFunctions(), codecRegistry);

        DateTime source = new DateTime(LocalDateTime.of(2024, 2, 29, 9, 5, 1, 123_456_000)
                .atZone(ZoneOffset.ofHoursMinutes(5, 30)));
        TapTimeValue value = new TapTimeValue(source);
        TapField targetField = new TapField("time", "time").tapType(new TapTime().withTimeZone(false));
        Object previousValue = codecRegistry.getCustomFromTapValueCodec(TapTimeValue.class).fromTapValue(value);

        Object converted = codecRegistry.getCustomFromTapValueCodecV2(TapTimeValue.class)
                .fromTapValue(value, targetField);

        Assertions.assertEquals(previousValue, converted);
    }

    @Test
    void oldTimezoneModeKeepsExistingConversionForZonedTimeTarget() {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setOldVersionTimezone(true);
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
        ReflectionTestUtils.invokeMethod(postgresConnector, "registerCapabilities", new ConnectorFunctions(), codecRegistry);

        DateTime source = new DateTime(LocalDateTime.of(2024, 2, 29, 9, 5, 1)
                .atZone(ZoneOffset.ofHoursMinutes(5, 30)));
        TapTimeValue value = new TapTimeValue(source);
        TapField targetField = new TapField("time", "time with time zone")
                .tapType(new TapTime().withTimeZone(true));
        Object previousValue = codecRegistry.getCustomFromTapValueCodec(TapTimeValue.class).fromTapValue(value);

        Object converted = codecRegistry.getCustomFromTapValueCodecV2(TapTimeValue.class)
                .fromTapValue(value, targetField);

        Assertions.assertEquals(previousValue, converted);
    }

    @Test
    void timeWithTimeZoneJdbCRoundTrip() throws Exception {
        String jdbcUrl = System.getenv("TAPDATA_POSTGRES_TEST_URL");
        Assumptions.assumeTrue(jdbcUrl != null && !jdbcUrl.isBlank(),
                "Set TAPDATA_POSTGRES_TEST_URL to run the PostgreSQL timetz round-trip test");

        Properties connectionProperties = new Properties();
        String username = System.getenv("TAPDATA_POSTGRES_TEST_USER");
        String password = System.getenv("TAPDATA_POSTGRES_TEST_PASSWORD");
        if (username != null && !username.isBlank()) connectionProperties.setProperty("user", username);
        if (password != null && !password.isBlank()) connectionProperties.setProperty("password", password);

        Class.forName("org.postgresql.Driver");
        try (Connection connection = DriverManager.getConnection(jdbcUrl, connectionProperties)) {
            boolean autoCommit = connection.getAutoCommit();
            connection.setAutoCommit(false);
            try {
                try (Statement statement = connection.createStatement()) {
                    statement.execute("CREATE TEMP TABLE tap12945_time_round_trip (zoned_time time with time zone, plain_time time without time zone) ON COMMIT DROP");
                }

                PostgresConnector postgresConnector = new PostgresConnector();
                PostgresConfig config = new PostgresConfig();
                config.setOldVersionTimezone(false);
                config.setZoneId(ZoneOffset.UTC);
                ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
                TapCodecsRegistry codecRegistry = new TapCodecsRegistry();
                ReflectionTestUtils.invokeMethod(postgresConnector, "registerCapabilities", new ConnectorFunctions(), codecRegistry);

                OffsetTime expectedZonedTime = OffsetTime.of(9, 5, 1, 123_456_000, ZoneOffset.ofHoursMinutes(5, 30));
                DateTime source = new DateTime(LocalDateTime.of(2024, 2, 29, 9, 5, 1, 123_456_000)
                        .atZone(expectedZonedTime.getOffset()));
                TapTimeValue value = new TapTimeValue(source);
                TapField zonedTarget = new TapField("zoned_time", "time with time zone")
                        .tapType(new TapTime().withTimeZone(true));
                TapField plainTarget = new TapField("plain_time", "time")
                        .tapType(new TapTime().withTimeZone(false));
                Object zonedValue = codecRegistry.getCustomFromTapValueCodecV2(TapTimeValue.class)
                        .fromTapValue(value, zonedTarget);
                Object plainValue = codecRegistry.getCustomFromTapValueCodecV2(TapTimeValue.class)
                        .fromTapValue(value, plainTarget);

                try (PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO tap12945_time_round_trip (zoned_time, plain_time) VALUES (?, ?)")) {
                    statement.setObject(1, zonedValue);
                    statement.setObject(2, plainValue);
                    Assertions.assertEquals(1, statement.executeUpdate());
                }
                try (Statement statement = connection.createStatement();
                     ResultSet resultSet = statement.executeQuery(
                             "SELECT zoned_time, plain_time FROM tap12945_time_round_trip")) {
                    Assertions.assertTrue(resultSet.next());
                    Assertions.assertEquals(expectedZonedTime, resultSet.getObject(1, OffsetTime.class));
                    Assertions.assertEquals(plainValue, resultSet.getObject(2, LocalTime.class));
                    Assertions.assertFalse(resultSet.next());
                }
            } finally {
                connection.rollback();
                connection.setAutoCommit(autoCommit);
            }
        }
    }

    @Test
    void testBuildLogicalFailoverSlotSqlForPg17Pgoutput() {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setLogPluginName("pgoutput");
        config.setLogicalSlotFailover(true);
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresVersion", "170011");

        String sql = ReflectionTestUtils.invokeMethod(postgresConnector,
                "buildCreateSlotSql", "tapdata_logical_failover_test");

        Assertions.assertEquals("SELECT pg_create_logical_replication_slot('tapdata_logical_failover_test','pgoutput',false,false,true)", sql);
    }

    @Test
    void testBuildLogicalSlotSqlKeepsLegacySignatureBeforePg17() {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setLogPluginName("pgoutput");
        config.setLogicalSlotFailover(true);
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresVersion", "160000");

        String sql = ReflectionTestUtils.invokeMethod(postgresConnector,
                "buildCreateSlotSql", "tapdata_logical_failover_test");

        Assertions.assertEquals("SELECT pg_create_logical_replication_slot('tapdata_logical_failover_test','pgoutput')", sql);
    }


    @Test
    void testQueryTableHash() throws SQLException {

        PostgresConnector postgresConnector = new PostgresConnector();
        TapConnectorContext connectorContext = Mockito.mock(TapConnectorContext.class);
        TapAdvanceFilter filter = new TapAdvanceFilter();
        TapTable table = new TapTable();
        LinkedHashMap<String, TapField> map = new LinkedHashMap<>();
        table.setNameFieldMap(map);
        JdbcContext jdbcContext = Mockito.mock(JdbcContext.class);
        ReflectionTestUtils.setField(postgresConnector,"jdbcContext",jdbcContext);
        CommonSqlMaker commonSqlMaker = new PostgresSqlMaker();
        ReflectionTestUtils.setField(postgresConnector,"commonSqlMaker",commonSqlMaker);
        doNothing().when(jdbcContext).query(Mockito.anyString(),Mockito.any());

        Consumer<TapHashResult<String>> consumer = new Consumer<TapHashResult<String>>() {
            @Override
            public void accept(TapHashResult<String> stringTapHashResult) {
                Assertions.assertTrue(stringTapHashResult == null);
            }
        };
        ReflectionTestUtils.invokeMethod(postgresConnector,"queryTableHash",connectorContext,filter,table,consumer);

    }


    @Test
    void testBuildHashSql() throws SQLException {

        PostgresConnector postgresConnector = new PostgresConnector();
        TapAdvanceFilter filter = new TapAdvanceFilter();
        TapTable table = new TapTable();
        LinkedHashMap<String, TapField> map = new LinkedHashMap<>();

        buildNumberTapField("real",map);
        buildNumberTapField("double",map);
        buildNumberTapField("numeric",map);
        buildNumberTapField("float",map);


        TapField stringTapField  = new TapField();
        stringTapField.setTapType(new TapString());
        stringTapField.setName("character");
        stringTapField.setDataType("character(6)");
        map.put("character",stringTapField);


        TapField booleanTapField  = new TapField();
        booleanTapField.setTapType(new TapBoolean());
        booleanTapField.setName("boolean");
        booleanTapField.setDataType("boolean");
        map.put("boolean",booleanTapField);

        TapField timeTapField  = new TapField();
        timeTapField.setTapType(new TapTime());
        timeTapField.setName("time");
        timeTapField.setDataType("time with time zone");
        map.put("time",timeTapField);

        TapField datetimeTapField  = new TapField();
        datetimeTapField.setTapType(new TapDateTime());
        datetimeTapField.setName("timestamp");
        datetimeTapField.setDataType("timestamp");
        map.put("timestamp",datetimeTapField);

        TapField binaryTapField  = new TapField();
        binaryTapField.setTapType(new TapBinary());
        binaryTapField.setName("bytea");
        binaryTapField.setDataType("bytea");
        map.put("bytea",binaryTapField);

        TapField intTapField  = new TapField();
        intTapField.setTapType(new TapNumber());
        intTapField.setName("bigint");
        intTapField.setDataType("bigint");
        map.put("int",intTapField);

        table.setNameFieldMap(map);
        JdbcContext jdbcContext = Mockito.mock(JdbcContext.class);
        ReflectionTestUtils.setField(postgresConnector,"jdbcContext",jdbcContext);
        CommonSqlMaker commonSqlMaker = new PostgresSqlMaker();
        ReflectionTestUtils.setField(postgresConnector,"commonSqlMaker",commonSqlMaker);

        String actualData =ReflectionTestUtils.invokeMethod(postgresConnector,"buildHashSql",filter,table);

        Assertions.assertTrue(actualData.contains("trunc(\"real\")"));
        Assertions.assertTrue(actualData.contains("trunc(\"double\")"));
        Assertions.assertTrue(actualData.contains("trunc(\"numeric\")"));
        Assertions.assertTrue(actualData.contains("trunc(\"float\")"));
        Assertions.assertTrue(actualData.contains("TRIM( \"character\" )"));
        Assertions.assertTrue(actualData.contains("CAST( \"boolean\" as int )"));
        Assertions.assertTrue(actualData.contains("SUBSTRING(cast(\"time\" as varchar) FROM 1 FOR 8)"));
        Assertions.assertTrue(!actualData.contains("bytea"));
        Assertions.assertTrue(actualData.contains("EXTRACT(epoch FROM CAST(date_trunc('second',\"timestamp\" ) AS TIMESTAMP))"));
        Assertions.assertTrue(actualData.contains("int"));


    }



    public void  buildNumberTapField(String name,LinkedHashMap<String, TapField> map){
        TapField numberTapField  = new TapField();
        numberTapField.setTapType(new TapNumber());
        numberTapField.setName(name);
        numberTapField.setDataType(name);
        map.put(name,numberTapField);
    }

    @Nested
    class GetHashSplitStringSqlTest {
        TapTable tapTable;
        PostgresConnector connector;

        @BeforeEach
        void setUp() {
            connector = mock(PostgresConnector.class);
            tapTable = new TapTable();
            tapTable.setNameFieldMap(new LinkedHashMap<>());
            doCallRealMethod().when(connector).getHashSplitStringSql(tapTable);
        }

        @Test
        void testEmptyField() {
            doCallRealMethod().when(connector).getHashSplitStringSql(tapTable);
            assertThrows(CoreException.class, () -> connector.getHashSplitStringSql(tapTable));
        }

        @Test
        void testNotPrimaryKeys() {
            tapTable.add(new TapField("ID", "INT"));
            tapTable.add(new TapField("TITLE", "VARCHAR(64)"));

            assertThrows(CoreException.class, () -> connector.getHashSplitStringSql(tapTable));
        }

        @Test
        void testTrue() {
            tapTable.add(new TapField("ID", "INT").primaryKeyPos(1));
            tapTable.add(new TapField("TITLE", "VARCHAR(64)"));

            assertNotNull(connector.getHashSplitStringSql(tapTable));
        }
    }

    @Test
    void testSplitTableForMultiDiscoverSchema() {
        PostgresConnector postgresConnector = new PostgresConnector();

        AtomicInteger counter = new AtomicInteger(0);

        List<DataMap> tables = Stream.generate(() -> {
            DataMap dataMap = new DataMap();
            dataMap.put("id", "integer");
            dataMap.put("name", "string");
            dataMap.put("tableType", counter.get() < 5 ? TableType.PARENT_TABLE : TableType.CHILD_TABLE);
            counter.incrementAndGet();
            return dataMap;
        }).limit(10).collect(Collectors.toList());
        postgresConnector.postgresVersion = "1";
        CopyOnWriteArraySet<List<DataMap>> result = postgresConnector.splitTableForMultiDiscoverSchema(tables, 1);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(2, result.size());

        postgresConnector.postgresVersion = "100001";
        result = postgresConnector.splitTableForMultiDiscoverSchema(tables, 1);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(2, result.size());

        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            postgresConnector.splitTableForMultiDiscoverSchema(tables, -1);
        });

        tables.clear();
        result = postgresConnector.splitTableForMultiDiscoverSchema(tables, 1);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(0, result.size());

    }

    @Test
    void testDiscoverPartitionInfoByParentName() throws SQLException {
        PostgresConnector postgresConnector = new PostgresConnector();

        PostgresPartitionContext postgresPartitionContext = mock(PostgresPartitionContext.class);
        postgresConnector.postgresPartitionContext = postgresPartitionContext;

        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        Consumer<Collection<TapPartitionResult>> consumer = (c) -> {};

        postgresConnector.discoverPartitionInfoByParentName(connectorContext, null, consumer);

        verify(postgresPartitionContext, times(1)).discoverPartitionInfoByParentName(any(), any(), any());

        postgresConnector.discoverPartitionInfo(Collections.emptyList());
        verify(postgresPartitionContext, times(1)).discoverPartitionInfo(anyList());
    }

    @Test
    void testCheckCdcSlaveConnectedKeepsCheckingWhenNoStandbyAvailable() throws Exception {
        PostgresConnector postgresConnector = new PostgresConnector();
        PostgresConfig config = new PostgresConfig();
        config.setCheckCdcSlave(true);
        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getBoolean(1)).thenReturn(false);
        doAnswer(invocation -> {
            ((ResultSetConsumer) invocation.getArgument(1)).accept(resultSet);
            return null;
        }).when(jdbcContext).queryWithNext(anyString(), any());
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Assertions.assertDoesNotThrow(() -> ReflectionTestUtils.invokeMethod(postgresConnector,
                "checkCdcSlaveConnected", (PhysicalWalLogMiner) null));

        ScheduledExecutorService executor = (ScheduledExecutorService) ReflectionTestUtils.getField(postgresConnector,
                "asyncCheckSlaveExecutor");
        Assertions.assertNotNull(executor);
        executor.shutdownNow();
    }

    @Test
    void testPhysicalSlavePreferredSkipsStaleTimelineSlave() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("primary", 5432,
                address("primary", 5432), address("stale-standby", 5433));
        postgresConnector.addProbe("primary", 5432, false, "00000006", 6);
        postgresConnector.addProbe("stale-standby", 5433, true, "00000005", 5);
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean switched = ReflectionTestUtils.invokeMethod(postgresConnector, "switchCdcConnectionToSlave");

        Assertions.assertFalse(Boolean.TRUE.equals(switched));
        Assertions.assertEquals("primary", config.getHost());
        Assertions.assertEquals(5432, config.getPort());
        verify(jdbcContext, never()).refresh();
    }

    @Test
    void testPhysicalSlavePreferredSwitchesOnlyToCurrentTimelineSlave() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("primary", 5432,
                address("primary", 5432), address("stale-standby", 5433), address("healthy-standby", 5434));
        postgresConnector.addProbe("primary", 5432, false, "00000006", 6);
        postgresConnector.addProbe("stale-standby", 5433, true, "00000005", 5);
        postgresConnector.addProbe("healthy-standby", 5434, true, "00000006", 6);
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean switched = ReflectionTestUtils.invokeMethod(postgresConnector, "switchCdcConnectionToSlave");

        Assertions.assertTrue(Boolean.TRUE.equals(switched));
        Assertions.assertEquals("healthy-standby", config.getHost());
        Assertions.assertEquals(5434, config.getPort());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredChoosesMoreReliableCurrentTimelineSlave() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("primary", 5432,
                address("primary", 5432), address("slower-standby", 5433), address("faster-standby", 5434));
        postgresConnector.addProbe("primary", 5432, false, "00000006", 6);
        postgresConnector.addProbe("slower-standby", 5433, true, "00000006", 6, "0/00001000");
        postgresConnector.addProbe("faster-standby", 5434, true, "00000006", 6, "0/00002000");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean switched = ReflectionTestUtils.invokeMethod(postgresConnector, "switchCdcConnectionToSlave");

        Assertions.assertTrue(Boolean.TRUE.equals(switched));
        Assertions.assertEquals("faster-standby", config.getHost());
        Assertions.assertEquals(5434, config.getPort());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredSwitchesAwayFromCurrentStaleStandbyOnStartup() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("stale-standby", 5433,
                address("primary", 5432), address("stale-standby", 5433), address("healthy-standby", 5434));
        postgresConnector.addProbe("primary", 5432, false, "00000006", 6);
        postgresConnector.addProbe("stale-standby", 5433, true, "00000005", 5, "0/00003000");
        postgresConnector.addProbe("healthy-standby", 5434, true, "00000006", 6, "0/00002000");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean switched = ReflectionTestUtils.invokeMethod(postgresConnector,
                "ensureCdcConnectedToSlave", (PhysicalWalLogMiner) null);

        Assertions.assertTrue(Boolean.TRUE.equals(switched));
        Assertions.assertEquals("healthy-standby", config.getHost());
        Assertions.assertEquals(5434, config.getPort());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredWouldSelectOnlyVisibleOldTimelineWithoutKnownFloor() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("qvewldbs11", 5432,
                address("qvewldbs12", 5432));
        postgresConnector.addProbe("qvewldbs12", 5432, true, "000000BB", 187, "163/D556D518");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean switched = ReflectionTestUtils.invokeMethod(postgresConnector,
                "ensureCdcConnectedToSlave", 0);

        Assertions.assertTrue(Boolean.TRUE.equals(switched));
        Assertions.assertEquals("qvewldbs12", config.getHost());
        Assertions.assertEquals(5432, config.getPort());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredDoesNotRegressBelowMinerKnownTimeline() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("qvewldbs11", 5432,
                address("qvewldbs12", 5432));
        postgresConnector.addProbe("qvewldbs12", 5432, true, "000000BB", 187, "163/D556D518");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean switched = ReflectionTestUtils.invokeMethod(postgresConnector,
                "ensureCdcConnectedToSlave", 188);

        Assertions.assertFalse(Boolean.TRUE.equals(switched));
        Assertions.assertEquals("qvewldbs11", config.getHost());
        Assertions.assertEquals(5432, config.getPort());
        verify(jdbcContext, never()).refresh();
    }

    @Test
    void testPhysicalSlavePreferredKeepsObservedTimelineFloorAcrossMinerRetry() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("qvewldbs13", 5432,
                address("qvewldbs11", 5432), address("qvewldbs12", 5432));
        postgresConnector.addProbe("qvewldbs11", 5432, true, "000000BC", 188, "163/D556D518");
        postgresConnector.addProbe("qvewldbs12", 5432, true, "000000BB", 187, "163/D556D518");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        Boolean firstSwitch = ReflectionTestUtils.invokeMethod(postgresConnector,
                "ensureCdcConnectedToSlave", 0);

        Assertions.assertTrue(Boolean.TRUE.equals(firstSwitch));
        Assertions.assertEquals("qvewldbs11", config.getHost());
        Assertions.assertEquals(5432, config.getPort());

        config.setHost("qvewldbs11");
        postgresConnector.removeProbe("qvewldbs11", 5432);

        Boolean retrySwitch = ReflectionTestUtils.invokeMethod(postgresConnector,
                "ensureCdcConnectedToSlave", 0);

        Assertions.assertFalse(Boolean.TRUE.equals(retrySwitch));
        Assertions.assertEquals("qvewldbs11", config.getHost());
        Assertions.assertEquals(5432, config.getPort());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredReplacesAsyncCheckExecutorOnRetry() throws Exception {
        TimelineProbePostgresConnector postgresConnector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("qvewldbs11", 5432,
                address("qvewldbs11", 5432));
        config.setCheckCdcSlave(true);
        postgresConnector.addProbe("qvewldbs11", 5432, true, "000000BC", 188, "163/D556D518");

        ReflectionTestUtils.setField(postgresConnector, "postgresConfig", config);
        ReflectionTestUtils.setField(postgresConnector, "postgresJdbcContext", mock(PostgresJdbcContext.class));
        ReflectionTestUtils.setField(postgresConnector, "tapLogger", mock(Log.class));

        ReflectionTestUtils.invokeMethod(postgresConnector, "checkCdcSlaveConnected", (PhysicalWalLogMiner) null);
        ScheduledExecutorService first = (ScheduledExecutorService) ReflectionTestUtils.getField(postgresConnector,
                "asyncCheckSlaveExecutor");
        Assertions.assertNotNull(first);

        ReflectionTestUtils.invokeMethod(postgresConnector, "checkCdcSlaveConnected", (PhysicalWalLogMiner) null);
        ScheduledExecutorService second = (ScheduledExecutorService) ReflectionTestUtils.getField(postgresConnector,
                "asyncCheckSlaveExecutor");

        Assertions.assertNotNull(second);
        Assertions.assertNotSame(first, second);
        Assertions.assertTrue(first.isShutdown());
        second.shutdownNow();
    }

    @Test
    void testPhysicalSlavePreferredKeepsHealthyStandbyAcrossProbesAndRetries() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("current", 5433,
                address("other", 5434), address("current", 5433), address("primary", 5432));
        config.setCheckCdcSlave(true);
        connector.addProbe("primary", 5432, false, "00000006", 6);
        connector.addProbe("current", 5433, true, "00000006", 6, "0/00001000");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);
        PostgresTest postgresTest = mock(PostgresTest.class);
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(connector, "postgresTest", postgresTest);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));

        for (String readableLsn : new String[]{"0/00002000", "0/00003000", "0/00001000"}) {
            connector.addProbe("other", 5434, true, "00000006", 6, readableLsn);
            Boolean switched = ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 6);
            Assertions.assertFalse(Boolean.TRUE.equals(switched));
            ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
            Assertions.assertEquals("current", config.getHost());
            Assertions.assertEquals(5433, config.getPort());
        }
        verify(jdbcContext, never()).refresh();
        verify(postgresTest, never()).testHostPortForMasterSlave(anyBoolean());
    }

    @Test
    void testPhysicalSlavePreferredSwitchesPromotedNodeOnlyOnce() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("promoted", 5432,
                address("promoted", 5432), address("standby", 5433));
        config.setCheckCdcSlave(true);
        connector.addProbe("promoted", 5432, false, "00000007", 7);
        connector.addProbe("standby", 5433, true, "00000007", 7, "0/00002000");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));

        Assertions.assertEquals(Boolean.TRUE,
                ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 6));
        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
        Assertions.assertEquals(Boolean.FALSE,
                ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 7));
        Assertions.assertEquals("standby", config.getHost());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredRetryRejectsStaleFirstAddress() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("stale", 5433,
                address("stale", 5433), address("healthy", 5434), address("primary", 5432));
        config.setCheckCdcSlave(true);
        connector.addProbe("primary", 5432, false, "00000007", 7);
        connector.addProbe("stale", 5433, true, "00000006", 6, "0/00003000");
        connector.addProbe("healthy", 5434, true, "00000007", 7, "0/00002000");
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));

        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");

        Assertions.assertEquals("healthy", config.getHost());
        Assertions.assertEquals(5434, config.getPort());
    }

    @Test
    void testPhysicalSlavePreferredDoesNotPinUnavailableStandby() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("unavailable", 5433,
                address("unavailable", 5433), address("healthy", 5434));
        connector.addProbe("healthy", 5434, true, "00000007", 7, "0/00002000");
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));

        Assertions.assertEquals(Boolean.TRUE,
                ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 7));
        Assertions.assertEquals("healthy", config.getHost());
        verify(jdbcContext, times(1)).refresh();
    }

    @Test
    void testPhysicalSlavePreferredRetryFallsBackToPrimaryWhenStandbysAreStale() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("primary", 5432,
                address("stale", 5433), address("primary", 5432));
        config.setCheckCdcSlave(true);
        connector.addProbe("primary", 5432, false, "00000007", 7);
        connector.addProbe("stale", 5433, true, "00000006", 6, "0/00003000");
        PostgresTest postgresTest = mock(PostgresTest.class);
        PostgresJdbcContext jdbcContext = mock(PostgresJdbcContext.class);
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresTest", postgresTest);
        ReflectionTestUtils.setField(connector, "postgresJdbcContext", jdbcContext);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));

        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
        Assertions.assertEquals(Boolean.FALSE,
                ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 7));

        verify(postgresTest).testHostPortForMasterSlave(true);
        verify(jdbcContext, never()).refresh();
        Assertions.assertEquals("primary", config.getHost());
    }

    @Test
    void testFreshStartupSelectsHealthyStandbyWithoutRecovery() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("standby", 5433,
                address("standby", 5433), address("primary", 5432));
        config.setCheckCdcSlave(true);
        connector.addProbe("standby", 5433, true, "00000007", 7);
        connector.addProbe("primary", 5432, false, "00000007", 7);
        PostgresTest postgresTest = mock(PostgresTest.class);
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresTest", postgresTest);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));
        ReflectionTestUtils.invokeMethod(connector, "preparePhysicalRecovery");
        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
        Assertions.assertEquals("standby", config.getHost());
        verify(postgresTest, never()).testHostPortForMasterSlave(true);
    }

    @Test
    void testPlannedStandbyHandoffDoesNotRestartPrimaryRecovery() throws Exception {
        TimelineProbePostgresConnector connector = new TimelineProbePostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("primary", 5432,
                address("standby", 5433), address("primary", 5432));
        config.setCheckCdcSlave(true);
        connector.addProbe("standby", 5433, true, "00000007", 7, "0/00003000");
        connector.addProbe("primary", 5432, false, "00000007", 7);
        PostgresTest postgresTest = mock(PostgresTest.class);
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresTest", postgresTest);
        ReflectionTestUtils.setField(connector, "postgresJdbcContext", mock(PostgresJdbcContext.class));
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));
        PhysicalWalLogMiner miner = new PhysicalWalLogMiner(mock(PostgresJdbcContext.class), mock(Log.class));
        PhysicalWalLogMiner.RecoveryState state =
                (PhysicalWalLogMiner.RecoveryState)
                        ReflectionTestUtils.getField(connector, "physicalRecoveryState");
        Assertions.assertEquals(Boolean.TRUE,
                ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 7));
        ReflectionTestUtils.invokeMethod(connector, "requestSlaveReconnect", miner);
        ReflectionTestUtils.invokeMethod(connector, "preparePhysicalRecovery");
        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
        Assertions.assertFalse(state.isRecovering());
        Assertions.assertEquals("standby", config.getHost());
        Assertions.assertEquals(5433, config.getPort());
        Assertions.assertEquals(Boolean.FALSE,
                ReflectionTestUtils.invokeMethod(connector, "ensureCdcConnectedToSlave", 7));
        ReflectionTestUtils.invokeMethod(connector, "preparePhysicalRecovery");
        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
        Assertions.assertFalse(state.isRecovering());
        Assertions.assertEquals("standby", config.getHost());
        verify(postgresTest, never()).testHostPortForMasterSlave(true);
    }

    @Test
    void testPlannedStandbyHandoffDoesNotClearConcurrentRecovery() throws Exception {
        PostgresConnector connector = new PostgresConnector();
        PostgresConfig config = physicalMasterSlaveConfig("standby", 5433,
                address("standby", 5433), address("primary", 5432));
        config.setCheckCdcSlave(true);
        PostgresTest postgresTest = mock(PostgresTest.class);
        when(postgresTest.testHostPortForMasterSlave(true)).thenAnswer(invocation -> {
            config.setHost("primary");
            config.setPort(5432);
            return true;
        });
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresTest", postgresTest);
        PhysicalWalLogMiner.RecoveryState state = (PhysicalWalLogMiner.RecoveryState)
                ReflectionTestUtils.getField(connector, "physicalRecoveryState");
        PhysicalWalLogMiner miner = new PhysicalWalLogMiner(mock(PostgresJdbcContext.class), mock(Log.class));
        ReflectionTestUtils.invokeMethod(connector, "requestSlaveReconnect", miner);
        state.begin();
        ReflectionTestUtils.invokeMethod(connector, "preparePhysicalRecovery");
        ReflectionTestUtils.invokeMethod(connector, "selectCdcNode");
        Assertions.assertTrue(state.isRecovering());
        Assertions.assertEquals("primary", config.getHost());
        verify(postgresTest).testHostPortForMasterSlave(true);
    }

    private static PostgresConfig physicalMasterSlaveConfig(String host, int port,
                                                           LinkedHashMap<String, Integer>... addresses) {
        PostgresConfig config = new PostgresConfig();
        config.setDeploymentMode("master-slave");
        config.setLogPluginName("physical");
        config.setHost(host);
        config.setPort(port);
        ArrayList<LinkedHashMap<String, Integer>> list = new ArrayList<>();
        Collections.addAll(list, addresses);
        config.setMasterSlaveAddress(list);
        return config;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static LinkedHashMap<String, Integer> address(String host, int port) {
        LinkedHashMap address = new LinkedHashMap();
        address.put("host", host);
        address.put("port", port);
        return address;
    }

    private static class TimelineProbePostgresConnector extends PostgresConnector {
        private final Map<String, PostgresJdbcContext> probes = new HashMap<>();

        private void addProbe(String host, int port, boolean inRecovery, String timelineWalFileHex, int controlTimeline)
                throws SQLException {
            addProbe(host, port, inRecovery, timelineWalFileHex, controlTimeline, timelineWalFileHex);
        }

        private void addProbe(String host, int port, boolean inRecovery, String timelineWalFileHex, int controlTimeline,
                              String readableLsn) throws SQLException {
            PostgresJdbcContext context = mock(PostgresJdbcContext.class);
            doAnswer(invocation -> {
                String sql = invocation.getArgument(0);
                ResultSetConsumer consumer = invocation.getArgument(1);
                ResultSet resultSet = mock(ResultSet.class);
                if (sql.contains("pg_stat_wal_receiver")) {
                    when(resultSet.getInt(1)).thenReturn(inRecovery ? controlTimeline : 0);
                } else if (sql.contains("pg_walfile_name")) {
                    when(resultSet.getString(1)).thenReturn(timelineWalFileHex);
                } else if (sql.contains("pg_control_checkpoint()")) {
                    when(resultSet.getInt(1)).thenReturn(controlTimeline);
                } else if (sql.contains("pg_last_wal_replay_lsn()") || sql.contains("pg_current_wal_flush_lsn()")) {
                    when(resultSet.getString(1)).thenReturn(readableLsn);
                } else if (sql.contains("pg_is_in_recovery()")) {
                    when(resultSet.getBoolean(1)).thenReturn(inRecovery);
                }
                consumer.accept(resultSet);
                return null;
            }).when(context).queryWithNext(anyString(), any(ResultSetConsumer.class));
            probes.put(host + ":" + port, context);
        }

        private void removeProbe(String host, int port) {
            probes.remove(host + ":" + port);
        }

        @Override
        protected PostgresJdbcContext newPostgresJdbcContext(PostgresConfig config) {
            return probes.get(config.getHost() + ":" + config.getPort());
        }
    }
}
