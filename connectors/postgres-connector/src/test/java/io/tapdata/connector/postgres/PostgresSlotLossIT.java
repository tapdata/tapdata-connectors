package io.tapdata.connector.postgres;

import io.tapdata.connector.postgres.cdc.offset.PostgresOffset;
import io.tapdata.connector.postgres.config.PostgresConfig;
import io.tapdata.entity.logger.Log;
import io.tapdata.exception.TapCodeException;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@EnabledIfEnvironmentVariable(named = "TAP_TEST_POSTGRES_URL", matches = ".+")
class PostgresSlotLossIT {
    @Test
    void customSlotCanStartFreshButCannotResumeAcrossAGap() throws Exception {
        String url = System.getenv("TAP_TEST_POSTGRES_URL");
        String name = "slot_test_" + UUID.randomUUID().toString().replace("-", "");
        PostgresJdbcContext jdbc = mock(PostgresJdbcContext.class, CALLS_REAL_METHODS);
        doAnswer(call -> {
            Connection connection = new org.postgresql.Driver().connect(url, new java.util.Properties());
            connection.setAutoCommit(false);
            return connection;
        }).when(jdbc).getConnection();
        PostgresConfig config = new PostgresConfig();
        config.setLogPluginName("pgoutput");
        config.setCustomSlotName(name);
        PostgresConnector connector = new PostgresConnector();
        ReflectionTestUtils.setField(connector, "postgresConfig", config);
        ReflectionTestUtils.setField(connector, "postgresJdbcContext", jdbc);
        ReflectionTestUtils.setField(connector, "slotName", name);
        ReflectionTestUtils.setField(connector, "tapLogger", mock(Log.class));
        TapConnectorContext context = mock(TapConnectorContext.class);
        PostgresOffset offset = new PostgresOffset();
        String drop = "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='" + name + "'";
        try (Connection db = new org.postgresql.Driver().connect(url, new java.util.Properties()); Statement sql = db.createStatement()) {
            try {
                ReflectionTestUtils.invokeMethod(connector, "buildSlot", context, true, offset);
                try (ResultSet rs = sql.executeQuery("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='" + name + "'")) {
                    assertTrue(rs.next());
                    offset.setSourceOffset(rs.getString(1));
                }
                ReflectionTestUtils.invokeMethod(connector, "buildSlot", context, true, offset);
                sql.execute(drop);
                sql.execute("SELECT pg_logical_emit_message(false, 'slot_loss', 'gap')");
                assertThrows(TapCodeException.class, () ->
                        ReflectionTestUtils.invokeMethod(connector, "buildSlot", context, true, offset));
                try (ResultSet rs = sql.executeQuery("SELECT 1 FROM pg_replication_slots WHERE slot_name='" + name + "'")) {
                    assertFalse(rs.next());
                }
            } finally {
                sql.execute(drop);
            }
        }
    }
}
