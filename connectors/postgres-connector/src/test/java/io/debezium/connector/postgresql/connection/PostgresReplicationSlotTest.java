package io.debezium.connector.postgresql.connection;

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.jdbc.JdbcConnectionException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PostgresReplicationSlotTest {
    @Test
    void missingSlotDuringReplicationInitializationMustNotBeRecreated() throws Exception {
        PostgresConnectorConfig config = new PostgresConnectorConfig(Configuration.create()
                .with("database.server.name", "slot_test")
                .with("database.tapdata.require.existing.slot", true)
                .build());
        PostgresReplicationConnection connection = spy((PostgresReplicationConnection)
                ReplicationConnection.builder(config.jdbcConfig()).withSlot("lost_slot").build());
        doReturn(ServerInfo.ReplicationSlot.INVALID).when(connection).getSlotInfo();
        doThrow(new AssertionError("Unexpected slot creation")).when(connection).createReplicationSlot();

        JdbcConnectionException error = assertThrows(JdbcConnectionException.class, connection::initReplicationSlot);
        assertTrue(error.getCause().getMessage().contains("PG410008: Missing replication slot lost_slot"));
        verify(connection, never()).createReplicationSlot();
    }
}
