package io.tapdata.connector.iceberg.service;

import io.tapdata.entity.event.control.ControlEvent;
import io.tapdata.entity.event.ddl.TapDDLEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/**
 * Orchestration service for the Iceberg target connector.
 *
 * <p>Initial skeleton created in Phase 1 (T004); full implementation follows in Phase 2+.
 */
public class IcebergService {

    private final TapConnectionContext connectionContext;

    public IcebergService(TapConnectionContext connectionContext) {
        this.connectionContext = connectionContext;
    }

    public void start() throws Exception {
        // Implemented in Phase 2+
    }

    public void stop() throws Exception {
        // Implemented in Phase 10
    }

    public void closeQuietly() {
        try {
            stop();
        } catch (Exception ignored) {
            // ignored during connection test cleanup
        }
    }

    public void connectionTest(Consumer<TestItem> consumer) throws Exception {
        // Implemented in Phase 8
    }

    public int tableCount() {
        return 0;
    }

    public List<TapTable> discoverTables(List<String> tables) {
        return Collections.emptyList();
    }

    public WriteListResult<TapRecordEvent> writeRecords(
            TapConnectorContext connectorContext,
            List<TapRecordEvent> tapRecordEvents,
            TapTable table)
            throws Exception {
        throw new UnsupportedOperationException("Not implemented yet");
    }

    public CreateTableOptions createTable(
            TapConnectorContext connectorContext, TapCreateTableEvent event) throws Exception {
        throw new UnsupportedOperationException("Not implemented yet");
    }

    public void dropTable(TapConnectorContext connectorContext, TapDropTableEvent event)
            throws Exception {
        throw new UnsupportedOperationException("Not implemented yet");
    }

    public void clearTable(TapConnectorContext connectorContext, TapClearTableEvent event)
            throws Exception {
        throw new UnsupportedOperationException("Not implemented yet");
    }

    public void createIndex(
            TapConnectorContext connectorContext, TapTable table, TapCreateIndexEvent event) {
        // Accepted and ignored (no-op)
    }

    public void processControl(TapConnectorContext connectorContext, ControlEvent controlEvent)
            throws Exception {
        // Implemented in Phase 2+
    }

    public void afterInitialSync(TapConnectorContext connectorContext, TapTable table)
            throws Exception {
        // Implemented in Phase 3
    }

    public void handleUnsupportedDdl(TapConnectorContext connectorContext, TapDDLEvent event) {
        throw new UnsupportedOperationException("Not implemented yet");
    }
}
