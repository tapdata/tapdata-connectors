package io.tapdata.connector.iceberg;

import io.tapdata.base.ConnectorBase;
import io.tapdata.connector.iceberg.schema.TapTypeMapper;
import io.tapdata.connector.iceberg.service.IcebergService;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.control.ControlEvent;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapYearValue;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions;

import java.util.List;
import java.util.function.Consumer;

/**
 * Tapdata target connector for Apache Iceberg (format versions V1 / V2 / V3).
 *
 * <p>Only registers target capabilities and delegates all logic to {@link IcebergService}.
 */
@TapConnectorClass("spec.json")
public class IcebergConnector extends ConnectorBase {

    private IcebergService icebergService;

    @Override
    public void onStart(TapConnectionContext connectionContext) throws Throwable {
        icebergService = new IcebergService(connectionContext);
        icebergService.start();
    }

    @Override
    public void onStop(TapConnectionContext connectionContext) throws Throwable {
        if (icebergService != null) {
            try {
                icebergService.stop();
            } finally {
                icebergService = null;
            }
        }
    }

    @Override
    public ConnectionOptions connectionTest(
            TapConnectionContext connectionContext, Consumer<TestItem> consumer) throws Throwable {
        ConnectionOptions options = ConnectionOptions.create();
        IcebergService service = new IcebergService(connectionContext);
        try {
            service.connectionTest(consumer);
        } finally {
            service.closeQuietly();
        }
        return options;
    }

    @Override
    public int tableCount(TapConnectionContext connectionContext) throws Throwable {
        return requireService().tableCount();
    }

    @Override
    public void discoverSchema(
            TapConnectionContext connectionContext,
            List<String> tables,
            int tableSize,
            Consumer<List<TapTable>> consumer)
            throws Throwable {
        List<TapTable> discovered = requireService().discoverTables(tables);
        if (discovered == null || discovered.isEmpty()) {
            return;
        }
        if (tableSize <= 0 || discovered.size() <= tableSize) {
            consumer.accept(discovered);
            return;
        }
        for (int start = 0; start < discovered.size(); start += tableSize) {
            consumer.accept(discovered.subList(start, Math.min(start + tableSize, discovered.size())));
        }
    }

    @Override
    public void registerCapabilities(
            ConnectorFunctions connectorFunctions, TapCodecsRegistry codecRegistry) {
        // Target write and table lifecycle capabilities (no read capabilities registered)
        connectorFunctions.supportWriteRecord(this::writeRecord);
        connectorFunctions.supportCreateTableV2(this::createTable);
        connectorFunctions.supportDropTable(this::dropTable);
        connectorFunctions.supportClearTable(this::clearTable);
        connectorFunctions.supportProcessControlFunction(this::processControl);
        connectorFunctions.supportAfterInitialSync(this::afterInitialSync);

        // Index creation is accepted and ignored (no-op)
        connectorFunctions.supportCreateIndex(this::createIndex);

        // Explicit field-level DDL interception: fail-fast with ICEBERG_DDL_UNSUPPORTED (FR-024)
        connectorFunctions.supportNewFieldFunction(this::rejectNewField);
        connectorFunctions.supportDropFieldFunction(this::rejectDropField);
        connectorFunctions.supportAlterFieldNameFunction(this::rejectAlterFieldName);
        connectorFunctions.supportAlterFieldAttributesFunction(this::rejectAlterFieldAttributes);

        registerCodecs(codecRegistry);
    }

    private void registerCodecs(TapCodecsRegistry codecRegistry) {
        // Do NOT flatten TapArrayValue / TapMapValue into JSON strings so structured Iceberg
        // list/map/struct columns preserve structured values; only TapRawValue serializes to text.
        codecRegistry.registerFromTapValue(
                TapRawValue.class,
                raw -> raw != null && raw.getValue() != null ? toJson(raw.getValue()) : null);
        codecRegistry.registerFromTapValue(TapYearValue.class, value -> {
            DateTime year = validDateTime(value == null ? null : value.getValue());
            return year == null ? null : TapTypeMapper.extractYear(year);
        });
        codecRegistry.registerFromTapValue(
                TapDateValue.class, value -> validDateTime(value == null ? null : value.getValue()));
        codecRegistry.registerFromTapValue(
                TapTimeValue.class, value -> validDateTime(value == null ? null : value.getValue()));
        codecRegistry.registerFromTapValue(
                TapDateTimeValue.class, value -> validDateTime(value == null ? null : value.getValue()));
    }

    private static DateTime validDateTime(DateTime value) {
        return value == null || value.isContainsIllegal() ? null : value;
    }

    private void writeRecord(
            TapConnectorContext connectorContext,
            List<TapRecordEvent> tapRecordEvents,
            TapTable table,
            Consumer<WriteListResult<TapRecordEvent>> writeListResultConsumer)
            throws Throwable {
        WriteListResult<TapRecordEvent> result =
                requireService().writeRecords(connectorContext, tapRecordEvents, table);
        writeListResultConsumer.accept(result);
    }

    private CreateTableOptions createTable(
            TapConnectorContext connectorContext, TapCreateTableEvent createTableEvent)
            throws Throwable {
        return requireService().createTable(connectorContext, createTableEvent);
    }

    private void dropTable(TapConnectorContext connectorContext, TapDropTableEvent dropTableEvent)
            throws Throwable {
        requireService().dropTable(connectorContext, dropTableEvent);
    }

    private void clearTable(
            TapConnectorContext connectorContext, TapClearTableEvent clearTableEvent)
            throws Throwable {
        requireService().clearTable(connectorContext, clearTableEvent);
    }

    private void createIndex(
            TapConnectorContext connectorContext,
            TapTable table,
            TapCreateIndexEvent createIndexEvent)
            throws Throwable {
        requireService().createIndex(connectorContext, table, createIndexEvent);
    }

    private void processControl(
            TapConnectorContext connectorContext, ControlEvent controlEvent) throws Throwable {
        requireService().processControl(connectorContext, controlEvent);
    }

    private void afterInitialSync(TapConnectorContext connectorContext, TapTable table)
            throws Throwable {
        requireService().afterInitialSync(connectorContext, table);
    }

    private void rejectNewField(
            TapConnectorContext connectorContext, TapNewFieldEvent event) throws Throwable {
        requireService().handleUnsupportedDdl(connectorContext, event);
    }

    private void rejectDropField(
            TapConnectorContext connectorContext, TapDropFieldEvent event) throws Throwable {
        requireService().handleUnsupportedDdl(connectorContext, event);
    }

    private void rejectAlterFieldName(
            TapConnectorContext connectorContext, TapAlterFieldNameEvent event) throws Throwable {
        requireService().handleUnsupportedDdl(connectorContext, event);
    }

    private void rejectAlterFieldAttributes(
            TapConnectorContext connectorContext, TapAlterFieldAttributesEvent event)
            throws Throwable {
        requireService().handleUnsupportedDdl(connectorContext, event);
    }

    private IcebergService requireService() {
        if (icebergService == null) {
            throw new IllegalStateException("IcebergService is not initialized");
        }
        return icebergService;
    }
}
