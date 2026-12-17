package io.tapdata.connector.iceberg;

import io.tapdata.base.ConnectorBase;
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
import io.tapdata.connector.iceberg.schema.TapTypeMapper;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapdata.entity.schema.value.TapDateValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.schema.value.TapTimeValue;
import io.tapdata.entity.schema.value.TapYearValue;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalTime;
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
        if (discovered != null && !discovered.isEmpty()) {
            consumer.accept(discovered);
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
                "STRING",
                raw -> raw != null && raw.getValue() != null ? toJson(raw.getValue()) : null);
        codecRegistry.registerFromTapValue(
                TapYearValue.class,
                "INT",
                yearVal -> {
                    if (yearVal == null) {
                        return null;
                    }
                    Object origin = yearVal.getOriginValue();
                    if (origin instanceof Number) {
                        return ((Number) origin).intValue();
                    }
                    if (origin instanceof Date) {
                        return ((Date) origin).toLocalDate().getYear();
                    }
                    DateTime dt = yearVal.getValue();
                    if (dt == null || dt.isContainsIllegal()) {
                        return null;
                    }
                    return TapTypeMapper.extractYear(dt);
                });
        codecRegistry.registerFromTapValue(
                TapDateValue.class,
                "DATE",
                dateVal -> {
                    if (dateVal == null) {
                        return null;
                    }
                    Object origin = dateVal.getOriginValue();
                    if (origin instanceof Date) {
                        return ((Date) origin).toLocalDate();
                    }
                    if (origin instanceof LocalDate) {
                        return origin;
                    }
                    return dateVal.getValue();
                });
        codecRegistry.registerFromTapValue(
                TapTimeValue.class,
                "TIME",
                timeVal -> {
                    if (timeVal == null) {
                        return null;
                    }
                    Object origin = timeVal.getOriginValue();
                    if (origin instanceof Time) {
                        return ((Time) origin).toLocalTime();
                    }
                    if (origin instanceof LocalTime) {
                        return origin;
                    }
                    return timeVal.getValue();
                });
        codecRegistry.registerFromTapValue(
                TapDateTimeValue.class,
                "TIMESTAMP",
                dtVal -> {
                    if (dtVal == null) {
                        return null;
                    }
                    Object origin = dtVal.getOriginValue();
                    if (origin instanceof Timestamp) {
                        return origin;
                    }
                    return dtVal.getValue();
                });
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
