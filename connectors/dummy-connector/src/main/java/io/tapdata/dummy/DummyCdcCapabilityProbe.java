package io.tapdata.dummy;

import io.tapdata.dummy.constants.RecordOperators;
import io.tapdata.dummy.po.DummyConfig;
import io.tapdata.dummy.utils.TypeMappingUtils;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.DELETE;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.SCHEMA_VERSION;
import static io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult.UPDATE;

final class DummyCdcCapabilityProbe {
    private DummyCdcCapabilityProbe() {
    }

    static CdcEventCapabilitiesResult probe(TapConnectorContext context, CdcEventCapabilitiesRequest request) {
        CdcEventCapability unknown = new CdcEventCapability(CdcEventEmission.UNKNOWN, CdcBeforeImage.UNKNOWN);
        Map<String, CdcEventCapability> unavailable = new LinkedHashMap<>();
        unavailable.put(UPDATE, unknown);
        unavailable.put(DELETE, unknown);
        if (!CdcEventCapabilitiesRequest.STREAM_READ.equals(request.getReadVariant())
                || context.getConnectionConfig() == null || request.getTableIds().isEmpty()) {
            return new CdcEventCapabilitiesResult(SCHEMA_VERSION, unavailable, Collections.emptyMap());
        }

        // Heartbeat initialization writes connId. Both modes use the same read-only schema and operator parser.
        DummyConfig config = new DummyConfig(context.getConnectionConfig());
        List<TapTable> schemas = config.getSchemas();
        if (schemas.isEmpty() || !request.getTableIds().contains(schemas.get(0).getName())) {
            return new CdcEventCapabilitiesResult(SCHEMA_VERSION, unavailable, Collections.emptyMap());
        }
        Set<RecordOperators> operators = config.getIncrementalTypes();
        boolean insert = operators.contains(RecordOperators.Insert);
        boolean update = operators.contains(RecordOperators.Update);
        boolean delete = operators.contains(RecordOperators.Delete);
        TapTable schema = schemas.get(0);
        // DELETE alone needs a serial counter from a prior initial read, which a cold binding cannot prove.
        boolean needsCounter = delete && !insert && !update && schema.getNameFieldMap().values().stream()
                .anyMatch(field -> field.getDefaultValue() == null
                        && TypeMappingUtils.getType(field.getDataType()) == TypeMappingUtils.getType("serial"));
        // Offsets only track counters. Each iteration starts with a fresh insert or independent synthetic values.
        Map<String, CdcEventCapability> events = new LinkedHashMap<>();
        events.put(UPDATE, capability(update, insert));
        // After an update the generator still copies the insert, not the updated row.
        events.put(DELETE, needsCounter ? unknown : capability(delete, insert && !update));
        Map<String, Map<String, CdcEventCapability>> overrides = new LinkedHashMap<>();
        for (String table : request.getTableIds()) {
            if (!schema.getName().equals(table)) {
                overrides.put(table, unavailable);
            }
        }
        return new CdcEventCapabilitiesResult(SCHEMA_VERSION, events, overrides);
    }

    private static CdcEventCapability capability(boolean enabled, boolean followsInsert) {
        return new CdcEventCapability(enabled ? CdcEventEmission.SUPPORTED : CdcEventEmission.UNSUPPORTED,
                enabled && followsInsert ? CdcBeforeImage.FULL : CdcBeforeImage.UNKNOWN);
    }
}
