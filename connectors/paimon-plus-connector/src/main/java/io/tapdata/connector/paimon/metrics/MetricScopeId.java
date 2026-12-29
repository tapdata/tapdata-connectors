package io.tapdata.connector.paimon.metrics;

import java.util.Objects;

public final class MetricScopeId {
    public static final String SERVICE = "<service>";
    private final String serviceInstanceId;
    private final String warehouseHash;
    private final String tableKey;
    private final long generationId;

    public MetricScopeId(String service, String warehouse, String table, long generation) {
        if (service.trim().isEmpty()
                || !isHex12(warehouse)
                || (SERVICE.equals(table)
                        ? generation != 0
                        : generation < 1 || table.indexOf('.') < 1 || table.endsWith("."))) {
            throw new IllegalArgumentException("Invalid metric scope");
        }
        serviceInstanceId = service;
        warehouseHash = warehouse;
        tableKey = table;
        generationId = generation;
    }

    static boolean isHex12(String value) {
        if (value == null || value.length() != 12) return false;
        for (int i = 0; i < 12; i++) {
            char c = value.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return false;
        }
        return true;
    }

    public String serviceInstanceId() {
        return serviceInstanceId;
    }

    public String warehouseHash() {
        return warehouseHash;
    }

    public String tableKey() {
        return tableKey;
    }

    public long generationId() {
        return generationId;
    }

    @Override
    public int hashCode() {
        return Objects.hash(serviceInstanceId, warehouseHash, tableKey, generationId);
    }

    @Override
    public boolean equals(Object value) {
        if (!(value instanceof MetricScopeId)) return false;
        MetricScopeId other = (MetricScopeId) value;
        return generationId == other.generationId
                && tableKey.equals(other.tableKey)
                && warehouseHash.equals(other.warehouseHash)
                && serviceInstanceId.equals(other.serviceInstanceId);
    }
}
