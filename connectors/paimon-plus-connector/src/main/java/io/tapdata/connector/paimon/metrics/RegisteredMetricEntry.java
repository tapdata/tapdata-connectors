package io.tapdata.connector.paimon.metrics;

public final class RegisteredMetricEntry {
    private final MetricScopeId scope;
    private final PaimonMetricDescriptor descriptor;
    private final ReadOnlyMetric metric;

    RegisteredMetricEntry(
            MetricScopeId scope, PaimonMetricDescriptor descriptor, ReadOnlyMetric metric) {
        this.scope = scope;
        this.descriptor = descriptor;
        this.metric = metric;
    }

    public MetricScopeId scope() {
        return scope;
    }

    public PaimonMetricDescriptor descriptor() {
        return descriptor;
    }

    public ReadOnlyMetric metric() {
        return metric;
    }
}
