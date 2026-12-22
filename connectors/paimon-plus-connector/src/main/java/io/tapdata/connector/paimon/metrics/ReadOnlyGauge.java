package io.tapdata.connector.paimon.metrics;

public interface ReadOnlyGauge extends ReadOnlyMetric {
    double getDoubleValue();

    boolean isAvailable();

    @Override
    default PaimonMetricType type() {
        return PaimonMetricType.GAUGE;
    }
}
