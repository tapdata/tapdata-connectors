package io.tapdata.connector.paimon.metrics;

public interface ReadOnlyCounter extends ReadOnlyMetric {
    long getCount();

    @Override
    default PaimonMetricType type() {
        return PaimonMetricType.COUNTER;
    }
}
