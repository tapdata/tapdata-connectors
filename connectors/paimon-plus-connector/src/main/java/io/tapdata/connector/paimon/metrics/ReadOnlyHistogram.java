package io.tapdata.connector.paimon.metrics;

public interface ReadOnlyHistogram extends ReadOnlyMetric {
    /**
     * Single atomic lock-protected snapshot guaranteeing +Inf == count and defensive array copies.
     */
    HistogramSnapshot snapshot();

    @Override
    default PaimonMetricType type() {
        return PaimonMetricType.HISTOGRAM;
    }
}
