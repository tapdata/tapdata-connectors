package io.tapdata.connector.paimon.metrics;

public enum NoopMetricsSink implements PaimonMetricsSink {
    INSTANCE;

    @Override
    public void onEvent(PaimonMetricEvent event) {}
}
