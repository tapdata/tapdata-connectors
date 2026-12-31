package io.tapdata.connector.paimon.metrics;

/** Guarded by AlertMetricsPolicy. Sequences and queue epochs are per generation. */
final class AlertConditionState {
    long lastSampleSequence, lastSampleNanos, lastObservedValue;
    boolean hasLastSample;
    int consecutiveBreaches;

    boolean accept(long sequence, long now, long minimum) {
        if (sequence <= lastSampleSequence || (hasLastSample && now - lastSampleNanos < minimum))
            return false;
        lastSampleSequence = sequence;
        lastSampleNanos = now;
        hasLastSample = true;
        return true;
    }

    boolean acceptGauge(KernelGaugeSnapshot g, long minimum, long maxAge) {
        if (hasLastSample && g.sampledAtNanos - lastSampleNanos > maxAge) consecutiveBreaches = 0;
        return accept(g.sampleSequence, g.sampledAtNanos, minimum);
    }

    int observe(boolean breach) {
        consecutiveBreaches = breach ? consecutiveBreaches + 1 : 0;
        return consecutiveBreaches;
    }
}
