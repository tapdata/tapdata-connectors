package io.tapdata.connector.paimon.metrics;

public final class HistogramSnapshot {
    private final long count;
    private final double sumSeconds;
    private final double[] upperBoundsSeconds;
    private final long[] cumulativeBucketCounts;
    private final long windowP95Millis;
    private final long windowMaxMillis;

    HistogramSnapshot(long count, double sum, double[] bounds, long[] buckets, long p95, long max) {
        this.count = count;
        sumSeconds = sum;
        upperBoundsSeconds = bounds.clone();
        cumulativeBucketCounts = buckets.clone();
        windowP95Millis = p95;
        windowMaxMillis = max;
    }

    public long count() {
        return count;
    }

    public double sumSeconds() {
        return sumSeconds;
    }

    public double[] upperBoundsSeconds() {
        return upperBoundsSeconds.clone();
    }

    public long[] cumulativeBucketCounts() {
        return cumulativeBucketCounts.clone();
    }

    public long windowP95Millis() {
        return windowP95Millis;
    }

    public long windowMaxMillis() {
        return windowMaxMillis;
    }
}
