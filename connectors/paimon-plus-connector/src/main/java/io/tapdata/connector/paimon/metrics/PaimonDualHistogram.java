package io.tapdata.connector.paimon.metrics;

import org.apache.paimon.metrics.DescriptiveStatisticsHistogramStatistics;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.HistogramStatistics;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Native samples are milliseconds. Export cumulative seconds and a separate nearest-rank window.
 */
public final class PaimonDualHistogram implements Histogram {
    private static final double[] BOUNDS = {
        .001,
        .005,
        .01,
        .025,
        .05,
        .1,
        .25,
        .5,
        1,
        2.5,
        5,
        10,
        30,
        60,
        120,
        Double.POSITIVE_INFINITY
    };
    private final long[] buckets = new long[BOUNDS.length];
    private final long[] window = new long[100];
    private final AtomicLong errors;
    private final Runnable report;
    private long count;
    private double sum;

    public PaimonDualHistogram() {
        this(new AtomicLong(), null);
    }

    PaimonDualHistogram(AtomicLong errors, Runnable report) {
        this.errors = errors;
        this.report = report;
    }

    @Override
    public void update(long millis) {
        try {
            if (millis < 0) return;
            synchronized (this) {
                double seconds = millis / 1000.0;
                for (int i = BOUNDS.length - 1; i >= 0 && BOUNDS[i] >= seconds; i--)
                    buckets[i]++;
                window[(int) (count++ % window.length)] = millis;
                sum += seconds;
            }
            if (report != null) report.run();
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            errors.incrementAndGet();
        }
    }

    public void updateNanos(long nanos) {
        try {
            if (nanos < 0) return;
            double seconds = nanos / 1_000_000_000.0;
            long millis = TimeUnit.NANOSECONDS.toMillis(nanos);
            synchronized (this) {
                for (int i = BOUNDS.length - 1; i >= 0 && BOUNDS[i] >= seconds; i--)
                    buckets[i]++;
                window[(int) (count++ % window.length)] = millis;
                sum += seconds;
            }
            if (report != null) report.run();
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            errors.incrementAndGet();
        }
    }

    @Override
    public synchronized long getCount() {
        return count;
    }

    private synchronized long[] samples() {
        return Arrays.copyOf(window, (int) Math.min(count, window.length));
    }

    @Override
    public HistogramStatistics getStatistics() {
        return new DescriptiveStatisticsHistogramStatistics(
                Arrays.stream(samples()).asDoubleStream().toArray());
    }

    public synchronized HistogramSnapshot snapshot() {
        long[] sorted = samples();
        Arrays.sort(sorted);
        int n = sorted.length;
        return new HistogramSnapshot(
                count,
                sum,
                BOUNDS,
                buckets,
                n == 0 ? 0 : sorted[(95 * n - 1) / 100],
                n == 0 ? 0 : sorted[n - 1]);
    }
}
