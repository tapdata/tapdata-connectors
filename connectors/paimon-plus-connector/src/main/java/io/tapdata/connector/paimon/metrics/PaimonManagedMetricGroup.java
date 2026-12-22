package io.tapdata.connector.paimon.metrics;

import org.apache.paimon.metrics.Counter;
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.HistogramStatistics;
import org.apache.paimon.metrics.Metric;
import org.apache.paimon.metrics.MetricGroup;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Native handles stay private to Paimon and the exclusive writer. */
final class PaimonManagedMetricGroup implements MetricGroup {
    static final PaimonManagedMetricGroup NOOP =
            new PaimonManagedMetricGroup(
                    "noop", Collections.emptyMap(), new AtomicLong(), null, Runnable::run, null);
    private static final Counter EMPTY_COUNTER =
            new Counter() {
                public void inc() {}

                public void inc(long n) {}

                public void dec() {}

                public void dec(long n) {}

                public long getCount() {
                    return 0;
                }
            };
    private static final Histogram EMPTY_HISTOGRAM =
            new Histogram() {
                public void update(long millis) {}

                public long getCount() {
                    return 0;
                }

                public HistogramStatistics getStatistics() {
                    return new PaimonDualHistogram().getStatistics();
                }
            };

    private final String name;
    private final Map<String, String> variables;
    private final AtomicLong errors;
    private final AtomicLong reportSeq;
    private final Map<String, Metric> metrics = new LinkedHashMap<>();
    private volatile Consumer<Runnable> closeAdmission;
    private Runnable onClose;

    PaimonManagedMetricGroup(
            String name,
            Map<String, String> variables,
            AtomicLong errors,
            AtomicLong reportSeq,
            Consumer<Runnable> closeAdmission,
            Runnable onClose) {
        this.name = name;
        this.variables = variables;
        this.errors = errors;
        this.reportSeq = reportSeq;
        this.closeAdmission = closeAdmission;
        this.onClose = onClose;
    }

    @Override
    public String getGroupName() {
        return name;
    }

    @Override
    public Map<String, String> getAllVariables() {
        return variables;
    }

    @Override
    public synchronized Map<String, Metric> getMetrics() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(metrics));
    }

    private synchronized Metric register(String key, Supplier<Metric> factory, Metric fallback) {
        if (onClose == null || key == null || key.isEmpty()) return fallback;
        return metrics.computeIfAbsent(key, ignored -> factory.get());
    }

    @Override
    public Counter counter(String key) {
        return MetricsGuard.get(
                errors, () -> (Counter) register(key, Adder::new, EMPTY_COUNTER), EMPTY_COUNTER);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> Gauge<T> gauge(String key, Gauge<T> gauge) {
        Gauge<T> empty = () -> null;
        return MetricsGuard.get(
                errors,
                () ->
                        (Gauge<T>)
                                register(
                                        key,
                                        () -> {
                                            Objects.requireNonNull(gauge);
                                            return (Gauge<T>)
                                                    () ->
                                                            MetricsGuard.get(
                                                                    errors, gauge::getValue, null);
                                        },
                                        empty),
                empty);
    }

    @Override
    public Histogram histogram(String key, int windowSize) {
        return MetricsGuard.get(
                errors,
                () ->
                        (Histogram)
                                register(
                                        key,
                                        () ->
                                                new PaimonDualHistogram(
                                                        errors,
                                                        "commit".equals(name)
                                                                        && "commitDuration"
                                                                                .equals(key)
                                                                ? reportSeq::incrementAndGet
                                                                : null),
                                        EMPTY_HISTOGRAM),
                EMPTY_HISTOGRAM);
    }

    HistogramSnapshot commitLatency() {
        Metric histogram;
        synchronized (this) {
            histogram = metrics.get("commitDuration");
        }
        return histogram instanceof PaimonDualHistogram
                ? ((PaimonDualHistogram) histogram).snapshot()
                : new PaimonDualHistogram().snapshot();
    }

    Number sample(String key) {
        Metric metric;
        synchronized (this) {
            metric = metrics.get(key);
        }
        Object value = metric instanceof Gauge ? ((Gauge<?>) metric).getValue() : null;
        return value instanceof Number
                        && Double.isFinite(((Number) value).doubleValue())
                        && ((Number) value).doubleValue() >= 0
                ? (Number) value
                : -1L;
    }

    @Override
    public void close() {
        // A native writer may close independently while STOP recovery owns the context.
        closeAdmission.accept(this::closeNow);
    }

    void closeNow() {
        Runnable callback;
        synchronized (this) {
            callback = onClose;
            onClose = null;
            closeAdmission = Runnable::run;
            metrics.clear();
        }
        if (callback != null) MetricsGuard.run(errors, callback);
    }

    private static final class Adder implements Counter {
        final LongAdder count = new LongAdder();

        public void inc() {
            count.increment();
        }

        public void inc(long n) {
            count.add(n);
        }

        public void dec() {
            count.decrement();
        }

        public void dec(long n) {
            count.add(-n);
        }

        public long getCount() {
            return count.sum();
        }
    }
}
