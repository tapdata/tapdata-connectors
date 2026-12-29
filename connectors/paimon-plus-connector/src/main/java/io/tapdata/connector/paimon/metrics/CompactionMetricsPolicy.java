package io.tapdata.connector.paimon.metrics;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

final class CompactionMetricsPolicy {
    private final PaimonTableMetricsCollector table;
    private final PaimonMetricsConfig config;
    private final long interval;
    private final AtomicLong tasks = new AtomicLong(), completed = new AtomicLong();
    private final AtomicLong inputBytes = new AtomicLong(), outputBytes = new AtomicLong();
    private final PaimonDualHistogram latency = new PaimonDualHistogram();
    private ThrottledBatchState batch = new ThrottledBatchState();

    CompactionMetricsPolicy(PaimonTableMetricsCollector table) {
        this.table = table;
        config = table.coordinator.config;
        interval = TimeUnit.MILLISECONDS.toNanos(config.compactionThrottleWindowMs);
    }

    void export(Map<String, String> labels) {
        table.scope.export(
                "compaction", "compaction_tasks_total", labels, (ReadOnlyCounter) tasks::get);
        table.scope.export(
                "compaction",
                "compaction_tasks_completed_total",
                labels,
                (ReadOnlyCounter) completed::get);
        table.scope.export(
                "compaction",
                "compaction_input_bytes_total",
                labels,
                (ReadOnlyCounter) inputBytes::get);
        table.scope.export(
                "compaction",
                "compaction_output_bytes_total",
                labels,
                (ReadOnlyCounter) outputBytes::get);
        table.scope.export(
                "compaction",
                "compaction_duration_seconds",
                labels,
                (ReadOnlyHistogram) latency::snapshot);
    }

    void terminal(
            ActiveCompactionTask task,
            CompactionOutcome outcome,
            long duration,
            int before,
            int after,
            long input,
            long output,
            String errorType,
            String summary) {
        tasks.incrementAndGet();
        latency.update(duration);
        if (outcome != CompactionOutcome.COMPLETED) {
            table.coordinator.alerts.failed(
                    table, task.taskId, outcome, duration, errorType, summary);
            return;
        }
        table.coordinator.alerts.slow(table, task, duration, true, before, after, input, output);
        long total = completed.incrementAndGet();
        if (task.filesValid) {
            inputBytes.addAndGet(input);
            outputBytes.addAndGet(output);
        }
        long now = table.coordinator.now();
        ThrottledBatchState previous;
        synchronized (this) {
            if (task.filesValid
                    && duration < config.compactionSlowBypassMs
                    && input < config.largeCompactionBypassBytes
                    && batch.shouldAggregate(now, interval)) {
                boolean first = batch.aggregate(duration);
                batch.beforeFiles += before;
                batch.afterFiles += after;
                batch.beforeBytes += input;
                batch.afterBytes += output;
                if (first) {
                    ThrottledBatchState expected = batch;
                    table.compactionDeadline.arm(
                            batch.windowStartedNanos + interval, () -> flush(expected));
                }
                return;
            }
            previous = detach();
            if (task.filesValid) batch.direct(now);
        }
        summary(previous, now);
        Map<String, Object> fields = activity(now, true);
        fields.put("taskId", task.taskId);
        fields.put("durationMs", duration);
        fields.put("completedTotal", total);
        if (task.filesValid) {
            fields.put("beforeFiles", before);
            fields.put("afterFiles", after);
            fields.put("beforeBytes", input);
            fields.put("afterBytes", output);
            if (input > 0) fields.put("compressionRatio", (double) output / input);
        }
        table.emit(EventType.COMPACTION_COMPLETED, fields);
    }

    private Map<String, Object> activity(long now, boolean details) {
        Map<String, Object> fields = table.fields();
        fields.put("waitingTasks", table.waitingTasks.get());
        fields.put("runningTasks", table.runningTasks.get());
        fields.put("threadBusyPct", table.busyRatio() * 100);
        KernelGaugeSnapshot g = table.gauges;
        if (g != null
                && now - g.sampledAtNanos
                        <= TimeUnit.MILLISECONDS.toNanos(config.maxSampleStalenessMs)) {
            if (details && g.avgCompactionTimeMs >= 0)
                fields.put("avgCompactionTimeMs", g.avgCompactionTimeMs);
            if (table.capabilities.level0Supported) {
                if (g.maxLevel0FileCount >= 0) fields.put("maxLevel0Files", g.maxLevel0FileCount);
                if (details && g.avgLevel0FileCount >= 0)
                    fields.put("avgLevel0Files", g.avgLevel0FileCount);
                if (details && g.maxTotalFileBytes >= 0)
                    fields.put("maxTotalFileBytes", g.maxTotalFileBytes);
            }
        }
        return fields;
    }

    private ThrottledBatchState detach() {
        ThrottledBatchState old = batch;
        batch = new ThrottledBatchState();
        table.compactionDeadline.cancel();
        return old;
    }

    void flush(ThrottledBatchState expected) {
        ThrottledBatchState previous;
        synchronized (this) {
            if (!batch.hasPendingWindow || (expected != null && batch != expected)) return;
            previous = detach();
        }
        summary(previous, table.coordinator.now());
    }

    private void summary(ThrottledBatchState b, long now) {
        if (!b.hasPendingWindow) return;
        Map<String, Object> fields = activity(now, false);
        fields.put("windowSec", (now - b.windowStartedNanos) / 1e9);
        fields.put("taskCount", b.aggregatedCount);
        fields.put("beforeFiles", b.beforeFiles);
        fields.put("afterFiles", b.afterFiles);
        fields.put("beforeBytes", b.beforeBytes);
        fields.put("afterBytes", b.afterBytes);
        fields.put("totalDurationMs", b.totalDurationMs);
        fields.put("maxDurationMs", b.maxDurationMs);
        table.emit(EventType.COMPACTION_SUMMARY, fields);
    }

    long nextProgress(ActiveCompactionTask task, long now, long delay) {
        if (task == null || task.state.get() != ActiveCompactionTask.RUNNING) return delay;
        long period = TimeUnit.MILLISECONDS.toNanos(config.compactionInProgressIntervalMs);
        long since = task.inProgressLogged ? task.lastInProgressLogNanos : task.startedAtNanos;
        long remaining = period - (now - since);
        if (remaining > 0) return Math.min(delay, remaining);
        task.inProgressLogged = true;
        task.lastInProgressLogNanos = now;
        table.coordinator.admit(
                () -> {
                    if (!table.installed() || task.state.get() != ActiveCompactionTask.RUNNING)
                        return;
                    long elapsed = TimeUnit.NANOSECONDS.toMillis(now - task.startedAtNanos);
                    Map<String, Object> fields = activity(now, false);
                    fields.put("taskId", task.taskId);
                    fields.put("runningElapsedMs", elapsed);
                    table.emit(EventType.COMPACTION_IN_PROGRESS, fields);
                    table.coordinator.alerts.slow(table, task, elapsed, false, 0, 0, 0, 0);
                });
        return Math.min(delay, period);
    }
}
