package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.AlertCode.*;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * One service-wide LRU. Conditions and cooldowns linearize together, publication follows unlock.
 */
final class AlertMetricsPolicy {
    private final PaimonMetricsCoordinator coordinator;
    private final PaimonMetricsConfig config;
    private final ServiceLifetimeStats stats;
    private final LinkedHashMap<String, AlertCooldownState> states =
            new LinkedHashMap<>(64, .75f, true);
    final AtomicLong inWindow = new AtomicLong();

    AlertMetricsPolicy(PaimonMetricsCoordinator coordinator) {
        this.coordinator = coordinator;
        config = coordinator.config;
        stats = coordinator.stats;
    }

    static AlertSeverity severity(AlertCode code) {
        return code == COMMIT_FAILED || code == COMPACTION_FAILED
                ? AlertSeverity.ERROR
                : AlertSeverity.WARN;
    }

    private void evaluate(
            PaimonTableMetricsCollector table,
            AlertCode code,
            Map<String, Object> details,
            Predicate<AlertConditionState> condition) {
        long now = coordinator.now();
        long suppressed;
        synchronized (states) {
            String key = table.table + "/" + code;
            AlertCooldownState state = states.computeIfAbsent(key, k -> new AlertCooldownState());
            if (states.size() > config.maxAlertKeys) {
                states.remove(states.keySet().iterator().next());
                stats.alertStateEvictions.incrementAndGet();
            }
            if (state.generation != table.scope.id.generationId()) {
                state.generation = table.scope.id.generationId();
                state.condition = new AlertConditionState();
            }
            if (condition != null && !condition.test(state.condition)) return;
            if (state.emittedOnce
                    && now - state.lastEmittedAtNanos
                            < MILLISECONDS.toNanos(config.alertCooldownMs)) {
                state.suppressedCount++;
                stats.alertsSuppressedTotal.incrementAndGet();
                return;
            }
            state.emittedOnce = true;
            state.lastEmittedAtNanos = now;
            suppressed = state.suppressedCount;
            state.suppressedCount = 0;
            stats.alertsTotal.incrementAndGet();
            inWindow.incrementAndGet();
            table.alertCounts[code.ordinal()].incrementAndGet();
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("severity", severity(code).name());
        fields.put("alertCode", code.name());
        fields.put("suppressedSinceLast", suppressed);
        fields.putAll(details);
        coordinator.emit(EventType.DEGRADATION_ALERT, severity(code).name(), table.table, fields);
    }

    void sample(
            PaimonTableMetricsCollector table,
            KernelGaugeSnapshot g,
            long delta,
            long windowDelta,
            long start) {
        long age = coordinator.now() - g.sampledAtNanos;
        long maxAge = MILLISECONDS.toNanos(config.maxSampleStalenessMs);
        if (age < 0 || age > maxAge) return;
        long min = MILLISECONDS.toNanos(config.gaugeRefreshMinIntervalMs);
        boolean valid = g.bufferTotalBytes > 0 && g.bufferUsedBytes >= 0;
        double pct = valid ? g.bufferUsedBytes * 100.0 / g.bufferTotalBytes : 0;
        if (delta > 0 && windowDelta >= config.bufferPreemptSurgeThreshold) {
            Map<String, Object> surge = new LinkedHashMap<>();
            if (valid) {
                surge.put("bufferUsedBytes", g.bufferUsedBytes);
                surge.put("bufferTotalBytes", g.bufferTotalBytes);
                surge.put("bufferUsagePct", pct);
            }
            surge.put("preemptDelta", windowDelta);
            surge.put("threshold", config.bufferPreemptSurgeThreshold);
            surge.put("windowSec", (g.sampledAtNanos - start) / 1e9);
            evaluate(table, BUFFER_PREEMPT_SURGE, surge, s -> s.acceptGauge(g, min, maxAge));
        }
        if (valid) {
            boolean highWater = pct >= config.bufferHighWatermarkPct;
            if (highWater) {
                table.hasGaugeAlertState = true;
                Map<String, Object> buffer = new LinkedHashMap<>();
                buffer.put("bufferUsedBytes", g.bufferUsedBytes);
                buffer.put("bufferTotalBytes", g.bufferTotalBytes);
                buffer.put("bufferUsagePct", pct);
                evaluate(
                        table,
                        BUFFER_HIGH_WATERMARK,
                        buffer,
                        s -> {
                            if (!s.acceptGauge(g, min, maxAge)) return false;
                            int n = s.observe(true);
                            if (n < 2 && delta == 0) return false;
                            buffer.put("thresholdPct", config.bufferHighWatermarkPct);
                            buffer.put("consecutiveBreaches", n);
                            if (delta > 0) buffer.put("preemptDelta", delta);
                            return true;
                        });
            } else if (table.hasGaugeAlertState) {
                resetGaugeCondition(table, BUFFER_HIGH_WATERMARK, g, min, maxAge);
            }
        }
        if (table.capabilities.level0Supported
                && g.maxLevel0FileCount >= 0
                && g.avgLevel0FileCount >= 0) {
            long threshold =
                    Math.max(config.level0BacklogThreshold, table.capabilities.compactionTrigger);
            boolean level0Breach = g.maxLevel0FileCount >= threshold;
            if (level0Breach) {
                table.hasGaugeAlertState = true;
                Map<String, Object> fields = new LinkedHashMap<>();
                evaluate(
                        table,
                        LEVEL0_BACKLOG,
                        fields,
                        s -> {
                            if (!s.acceptGauge(g, min, maxAge) || s.observe(true) < 2) return false;
                            fields.put("maxLevel0Files", g.maxLevel0FileCount);
                            fields.put("avgLevel0Files", g.avgLevel0FileCount);
                            fields.put("effectiveThreshold", threshold);
                            fields.put("consecutiveBreaches", s.consecutiveBreaches);
                            if (g.maxTotalFileBytes >= 0)
                                fields.put("maxTotalFileBytes", g.maxTotalFileBytes);
                            return true;
                        });
            } else if (table.hasGaugeAlertState) {
                resetGaugeCondition(table, LEVEL0_BACKLOG, g, min, maxAge);
            }
        }
    }

    private void resetGaugeCondition(
            PaimonTableMetricsCollector table,
            AlertCode code,
            KernelGaugeSnapshot g,
            long min,
            long maxAge) {
        synchronized (states) {
            AlertCooldownState state = states.get(table.table + "/" + code);
            if (state == null) return;
            if (state.generation != table.scope.id.generationId()) {
                state.generation = table.scope.id.generationId();
                state.condition = new AlertConditionState();
                return;
            }
            if (state.condition.acceptGauge(g, min, maxAge)) {
                state.condition.observe(false);
            }
        }
    }

    void queue(PaimonTableMetricsCollector table, long now, boolean newQueue) {
        long waiting = table.waitingTasks.get();
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("waitingTasks", waiting);
        fields.put("runningTasks", table.runningTasks.get());
        fields.put("threshold", config.compactionQueueBacklogThreshold);
        fields.put("threadBusyPct", table.busyRatio() * 100);
        evaluate(
                table,
                COMPACTION_QUEUE_BACKLOG,
                fields,
                s -> {
                    if (newQueue) {
                        s.hasLastSample = false;
                        s.consecutiveBreaches = 0;
                        s.lastObservedValue = 0;
                    }
                    if (!s.accept(
                            s.lastSampleSequence + 1,
                            now,
                            MILLISECONDS.toNanos(config.compactionQueueCheckIntervalMs)))
                        return false;
                    int n =
                            s.observe(
                                    waiting >= config.compactionQueueBacklogThreshold
                                            && waiting >= s.lastObservedValue);
                    s.lastObservedValue = waiting;
                    fields.put("consecutiveBreaches", n);
                    return n >= 2;
                });
    }

    void commit(PaimonTableMetricsCollector table, CommitObservation o) {
        boolean retry = o.connectorRetryCount > 0 || o.kernelRetryCount > 0;
        boolean slow = o.connectorDurationMs >= config.slowCommitThresholdMs;
        if (!slow && !retry && o.failureStage == null) return;
        Map<String, Object> base = new LinkedHashMap<>();
        base.put("trigger", o.trigger.name());
        base.put("nativeCommitStatus", o.nativeCommitStatus.name());
        base.put("durationMs", o.connectorDurationMs);
        CommitMetricSnapshot k = o.kernelSnapshot;
        if (o.kernelRetryProven) {
            base.put("attempts", k.attempts);
            base.put("snapshots", k.generatedSnapshots);
        }
        if (retry) {
            Map<String, Object> fields = new LinkedHashMap<>(base);
            fields.put("connectorRetryCount", o.connectorRetryCount);
            if (o.kernelRetryProven) fields.put("kernelRetryCount", o.kernelRetryCount);
            evaluate(table, COMMIT_RETRY, fields, null);
        }
        base.put("logicalCommitStatus", o.logicalCommitStatus.name());
        if (o.kernelRetryProven) base.put("filesAdded", k.filesAdded);
        if (slow) {
            Map<String, Object> fields = new LinkedHashMap<>(base);
            fields.put("thresholdMs", config.slowCommitThresholdMs);
            if (o.kernelRetryProven) {
                fields.put("kernelDurationMs", k.kernelLastDurationMs);
                fields.put("deltaRecordsAppended", k.deltaRecordsAppended);
            }
            evaluate(table, SLOW_COMMIT, fields, null);
        }
        if (o.failureStage != null) {
            base.put("failureStage", o.failureStage.name());
            base.put("stateSaveStatus", o.stateSaveStatus.name());
            base.put("errorType", o.errorType);
            if (o.kernelRetryProven) base.put("kernelRetryCount", o.kernelRetryCount);
            evaluate(table, COMMIT_FAILED, base, null);
        }
    }

    void slow(
            PaimonTableMetricsCollector table,
            ActiveCompactionTask task,
            long elapsed,
            boolean completed,
            int before,
            int after,
            long input,
            long output) {
        if (elapsed < config.slowCompactionThresholdMs
                || !task.slowAlertEmitted.compareAndSet(false, true)) return;
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("taskId", task.taskId);
        fields.put("phase", completed ? "completed" : "in_progress");
        fields.put("elapsedMs", elapsed);
        fields.put("thresholdMs", config.slowCompactionThresholdMs);
        fields.put("waitingTasks", table.waitingTasks.get());
        fields.put("runningTasks", table.runningTasks.get());
        if (completed && task.filesValid) {
            fields.put("beforeFiles", before);
            fields.put("afterFiles", after);
            fields.put("beforeBytes", input);
            fields.put("afterBytes", output);
        }
        evaluate(table, SLOW_COMPACTION, fields, null);
    }

    void failed(
            PaimonTableMetricsCollector table,
            long id,
            CompactionOutcome outcome,
            long duration,
            String type,
            String summary) {
        if (outcome != CompactionOutcome.CONTROL_FAILURE
                && outcome != CompactionOutcome.NATIVE_TASK_FAILURE) return;
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("taskId", id);
        fields.put("outcome", outcome.name());
        fields.put("durationMs", duration);
        fields.put("errorType", type == null ? "Unknown" : type);
        if (summary != null) fields.put("errorSummary", summary);
        evaluate(table, COMPACTION_FAILED, fields, null);
    }

    void discarded(PaimonTableMetricsCollector table, FinalCompactionDecision decision) {
        if (!decision.discarded) return;
        stats.compactionDiscardedTables.incrementAndGet();
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("discardReason", decision.discardReason.name());
        fields.put("hasInitialPrepareBudget", decision.hasInitialPrepareBudget);
        if (decision.identifier >= 0) fields.put("identifier", decision.identifier);
        evaluate(table, COMPACTION_DISCARDED_ON_STOP, fields, null);
    }

    void diagnostic(String table, FailureStage stage, Throwable failure) {
        switch (stage) {
            case WRITE:
            case OFFSET_CALLBACK:
            case DDL:
            case STOP_CONTROL:
                break;
            default:
                return;
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("severity", "ERROR");
        fields.put("failureStage", stage.name());
        fields.put("errorType", failure.getClass().getName());
        coordinator.emit(EventType.DIAGNOSTIC_FAILURE, "ERROR", table, fields);
    }
}
