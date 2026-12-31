package io.tapdata.connector.paimon.metrics;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

final class ServiceLifetimeStats {
    final long startedAtNanos;
    final AtomicLong totalTablesOpened = new AtomicLong();
    final AtomicLong totalRecords = new AtomicLong();
    final AtomicLong totalEmittedRows = new AtomicLong();
    final AtomicLong totalCommits = new AtomicLong();
    final AtomicLong commitRetries = new AtomicLong();
    final AtomicLong commitFailures = new AtomicLong();
    final AtomicLong stateSaveFailures = new AtomicLong();
    final AtomicLong compactionsCompleted = new AtomicLong();
    final AtomicLong compactionFailures = new AtomicLong();
    final AtomicLong compactionDiscardedTables = new AtomicLong();
    final AtomicLong taskCompactionInputBytes = new AtomicLong();
    final AtomicLong taskCompactionOutputBytes = new AtomicLong();
    final AtomicLong bufferPreemptTotal = new AtomicLong();
    final AtomicLong offsetCallbacksInvoked = new AtomicLong();
    final AtomicLong offsetCallbacksSucceeded = new AtomicLong();
    final AtomicLong offsetCallbacksFailed = new AtomicLong();
    final AtomicLong offsetCallbackPublishFailed = new AtomicLong();
    final AtomicLong alertsTotal = new AtomicLong();
    final AtomicLong alertsSuppressedTotal = new AtomicLong();
    final AtomicLong droppedEngineEvents = new AtomicLong();
    final AtomicLong droppedTaskLogs = new AtomicLong();
    final AtomicLong sinkDroppedEvents = new AtomicLong();
    final AtomicLong sinkFailures = new AtomicLong();
    final AtomicLong lifecycleDispatchOverflows = new AtomicLong();
    final AtomicLong alertStateEvictions = new AtomicLong();
    final AtomicLong tableSeriesBudgetOverflows = new AtomicLong();
    final AtomicLong metricsInternalErrors = new AtomicLong();

    ServiceLifetimeStats(long now) {
        startedAtNanos = now;
    }

    Map<String, Object> summary(String outcome, long now) {
        Map<String, Object> fields = new LinkedHashMap<>();
        long elapsed = (now - startedAtNanos) / 1_000_000;
        fields.put("outcome", outcome);
        fields.put("uptimeMs", elapsed);
        fields.put("avgTps", elapsed > 0 ? totalRecords.get() * 1000.0 / elapsed : 0.0);
        fields.put("totalTablesOpened", totalTablesOpened.get());
        fields.put("totalRecords", totalRecords.get());
        fields.put("totalEmittedRows", totalEmittedRows.get());
        fields.put("totalCommits", totalCommits.get());
        fields.put("commitRetries", commitRetries.get());
        fields.put("commitFailures", commitFailures.get());
        fields.put("stateSaveFailures", stateSaveFailures.get());
        fields.put("compactionsCompleted", compactionsCompleted.get());
        fields.put("compactionFailures", compactionFailures.get());
        fields.put("compactionDiscardedTables", compactionDiscardedTables.get());
        fields.put("taskCompactionInputBytes", taskCompactionInputBytes.get());
        fields.put("taskCompactionOutputBytes", taskCompactionOutputBytes.get());
        fields.put("bufferPreemptTotal", bufferPreemptTotal.get());
        fields.put("offsetCallbacksInvoked", offsetCallbacksInvoked.get());
        fields.put("offsetCallbacksSucceeded", offsetCallbacksSucceeded.get());
        fields.put("offsetCallbacksFailed", offsetCallbacksFailed.get());
        fields.put("offsetCallbackPublishFailed", offsetCallbackPublishFailed.get());
        fields.put("alertsTotal", alertsTotal.get());
        fields.put("alertsSuppressedTotal", alertsSuppressedTotal.get());
        fields.put("droppedEngineEvents", droppedEngineEvents.get());
        fields.put("droppedTaskLogs", droppedTaskLogs.get());
        fields.put("sinkDroppedEvents", sinkDroppedEvents.get());
        fields.put("sinkFailures", sinkFailures.get());
        fields.put("lifecycleDispatchOverflows", lifecycleDispatchOverflows.get());
        fields.put("alertStateEvictions", alertStateEvictions.get());
        fields.put("tableSeriesBudgetOverflows", tableSeriesBudgetOverflows.get());
        fields.put("metricsInternalErrors", metricsInternalErrors.get());
        return fields;
    }
}
