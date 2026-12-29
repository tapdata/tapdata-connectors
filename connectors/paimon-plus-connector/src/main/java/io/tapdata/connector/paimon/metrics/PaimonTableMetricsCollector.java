package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.ActiveCompactionTask.*;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistry.gauge;

import io.tapdata.connector.paimon.metrics.PaimonMetricsRegistry.TableMetricScope;

import org.apache.paimon.table.sink.CommitMessage;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A generation owns the native registry before installation and remains responsible for rollback.
 */
public final class PaimonTableMetricsCollector implements PaimonCompactionObserver, AutoCloseable {
    enum State {
        CREATED,
        BOUND,
        INSTALLED,
        DETACHED,
        CLOSED
    }

    private final AtomicReference<State> state = new AtomicReference<>(State.CREATED);
    final PaimonMetricsCoordinator coordinator;
    final TableMetricScope scope;
    final TableMetricCapabilities capabilities;
    final String table;
    final AtomicLong waitingTasks = new AtomicLong();
    final AtomicLong runningTasks = new AtomicLong();
    final AtomicReference<ActiveCompactionTask> runningTask = new AtomicReference<>();
    final PaimonMetricsCoordinator.Deadline commitDeadline;
    final PaimonMetricsCoordinator.Deadline compactionDeadline;
    private final SlidingBusyWindow busy = new SlidingBusyWindow();
    private final AtomicLong[] operations = {new AtomicLong(), new AtomicLong(), new AtomicLong()};
    private final AtomicLong emitted = new AtomicLong();
    private final AtomicLong preemptions = new AtomicLong();
    private final PaimonDualHistogram latency = new PaimonDualHistogram();
    private final InitialSyncStats initial = new InitialSyncStats();
    final CommitMetricsPolicy commits;
    final TableGenerationStats generation = new TableGenerationStats();
    private final Object windowLock = new Object();
    private WindowStats window;
    volatile KernelGaugeSnapshot gauges;
    volatile boolean hasGaugeAlertState;
    private volatile long waitingSince;
    private long nextQueueCheck;
    private long observedWaitingSince;
    final CompactionMetricsPolicy compactions;
    private boolean checkingQueue, firstQueueCheck;
    final AtomicLong[] alertCounts = new AtomicLong[AlertCode.values().length];

    PaimonTableMetricsCollector(
            PaimonMetricsCoordinator coordinator,
            TableMetricScope scope,
            TableMetricCapabilities capabilities) {
        this.coordinator = coordinator;
        commitDeadline = coordinator.new Deadline();
        compactionDeadline = coordinator.new Deadline();
        this.scope = scope;
        commits = new CommitMetricsPolicy(this);
        compactions = new CompactionMetricsPolicy(this);
        this.capabilities = capabilities;
        this.table = scope.id.tableKey();
        Arrays.setAll(alertCounts, i -> new AtomicLong());
        window = new WindowStats(coordinator.now(), coordinator.config.windowLatencyReservoirSize);
    }

    public void attachWriter(org.apache.paimon.table.sink.TableWriteImpl<?> writer) {
        attach(() -> writer.withMetricRegistry(scope));
    }

    public void attachCommitter(org.apache.paimon.table.sink.StreamTableCommit committer) {
        attach(() -> committer.withMetricRegistry(scope));
        bound();
    }

    private void attach(Runnable action) {
        if (state.get() != State.CREATED) return;
        try {
            action.run();
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            coordinator.stats.metricsInternalErrors.incrementAndGet();
            close();
        }
    }

    void bound() {
        state.compareAndSet(State.CREATED, State.BOUND);
    }

    public void install() {
        coordinator.admit(
                () -> {
                    if (!state.compareAndSet(State.BOUND, State.INSTALLED)) return;
                    coordinator.install(this);
                    export();
                });
    }

    private void export() {
        for (AlertCode code : AlertCode.values()) {
            AtomicLong count = alertCounts[code.ordinal()];
            Map<String, String> byCode = new LinkedHashMap<>();
            byCode.put("alert_code", code.name());
            byCode.put("severity", AlertMetricsPolicy.severity(code).name());
            scope.export("connectorWrite", "alerts_total", byCode, (ReadOnlyCounter) count::get);
        }
        commits.export();
        String mode = capabilities.bucketMode.name();
        Map<String, String> labels = Collections.singletonMap("bucket_mode", mode);
        Map<String, String> empty = Collections.emptyMap();
        String[] ops = {"insert", "update", "delete"};
        for (int i = 0; i < ops.length; i++) {
            Map<String, String> byOp = new LinkedHashMap<>(labels);
            byOp.put("operation", ops[i]);
            scope.export(
                    "connectorWrite",
                    "write_records_total",
                    byOp,
                    (ReadOnlyCounter) operations[i]::get);
        }
        scope.export(
                "connectorWrite",
                "write_emitted_rows_total",
                labels,
                (ReadOnlyCounter) emitted::get);
        scope.export(
                "connectorWrite",
                "write_batch_duration_seconds",
                empty,
                (ReadOnlyHistogram) latency::snapshot);
        scope.export(
                "connectorWrite",
                "microbatch_buffered_records",
                empty,
                gauge(() -> coordinator.peekMicroBatch(table).bufferedRecordCount));
        scope.export(
                "connectorWrite",
                "microbatch_accumulated_records",
                empty,
                gauge(() -> coordinator.peekMicroBatch(table).accumulatedRecordCount));
        scope.export(
                "writerBuffer",
                "writer_buffer_writers",
                empty,
                gauge(() -> gauges == null ? -1 : gauges.numWriters));
        scope.export(
                "writerBuffer",
                "writer_buffer_used_bytes",
                empty,
                gauge(() -> gauges == null ? -1 : gauges.bufferUsedBytes));
        scope.export(
                "writerBuffer",
                "writer_buffer_total_bytes",
                empty,
                gauge(() -> gauges == null ? -1 : gauges.bufferTotalBytes));
        scope.export(
                "writerBuffer",
                "writer_buffer_preempts_total",
                empty,
                (ReadOnlyCounter) preemptions::get);
        if (capabilities.onlineCompaction) {
            compactions.export(labels);
            scope.export(
                    "compaction", "compaction_tasks_waiting", labels, gauge(waitingTasks::get));
            scope.export(
                    "compaction", "compaction_tasks_running", labels, gauge(runningTasks::get));
            scope.export(
                    "compaction", "compaction_thread_busy_ratio", empty, gauge(this::busyRatio));
        }
        if (capabilities.level0Supported) {
            scope.export(
                    "compaction",
                    "compaction_level0_files_max",
                    empty,
                    gauge(() -> gauges == null ? -1 : gauges.maxLevel0FileCount));
            scope.export(
                    "compaction",
                    "compaction_max_total_file_bytes",
                    empty,
                    gauge(() -> gauges == null ? -1 : gauges.maxTotalFileBytes));
        }
    }

    /** A native write can launch and complete compaction before recordBatch runs. */
    public void beginInitialBatch() {
        if (initial.started) return;
        coordinator.admit(
                () -> {
                    if (!installed()) return;
                    long now = coordinator.now();
                    synchronized (windowLock) {
                        initial.startIfNeeded(now);
                    }
                });
    }

    public void recordBatch(boolean cdc, long ins, long upd, long del, long rows, long durationMs) {
        long durationNanos =
                durationMs < 0 ? durationMs : TimeUnit.MILLISECONDS.toNanos(durationMs);
        recordBatchNanos(cdc, ins, upd, del, rows, durationNanos);
    }

    public void recordBatchNanos(
            boolean cdc, long ins, long upd, long del, long rows, long durationNanos) {
        if (!coordinator.tryEnterRead()) return;
        try {
            if (!installed()) return;
            long now = coordinator.now();
            KernelGaugeSnapshot sample = sample(now);
            long clampedNanos = Math.max(0L, durationNanos);
            long durationMs = TimeUnit.NANOSECONDS.toMillis(clampedNanos);
            long delta, windowDelta, start;
            synchronized (windowLock) {
                delta = applySample(sample, !cdc);
                windowDelta = window.bufferPreemptDelta;
                start = window.windowStartedNanos;
                window.ins += ins;
                window.upd += upd;
                window.del += del;
                window.emittedRows += rows;
                window.sawInitial |= !cdc;
                window.sawCdc |= cdc;
                window.add(durationMs);
                if (!cdc) {
                    initial.startIfNeeded(now - clampedNanos);
                    initial.ins += ins;
                    initial.upd += upd;
                    initial.del += del;
                    initial.emittedRows += rows;
                }
            }
            if (sample != null) coordinator.alerts.sample(this, sample, delta, windowDelta, start);
            operations[0].addAndGet(ins);
            operations[1].addAndGet(upd);
            operations[2].addAndGet(del);
            emitted.addAndGet(rows);
            latency.updateNanos(durationNanos);
            coordinator.stats.totalRecords.addAndGet(ins + upd + del);
            coordinator.stats.totalEmittedRows.addAndGet(rows);
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            coordinator.stats.metricsInternalErrors.incrementAndGet();
        } finally {
            coordinator.exitRead();
        }
    }

    Map<String, Object> fields() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("bucketMode", capabilities.bucketMode.name());
        return fields;
    }

    void emit(EventType type, Map<String, Object> fields) {
        coordinator.emit(type, "INFO", table, fields);
    }

    void flush() {
        MetricsGuard.run(coordinator.stats.metricsInternalErrors, () -> commits.flush(null));
        MetricsGuard.run(coordinator.stats.metricsInternalErrors, () -> compactions.flush(null));
    }

    // The outermost caller owns completion. Context-level retries join the service's attempt.
    public boolean beginCommit(String trigger) {
        return MetricsGuard.get(
                coordinator.stats.metricsInternalErrors,
                () ->
                        beginCommit(
                                CommitTrigger.valueOf(trigger.toUpperCase(java.util.Locale.ROOT))),
                false);
    }

    public boolean beginCommit(CommitTrigger trigger) {
        if (commits.current != null || !installed()) return false;
        return MetricsGuard.get(
                coordinator.stats.metricsInternalErrors,
                () -> {
                    commits.current = new CommitObservation.Attempt(this, trigger);
                    return true;
                },
                false);
    }

    public void beforeNative(long id, boolean filter, List<CommitMessage> messages) {
        if (commits.current != null)
            commits.current.calling(id, commits.nextCall(), filter, messages);
    }

    public void afterNative() {
        if (commits.current != null) commits.current.after = scope.kernelCommitReportSeq.get();
    }

    public void confirmed(NativeCommitStatus status) {
        if (commits.current != null) commits.current.confirmed(status);
    }

    public void stateSaved(boolean success) {
        if (commits.current != null)
            commits.current.save = success ? StateSaveStatus.SUCCEEDED : StateSaveStatus.FAILED;
    }

    /** The service rethrows its first business failure and suppresses the retry error. */
    public void retryFailed(Throwable failure) {
        CommitObservation.Attempt attempt = commits.current;
        if (attempt != null) attempt.latestFailure = failure;
    }

    public void finishCommit(Throwable error) {
        CommitObservation.Attempt attempt = commits.current;
        commits.current = null;
        if (attempt == null) return;
        if (!coordinator.tryEnterRead()) return;
        try {
            if (!installed()) return;
            long now = coordinator.now();
            Throwable cause = attempt.latestFailure != null ? attempt.latestFailure : error;
            CommitObservation o = new CommitObservation(attempt, now, cause);
            KernelGaugeSnapshot sample = sample(now);
            long retries =
                    o.connectorRetryCount + (o.kernelRetryProven ? o.kernelRetryCount : 0);
            long delta, windowDelta, start;
            synchronized (windowLock) {
                delta = applySample(sample, initial.started && !initial.finished);
                windowDelta = window.bufferPreemptDelta;
                start = window.windowStartedNanos;
                generation.commitRetries += retries;
                if (o.failureStage == null) {
                    window.commitsInWindow++;
                    generation.commitsConfirmed++;
                    coordinator.stats.totalCommits.incrementAndGet();
                } else {
                    generation.commitFailures++;
                    coordinator.stats.commitFailures.incrementAndGet();
                    if (o.stateSaveStatus == StateSaveStatus.FAILED) {
                        generation.stateSaveFailures++;
                        coordinator.stats.stateSaveFailures.incrementAndGet();
                    }
                }
            }
            coordinator.stats.commitRetries.addAndGet(retries);
            if (o.failureStage != null) {
                coordinator.commitFailed(error);
            }
            commits.record(o, now);
            coordinator.alerts.commit(this, o);
            if (sample != null) coordinator.alerts.sample(this, sample, delta, windowDelta, start);
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            coordinator.stats.metricsInternalErrors.incrementAndGet();
        } finally {
            coordinator.exitRead();
        }
    }

    public void initialSyncFinished() {
        coordinator.admit(
                () -> {
                    if (!installed()) return;
                    long now = coordinator.now();
                    Map<String, Object> fields = fields();
                    synchronized (windowLock) {
                        if (initial.finished) return;
                        initial.finished = true;
                        long elapsed =
                                initial.started
                                        ? TimeUnit.NANOSECONDS.toMillis(
                                                now - initial.startedAtNanos)
                                        : 0;
                        long total = initial.ins + initial.upd + initial.del;
                        fields.put("elapsedMs", elapsed);
                        fields.put("totalRecords", total);
                        fields.put("totalEmittedRows", initial.emittedRows);
                        fields.put("avgTps", elapsed > 0 ? total * 1000.0 / elapsed : 0.0);
                        fields.put("ins", initial.ins);
                        fields.put("upd", initial.upd);
                        fields.put("del", initial.del);
                        fields.put("compactionsCompleted", initial.compactionsCompleted);
                        fields.put("taskCompactionInputBytes", initial.taskCompactionInputBytes);
                        fields.put("taskCompactionOutputBytes", initial.taskCompactionOutputBytes);
                        fields.put("bufferPreemptTotal", initial.bufferPreemptTotal);
                    }
                    CommitObservation last = commits.last;
                    fields.put(
                            "finalCommitDurationMs", last == null ? 0L : last.connectorDurationMs);
                    if (last != null && last.kernelRetryProven)
                        fields.put("filesAdded", last.kernelSnapshot.filesAdded);
                    emit(EventType.INITIAL_SYNC_SUMMARY, fields);
                });
    }

    // Read native sources outside the window lock, then account for the delta and batch together.
    private KernelGaugeSnapshot sample(long now) {
        KernelGaugeSnapshot old = gauges;
        if (old != null
                && now - old.sampledAtNanos
                        < TimeUnit.MILLISECONDS.toNanos(
                                coordinator.config.gaugeRefreshMinIntervalMs)) return null;
        try {
            return new KernelGaugeSnapshot(
                    scope, capabilities, old == null ? 1 : old.sampleSequence + 1, now);
        } catch (Throwable failure) {
            MetricsGuard.nonFatal(failure);
            coordinator.stats.metricsInternalErrors.incrementAndGet();
            return null;
        }
    }

    public void finalCompaction(FinalCompactionDecision decision) {
        coordinator.admit(() -> coordinator.alerts.discarded(this, decision));
    }

    private long applySample(KernelGaugeSnapshot next, boolean initialSync) {
        if (next == null) return 0;
        long delta = 0;
        long current = next.bufferPreemptCount;
        if (current >= 0) {
            delta =
                    generation.hasValidPreemptBaseline
                            ? Math.max(0, current - generation.lastValidPreemptBaseline)
                            : 0;
            generation.lastValidPreemptBaseline = current;
            generation.hasValidPreemptBaseline = true;
            preemptions.addAndGet(delta);
            coordinator.stats.bufferPreemptTotal.addAndGet(delta);
            window.bufferPreemptDelta += delta;
            if (initialSync) initial.bufferPreemptTotal += delta;
        }
        gauges = next;
        return delta;
    }

    boolean installed() {
        return state.get() == State.INSTALLED;
    }

    WindowStats rotate(long now) {
        synchronized (windowLock) {
            WindowStats old = window;
            window = new WindowStats(now, coordinator.config.windowLatencyReservoirSize);
            return old;
        }
    }

    @Override
    public void close() {
        State old = state.getAndUpdate(s -> s == State.CLOSED ? s : State.DETACHED);
        if (old == State.CLOSED || old == State.DETACHED) return;
        coordinator.admit(this::flush);
        commitDeadline.cancel();
        compactionDeadline.cancel();
        MetricsGuard.run(coordinator.stats.metricsInternalErrors, () -> coordinator.detach(this));
        MetricsGuard.run(coordinator.stats.metricsInternalErrors, scope::close);
        state.set(State.CLOSED);
    }

    // Layer 1. Submission and queued cancellation can execute on the STOP dependency path.
    @Override
    public Object onSubmitted(long id, long submittedAt) {
        if (!capabilities.onlineCompaction) return null;
        ActiveCompactionTask task = new ActiveCompactionTask(id, submittedAt);
        if (waitingTasks.getAndIncrement() == 0) {
            waitingSince = submittedAt;
            coordinator.notifyEarlierDeadline();
        }
        return task;
    }

    @Override
    public void onSubmissionRolledBack(long id, Object handle) {
        if (handle != null
                && ((ActiveCompactionTask) handle).state.compareAndSet(WAITING, FINALIZED)) {
            waitingTasks.decrementAndGet();
        }
    }

    @Override
    public void onStarted(long id, Object handle, long start) {
        if (handle == null) return;
        ActiveCompactionTask task = (ActiveCompactionTask) handle;
        task.startedAtNanos = start;
        if (task.state.compareAndSet(WAITING, RUNNING)) {
            waitingTasks.decrementAndGet();
            runningTasks.incrementAndGet();
            runningTask.set(task);
            coordinator.notifyEarlierDeadline();
        }
    }

    @Override
    public void onCaptureFailed(Object handle) {
        if (handle == null) return;
        ((ActiveCompactionTask) handle).filesValid = false;
    }

    @Override
    public void onTerminal(
            long id,
            Object handle,
            CompactionOutcome outcome,
            long end,
            long duration,
            int before,
            int after,
            long input,
            long output,
            String errorType,
            String summary) {
        if (handle == null) return;
        if (outcome == CompactionOutcome.CANCELLED_BEFORE_START) {
            onSubmissionRolledBack(id, handle);
            return;
        }
        ActiveCompactionTask task = (ActiveCompactionTask) handle;
        int prev = task.state.getAndSet(FINALIZED);
        if (prev == WAITING) {
            // Future was already dequeued but cancelled before the Callable entered.
            waitingTasks.decrementAndGet();
            return;
        }
        if (prev != RUNNING) return;
        runningTask.compareAndSet(task, null);
        runningTasks.decrementAndGet();
        busy.record(task.startedAtNanos, end);
        // Layer 2. No business lock is held, and terminal freeze never skips the cleanup above.
        coordinator.admit(
                () -> {
                    if (!installed()) return;
                    if (!task.filesValid) coordinator.stats.metricsInternalErrors.incrementAndGet();
                    synchronized (windowLock) {
                        if (outcome == CompactionOutcome.COMPLETED) {
                            window.compactionsInWindow++;
                            generation.compactionsCompleted++;
                            coordinator.stats.compactionsCompleted.incrementAndGet();
                            boolean syncing = initial.started && !initial.finished;
                            if (syncing) initial.compactionsCompleted++;
                            if (task.filesValid) {
                                generation.taskCompactionInputBytes += input;
                                generation.taskCompactionOutputBytes += output;
                                if (syncing) {
                                    initial.taskCompactionInputBytes += input;
                                    initial.taskCompactionOutputBytes += output;
                                }
                                coordinator.stats.taskCompactionInputBytes.addAndGet(input);
                                coordinator.stats.taskCompactionOutputBytes.addAndGet(output);
                            }
                        } else if (outcome == CompactionOutcome.NATIVE_TASK_FAILURE
                                || outcome == CompactionOutcome.CONTROL_FAILURE) {
                            generation.compactionFailures++;
                            coordinator.stats.compactionFailures.incrementAndGet();
                        }
                    }
                    compactions.terminal(
                            task, outcome, duration, before, after, input, output, errorType,
                            summary);
                });
    }

    double busyRatio() {
        ActiveCompactionTask task = runningTask.get();
        long now = coordinator.now();
        return task != null && task.state.get() == RUNNING
                ? busy.ratio(now, task.startedAtNanos)
                : busy.ratio(now);
    }

    /** Only the control thread advances these checks. */
    long nextDelay(long now, long delay) {
        if (waitingTasks.get() > 0) {
            long period =
                    TimeUnit.MILLISECONDS.toNanos(
                            coordinator.config.compactionQueueCheckIntervalMs);
            long since = waitingSince;
            if (!checkingQueue || observedWaitingSince != since) {
                observedWaitingSince = since;
                firstQueueCheck = true;
                nextQueueCheck = since + period;
            }
            checkingQueue = true;
            if (nextQueueCheck - now <= 0) {
                nextQueueCheck = now + period;
                coordinator.admit(
                        () -> {
                            if (installed()) coordinator.alerts.queue(this, now, firstQueueCheck);
                        });
                firstQueueCheck = false;
            }
            delay = Math.min(delay, nextQueueCheck - now);
        } else checkingQueue = false;
        return compactions.nextProgress(runningTask.get(), now, delay);
    }

    static final class WindowStats {
        final long windowStartedNanos;
        final long[] windowBatchLatencies;
        long ins,
                upd,
                del,
                emittedRows,
                batchCount,
                bufferPreemptDelta,
                commitsInWindow,
                compactionsInWindow;
        boolean sawInitial, sawCdc;

        WindowStats(long start, int size) {
            windowStartedNanos = start;
            windowBatchLatencies = new long[size];
        }

        void add(long ms) {
            long index = batchCount++;
            if (index >= windowBatchLatencies.length)
                index = ThreadLocalRandom.current().nextLong(batchCount);
            if (index < windowBatchLatencies.length) windowBatchLatencies[(int) index] = ms;
        }

        long records() {
            return ins + upd + del;
        }

        SyncStageTag stage() {
            if (sawInitial) return sawCdc ? SyncStageTag.MIXED : SyncStageTag.INITIAL_SYNC;
            return sawCdc ? SyncStageTag.CDC : SyncStageTag.IDLE;
        }

        long[] sorted() {
            long[] samples =
                    Arrays.copyOf(
                            windowBatchLatencies,
                            (int) Math.min(batchCount, windowBatchLatencies.length));
            Arrays.sort(samples);
            return samples;
        }
    }

    static final class InitialSyncStats {
        volatile boolean started;
        boolean finished;
        long startedAtNanos, ins, upd, del, emittedRows, compactionsCompleted;
        long taskCompactionInputBytes, taskCompactionOutputBytes, bufferPreemptTotal;

        // Called under windowLock. Later batches can skip admission via the volatile flag.
        void startIfNeeded(long now) {
            if (started || finished) return;
            startedAtNanos = now;
            started = true;
        }
    }

    static final class TableGenerationStats {
        boolean hasValidPreemptBaseline;
        long lastValidPreemptBaseline, lastConfirmedFileCommitId = -1;
        long commitsConfirmed, commitRetries, commitFailures, stateSaveFailures;
        long compactionsCompleted,
                compactionFailures,
                taskCompactionInputBytes,
                taskCompactionOutputBytes;
    }
}
