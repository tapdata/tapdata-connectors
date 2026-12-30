package io.tapdata.connector.paimon.metrics;

import static io.tapdata.connector.paimon.metrics.PaimonMetricsDispatcherTest.await;
import static io.tapdata.connector.paimon.metrics.PaimonMetricsRegistryTest.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.write.*;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.*;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.operation.metrics.CommitStats;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.sink.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Collectors;

class CommitMetricsPolicyTest {
    @TempDir Path temp;

    static class Fixture implements AutoCloseable {
        final AtomicLong clock = new AtomicLong();
        final List<PaimonMetricEvent> events = new CopyOnWriteArrayList<>();
        final PaimonStopController stop = new PaimonStopController("abcdefgh", 60, 10, 5);
        final PaimonMetricsCoordinator c;
        final PaimonTableMetricsCollector table;
        final CommitMetrics kernel;
        final PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        final PaimonBucketWriterStrategy writer = mock(PaimonBucketWriterStrategy.class);
        final PaimonTableWriteContext.CommitStateStore store =
                mock(PaimonTableWriteContext.CommitStateStore.class);
        final PaimonTableWriteContext ctx;
        final Thread thread;

        Fixture() throws Exception {
            this(false);
        }

        Fixture(boolean realTime, PaimonMetricsSink... extra) throws Exception {
            List<PaimonMetricsSink> sinks = new ArrayList<>(Arrays.asList(extra));
            sinks.add(events::add);
            c =
                    new PaimonMetricsCoordinator(
                            PaimonMetricsConfig.from(new PaimonConfig()),
                            "abcdef012345",
                            stop,
                            new PaimonMicroBatchCoordinator(10, 1),
                            null,
                            realTime ? System::nanoTime : clock::get,
                            sinks);
            stop.onTerminal(c::onTerminalFreezeRequested);
            c.start();
            thread = field(c, "controlThread");
            table =
                    c.openTable(
                            "db.t",
                            new TableMetricCapabilities(BucketMode.HASH_FIXED, true, false, 30));
            kernel = new CommitMetrics(table.scope, "t");
            table.bound();
            table.install();
            ctx =
                    new PaimonTableWriteContext(
                            "db.t", "t", "user", writer, committer, null, List.of(), 7, store);
            set(ctx, "metrics", table);
            when(writer.prepareCommit(anyLong())).thenReturn(List.of());
        }

        void report(int attempts, int snapshots, boolean compact, boolean changelog) {
            ManifestEntry entry = mock(ManifestEntry.class);
            DataFileMeta file = mock(DataFileMeta.class);
            when(file.rowCount()).thenReturn(5L);
            when(file.fileSize()).thenReturn(300L);
            when(entry.kind()).thenReturn(FileKind.ADD);
            when(entry.partition()).thenReturn(BinaryRow.EMPTY_ROW);
            when(entry.file()).thenReturn(file);
            kernel.reportCommit(
                    new CommitStats(
                            List.of(entry),
                            List.of(),
                            compact ? List.of(entry) : List.of(),
                            changelog ? List.of(entry) : List.of(),
                            4,
                            snapshots,
                            attempts));
        }

        void direct(int attempts, int snapshots, boolean compact, boolean changelog) {
            doAnswer(
                            i -> {
                                report(attempts, snapshots, compact, changelog);
                                return null;
                            })
                    .when(committer)
                    .commit(anyLong(), anyList());
        }

        List<PaimonMetricEvent> events(EventType type) {
            return events.stream().filter(e -> e.type == type).collect(Collectors.toList());
        }

        Map<String, Object> first(EventType type) throws Exception {
            await(() -> !events(type).isEmpty());
            return events(type).get(0).fields;
        }

        long added() {
            return c.registry.snapshotActiveMetrics().live.stream()
                    .filter(e -> e.descriptor().name().endsWith("commit_files_added_total"))
                    .mapToLong(e -> ((ReadOnlyCounter) e.metric()).getCount())
                    .sum();
        }

        public void close() throws Exception {
            stop.complete(null);
            c.onResourcesClosed();
            thread.join(3000);
            assertFalse(thread.isAlive());
            first(EventType.SERVICE_STOP_SUMMARY);
        }
    }

    @Test
    void m01TwoSnapshotsAreNotRetries() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(2, 2, true, false);
            f.ctx.commit();
            assertTrue(f.table.commits.last.kernelRetryProven);
            assertEquals(0, f.table.commits.last.kernelRetryCount);
            var fields = f.first(EventType.COMMIT_COMPLETED);
            assertEquals(2L, fields.get("snapshots"));
            assertEquals(2L, fields.get("attempts"));
            assertEquals(1L, fields.get("filesCommitCompacted"));
            assertEquals(2, f.added());
            f.table.commits.record(f.table.commits.last, 0);
            assertEquals(2, f.added());
        }
    }

    @Test
    void m02FinallyReportOfFailedPartialCommitNeverProvesLanding() throws Exception {
        try (Fixture f = new Fixture()) {
            doThrow(new IllegalStateException()).when(f.committer).commit(anyLong(), anyList());
            when(f.committer.filterAndCommit(anyMap()))
                    .thenAnswer(
                            i -> {
                                try {
                                    throw new IllegalArgumentException();
                                } finally {
                                    f.report(2, 1, true, false);
                                }
                            });
            assertThrows(IllegalArgumentException.class, f.ctx::commit);
            assertTrue(f.ctx.hasPendingCommit());
            var o = f.table.commits.last;
            assertTrue(o.kernelReportFresh);
            assertFalse(o.kernelRetryProven);
            assertEquals(-1L, o.kernelRetryCount);
            assertFalse(o.compactionPayloadProven);
            var fields = f.first(EventType.COMMIT_COMPLETED);
            for (String key :
                    List.of(
                            "attempts",
                            "snapshots",
                            "filesAdded",
                            "filesCommitCompacted",
                            "kernelRetryCount")) assertFalse(fields.containsKey(key));
            assertEquals(0, f.added());
        }
    }

    @Test
    void m02PartialAppendFinallyReportCannotBeReusedAfterFilterConfirmsIdentifier()
            throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(1, 1, false, false);
            f.ctx.commit();
            assertEquals(1, f.added());
            doAnswer(
                            i -> {
                                try {
                                    throw new IllegalStateException("COMPACT failed after APPEND");
                                } finally {
                                    // Paimon 1.3.2 counts only tryCommit calls that returned.
                                    f.report(1, 1, true, false);
                                }
                            })
                    .when(f.committer)
                    .commit(eq(8L), anyList());
            when(f.committer.filterAndCommit(Map.of(8L, List.of()))).thenReturn(0);
            assertEquals(8L, f.ctx.commit());
            verify(f.committer).filterAndCommit(Map.of(8L, List.of()));
            verify(f.store).save(9L);
            assertFalse(f.ctx.hasPendingCommit());
            assertEquals(2, f.table.scope.kernelCommitReportSeq.get());
            var o = f.table.commits.last;
            assertEquals(NativeCommitStatus.FILTER_ALREADY_COMMITTED, o.nativeCommitStatus);
            assertEquals(LogicalCommitStatus.CONFIRMED, o.logicalCommitStatus);
            assertFalse(o.kernelReportFresh);
            assertFalse(o.kernelRetryProven);
            assertEquals(-1L, o.kernelRetryCount);
            assertFalse(o.compactionPayloadProven);
            assertNull(o.kernelSnapshot);
            assertEquals(1, f.added());
            assertEquals(1, f.c.stats.commitRetries.get());
            var retry = f.first(EventType.DEGRADATION_ALERT);
            assertEquals("COMMIT_RETRY", retry.get("alertCode"));
            assertEquals(1, retry.get("connectorRetryCount"));
            var completed = f.events(EventType.COMMIT_COMPLETED).get(1).fields;
            assertEquals(2, completed.get("nativeCommitCalls"));
            for (String key :
                    List.of(
                            "attempts",
                            "snapshots",
                            "kernelRetryCount",
                            "filesAdded",
                            "filesCommitCompacted",
                            "deltaRecordsCompacted",
                            "changelogFilesCommitCompacted",
                            "changelogRecordsCommitCompacted",
                            "compactionInputBytes",
                            "compactionOutputBytes",
                            "compactIndexFilesPresent")) {
                assertFalse(completed.containsKey(key), key);
                assertFalse(retry.containsKey(key), key);
            }
        }
    }

    @Test
    void m03AlreadyCommittedAndMissingReportBypassAndDrainWithoutRecount() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(1, 1, false, false);
            f.ctx.commit();
            f.ctx.commit();
            doAnswer(
                            i -> {
                                f.report(1, 1, false, false);
                                throw new IllegalArgumentException();
                            })
                    .when(f.committer)
                    .commit(anyLong(), anyList());
            f.ctx.commit();
            assertEquals(1L, f.first(EventType.COMMIT_SUMMARY).get("commitCount"));
            assertEquals(
                    NativeCommitStatus.FILTER_ALREADY_COMMITTED,
                    f.table.commits.last.nativeCommitStatus);
            assertNull(f.table.commits.last.kernelSnapshot);
            assertEquals(2, f.added());
            doNothing().when(f.committer).commit(anyLong(), anyList());
            f.ctx.commit();
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 3);
            for (int i : List.of(1, 2)) {
                var fields = f.events(EventType.COMMIT_COMPLETED).get(i).fields;
                assertFalse(fields.containsKey("filesAdded"));
                assertFalse(fields.containsKey("kernelRetryCount"));
            }
        }
    }

    @Test
    void laterReportDuringStateSaveCannotReplaceNativeCallEvidence() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(1, 1, false, false);
            doAnswer(
                            i -> {
                                f.report(4, 2, true, false);
                                return null;
                            })
                    .when(f.store)
                    .save(8);
            f.ctx.commit();
            assertEquals(2, f.table.scope.kernelCommitReportSeq.get());
            assertEquals(1, f.table.commits.last.kernelSnapshot.reportSequence);
            assertEquals(0L, f.first(EventType.COMMIT_COMPLETED).get("kernelRetryCount"));
            assertEquals(1, f.added());
        }
    }

    @Test
    void m04SaveFailureKeepsConfirmedEvidence() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(3, 2, true, false);
            IOException error = new IOException("secret");
            doThrow(error).when(f.store).save(8);
            assertSame(error, assertThrows(IOException.class, f.ctx::commit));
            var fields = f.first(EventType.COMMIT_COMPLETED);
            assertEquals("STATE_SAVE_FAILED", fields.get("logicalCommitStatus"));
            assertEquals("DIRECT_CONFIRMED", fields.get("nativeCommitStatus"));
            assertEquals("FAILED", fields.get("stateSaveStatus"));
            assertEquals(1L, fields.get("kernelRetryCount"));
            assertEquals(2L, fields.get("filesAdded"));
            assertEquals(2, f.added());
            assertEquals(1, f.c.stats.stateSaveFailures.get());
        }
    }

    static CommitMessage indexMessage() {
        return new CommitMessageImpl(
                BinaryRow.EMPTY_ROW,
                0,
                1,
                DataIncrement.emptyIncrement(),
                new CompactIncrement(
                        List.of(),
                        List.of(),
                        List.of(),
                        List.of(mock(IndexFileMeta.class)),
                        List.of()));
    }

    @Test
    void finalIndexOnlyAndUnknownType() throws Exception {
        try (Fixture f = new Fixture()) {
            assertFalse(CommitObservation.hasCompactIndex(List.of(mock(CommitMessage.class))));
            f.direct(1, 1, false, false);
            CommitMessage message = indexMessage();
            when(f.writer.prepareFinalCommit(7)).thenReturn(List.of(message));
            f.ctx.closeForStop(true, phase -> {});
            var fields = f.first(EventType.COMMIT_COMPLETED);
            assertEquals("FINAL_COMPACTION", fields.get("trigger"));
            assertEquals(true, fields.get("compactIndexFilesPresent"));
            assertEquals(0L, fields.get("filesCommitCompacted"));
        }
    }

    @Test
    void changelogOnly() throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(1, 1, false, true);
            f.ctx.commit();
            assertEquals(
                    1L, f.first(EventType.COMMIT_COMPLETED).get("changelogFilesCommitCompacted"));
        }
    }

    @Test
    void servicePublicationFailureAfterSaveKeepsNativeEvidenceAndBypassesThrottle()
            throws Exception {
        var sink = new RecordingPrometheusSink();
        var f = new Local(temp, true, ignored -> {}, false, sink);
        var failure = new IllegalStateException("publish failed");
        try {
            var t = f.create("publication", "-1", false, false);
            f.insert(t, 1, true);
            f.insert(t, 2, true);
            sink.awaitRegistered(f.metrics.registry.snapshotActiveMetrics());
            var batches =
                    spy((PaimonMicroBatchCoordinator) field(f.service, "microBatchCoordinator"));
            set(f.service, "microBatchCoordinator", batches);
            doThrow(failure).when(batches).publishCommit(any(), anyLong(), same(f.stop));

            assertSame(
                    failure, assertThrows(IllegalStateException.class, () -> f.insert(t, 3, true)));
            assertFalse(f.writer(t).hasPendingCommit());
            var stats = f.metrics.stats;
            assertEquals(2, stats.totalCommits.get());
            assertEquals(1, stats.commitFailures.get());
            assertEquals(0, stats.stateSaveFailures.get());
            assertEquals(2, commitCount(sink, "success"));
            assertEquals(1, commitCount(sink, "failed"));
            assertEquals(3, ((ReadOnlyCounter) sink.metric("commit_files_added_total")).getCount());

            assertEquals(1L, f.first(EventType.COMMIT_SUMMARY).fields.get("commitCount"));
            var alert = f.first(EventType.DEGRADATION_ALERT).fields;
            assertEquals("COMMIT_FAILED", alert.get("alertCode"));
            assertEquals("CONFIRM", alert.get("failureStage"));
            assertEquals("IllegalStateException", alert.get("errorType"));
            assertEquals(2, f.events(EventType.COMMIT_COMPLETED).size());
            for (var fields : List.of(alert, f.events(EventType.COMMIT_COMPLETED).get(1).fields)) {
                assertEquals("FAILED_OR_UNKNOWN", fields.get("logicalCommitStatus"));
                assertEquals("DIRECT_CONFIRMED", fields.get("nativeCommitStatus"));
                assertEquals("SUCCEEDED", fields.get("stateSaveStatus"));
                assertEquals(0L, fields.get("kernelRetryCount"));
                assertEquals(1L, fields.get("filesAdded"));
            }
            assertTrue(f.events(EventType.DIAGNOSTIC_FAILURE).isEmpty());
        } finally {
            try {
                f.close();
            } catch (IllegalStateException sticky) {
                assertSame(failure, sticky);
            }
        }
        f.first(EventType.SERVICE_STOP_SUMMARY);
        assertTrue(f.events(EventType.DIAGNOSTIC_FAILURE).isEmpty());
    }

    private static long commitCount(RecordingPrometheusSink sink, String result) {
        return sink.snapshot().values().stream()
                .filter(e -> e.descriptor().name().equals("paimon_connector_commits_total"))
                .filter(e -> result.equals(e.descriptor().labels().get("result")))
                .mapToLong(e -> ((ReadOnlyCounter) e.metric()).getCount())
                .sum();
    }

    @Test
    void publicationFailureAfterRetryKeepsOriginalBusinessCauseAndActualDiagnostic()
            throws Exception {
        var f = new Local(temp);
        var first = new IllegalStateException("first filter failed");
        var publish = new IllegalArgumentException("retry publication failed");
        try {
            var t = f.create("retry_publish", "2", false, true);
            f.insert(t, 1, false);
            var ctx = f.writer(t);
            var committer = spy((PaimonTableCommitter) field(ctx, "tableCommitter"));
            set(ctx, "tableCommitter", committer);
            doThrow(new IllegalStateException()).when(committer).commit(anyLong(), anyList());
            doThrow(first).doCallRealMethod().when(committer).filterAndCommit(anyMap());
            var batches =
                    spy((PaimonMicroBatchCoordinator) field(f.service, "microBatchCoordinator"));
            set(f.service, "microBatchCoordinator", batches);
            doThrow(publish).when(batches).publishCommit(any(), anyLong(), same(f.stop));

            assertSame(
                    first,
                    assertThrows(
                            IllegalStateException.class,
                            () -> f.service.afterInitialSync(f.context, t)));
            assertTrue(Arrays.asList(first.getSuppressed()).contains(publish));
            assertEquals(0, f.metrics.stats.totalCommits.get());
            assertEquals(1, f.metrics.stats.commitFailures.get());
            var commit = f.first(EventType.COMMIT_COMPLETED).fields;
            assertEquals("FILTER_RECOMMITTED", commit.get("nativeCommitStatus"));
            assertEquals("SUCCEEDED", commit.get("stateSaveStatus"));
            assertEquals("FAILED_OR_UNKNOWN", commit.get("logicalCommitStatus"));
            var alert =
                    f.events(EventType.DEGRADATION_ALERT).stream()
                            .filter(e -> "COMMIT_FAILED".equals(e.fields.get("alertCode")))
                            .findFirst()
                            .orElseThrow()
                            .fields;
            assertEquals("CONFIRM", alert.get("failureStage"));
            assertEquals("SUCCEEDED", alert.get("stateSaveStatus"));
            assertEquals("FAILED_OR_UNKNOWN", alert.get("logicalCommitStatus"));
            assertEquals("IllegalArgumentException", alert.get("errorType"));
            assertEquals("IllegalArgumentException", ctx.metrics().commits.last.errorType);
            assertTrue(f.events(EventType.DIAGNOSTIC_FAILURE).isEmpty());
        } finally {
            try {
                f.close();
            } catch (IllegalStateException sticky) {
                assertSame(first, sticky);
            }
        }
        f.first(EventType.SERVICE_STOP_SUMMARY);
        assertTrue(f.events(EventType.DIAGNOSTIC_FAILURE).isEmpty());
    }

    @Test
    void interruptedFirstWaitPreservesInitialFilterFailure() throws Exception {
        assertInterruptedWait(1, FailureStage.CONFIRM);
    }

    @ParameterizedTest
    @EnumSource(value = FailureStage.class, names = {"STATE_SAVE", "CONFIRM"})
    void interruptedSecondWaitPreservesCompletedRetryFailure(FailureStage stage) throws Exception {
        assertInterruptedWait(2, stage);
    }

    private void assertInterruptedWait(int interruptAt, FailureStage stage) throws Exception {
        var f = new Local(temp);
        var interrupted = new InterruptedException("retry wait " + interruptAt);
        var failure = new UnsupportedOperationException("last completed stage failed");
        boolean firstWait = interruptAt == 1;
        var initial = firstWait ? failure : new IllegalStateException("initial filter failed");
        var waits = new AtomicInteger();
        boolean save = stage == FailureStage.STATE_SAVE;
        try {
            var t = f.create("retry_interrupted", "2", false, true);
            f.insert(t, 1, false);
            var ctx = f.writer(t);
            var committer = spy((PaimonTableCommitter) field(ctx, "tableCommitter"));
            set(ctx, "tableCommitter", committer);
            doThrow(new IllegalStateException("direct failed"))
                    .when(committer)
                    .commit(anyLong(), anyList());
            doThrow(initial).doCallRealMethod().when(committer).filterAndCommit(anyMap());
            if (save) {
                var store = mock(PaimonTableWriteContext.CommitStateStore.class);
                doThrow(failure).when(store).save(anyLong());
                set(ctx, "commitStateStore", store);
            } else if (!firstWait) {
                var batches =
                        spy((PaimonMicroBatchCoordinator) field(f.service, "microBatchCoordinator"));
                set(f.service, "microBatchCoordinator", batches);
                doThrow(failure).when(batches).publishCommit(any(), anyLong(), same(f.stop));
            }
            var waiterType = f.service.getClass().getDeclaredField("retryWaiter").getType();
            var waiter =
                    mock(
                            waiterType,
                            invocation -> {
                                if (waits.incrementAndGet() == interruptAt) throw interrupted;
                                return null;
                            });
            set(f.service, "retryWaiter", waiter);

            assertSame(
                    interrupted,
                    assertThrows(
                            InterruptedException.class,
                            () -> f.service.afterInitialSync(f.context, t)));
            assertTrue(Thread.interrupted());
            assertTrue(Arrays.asList(interrupted.getSuppressed()).contains(initial));
            assertEquals(interruptAt, waits.get());
            verify(committer, times(interruptAt)).filterAndCommit(anyMap());
            assertEquals(1, f.metrics.stats.commitFailures.get());
            assertEquals(0, f.metrics.stats.totalCommits.get());
        } finally {
            Thread.interrupted();
            try {
                f.close();
            } catch (InterruptedException sticky) {
                assertSame(interrupted, sticky);
            }
        }
        f.first(EventType.SERVICE_STOP_SUMMARY);
        var alert =
                f.events(EventType.DEGRADATION_ALERT).stream()
                        .filter(e -> "COMMIT_FAILED".equals(e.fields.get("alertCode")))
                        .findFirst()
                        .orElseThrow()
                        .fields;
        if (firstWait) {
            assertEquals("UNKNOWN_OR_FAILED", alert.get("nativeCommitStatus"));
            assertEquals("NOT_ATTEMPTED", alert.get("stateSaveStatus"));
        } else {
            assertEquals("FILTER_RECOMMITTED", alert.get("nativeCommitStatus"));
            assertEquals(save ? "FAILED" : "SUCCEEDED", alert.get("stateSaveStatus"));
        }
        assertEquals(stage.name(), alert.get("failureStage"));
        assertEquals("UnsupportedOperationException", alert.get("errorType"));
    }

    @ParameterizedTest
    @EnumSource(value = FailureStage.class, names = {"STATE_SAVE", "CONFIRM"})
    void retryFailureMatchesLastStageWithoutReplacingBusinessFailure(FailureStage stage)
            throws Exception {
        var f = new Local(temp);
        var first = new IllegalStateException("initial filter failed");
        boolean save = stage == FailureStage.STATE_SAVE;
        Exception retry =
                save ? new IOException("save failed") : new IllegalArgumentException("filter failed");
        CommitObservation observation;
        try {
            var t = f.create("retry_failure", "2", false, true);
            f.insert(t, 1, false);
            var ctx = f.writer(t);
            var committer = spy((PaimonTableCommitter) field(ctx, "tableCommitter"));
            set(ctx, "tableCommitter", committer);
            var waiter = f.service.getClass().getDeclaredField("retryWaiter").getType();
            set(f.service, "retryWaiter", mock(waiter));
            doThrow(new IllegalStateException("direct failed"))
                    .when(committer)
                    .commit(anyLong(), anyList());
            if (save) {
                doThrow(first).doCallRealMethod().when(committer).filterAndCommit(anyMap());
                var store = mock(PaimonTableWriteContext.CommitStateStore.class);
                doThrow(retry).when(store).save(anyLong());
                set(ctx, "commitStateStore", store);
            } else {
                // Exhaust all service retries, then allow STOP to confirm the pending envelope.
                doThrow(first, new RuntimeException(), new UnsupportedOperationException(), retry)
                        .doCallRealMethod()
                        .when(committer)
                        .filterAndCommit(anyMap());
            }
            assertSame(
                    first,
                    assertThrows(
                            IllegalStateException.class,
                            () -> f.service.afterInitialSync(f.context, t)));
            assertTrue(Arrays.asList(first.getSuppressed()).contains(retry));
            assertEquals(!save, ctx.hasPendingCommit());
            observation = ctx.metrics().commits.last;
        } finally {
            try {
                f.close();
            } catch (IllegalStateException sticky) {
                assertSame(first, sticky);
            }
        }
        f.first(EventType.SERVICE_STOP_SUMMARY);
        assertSame(first, f.stop.terminal().failure);
        var alert =
                f.events(EventType.DEGRADATION_ALERT).stream()
                        .filter(e -> "COMMIT_FAILED".equals(e.fields.get("alertCode")))
                        .findFirst()
                        .orElseThrow()
                        .fields;
        var status =
                save ? LogicalCommitStatus.STATE_SAVE_FAILED : LogicalCommitStatus.FAILED_OR_UNKNOWN;
        assertEquals(stage, observation.failureStage);
        assertEquals(status, observation.logicalCommitStatus);
        assertEquals(stage.name(), alert.get("failureStage"));
        assertEquals(status.name(), alert.get("logicalCommitStatus"));
        String type = retry.getClass().getSimpleName();
        assertAll(
                () -> assertEquals(type, observation.errorType),
                () -> assertEquals(type, alert.get("errorType")),
                () ->
                        assertFalse(
                                f.events(EventType.DIAGNOSTIC_FAILURE).stream()
                                        .anyMatch(
                                                e -> "STOP_CONTROL".equals(e.fields.get("failureStage"))),
                                "STOP must not report the same business failure twice"));
    }

    @Test
    void outerAndImmediateRetriesAreOneLogicalCommit() throws Exception {
        try (Local f = new Local(temp)) {
            var t = f.create("retry", "2", false, true);
            f.insert(t, 1, false);
            var ctx = f.writer(t);
            PaimonTableCommitter nativeCommitter = field(ctx, "tableCommitter");
            var proxy = spy(nativeCommitter);
            set(ctx, "tableCommitter", proxy);
            doThrow(new IllegalStateException()).when(proxy).commit(anyLong(), anyList());
            doThrow(new IllegalStateException())
                    .doCallRealMethod()
                    .when(proxy)
                    .filterAndCommit(anyMap());
            f.service.afterInitialSync(f.context, t);
            var fields = f.first(EventType.COMMIT_COMPLETED).fields;
            assertEquals(3, fields.get("nativeCommitCalls"));
            assertEquals(2, fields.get("connectorRetryCount"));
            assertEquals("FILTER_RECOMMITTED", fields.get("nativeCommitStatus"));
            assertEquals(1, f.events(EventType.COMMIT_COMPLETED).size());
            assertEquals(1, f.metrics.stats.totalCommits.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"deadline", "ddl", "heartbeat", "terminal"})
    void flushExactlyOnce(String reason) throws Exception {
        try (Fixture f = new Fixture()) {
            f.direct(1, 1, false, false);
            f.ctx.commit();
            f.clock.set(TimeUnit.SECONDS.toNanos(10) - TimeUnit.MILLISECONDS.toNanos(1));
            for (int i = 0; i < 4; i++) f.ctx.commit();
            assertTrue(f.events(EventType.COMMIT_SUMMARY).isEmpty());
            switch (reason) {
                case "deadline":
                    f.clock.set(TimeUnit.SECONDS.toNanos(10));
                    f.ctx.commit();
                    break;
                case "ddl":
                    f.ctx.close();
                    break;
                case "heartbeat":
                    f.clock.set(TimeUnit.SECONDS.toNanos(180));
                    f.c.notifyEarlierDeadline();
                    break;
                default:
                    f.stop.complete(null);
            }
            var summary = f.first(EventType.COMMIT_SUMMARY);
            assertEquals(4L, summary.get("commitCount"));
            assertEquals(4L, summary.get("totalFilesAdded"));
            assertEquals(20L, summary.get("totalDeltaRecords"));
            f.stop.complete(null);
            f.first(EventType.SERVICE_STOP_SUMMARY);
            assertEquals(1, f.events(EventType.COMMIT_SUMMARY).size());
            assertEquals(
                    reason.equals("deadline") ? 2 : 1, f.events(EventType.COMMIT_COMPLETED).size());
        }
    }

    @Test
    void realCommitBucketWakesParkedControlAndFlushesAfterTenSecondsWithoutFurtherEvents()
            throws Exception {
        CountDownLatch flushed = new CountDownLatch(1);
        try (Local f =
                new Local(
                        temp,
                        true,
                        x -> {},
                        true,
                        e -> {
                            if (e.type == EventType.COMMIT_SUMMARY) flushed.countDown();
                        })) {
            var t = f.create("deadline", "-1", false, false);
            long start = System.nanoTime();
            f.insert(t, 1, true);
            assertEquals(0L, f.first(EventType.COMMIT_COMPLETED).fields.get("kernelRetryCount"));
            Thread control = field(f.metrics, "controlThread");
            await(() -> control.getState() == Thread.State.TIMED_WAITING);
            for (int i = 2; i <= 5; i++) f.insert(t, i, true);
            assertTrue(flushed.await(14, TimeUnit.SECONDS));
            assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(10));
            assertEquals(4L, f.first(EventType.COMMIT_SUMMARY).fields.get("commitCount"));
            assertEquals(1, f.events(EventType.COMMIT_COMPLETED).size());
        }
    }

    @Test
    void failedAndUnprovenEmptyCommitsDoNotOpenThrottleWindowForRecoveryCommit() throws Exception {
        try (Fixture f = new Fixture()) {
            // t = 0s: failed commit (native failure -> FAILED_OR_UNKNOWN).
            doThrow(new IllegalStateException("fail")).when(f.committer).commit(anyLong(), anyList());
            when(f.committer.filterAndCommit(anyMap()))
                    .thenThrow(new IllegalArgumentException("filter fail"));
            assertThrows(IllegalArgumentException.class, f.ctx::commit);
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 1);

            // t = 1s: unproven empty / already-committed recovery (kernelRetryProven == false).
            f.clock.set(TimeUnit.SECONDS.toNanos(1));
            reset(f.committer);
            when(f.committer.filterAndCommit(anyMap())).thenReturn(0);
            f.ctx.retryPendingCommit();
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 2);

            // t = 2s (< 10s): first real confirmed ordinary commit must emit immediately.
            f.clock.set(TimeUnit.SECONDS.toNanos(2));
            f.direct(1, 1, false, false);
            f.ctx.commit();
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 3);
            assertTrue(f.events(EventType.COMMIT_SUMMARY).isEmpty());

            // t = 3s: second confirmed ordinary commit IS throttled into the window opened at t=2s.
            f.clock.set(TimeUnit.SECONDS.toNanos(3));
            f.ctx.commit();
            assertEquals(3, f.events(EventType.COMMIT_COMPLETED).size());

            // t = 4s: unproven empty direct commit (no kernel report -> kernelRetryProven=false)
            // flushes the pending summary and does NOT open a throttle window for t = 5s.
            f.clock.set(TimeUnit.SECONDS.toNanos(4));
            doNothing().when(f.committer).commit(anyLong(), anyList());
            f.ctx.commit();
            await(() -> f.events(EventType.COMMIT_SUMMARY).size() == 1);
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 4);

            // t = 5s (< 10s): confirmed ordinary commit emits immediately.
            f.clock.set(TimeUnit.SECONDS.toNanos(5));
            f.direct(1, 1, false, false);
            f.ctx.commit();
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 5);
        }
        // Failed commit alone at t = 0s must not open a throttle window for a confirmed ordinary
        // commit at t = 2s.
        try (Fixture f = new Fixture()) {
            assertTrue(f.table.beginCommit(CommitTrigger.SIZE));
            f.table.finishCommit(new IllegalStateException("commit failed"));
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 1);

            f.clock.set(TimeUnit.SECONDS.toNanos(2));
            f.direct(1, 1, false, false);
            f.ctx.commit();
            await(() -> f.events(EventType.COMMIT_COMPLETED).size() == 2);
            assertTrue(f.events(EventType.COMMIT_SUMMARY).isEmpty());
        }
    }
}
