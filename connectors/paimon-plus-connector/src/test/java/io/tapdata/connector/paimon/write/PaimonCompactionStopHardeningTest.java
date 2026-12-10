package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.service.PaimonStopController;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Regression suite for Slice 2 TLA+-verified fixes:
 * F2 (cancelForStop single-read runner), F3 (wrapped interruption acceptance),
 * F5 (non-final closeForStop(false) cancels compaction during STOP),
 * F15 (bounded PaimonNativeCommitterClose when stopController not started),
 * and Cascade-3 (safeDeletableUncommittedFiles excludes upgraded compactBefore files).
 */
class PaimonCompactionStopHardeningTest {

    @Test
    void f3WrappedInterruptionDuringControlledCancelMustNotPoisonControlFailure() throws Exception {
        PaimonCompactionExecutor executor = new PaimonCompactionExecutor("f3-wrapped");
        CountDownLatch entered = new CountDownLatch(1);
        Object token = new Object();
        try {
            Future<CompactResult> future = executor.submit(new CompactTask(null) {
                @Override
                protected CompactResult doCompact() {
                    entered.countDown();
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        // Mimics Paimon AsyncPositionOutputStream wrapping InterruptedException in RuntimeException
                        throw new RuntimeException("wrapped interrupt", e);
                    }
                    return new CompactResult(Collections.emptyList(), Collections.emptyList());
                }
            });
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(executor.cancelForStop(token));
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            Throwable getError = assertThrows(Exception.class, future::get);
            assertTrue(executor.isStopCancellation(getError, token));
            assertDoesNotThrow(executor::audit, "F3: wrapped InterruptedException must not poison controlFailure");
        } finally {
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void f3WrappedClosedByInterruptExceptionMustNotPoisonControlFailure() throws Exception {
        PaimonCompactionExecutor executor = new PaimonCompactionExecutor("f3-closed-by-interrupt");
        CountDownLatch entered = new CountDownLatch(1);
        Object token = new Object();
        try {
            executor.submit(new CompactTask(null) {
                @Override
                protected CompactResult doCompact() throws Exception {
                    entered.countDown();
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException e) {
                        throw new java.io.UncheckedIOException("spill channel closed", new ClosedByInterruptException());
                    }
                    return new CompactResult(Collections.emptyList(), Collections.emptyList());
                }
            });
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(executor.cancelForStop(token));
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            assertDoesNotThrow(executor::audit);
        } finally {
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void f5NonFinalCloseDuringStartedStopMustActivelyCancelInFlightCompaction() throws Exception {
        PaimonStopController controller = new PaimonStopController("f5-owner", 30, 10, 5);
        controller.start();
        PaimonStopResources.Scope scope = new PaimonStopResources().scope("f5-table", controller);
        PaimonCompactionLifecycle lifecycle = PaimonCompactionLifecycle.forTable("default.f5");
        PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        IOManager io = mock(IOManager.class);
        PaimonTableWriteContext context = new PaimonTableWriteContext("default.f5", "f5", "user",
                strategy, committer, io, Collections.emptyList(), 0L,
                PaimonTableWriteContext.CommitStateStore.NOOP, lifecycle);
        context.attachStopScope(scope);

        CountDownLatch entered = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean(false);
        lifecycle.compactionExecutor().submit(new CompactTask(null) {
            @Override
            protected CompactResult doCompact() {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException e) {
                    interrupted.set(true);
                    Thread.currentThread().interrupt();
                }
                return new CompactResult(Collections.emptyList(), Collections.emptyList());
            }
        });
        assertTrue(entered.await(3, TimeUnit.SECONDS));

        // Previously closeForStop(false) had attempt==null and blocked passively until 180s stopTimeout!
        PaimonTableWriteContext.StopOutcome outcome = context.closeForStop(false, phase -> { });
        assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS_COMPACTION_DISCARDED, outcome);
        assertTrue(interrupted.get(), "F5: closeForStop(false) under started STOP must actively cancel compaction");
        assertTrue(lifecycle.isTerminated());
        assertTrue(context.cleanupComplete());
        verify(strategy, times(1)).close();
        verify(committer, times(1)).close();
        verify(io, times(1)).close();
    }

    @Test
    void f15NativeCommitterCloseMustBoundWaitWhenStopControllerNotStarted() throws Exception {
        ExecutorService hungMaintain = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        hungMaintain.submit(() -> {
            entered.countDown();
            try { release.await(10, TimeUnit.SECONDS); } catch (InterruptedException ignored) { }
        });
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        TableCommitImpl committer = mock(TableCommitImpl.class);
        when(committer.getMaintainExecutor()).thenReturn(hungMaintain);
        PaimonStopResources.Scope unstartedScope = PaimonStopResources.Scope.standalone("ddl-drain");
        assertFalse(unstartedScope.controller().isStarted());

        PaimonNativeCommitterClose guarded =
                new PaimonNativeCommitterClose(committer, unstartedScope, TimeUnit.MILLISECONDS.toNanos(120));
        try {
            assertThrows(TimeoutException.class, guarded::close,
                    "F15: unstarted stopController must still enforce bounded maintenance wait");
            verify(committer, never()).close();
        } finally {
            release.countDown();
            hungMaintain.shutdownNow();
            assertTrue(hungMaintain.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void cascade3SafeDeletableUncommittedFilesMustExcludeUpgradedCompactBeforeFiles() {
        DataFileMeta upgradedLive = mock(DataFileMeta.class);
        when(upgradedLive.fileName()).thenReturn("data-upgraded-live.parquet");
        DataFileMeta newlyWrittenCompact = mock(DataFileMeta.class);
        when(newlyWrittenCompact.fileName()).thenReturn("data-new-compact.parquet");
        DataFileMeta newL0 = mock(DataFileMeta.class);
        when(newL0.fileName()).thenReturn("data-new-l0.parquet");

        CommitMessage msg = new CommitMessageImpl(
                BinaryRow.EMPTY_ROW, 0, 1,
                new DataIncrement(Collections.singletonList(newL0), Collections.emptyList(), Collections.emptyList()),
                new CompactIncrement(
                        Collections.singletonList(upgradedLive),
                        Arrays.asList(upgradedLive, newlyWrittenCompact),
                        Collections.emptyList()));

        List<DataFileMeta> deletable = PaimonNativeWriteAccess.safeDeletableUncommittedFiles(
                Collections.singletonList(msg));
        assertEquals(2, deletable.size());
        assertTrue(deletable.contains(newL0));
        assertTrue(deletable.contains(newlyWrittenCompact));
        assertFalse(deletable.contains(upgradedLive),
                "Cascade-3: upgraded file present in compactBefore MUST NEVER be deleted on abort!");
    }
}
