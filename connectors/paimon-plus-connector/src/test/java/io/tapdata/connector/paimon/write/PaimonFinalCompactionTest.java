package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Verifies the no-forced-stop-compaction contract on {@link PaimonTableWriteContext#closeForStop}:
 * STOP never invokes stop-only {@code prepareFinalCommit(true)} or creates stop-only commits;
 * instead it immediately cancels queued/in-flight compaction cleanly and closes all resources
 * after physical termination.
 */
class PaimonFinalCompactionTest {

    @Test
    void stopCloseSkipsForcedFinalPrepareAndNeverCommitsOrAdvancesIdentifier() throws Exception {
        Fixture f = new Fixture();
        assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS,
                f.context.closeForStop(true, phase -> { }));
        verify(f.strategy, never()).prepareFinalCommit(anyLong());
        verify(f.committer, never()).commit(anyLong(), anyList());
        assertEquals(-1L, f.saved.get());
        assertTrue(f.context.cleanupComplete());
        // Repeat close is idempotent and does not close resources twice.
        assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS,
                f.context.closeForStop(true, phase -> { }));
        verify(f.strategy, times(1)).close();
        verify(f.committer, times(1)).close();
    }

    @Test
    void stopCloseImmediatelyCancelsInFlightCompactionAndReturnsDiscarded() throws Exception {
        PaimonCompactionLifecycle lifecycle = PaimonCompactionLifecycle.forTable("default.cancel-stop");
        PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        AtomicLong saved = new AtomicLong(-1);
        PaimonTableWriteContext context = new PaimonTableWriteContext("default.t", "t", "user",
                strategy, committer, null, Collections.emptyList(), 7, saved::set, lifecycle);

        CountDownLatch entered = new CountDownLatch(1);
        lifecycle.compactionExecutor().submit(new CompactTask(null) {
            @Override
            protected CompactResult doCompact() throws Exception {
                entered.countDown();
                new CountDownLatch(1).await();
                return new CompactResult(Collections.emptyList(), Collections.emptyList());
            }
        });
        assertTrue(entered.await(3, TimeUnit.SECONDS));

        assertEquals(PaimonTableWriteContext.StopOutcome.SUCCESS_COMPACTION_DISCARDED,
                context.closeForStop(true, phase -> { }));
        verify(strategy, never()).prepareFinalCommit(anyLong());
        verify(committer, never()).commit(anyLong(), anyList());
        assertEquals(-1L, saved.get());
        assertTrue(lifecycle.isTerminated());
        assertTrue(context.cleanupComplete());
        verify(strategy, times(1)).close();
        verify(committer, times(1)).close();
    }

    @Test
    void stopCloseWithUnconfirmedBusinessBarrierRemainsHardFailureAndStillCleansResources() throws Exception {
        Fixture f = new Fixture();
        f.context.markFailed();
        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> f.context.closeForStop(true, phase -> { }));
        assertTrue(failure.getMessage().contains("business barrier"));
        assertTrue(f.context.cleanupComplete());
        verify(f.strategy, never()).prepareFinalCommit(anyLong());
        verify(f.strategy, times(1)).close();
        verify(f.committer, times(1)).close();
        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> f.context.closeForStop(true, phase -> { })));
    }

    @Test
    void unknownBusinessPendingCommitMustFailCleanStopAndStayPending() throws Exception {
        Fixture f = new Fixture();
        java.util.List<CommitMessage> messages = Collections.singletonList(compactionMessage());
        when(f.strategy.prepareCommit(7)).thenReturn(messages);
        RuntimeException direct = new RuntimeException("commit unknown");
        RuntimeException recovery = new RuntimeException("confirmation unavailable");
        doThrow(direct).when(f.committer).commit(7, messages);
        when(f.committer.filterAndCommit(anyMap())).thenThrow(recovery);
        assertSame(recovery, assertThrows(RuntimeException.class, f.context::commit));
        assertTrue(f.context.hasPendingCommit());

        IllegalStateException stopFailure = assertThrows(IllegalStateException.class,
                () -> f.context.closeForStop(true, phase -> { }));
        assertTrue(stopFailure.getMessage().contains("business barrier"));
        assertTrue(f.context.hasPendingCommit());
        assertEquals(-1L, f.saved.get());
        assertTrue(f.context.cleanupComplete());
    }

    static CommitMessage compactionMessage() {
        return new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, 1, DataIncrement.emptyIncrement(),
                new CompactIncrement(Collections.singletonList(mock(DataFileMeta.class)),
                        Collections.singletonList(mock(DataFileMeta.class)), Collections.emptyList()));
    }

    private static class Fixture {
        final PaimonBucketWriterStrategy strategy = mock(PaimonBucketWriterStrategy.class);
        final PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        final AtomicLong saved = new AtomicLong(-1);
        final PaimonTableWriteContext context = new PaimonTableWriteContext("default.t", "t", "user",
                strategy, committer, null, Collections.emptyList(), 7, saved::set);
    }
}
