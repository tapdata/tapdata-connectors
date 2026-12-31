package io.tapdata.connector.paimon.service;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.core.execution.JobClient;
import org.junit.jupiter.api.Test;

import java.sql.SQLTimeoutException;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PaimonQueryHandleTest {
    @Test
    void cancelsLateJobOnlyOnceAndNeverDeliversAfterCancel() throws Exception {
        AtomicReference<Runnable> hook = new AtomicReference<>();
        PaimonQueryHandle handle = new PaimonQueryHandle(new PaimonQueryLimits(
                Map.of("inspectRegisterCancel", (Consumer<Runnable>) hook::set)), ignored -> fail());
        JobClient client = mock(JobClient.class);
        CompletableFuture<JobExecutionResult> end = new CompletableFuture<>();
        when(client.getJobExecutionResult()).thenReturn(end);
        when(client.cancel()).thenReturn(CompletableFuture.completedFuture(null));
        try {
            handle.register();
            hook.get().run();
            handle.bind(client);
            hook.get().run();
            verify(client, timeout(1000).times(1)).cancel();
            assertThrows(CancellationException.class, () -> handle.publish(42));
            assertThrows(CancellationException.class, handle::receive);
        } finally {
            end.complete(null);
            handle.finish();
        }
    }

    @Test
    void failedConsumerWakesWorkerAndKeepsIdentity() throws Exception {
        RuntimeException error = new RuntimeException("consumer");
        Thread caller = Thread.currentThread();
        PaimonQueryHandle handle = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), batch -> {
            assertSame(caller, Thread.currentThread());
            throw error;
        });
        handle.register();
        CompletableFuture<Throwable> worker = CompletableFuture.supplyAsync(() ->
                assertThrows(RuntimeException.class, () -> handle.publish(1)));
        try {
            assertSame(error, assertThrows(RuntimeException.class, handle::receive));
            assertSame(error, worker.get(1, TimeUnit.SECONDS));
        } finally { handle.finish(); }
    }

    @Test
    void deadlineWakesWaitingCallerAndPreservesInterrupt() throws Exception {
        PaimonQueryHandle timed = new PaimonQueryHandle(new PaimonQueryLimits(Map.of("queryTimeoutSeconds", 1)), null);
        try {
            timed.register();
            assertThrows(SQLTimeoutException.class, timed::receive);
        } finally { timed.finish(); }
        PaimonQueryHandle interrupted = new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null);
        try {
            interrupted.register();
            Thread.currentThread().interrupt();
            assertThrows(InterruptedException.class, interrupted::receive);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            interrupted.finish();
        }
    }

    @Test
    void failedCloseRetainsResourceUntilRecovery() throws Exception {
        PaimonStopResources ledger = new PaimonStopResources();
        PaimonStopResources.Scope scope = ledger.scope("query", new PaimonStopController("test", 180, 120, 30));
        PaimonQueryHandle handle = scope.reserve("handle").bind(new PaimonQueryHandle(new PaimonQueryLimits(Map.of()), null));
        AtomicInteger attempts = new AtomicInteger();
        handle.closeResource(() -> {
            if (attempts.incrementAndGet() == 1) throw new IllegalStateException("close failed");
        });
        handle.release(scope);
        handle.finish();
        assertThrows(IllegalStateException.class, handle::receive);
        assertFalse(ledger.isEmpty());
        ledger.recoverExcept(null);
        assertTrue(ledger.isEmpty());
        assertEquals(2, attempts.get());
    }
}
