package io.tapdata.dummy.utils;

import io.tapdata.dummy.IBatchConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class BatchConsumerTest {
    private static Thread timer(BatchConsumer<?> batch) throws ReflectiveOperationException {
        Field field = BatchConsumer.class.getDeclaredField("timeoutPushTh");
        field.setAccessible(true);
        return (Thread) field.get(batch);
    }

    private static void awaitState(Thread thread, Thread.State state) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (thread.getState() != state && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        assertEquals(state, thread.getState());
    }

    @Test
    void closeRevokesQueuedTimeoutEvenWhenFinalDeliveryFails() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        CancellationException rejected = new CancellationException("stopping");
        BatchConsumer<Integer> batch = new BatchConsumer<>(3, 50, rows -> {
            attempts.incrementAndGet();
            throw rejected;
        });
        Thread timer = timer(batch);
        timer.setUncaughtExceptionHandler((thread, error) -> uncaught.set(error));
        awaitState(timer, Thread.State.TIMED_WAITING);
        synchronized (batch) {
            batch.accept(1);
            // Keep the timer queued on this monitor until close has attempted the final batch.
            awaitState(timer, Thread.State.BLOCKED);
            assertSame(rejected, assertThrows(CancellationException.class, batch::close));
        }
        timer.join(2000);
        assertFalse(timer.isAlive());
        assertNull(uncaught.get());
        batch.close();
        assertThrows(IllegalStateException.class, () -> batch.accept(2));
        assertEquals(1, attempts.get());
    }

    @Test
    void deliversFullBatchesAndFinalRemainderInOrder() throws Exception {
        List<List<Integer>> received = new ArrayList<>();
        try (IBatchConsumer<Integer> batch = IBatchConsumer.getInstance(3, 60000, received::add)) {
            for (int i = 1; i <= 7; i++) batch.accept(i);
            assertEquals(2, received.size());
        }
        assertEquals(Arrays.asList(Arrays.asList(1, 2, 3), Arrays.asList(4, 5, 6),
                Collections.singletonList(7)), received);
    }

    @Test
    void timedDeliveryLeavesNothingToConfirmOnClose() throws Exception {
        List<List<Integer>> received = new ArrayList<>();
        CountDownLatch delivered = new CountDownLatch(1);
        BatchConsumer<Integer> batch = new BatchConsumer<>(3, 50, rows -> {
            received.add(rows);
            delivered.countDown();
        });
        Thread timer = timer(batch);
        try (BatchConsumer<Integer> reader = batch) {
            reader.accept(1);
            assertTrue(delivered.await(2, TimeUnit.SECONDS));
        }
        assertFalse(timer.isAlive());
        assertEquals(Collections.singletonList(Collections.singletonList(1)), received);
    }

    @Test
    void interruptedReaderStillWaitsForTimerAndPreservesItsInterrupt() throws Exception {
        BatchConsumer<Integer> batch = new BatchConsumer<>(3, 60000, rows -> fail("empty batch"));
        Thread timer = timer(batch);
        Thread.currentThread().interrupt();
        try {
            batch.close();
            assertTrue(Thread.currentThread().isInterrupted());
            assertFalse(timer.isAlive());
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void timerFailureReachesReaderOnceOnAcceptOrClose(boolean acceptAgain) throws Exception {
        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch attempted = new CountDownLatch(1);
        IllegalStateException failure = new IllegalStateException("callback failed");
        BatchConsumer<Integer> batch = new BatchConsumer<>(3, 50, rows -> {
            attempts.incrementAndGet();
            attempted.countDown();
            throw failure;
        });
        Thread timer = timer(batch);
        timer.setUncaughtExceptionHandler((thread, error) -> uncaught.set(error));
        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> {
            try (BatchConsumer<Integer> reader = batch) {
                reader.accept(1);
                assertTrue(attempted.await(2, TimeUnit.SECONDS));
                if (acceptAgain) {
                    reader.accept(2);
                    fail("the next accept must report the timer failure");
                }
            }
        });
        assertSame(failure, thrown);
        assertFalse(timer.isAlive());
        assertNull(uncaught.get());
        assertEquals(1, attempts.get());
    }

    @Test
    void rejectedFullBatchIsNotRetriedByTryWithResources() {
        AtomicInteger attempts = new AtomicInteger();
        CancellationException rejected = new CancellationException("batch rejected");
        assertSame(rejected, assertThrows(CancellationException.class, () -> {
            try (IBatchConsumer<Integer> batch = IBatchConsumer.getInstance(2, 60000, rows -> {
                attempts.incrementAndGet();
                throw rejected;
            })) {
                batch.accept(1);
                batch.accept(2);
            }
        }));
        assertEquals(1, attempts.get());
    }
}
