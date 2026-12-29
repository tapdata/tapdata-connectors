package io.tapdata.connector.doris.streamload;

import io.tapdata.connector.doris.streamload.rest.models.RespContent;
import io.tapdata.entity.schema.TapTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class DorisWriteCoordinatorTest {
    private final DorisWriteCoordinator writer = new DorisWriteCoordinator();
    private final TapTable table = new TapTable("orders", "orders");
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final AtomicInteger uploads = new AtomicInteger();

    private RespContent send(TapTable target, long key, Callable<RespContent> put) throws Exception {
        return writer.send(target, Collections.singleton("id"), key,
                new DorisBatch(1024, new JsonSerializer()), put);
    }

    @Test
    void sameKeyWaitsAcrossAnInterveningKeyAndNewTableObject() throws Exception {
        overlap(false);
    }

    @Test
    void failureReachesQueuedWriterAndDoesNotPoisonRetry() throws Exception {
        overlap(true);
    }

    @Test
    void stoppingUnblocksQueuedKeysWithoutStartingAnotherUpload() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<RespContent> first = pool.submit(() -> send(table, 1, () -> {
                entered.countDown();
                release.await();
                return null;
            }));
            assertTrue(entered.await(4, TimeUnit.SECONDS));
            Future<RespContent> next = pool.submit(() -> send(table, 1, () -> {
                uploads.incrementAndGet();
                return null;
            }));
            assertThrows(TimeoutException.class, () -> next.get(250, TimeUnit.MILLISECONDS));
            writer.stop();
            assertThrows(ExecutionException.class, () -> next.get(4, TimeUnit.SECONDS));
            assertEquals(0, uploads.get());
            release.countDown();
            assertThrows(ExecutionException.class, first::get);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private void overlap(boolean reject) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        IOException failure = new IOException("first upload failed");
        try {
            Future<RespContent> first = pool.submit(() -> send(table, 1, () -> {
                entered.countDown();
                release.await();
                if (reject) throw failure;
                return null;
            }));
            assertTrue(entered.await(4, TimeUnit.SECONDS));
            // A distinct key must finish even though the older request is still blocked.
            send(table, 2, () -> null);
            CountDownLatch ready = new CountDownLatch(1);
            Future<RespContent> next = pool.submit(() -> {
                ready.countDown();
                return send(new TapTable("orders", "orders"), 1, () -> {
                    uploads.incrementAndGet();
                    return null;
                });
            });
            assertTrue(ready.await(4, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> next.get(250, TimeUnit.MILLISECONDS));
            release.countDown();
            if (reject) {
                assertSame(failure, assertThrows(ExecutionException.class, first::get).getCause());
                assertSame(failure, assertThrows(ExecutionException.class, next::get).getCause());
                assertEquals(0, uploads.get());
                send(table, 1, () -> { uploads.incrementAndGet(); return null; });
            } else {
                first.get();
                next.get();
            }
            assertEquals(1, uploads.get());
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }
}
