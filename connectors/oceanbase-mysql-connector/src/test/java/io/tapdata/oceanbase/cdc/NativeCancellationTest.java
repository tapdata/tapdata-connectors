package io.tapdata.oceanbase.cdc;

import io.netty.util.BooleanSupplier;
import io.tapdata.data.ob.ReadLogPayload;
import io.tapdata.entity.logger.Log;
import io.tapdata.oceanbase.bean.OceanbaseConfig;
import io.tapdata.oceanbase.connector.OceanbaseConnector;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@Timeout(20)
class NativeCancellationTest {
    @TempDir Path runtime;

    private class Reader extends OceanbaseNativeReader {
        final AtomicBoolean alive = new AtomicBoolean(true);
        final AtomicBoolean failLiveness = new AtomicBoolean();
        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch eof = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(0);
        volatile Path directory;
        volatile Thread readThread;
        boolean ready = true;

        Reader() {
            super(new OceanbaseConfig(), "cancellation", mock(Log.class));
            tableList = Collections.emptyList();
        }

        @Override File extractHelper(File dir) throws IOException {
            directory = dir.toPath();
            Files.createSymbolicLink(directory.resolve("obcdc"), runtime);
            Path script = directory.resolve("helper");
            Files.write(script, ("#!/bin/sh\ncat >/dev/null\necho $$ > helper.pid\n"
                    + (ready ? "echo 'launch ok' >&2\n" : "") + "exec sleep 60\n")
                    .getBytes(StandardCharsets.UTF_8));
            assertTrue(script.toFile().setExecutable(true));
            return script.toFile();
        }

        @Override protected void run(Iterator<ReadLogPayload> payloads, BooleanSupplier isAlive)
                throws InterruptedException {
            readThread = Thread.currentThread();
            reading.countDown();
            // This is the real framed stdout iterator, blocked on readInt until the child exits.
            assertFalse(payloads.hasNext());
            eof.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
        }

        Future<?> launch(ExecutorService executor) {
            return executor.submit(() -> {
                try { start(() -> {
                    if (failLiveness.compareAndSet(true, false)) throw new IllegalStateException("transient liveness failure");
                    return alive.get();
                }); }
                catch (Throwable failure) { throw new AssertionError(failure); }
            });
        }
    }

    private void awaitBlockedRead(Reader reader) throws Exception {
        assertTrue(reader.reading.await(5, TimeUnit.SECONDS));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (java.util.Arrays.stream(reader.readThread.getStackTrace())
                .noneMatch(frame -> frame.getClassName().equals("java.io.DataInputStream")
                        && frame.getMethodName().equals("readInt"))) {
            assertTrue(System.nanoTime() < deadline, "reader must be blocked in the helper pipe");
            Thread.sleep(10);
        }
    }

    @Test void cancelledBeforeStartDoesNotAllocateAHelperDirectory() throws Throwable {
        Reader reader = new Reader();
        reader.start(() -> false);
        assertNull(reader.directory);
        reader.stop();
    }

    @Test void livenessCancellationUnblocksSilentHelperWithoutExplicitStop() throws Exception {
        for (int reset = 0; reset < 2; reset++) {
            checkCancellation(false, true);
        }
    }

    @Test void connectorStopUnblocksSilentHelper() throws Exception {
        checkCancellation(true, true);
    }

    @Test void cancellationBeforeReadyDoesNotWaitForLaunchTimeout() throws Exception {
        checkCancellation(false, false);
    }

    private void checkCancellation(boolean connectorStop, boolean ready) throws Exception {
        Path shared = runtime.resolve("library");
        Files.write(shared, new byte[]{1});
        Reader reader = new Reader();
        reader.ready = ready;
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> future = reader.launch(executor);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (reader.directory == null || !Files.exists(reader.directory.resolve("helper.pid"))) {
                assertTrue(System.nanoTime() < deadline, "helper must launch");
                Thread.sleep(10);
            }
            String pid = Files.readAllLines(reader.directory.resolve("helper.pid")).get(0);
            if (ready) {
                awaitBlockedRead(reader);
                reader.failLiveness.set(true);
                long observed = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (reader.failLiveness.get()) {
                    assertTrue(System.nanoTime() < observed);
                    Thread.sleep(10);
                }
            }
            reader.alive.set(false);
            if (connectorStop) {
                OceanbaseConnector connector = new OceanbaseConnector();
                ReflectionTestUtils.setField(connector, "oceanbaseReader", reader);
                TapConnectionContext context = mock(TapConnectionContext.class);
                when(context.getLog()).thenReturn(mock(Log.class));
                connector.onStop(context);
                connector.onStop(context);
            }
            future.get(5, TimeUnit.SECONDS);
            assertFalse(Files.exists(reader.directory));
            assertTrue(Files.exists(shared));
            assertNotEquals(0, new ProcessBuilder("kill", "-0", pid).start().waitFor());
        } finally {
            reader.alive.set(false);
            reader.release.countDown();
            reader.stop();
            executor.shutdownNow();
        }
    }

    @Test void stoppedReaderCannotRestartUntilPreviousReadReturns() throws Exception {
        Reader reader = new Reader();
        reader.release = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> future = reader.launch(executor);
            awaitBlockedRead(reader);
            reader.alive.set(false);
            reader.stop();
            assertTrue(reader.eof.await(5, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, () -> reader.start(() -> true));
            reader.release.countDown();
            future.get(5, TimeUnit.SECONDS);
        } finally {
            reader.alive.set(false);
            reader.release.countDown();
            reader.stop();
            executor.shutdownNow();
        }
    }

    @Test void failedDirectoryRemovalIsRetriedAndSharedRuntimeSurvives() throws Exception {
        checkDeletionRetry(false);
    }

    @Test void uncheckedDeletionFailureIsRetriedAndReaderCanRestart() throws Exception {
        checkDeletionRetry(true);
    }

    private void checkDeletionRetry(boolean unchecked) throws Exception {
        AtomicBoolean failDelete = new AtomicBoolean(true);
        Reader reader = new Reader() {
            @Override void deleteDirectory(File directory) throws IOException {
                if (failDelete.get()) {
                    if (unchecked) throw new SecurityException("temporary filesystem failure");
                    throw new IOException("temporary filesystem failure");
                }
                super.deleteDirectory(directory);
            }
        };
        Path shared = Files.write(runtime.resolve("shared-library"), new byte[]{1});
        Path directory = Files.createTempDirectory("obcdc-delete-retry");
        Files.createSymbolicLink(directory.resolve("obcdc"), runtime);
        ReflectionTestUtils.setField(reader, "workDir", directory.toFile());
        try {
            reader.stop();
            assertTrue(Files.exists(directory));
            failDelete.set(false);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (Files.exists(directory)) {
                assertTrue(System.nanoTime() < deadline, "failed deletion must be retried");
                Thread.sleep(20);
            }
            assertTrue(Files.exists(shared));
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<?> restarted = reader.launch(executor);
                awaitBlockedRead(reader);
                reader.alive.set(false);
                restarted.get(5, TimeUnit.SECONDS);
                assertFalse(Files.exists(reader.directory));
                assertTrue(Files.exists(shared));
            } finally {
                reader.alive.set(false);
                executor.shutdownNow();
            }
        } finally {
            failDelete.set(false);
            reader.stop();
        }
    }

    @Test void liveHelperIsRetriedWithoutAnotherCallerAndPipesStayOpenUntilExit() throws Exception {
        checkHelperCleanupRetry(false);
    }

    @Test void retriesWhenDestroyThrows() throws Exception {
        checkHelperCleanupRetry(true);
    }

    private void checkHelperCleanupRetry(boolean failFirstDestroy) throws Exception {
        Reader reader = new Reader();
        Path directory = Files.createDirectory(runtime.resolve("retained"));
        ReflectionTestUtils.setField(reader, "workDir", directory.toFile());
        Process helper = mock(Process.class, RETURNS_DEEP_STUBS);
        AtomicBoolean running = new AtomicBoolean(true);
        when(helper.isAlive()).thenAnswer(invocation -> running.get());
        ReflectionTestUtils.setField(reader, "process", helper);
        try {
            if (failFirstDestroy) {
                doThrow(new IllegalStateException("transient stop failure")).doNothing().when(helper).destroy();
                assertThrows(IllegalStateException.class, reader::stop);
            } else {
                reader.stop();
            }
            assertTrue(Files.exists(directory));
            verify(helper.getInputStream(), never()).close();
            verify(helper.getErrorStream(), never()).close();
            running.set(false);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (Files.exists(directory)) {
                assertTrue(System.nanoTime() < deadline, "background cleanup must retain ownership and retry");
                Thread.sleep(20);
            }
            verify(helper, atLeast(2)).destroy();
        } finally {
            running.set(false);
            reader.stop();
        }
    }
}
